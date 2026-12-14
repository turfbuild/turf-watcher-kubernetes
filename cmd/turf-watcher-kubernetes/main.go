// Command turf-watcher-kubernetes is Turf watcher for Kubernetes: a read-only
// program that runs in a cluster, watches the objects the Turf engine's
// workspaces manage there, and posts their changes to the engine's
// turf.Signals endpoint as CloudEvents, for one drift source. It dials out to
// the engine; nothing dials in but the kubelet's probes and a metrics scraper.
//
// It runs one controller per --provider, sharing one engine client and
// nothing else. Every flag has an environment variable, so a manifest can
// configure it with env alone. In a pod it uses the pod's service account;
// --kubeconfig is for development.
package main

import (
	"context"
	"errors"
	"flag"
	"fmt"
	"log/slog"
	"os"
	"strings"
	"time"

	"k8s.io/apimachinery/pkg/runtime/schema"
	"k8s.io/client-go/discovery"
	"k8s.io/client-go/discovery/cached/memory"
	"k8s.io/client-go/dynamic"
	"k8s.io/client-go/metadata"
	"k8s.io/client-go/rest"
	"k8s.io/client-go/restmapper"
	"k8s.io/client-go/tools/clientcmd"

	"github.com/turfbuild/turf-watcher-go/daemon"
	"github.com/turfbuild/turf-watcher-go/feed"

	"github.com/turfbuild/turf-watcher-kubernetes/watcher/controller"
)

const (
	name            = "turf-watcher-kubernetes"
	defaultProvider = "hashicorp/kubernetes"
)

// version is set at build time with -ldflags "-X main.version=...".
var version = "dev"

func main() {
	if err := run(os.Args[1:]); err != nil {
		fmt.Fprintln(os.Stderr, name+":", err)
		os.Exit(1)
	}
}

// options are the parsed flags: those every watcher has, and this one's.
type options struct {
	daemon.Options

	source                    *string
	providers                 *[]string
	ownManagers, contentKinds *string
	kubeconfig, kubeContext   *string
	syncTimeout               *time.Duration
	showVersion               bool
}

func parseFlags(args []string) (*options, error) {
	f := daemon.NewFlags(name, version)
	o := &options{}
	o.AddFlags(f)
	o.source = f.String("source", "", "the drift source this watcher feeds, as registered at the engine (required)")
	o.providers = f.List("provider", []string{defaultProvider}, "a provider type to watch for, as the drift source is registered with it. "+
		"A state Terraform wrote names registry.terraform.io/hashicorp/kubernetes; a bare hashicorp/kubernetes means registry.opentofu.org")
	o.ownManagers = f.String("own-managers", strings.Join(controller.DefaultOwnManagers, ","),
		"comma-separated field managers the provider writes as; a change by these alone is an echo")
	o.contentKinds = f.String("content-kinds", formatKinds(controller.DefaultContentKinds),
		"comma-separated Kind[.group] tracked by content digest rather than metadata")
	o.kubeconfig = f.String("kubeconfig", "", "a kubeconfig, for development; in-cluster configuration when empty")
	o.kubeContext = f.String("context", "", "the kubeconfig context to use")
	o.syncTimeout = f.Duration("sync-timeout", time.Minute, "how long a watch set change waits for informers before resyncing anyway")
	if err := f.Parse(args); err != nil {
		return nil, err
	}
	if o.showVersion = f.ShowVersion; o.showVersion {
		return o, nil
	}

	if *o.source == "" {
		return nil, errors.New("--source is required")
	}
	if err := daemon.CheckSource(*o.source); err != nil {
		return nil, fmt.Errorf("--source: %w", err)
	}
	if len(*o.providers) == 0 {
		return nil, errors.New("--provider: at least one provider type")
	}
	for _, p := range *o.providers {
		if err := daemon.CheckProvider(p); err != nil {
			return nil, fmt.Errorf("--provider: %w", err)
		}
	}
	return o, nil
}

func run(args []string) error {
	o, err := parseFlags(args)
	if err != nil {
		if errors.Is(err, flag.ErrHelp) {
			return nil
		}
		return err
	}
	if o.showVersion {
		fmt.Println(name, version)
		return nil
	}
	log, err := o.Logger()
	if err != nil {
		return err
	}
	slog.SetDefault(log)
	eng, err := o.Client(*o.source)
	if err != nil {
		return err
	}
	kinds, err := parseKinds(*o.contentKinds)
	if err != nil {
		return err
	}

	reg := daemon.NewRegistry()
	feedMetrics, metrics := feed.NewMetrics(reg), controller.NewMetrics(reg)
	var tasks []daemon.Task
	for _, p := range *o.providers {
		cfg, err := restConfig(*o.kubeconfig, *o.kubeContext)
		if err != nil {
			return err
		}
		cfg.UserAgent = name
		clients, err := buildClients(cfg)
		if err != nil {
			return err
		}
		c, err := controller.New(controller.Config{
			Feed:        o.Feed(p, *o.source, log, feedMetrics),
			OwnManagers: splitList(*o.ownManagers), ContentKinds: kinds,
			SyncTimeout: *o.syncTimeout, Metrics: metrics,
		}, eng, clients)
		if err != nil {
			return err
		}
		tasks = append(tasks, daemon.Task{Run: c.Run, Ready: c.Ready})
	}
	return daemon.Run(context.Background(), &o.Options, log.With("source", *o.source, "providers", *o.providers), reg, tasks...)
}

func restConfig(kubeconfig, kubeContext string) (*rest.Config, error) {
	if kubeconfig == "" && kubeContext == "" {
		return rest.InClusterConfig()
	}
	rules := clientcmd.NewDefaultClientConfigLoadingRules()
	if kubeconfig != "" {
		rules.ExplicitPath = kubeconfig
	}
	return clientcmd.NewNonInteractiveDeferredLoadingClientConfig(rules,
		&clientcmd.ConfigOverrides{CurrentContext: kubeContext}).ClientConfig()
}

// buildClients makes a controller's clients from a rest config: the metadata
// client for metadata-only informers, the dynamic client for content ones,
// and a discovery-backed mapper that refreshes itself on a kind it does not
// know. Each controller has its own, so they share no informers or caches.
func buildClients(cfg *rest.Config) (controller.Clients, error) {
	dyn, err := dynamic.NewForConfig(cfg)
	if err != nil {
		return controller.Clients{}, err
	}
	md, err := metadata.NewForConfig(cfg)
	if err != nil {
		return controller.Clients{}, err
	}
	dc, err := discovery.NewDiscoveryClientForConfig(cfg)
	if err != nil {
		return controller.Clients{}, err
	}
	return controller.Clients{
		Dynamic: dyn, Metadata: md,
		Mapper: restmapper.NewDeferredDiscoveryRESTMapper(memory.NewMemCacheClient(dc)),
	}, nil
}

func splitList(s string) []string {
	var out []string
	for _, p := range strings.Split(s, ",") {
		if p = strings.TrimSpace(p); p != "" {
			out = append(out, p)
		}
	}
	return out
}

// parseKinds reads Kind or Kind.group entries (ConfigMap, Role.rbac.authorization.k8s.io).
func parseKinds(s string) ([]schema.GroupKind, error) {
	out := []schema.GroupKind{}
	for _, p := range splitList(s) {
		k, g, _ := strings.Cut(p, ".")
		if k == "" {
			return nil, fmt.Errorf("content kind %q: want Kind or Kind.group", p)
		}
		out = append(out, schema.GroupKind{Group: g, Kind: k})
	}
	return out, nil
}

func formatKinds(ks []schema.GroupKind) string {
	parts := make([]string, len(ks))
	for i, k := range ks {
		parts[i] = k.Kind
		if k.Group != "" {
			parts[i] += "." + k.Group
		}
	}
	return strings.Join(parts, ",")
}
