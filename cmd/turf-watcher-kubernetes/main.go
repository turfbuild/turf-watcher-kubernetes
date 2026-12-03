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
	"net/http"
	"os"
	"os/signal"
	"strconv"
	"strings"
	"sync"
	"syscall"
	"time"

	"github.com/prometheus/client_golang/prometheus"
	"github.com/prometheus/client_golang/prometheus/collectors"
	"github.com/prometheus/client_golang/prometheus/promhttp"
	"k8s.io/apimachinery/pkg/runtime/schema"
	"k8s.io/client-go/discovery"
	"k8s.io/client-go/discovery/cached/memory"
	"k8s.io/client-go/dynamic"
	"k8s.io/client-go/metadata"
	"k8s.io/client-go/rest"
	"k8s.io/client-go/restmapper"
	"k8s.io/client-go/tools/clientcmd"

	"github.com/turfbuild/turf-watcher-kubernetes/watcher"
	"github.com/turfbuild/turf-watcher-kubernetes/watcher/controller"
	"github.com/turfbuild/turf-watcher-kubernetes/watcher/signals"
)

const (
	name             = "turf-watcher-kubernetes"
	envPrefix        = "TURF_WATCHER_"
	defaultTokenFile = "/var/run/secrets/turf.build/watcher/token"
	defaultProvider  = "hashicorp/kubernetes"
)

// version is set at build time with -ldflags "-X main.version=...".
var version = "dev"

func main() {
	if err := run(os.Args[1:]); err != nil {
		fmt.Fprintln(os.Stderr, name+":", err)
		os.Exit(1)
	}
}

// options are the parsed flags.
type options struct {
	engineURL, source, tokenFile string
	tokenFileSet                 bool
	providers                    []string
	scopesOff                    bool
	probeAddr, metricsAddr       string
	ownManagers, contentKinds    string
	kubeconfig, kubeContext      string
	logFormat, logLevel          string
	coalesce, heartbeat, resync  time.Duration
	syncTimeout, outage, ceiling time.Duration
	maxPending                   int
	showVersion                  bool
}

// providerList is a repeatable flag. Its first use on the command line
// replaces the default (or the environment's list); later ones add to it.
type providerList struct {
	values []string
	set    bool
}

func (p *providerList) String() string {
	if p == nil {
		return ""
	}
	return strings.Join(p.values, ",")
}

func (p *providerList) Set(v string) error {
	if !p.set {
		p.values, p.set = nil, true
	}
	p.values = append(p.values, splitList(v)...)
	return nil
}

func parseFlags(args []string) (*options, error) {
	fs := flag.NewFlagSet(name, flag.ContinueOnError)
	var errs []error
	env := func(flagName string) string {
		return envPrefix + strings.ToUpper(strings.ReplaceAll(flagName, "-", "_"))
	}
	str := func(p *string, flagName, def, usage string) {
		e := env(flagName)
		if v, ok := os.LookupEnv(e); ok {
			def = v
		}
		fs.StringVar(p, flagName, def, usage+" ($"+e+")")
	}
	dur := func(p *time.Duration, flagName string, def time.Duration, usage string) {
		e := env(flagName)
		if v, ok := os.LookupEnv(e); ok {
			d, err := time.ParseDuration(v)
			if err != nil {
				errs = append(errs, fmt.Errorf("$%s: %w", e, err))
			}
			def = d
		}
		fs.DurationVar(p, flagName, def, usage+" ($"+e+")")
	}
	boolean := func(p *bool, flagName string, usage string) {
		e := env(flagName)
		def := false
		if v, ok := os.LookupEnv(e); ok {
			b, err := strconv.ParseBool(v)
			if err != nil {
				errs = append(errs, fmt.Errorf("$%s: %w", e, err))
			}
			def = b
		}
		fs.BoolVar(p, flagName, def, usage+" ($"+e+")")
	}
	integer := func(p *int, flagName string, def int, usage string) {
		e := env(flagName)
		if v, ok := os.LookupEnv(e); ok {
			n, err := strconv.Atoi(v)
			if err != nil {
				errs = append(errs, fmt.Errorf("$%s: %w", e, err))
			}
			def = n
		}
		fs.IntVar(p, flagName, def, usage+" ($"+e+")")
	}

	o := &options{}
	str(&o.engineURL, "engine-url", "", "the engine's ingress: http(s)://host[:port] or unix:/absolute/socket/path (required)")
	str(&o.source, "source", "", "the drift source this watcher feeds, as registered at the engine (required)")
	providers := &providerList{values: []string{defaultProvider}}
	if v, ok := os.LookupEnv(env("provider")); ok {
		providers.values = splitList(v)
	}
	fs.Var(providers, "provider", "a provider type to watch for, as the drift source is registered with it; repeatable, or comma-separated. "+
		"A state Terraform wrote names registry.terraform.io/hashicorp/kubernetes; a bare hashicorp/kubernetes means registry.opentofu.org "+
		"($"+env("provider")+")")
	boolean(&o.scopesOff, "scopes-off", "address an engine run with scopes off")
	str(&o.tokenFile, "token-file", defaultTokenFile, "a file holding the bearer token, read on every request; a missing file at the default path sends no token")
	str(&o.probeAddr, "probe-address", ":8081", "the address /healthz and /readyz are served on")
	str(&o.metricsAddr, "metrics-address", ":8080", "the address Prometheus metrics are served on at /metrics; empty disables")
	str(&o.ownManagers, "own-managers", strings.Join(controller.DefaultOwnManagers, ","),
		"comma-separated field managers the provider writes as; a change by these alone is an echo")
	str(&o.contentKinds, "content-kinds", formatKinds(controller.DefaultContentKinds),
		"comma-separated Kind[.group] tracked by content digest rather than metadata")
	str(&o.kubeconfig, "kubeconfig", "", "a kubeconfig, for development; in-cluster configuration when empty")
	str(&o.kubeContext, "context", "", "the kubeconfig context to use")
	str(&o.logFormat, "log-format", "json", "json or text")
	str(&o.logLevel, "log-level", "info", "debug logs every signal sent (identity, kinds, version, managers, echo; never content)")
	dur(&o.coalesce, "coalesce", 2*time.Second, "how long a signal waits for more events on the same object")
	dur(&o.heartbeat, "heartbeat", 30*time.Second, "heartbeat interval")
	dur(&o.resync, "resync", 10*time.Minute, "periodic resync interval")
	dur(&o.syncTimeout, "sync-timeout", time.Minute, "how long a watch set change waits for informers before resyncing anyway")
	dur(&o.outage, "outage-resync", 2*time.Minute, "engine downtime after which queued signals are dropped for a resync")
	dur(&o.ceiling, "watch-ceiling", 0, "how long a watch set long poll waits at the engine; 0 takes the engine's (30s, at most 5m)")
	integer(&o.maxPending, "max-pending", 10000, "queue bound per provider type, in distinct objects; overflow drops to a resync")
	fs.BoolVar(&o.showVersion, "version", false, "print the version and exit")
	if err := fs.Parse(args); err != nil {
		return nil, err
	}
	if o.showVersion {
		return o, nil
	}
	if len(errs) > 0 {
		return nil, errors.Join(errs...)
	}
	fs.Visit(func(f *flag.Flag) {
		if f.Name == "token-file" {
			o.tokenFileSet = true
		}
	})
	if _, ok := os.LookupEnv(env("token-file")); ok {
		o.tokenFileSet = true
	}
	o.providers = dedupe(providers.values)

	switch {
	case o.engineURL == "":
		return nil, errors.New("--engine-url is required")
	case o.source == "":
		return nil, errors.New("--source is required")
	case !watcher.ValidSourceName(o.source):
		return nil, fmt.Errorf("--source %q: a drift source's name is lower-case letters, digits and '-', at most 36, starting and ending with a letter or digit", o.source)
	case len(o.providers) == 0:
		return nil, errors.New("--provider: at least one provider type")
	}
	for _, p := range o.providers {
		if strings.HasPrefix(p, "provider[") && strings.Contains(p, "].") {
			return nil, fmt.Errorf("--provider %q: a provider type only; the engine refuses an alias", p)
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
	log, err := logger(o.logFormat, o.logLevel)
	if err != nil {
		return err
	}
	slog.SetDefault(log)

	tokenFile, err := resolveTokenFile(o)
	if err != nil {
		return err
	}
	if tokenFile == "" && o.tokenFile != "" {
		log.Info("no token file at the default path; requests carry no Authorization header", "path", o.tokenFile)
	}
	if tokenFile != "" && strings.HasPrefix(o.engineURL, "http://") {
		// A proxy in the same cluster or a mesh sidecar may make this safe;
		// across a network it is not.
		log.Warn("the token is sent over plain HTTP; use an https engine URL unless the hop is private", "engine", o.engineURL)
	}
	eng, err := signals.New(signals.Config{
		URL: o.engineURL, Source: o.source, ScopesOff: o.scopesOff, TokenFile: tokenFile,
		Ceiling: o.ceiling, UserAgent: name,
	})
	if err != nil {
		return err
	}
	kinds, err := parseKinds(o.contentKinds)
	if err != nil {
		return err
	}

	reg := prometheus.NewRegistry()
	reg.MustRegister(collectors.NewGoCollector(), collectors.NewProcessCollector(collectors.ProcessCollectorOpts{}))
	metrics := controller.NewMetrics(reg)

	ctx, stop := signal.NotifyContext(context.Background(), os.Interrupt, syscall.SIGTERM)
	defer stop()

	var controllers []*controller.Controller
	for _, p := range o.providers {
		cfg, err := restConfig(o.kubeconfig, o.kubeContext)
		if err != nil {
			return err
		}
		cfg.UserAgent = name
		clients, err := buildClients(cfg)
		if err != nil {
			return err
		}
		c, err := controller.New(controller.Config{
			Provider: p, OwnManagers: splitList(o.ownManagers), ContentKinds: kinds,
			CoalesceWindow: o.coalesce, HeartbeatInterval: o.heartbeat, ResyncInterval: o.resync,
			SyncTimeout: o.syncTimeout, OutageResync: o.outage, MaxPending: o.maxPending,
			Logger: log.With("source", o.source), Metrics: metrics,
		}, eng, clients)
		if err != nil {
			return err
		}
		controllers = append(controllers, c)
	}

	var servers []*http.Server
	probes := http.NewServeMux()
	probes.HandleFunc("/healthz", func(w http.ResponseWriter, _ *http.Request) {
		_, _ = w.Write([]byte("ok\n"))
	})
	probes.HandleFunc("/readyz", func(w http.ResponseWriter, _ *http.Request) {
		var why []string
		for _, c := range controllers {
			if err := c.Ready(); err != nil {
				why = append(why, err.Error())
			}
		}
		if len(why) > 0 {
			http.Error(w, strings.Join(why, "\n"), http.StatusServiceUnavailable)
			return
		}
		_, _ = w.Write([]byte("ok\n"))
	})
	servers = append(servers, &http.Server{Addr: o.probeAddr, Handler: probes, ReadHeaderTimeout: 10 * time.Second})
	if o.metricsAddr != "" {
		mm := http.NewServeMux()
		mm.Handle("/metrics", promhttp.HandlerFor(reg, promhttp.HandlerOpts{Registry: reg}))
		servers = append(servers, &http.Server{Addr: o.metricsAddr, Handler: mm, ReadHeaderTimeout: 10 * time.Second})
	}

	errc := make(chan error, len(servers))
	for _, s := range servers {
		go func() {
			if err := s.ListenAndServe(); !errors.Is(err, http.ErrServerClosed) {
				errc <- fmt.Errorf("serving %s: %w", s.Addr, err)
			}
		}()
	}
	log.Info("starting", "version", version, "source", o.source, "engine", o.engineURL, "providers", o.providers, "scopes_off", o.scopesOff,
		"token", tokenFile != "", "probes", o.probeAddr, "metrics", o.metricsAddr)

	var wg sync.WaitGroup
	for _, c := range controllers {
		wg.Add(1)
		go func() { defer wg.Done(); _ = c.Run(ctx) }()
	}
	var serveErr error
	select {
	case <-ctx.Done():
	case serveErr = <-errc:
		stop()
	}
	wg.Wait()
	sctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	for _, s := range servers {
		_ = s.Shutdown(sctx)
	}
	return serveErr
}

// resolveTokenFile is the token file to read on every request, or "" for
// none: a file missing at the default path means no token, while one set
// explicitly must exist.
func resolveTokenFile(o *options) (string, error) {
	if o.tokenFile == "" {
		return "", nil
	}
	if _, err := os.Stat(o.tokenFile); err != nil {
		if o.tokenFileSet || !errors.Is(err, os.ErrNotExist) {
			return "", fmt.Errorf("--token-file: %w", err)
		}
		return "", nil
	}
	return o.tokenFile, nil
}

func logger(format, level string) (*slog.Logger, error) {
	var l slog.Level
	if err := l.UnmarshalText([]byte(level)); err != nil {
		return nil, fmt.Errorf("--log-level: %w", err)
	}
	opts := &slog.HandlerOptions{Level: l}
	switch format {
	case "json":
		return slog.New(slog.NewJSONHandler(os.Stderr, opts)), nil
	case "text":
		return slog.New(slog.NewTextHandler(os.Stderr, opts)), nil
	}
	return nil, fmt.Errorf("--log-format %q: want json or text", format)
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

func dedupe(ss []string) []string {
	var out []string
	seen := map[string]bool{}
	for _, s := range ss {
		if !seen[s] {
			seen[s] = true
			out = append(out, s)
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
