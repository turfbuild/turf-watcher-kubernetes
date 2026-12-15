// Package controller is the watcher's Kubernetes half: the feed.Input that
// keeps one informer per (kind, namespace) the engine's watch set needs, and
// turns what the informers see into signals. The shared library's feed does
// the rest: the watch set's long poll, the coalescing queue, delivery and
// heartbeats.
//
// Each informer's handlers classify events against the input's own record of
// every watched object (never the informer's "old" object, which a restarted
// informer does not have), and hand the feed a signal. After a loss the input
// reports every item's resource version, and the engine compares.
//
// Reading is all it does: the clients it is given are used for get, list and
// watch, and nothing more is needed.
package controller

import (
	"context"
	"errors"
	"fmt"
	"log/slog"
	"sync"
	"time"

	"github.com/prometheus/client_golang/prometheus"
	"k8s.io/apimachinery/pkg/api/meta"
	"k8s.io/apimachinery/pkg/runtime/schema"
	"k8s.io/client-go/dynamic"
	"k8s.io/client-go/metadata"

	"github.com/turfbuild/turf-watcher-go/feed"
	"github.com/turfbuild/turf-watcher-go/watcher"
)

// Config is a controller's tuning. Zero values take the defaults
// (withDefaults).
type Config struct {
	// Feed is the provider type and the drift source watched for, and the
	// tuning of what is shared with every watcher.
	Feed feed.Config
	// OwnManagers are the field managers the provider writes as: a change by
	// these alone is tagged an echo. See DefaultOwnManagers.
	OwnManagers []string
	// ContentKinds are tracked by a digest of their content, through a full
	// informer whose transform drops the body; every other kind gets a
	// metadata-only informer. See DefaultContentKinds.
	ContentKinds []schema.GroupKind
	// RelistSettle is how long after an informer relists (a broken or
	// expired watch) the resync waits, so the relist's own events are
	// classified and queued first.
	RelistSettle time.Duration
	// SyncTimeout bounds how long a watch set change waits for its informers
	// to sync before resyncing anyway, with the unsynced ones uncovered.
	SyncTimeout time.Duration
	// Metrics are shared by every controller in the process, as Feed.Metrics
	// are.
	Metrics *Metrics
}

// DefaultOwnManagers are the field managers hashicorp/kubernetes writes as
// (checked against v3.5.0's source and confirmed on a cluster):
//
//   - "Terraform": kubernetes_manifest's server-side apply (field_manager.name
//     overrides it), and the patch resources (kubernetes_labels,
//     kubernetes_annotations, kubernetes_env, kubernetes_config_map_v1_data,
//     kubernetes_secret_v1_data, kubernetes_node_taint; their field_manager
//     attribute overrides it).
//   - "HashiCorp": every typed resource (kubernetes_deployment_v1 and the
//     rest). They create, update and patch with no field manager, so the API
//     server names the entry after the client's user agent up to its first
//     "/", and the provider sets that to "HashiCorp/1.0 Terraform/<version>".
var DefaultOwnManagers = []string{"Terraform", "HashiCorp"}

// DefaultContentKinds are the built-in kinds whose objects keep no
// metadata.generation, so a change to their content shows in no metadata the
// watcher could compare.
var DefaultContentKinds = []schema.GroupKind{
	{Group: "", Kind: "ConfigMap"},
	{Group: "", Kind: "Secret"},
	{Group: "", Kind: "Service"},
	{Group: "", Kind: "ServiceAccount"},
	{Group: "", Kind: "Endpoints"},
	{Group: "", Kind: "PersistentVolume"},
	{Group: "", Kind: "PersistentVolumeClaim"},
	{Group: "rbac.authorization.k8s.io", Kind: "Role"},
	{Group: "rbac.authorization.k8s.io", Kind: "ClusterRole"},
	{Group: "rbac.authorization.k8s.io", Kind: "RoleBinding"},
	{Group: "rbac.authorization.k8s.io", Kind: "ClusterRoleBinding"},
}

func (c Config) withDefaults() Config {
	if c.OwnManagers == nil {
		c.OwnManagers = DefaultOwnManagers
	}
	if c.ContentKinds == nil {
		c.ContentKinds = DefaultContentKinds
	}
	if c.RelistSettle <= 0 {
		c.RelistSettle = 3 * time.Second
	}
	if c.SyncTimeout <= 0 {
		c.SyncTimeout = time.Minute
	}
	if c.Feed.Logger == nil {
		c.Feed.Logger = slog.Default()
	}
	if c.Metrics == nil {
		c.Metrics = NewMetrics(nil)
	}
	return c
}

// Mapper resolves a kind to its resource and scope. Reset drops what it has
// cached, so a kind that was not served is looked up afresh.
// restmapper.DeferredDiscoveryRESTMapper is one.
type Mapper interface {
	RESTMapping(gk schema.GroupKind, versions ...string) (*meta.RESTMapping, error)
	Reset()
}

// Clients are the read-only API clients the controller watches through.
type Clients struct {
	Dynamic  dynamic.Interface
	Metadata metadata.Interface
	Mapper   Mapper
}

// Controller watches one provider type of one drift source, in one cluster: a
// feed and its Kubernetes input.
type Controller struct {
	feed *feed.Feed
	in   *input
}

// New builds a controller. It does nothing until Run.
func New(cfg Config, engine watcher.Engine, clients Clients) (*Controller, error) {
	if clients.Dynamic == nil || clients.Metadata == nil || clients.Mapper == nil {
		return nil, errors.New("the dynamic and metadata clients and a mapper are all required")
	}
	cfg = cfg.withDefaults()
	f, err := feed.New(cfg.Feed, engine)
	if err != nil {
		return nil, err
	}
	return &Controller{feed: f, in: newInput(cfg, clients, f)}, nil
}

// Run watches until ctx ends; see feed.Feed.Run.
func (c *Controller) Run(ctx context.Context) error { return c.feed.Run(ctx, c.in) }

// Ready says whether the controller is watching: it has read a built watch
// set, every informer has synced (or is failing to list, which its items
// report as uncovered), and the engine's last word was not a refusal. The
// error says what is missing.
func (c *Controller) Ready() error { return c.feed.Ready() }

// input is the Kubernetes feed.Input.
type input struct {
	cfg       Config
	sink      feed.Sink
	clients   Clients
	log       *slog.Logger
	informing prometheus.Gauge // informers running
	own       map[string]bool
	content   map[schema.GroupKind]bool

	mu        sync.Mutex
	ctx       context.Context // Run's, for informers started by a resync
	version   int64
	items     []watcher.WatchItem
	parsed    []parsedItem // items, decoded and resolved, same order
	targets   map[objKey]*target
	informers map[informerKey]*informerRun
	// syncWait is the watch set version whose informers are still syncing
	// toward its resync; zero when none is.
	syncWait int64
	looking  bool // reresolveLoop is running
}

var _ feed.Input = (*input)(nil)

func newInput(cfg Config, clients Clients, sink feed.Sink) *input {
	c := &input{
		cfg: cfg, sink: sink, clients: clients,
		log:       cfg.Feed.Logger.With("provider", cfg.Feed.Provider, "source", cfg.Feed.Source),
		informing: cfg.Metrics.informers.WithLabelValues(cfg.Feed.Provider, cfg.Feed.Source),
		own:       map[string]bool{}, content: map[schema.GroupKind]bool{},
		targets: map[objKey]*target{}, informers: map[informerKey]*informerRun{},
	}
	for _, m := range cfg.OwnManagers {
		c.own[m] = true
	}
	for _, gk := range cfg.ContentKinds {
		c.content[gk] = true
	}
	return c
}

// Apply resolves the watch set's kinds, reconciles the informers, and asks for
// the resync once they have synced.
func (c *input) Apply(ctx context.Context, ws watcher.WatchSet, why feed.Reason) {
	mappings := c.resolve(ws.Items)
	c.mu.Lock()
	defer c.mu.Unlock()
	c.ctx, c.version, c.items = ctx, ws.Version, ws.Items
	if !c.looking {
		c.looking = true
		go c.reresolveLoop(ctx)
	}
	c.rebuildLocked(mappings)
	c.log.Info("informers running", "informers", len(c.informers))
	c.syncWait = ws.Version
	go c.awaitSynced(ws.Version, why)
}

// Stop stops every informer and forgets the watch set.
func (c *input) Stop() {
	c.mu.Lock()
	defer c.mu.Unlock()
	for k, r := range c.informers {
		r.cancel()
		delete(c.informers, k)
	}
	c.informing.Set(0)
	c.targets, c.parsed, c.items, c.syncWait = map[objKey]*target{}, nil, nil, 0
}

// Resync reports the whole watch set. The resource versions make good any
// signal that was lost, except for its kinds and managers, and those are
// hints: the engine reads the object before it believes anything.
//
// Kinds that were not served or did not resolve are looked up again on their
// own schedule (reresolveLoop), not here: the feed holds its lock through a
// resync, and a discovery call that hangs would hold up delivery with it.
func (c *input) Resync(_ context.Context, _ feed.ResyncRequest) ([]watcher.ResyncItem, bool) {
	return c.resyncItems(), true
}

// Watching is always so: what an informer cannot list or has not listed yet is
// reported uncovered.
func (c *input) Watching() error { return nil }

// Ready says whether every informer has synced, or is failing to list.
func (c *input) Ready() error {
	c.mu.Lock()
	defer c.mu.Unlock()
	for k, r := range c.informers {
		if !r.synced && r.listErr == "" {
			return fmt.Errorf("informer %s has not synced", k)
		}
	}
	return nil
}

// Stats is a point-in-time view for tests and logs.
type Stats struct {
	Version   int64
	Informers []string
	Targets   int
	Held      int
}

// Stats reads the controller's state.
func (c *Controller) Stats() Stats {
	f := c.feed.Stats()
	c.in.mu.Lock()
	defer c.in.mu.Unlock()
	s := Stats{Version: f.Version, Targets: len(c.in.targets), Held: f.Held}
	for k := range c.in.informers {
		s.Informers = append(s.Informers, k.String())
	}
	return s
}

func (k informerKey) String() string {
	gv := k.GVK.GroupVersion().String()
	if k.Namespace == "" {
		return fmt.Sprintf("%s %s", gv, k.GVK.Kind)
	}
	return fmt.Sprintf("%s %s in %s", gv, k.GVK.Kind, k.Namespace)
}
