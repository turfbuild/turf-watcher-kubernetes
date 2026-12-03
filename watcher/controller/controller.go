// Package controller is the watcher's Kubernetes input: for one provider type
// of one drift source, it follows the engine's watch set, keeps one informer
// per (kind, namespace) the set needs, turns what the informers see into
// signals, and delivers them.
//
// Four goroutines matter. The watch-set loop long-polls the engine and
// reconciles the informers. Each informer's handlers classify events against
// the controller's own record of every watched object (never the informer's
// "old" object, which a restarted informer does not have), and queue a signal.
// The deliverer coalesces the queue on a short window and posts it, with
// backoff, falling back to a resync when it had to drop anything. The
// heartbeat says the watcher is alive. Every post's answer carries the
// source's watch set version, and one that differs from the version held
// cuts the long poll short.
//
// Reading is all it does: the clients it is given are used for get, list and
// watch, and nothing more is needed.
package controller

import (
	"context"
	"errors"
	"fmt"
	"log/slog"
	"strings"
	"sync"
	"time"

	"k8s.io/apimachinery/pkg/api/meta"
	"k8s.io/apimachinery/pkg/runtime/schema"
	"k8s.io/client-go/dynamic"
	"k8s.io/client-go/metadata"

	"github.com/turfbuild/turf-watcher-kubernetes/watcher"
)

// Config is a controller's tuning. Zero values take the defaults
// (withDefaults).
type Config struct {
	// Provider is the provider type this controller watches for, as
	// configured (hashicorp/kubernetes). Once the engine has answered a watch
	// set, the controller posts the engine's spelling of it instead.
	Provider string
	// OwnManagers are the field managers the provider writes as: a change by
	// these alone is tagged an echo. See DefaultOwnManagers.
	OwnManagers []string
	// ContentKinds are tracked by a digest of their content, through a full
	// informer whose transform drops the body; every other kind gets a
	// metadata-only informer. See DefaultContentKinds.
	ContentKinds []schema.GroupKind

	// CoalesceWindow is how long a signal waits for more events on the same
	// object before it is sent.
	CoalesceWindow time.Duration
	// MaxPending bounds the queue, in distinct identities. Overflow drops to
	// a resync.
	MaxPending int
	// MaxBatch bounds the signals one Post call takes from the queue. The
	// engine client splits a batch across posts at the endpoint's own bounds
	// either way.
	MaxBatch int
	// HeartbeatInterval spaces heartbeats.
	HeartbeatInterval time.Duration
	// ResyncInterval spaces the periodic resync, which also retries every
	// kind that was not served or could not be resolved.
	ResyncInterval time.Duration
	// RelistSettle is how long after an informer relists (a broken or
	// expired watch) the resync waits, so the relist's own events are
	// classified and queued first.
	RelistSettle time.Duration
	// SyncTimeout bounds how long a watch set change waits for its informers
	// to sync before resyncing anyway, with the unsynced ones uncovered.
	SyncTimeout time.Duration
	// MinBackoff and MaxBackoff bound the retry delay on engine errors.
	MinBackoff, MaxBackoff time.Duration
	// OutageResync is how long the engine may fail before the controller
	// drops what it has queued and resyncs when the engine is back.
	OutageResync time.Duration
	// CappedWait is how long to wait after the engine answered a long poll
	// as capped (too many waiters) before asking again.
	CappedWait time.Duration
	// WarnEvery spaces repeated warnings about the engine's counts (invalid
	// or unknown events).
	WarnEvery time.Duration

	Logger  *slog.Logger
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
	def := func(d *time.Duration, v time.Duration) {
		if *d <= 0 {
			*d = v
		}
	}
	def(&c.CoalesceWindow, 2*time.Second)
	def(&c.HeartbeatInterval, 30*time.Second)
	def(&c.ResyncInterval, 10*time.Minute)
	def(&c.RelistSettle, 3*time.Second)
	def(&c.SyncTimeout, time.Minute)
	def(&c.MinBackoff, time.Second)
	def(&c.MaxBackoff, 30*time.Second)
	def(&c.OutageResync, 2*time.Minute)
	def(&c.CappedWait, 5*time.Second)
	def(&c.WarnEvery, time.Minute)
	if c.MaxPending <= 0 {
		c.MaxPending = 10000
	}
	if c.MaxBatch <= 0 {
		c.MaxBatch = 1000
	}
	if c.Logger == nil {
		c.Logger = slog.Default()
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

// refusal is why the engine is refusing the watcher, if it is.
type refusal string

const (
	notRefused    refusal = ""
	notRegistered refusal = "not_registered"
	unauthorized  refusal = "unauthorized"
)

// Controller watches one provider type of one drift source, in one cluster.
type Controller struct {
	cfg     Config
	engine  watcher.Engine
	clients Clients
	log     *slog.Logger
	metrics *Metrics
	own     map[string]bool
	content map[schema.GroupKind]bool
	q       *queue
	refetch chan struct{} // an answer carried another watch set version
	warn    warnLimiter

	mu        sync.Mutex
	ctx       context.Context // Run's, for informers started from handlers
	wire      string          // the provider type as posted: the engine's spelling once known
	haveSet   bool
	version   int64
	items     []watcher.WatchItem
	parsed    []parsedItem // items, decoded and resolved, same order
	targets   map[objKey]*target
	informers map[informerKey]*informerRun
	// syncWait is the watch set version whose informers are still syncing
	// toward its resync; zero when none is.
	syncWait int64
	// held are signals the engine could not take because a workspace was
	// building its identity table; they are queued again when the watch set
	// version next moves.
	held    []watcher.Signal
	refused refusal
}

// New builds a controller. It does nothing until Run.
func New(cfg Config, engine watcher.Engine, clients Clients) (*Controller, error) {
	if cfg.Provider == "" {
		return nil, errors.New("no provider type")
	}
	if engine == nil {
		return nil, errors.New("no engine")
	}
	if clients.Dynamic == nil || clients.Metadata == nil || clients.Mapper == nil {
		return nil, errors.New("the dynamic and metadata clients and a mapper are all required")
	}
	cfg = cfg.withDefaults()
	c := &Controller{
		cfg: cfg, engine: engine, clients: clients, log: cfg.Logger.With("provider", cfg.Provider), metrics: cfg.Metrics,
		own: map[string]bool{}, content: map[schema.GroupKind]bool{}, wire: cfg.Provider,
		targets: map[objKey]*target{}, informers: map[informerKey]*informerRun{},
		warn: warnLimiter{every: cfg.WarnEvery, last: map[string]time.Time{}},
	}
	for _, m := range cfg.OwnManagers {
		c.own[m] = true
	}
	for _, gk := range cfg.ContentKinds {
		c.content[gk] = true
	}
	c.q = newQueue(cfg.MaxPending, c.own)
	c.refetch = make(chan struct{}, 1)
	return c, nil
}

// Run watches until ctx ends. It returns nil then; it never returns early,
// since every failure it meets (the engine down or refusing, a kind not
// served, a forbidden list) is one it retries.
func (c *Controller) Run(ctx context.Context) error {
	c.mu.Lock()
	c.ctx = ctx
	c.mu.Unlock()
	c.log.Info("watching")

	var wg sync.WaitGroup
	for _, f := range []func(context.Context){c.watchSetLoop, c.deliver, c.heartbeat, c.resyncLoop} {
		wg.Add(1)
		go func() { defer wg.Done(); f(ctx) }()
	}
	<-ctx.Done()
	wg.Wait()
	c.mu.Lock()
	c.stopInformersLocked()
	c.mu.Unlock()
	return nil
}

// Ready says whether the controller is watching: it has read a built watch
// set, every informer has synced (or is failing to list, which its items
// report as uncovered), and the engine's last word was not a refusal. The
// error says what is missing.
func (c *Controller) Ready() error {
	c.mu.Lock()
	defer c.mu.Unlock()
	switch c.refused {
	case notRegistered:
		return fmt.Errorf("%s: the drift source is not registered at the engine for this provider type", c.cfg.Provider)
	case unauthorized:
		return fmt.Errorf("%s: the engine refused the watcher's credentials", c.cfg.Provider)
	}
	if !c.haveSet {
		return fmt.Errorf("%s: no watch set read yet", c.cfg.Provider)
	}
	for k, r := range c.informers {
		if !r.synced && r.listErr == "" {
			return fmt.Errorf("%s: informer %s has not synced", c.cfg.Provider, k)
		}
	}
	return nil
}

// provider is the provider type as the next post names it.
func (c *Controller) provider() string {
	c.mu.Lock()
	defer c.mu.Unlock()
	return c.wire
}

// watchSetLoop follows the engine's watch set: a snapshot, then long polls.
// While the engine cannot answer, the informers already running keep running;
// while it refuses (not registered, unauthorized), none run.
//
// Until every workspace's identity table is built the snapshot is not Built,
// and the loop polls it with backoff instead of applying it: anything sent
// against it would be dropped. An answer to any post that carries a version
// other than the one held cuts the long poll short for a fresh snapshot
// (refetch), so a lost wake-up cannot leave the watcher on a stale set.
func (c *Controller) watchSetLoop(ctx context.Context) {
	since := int64(-1)
	var b backoff
	for ctx.Err() == nil {
		pollCtx, cancel := context.WithCancel(ctx)
		stop := make(chan struct{})
		go func() {
			select {
			case <-c.refetch:
				cancel()
			case <-stop:
			}
		}()
		ws, err := c.engine.WatchSet(pollCtx, c.provider(), since)
		close(stop)
		refetched := pollCtx.Err() != nil && ctx.Err() == nil
		cancel()
		switch {
		case ctx.Err() != nil:
			return
		case refetched:
			c.log.Debug("re-reading the watch set from a snapshot")
			since = -1
			continue
		case c.refuseOn(err):
			since = -1
			sleep(ctx, b.next(c.cfg.MinBackoff, c.cfg.MaxBackoff))
			continue
		case err != nil:
			d := b.next(c.cfg.MinBackoff, c.cfg.MaxBackoff)
			c.log.Warn("cannot read the watch set; retrying", "err", err, "in", d)
			sleep(ctx, d)
			continue
		}
		c.accepted()
		if !ws.Built {
			d := b.next(c.cfg.MinBackoff, c.cfg.MaxBackoff)
			c.log.Info("the engine is still building an identity table; polling", "in", d)
			since = -1
			sleep(ctx, d)
			continue
		}
		b.reset()
		if since < 0 || ws.Version != since {
			since = ws.Version
			c.apply(ws)
		}
		if ws.Capped {
			c.log.Debug("the engine holds too many long polls; waiting before the next", "in", c.cfg.CappedWait)
			sleep(ctx, c.cfg.CappedWait)
		}
	}
}

// resyncLoop is the periodic resync: it re-resolves every kind that was not
// served or did not resolve, then reports the whole set.
func (c *Controller) resyncLoop(ctx context.Context) {
	t := time.NewTicker(c.cfg.ResyncInterval)
	defer t.Stop()
	for {
		select {
		case <-ctx.Done():
			return
		case <-t.C:
		}
		c.mu.Lock()
		have := c.haveSet
		c.mu.Unlock()
		if !have {
			continue
		}
		c.reresolve()
		c.q.requestResync("periodic")
	}
}

func (c *Controller) heartbeat(ctx context.Context) {
	t := time.NewTicker(c.cfg.HeartbeatInterval)
	defer t.Stop()
	for {
		ans, err := c.post(ctx, watcher.Batch{Provider: c.provider(), Heartbeat: true, HeartbeatAt: time.Now()})
		switch {
		case ctx.Err() != nil:
		case c.refuseOn(err):
		case err != nil:
			c.log.Warn("heartbeat failed", "err", err)
		default:
			c.answered(ans)
		}
		select {
		case <-ctx.Done():
			return
		case <-t.C:
		}
	}
}

// deliver posts what the queue holds: signals first, then a resync if one is
// due, so a resync's resource versions are never older than a signal that
// precedes it.
func (c *Controller) deliver(ctx context.Context) {
	var b backoff
	var failingSince time.Time
	fail := func(what string, err error) {
		if c.refuseOn(err) {
			sleep(ctx, b.next(c.cfg.MinBackoff, c.cfg.MaxBackoff))
			return
		}
		now := time.Now()
		if failingSince.IsZero() {
			failingSince = now
		}
		if now.Sub(failingSince) >= c.cfg.OutageResync && c.q.len() > 0 {
			c.log.Warn("engine unreachable past the outage window; dropping queued signals for a resync", "for", now.Sub(failingSince).Round(time.Second))
			c.q.dropAll("engine outage")
		}
		d := b.next(c.cfg.MinBackoff, c.cfg.MaxBackoff)
		c.log.Warn("delivery failed; retrying", "what", what, "err", err, "in", d)
		sleep(ctx, d)
	}
	ok := func() {
		b.reset()
		failingSince = time.Time{}
	}
	for {
		select {
		case <-ctx.Done():
			return
		case <-c.q.wake:
		}
		// Let a burst on one object collapse into one signal.
		if !sleep(ctx, c.cfg.CoalesceWindow) {
			return
		}
		for ctx.Err() == nil {
			batch := c.q.take(c.cfg.MaxBatch)
			if len(batch) > 0 {
				ans, err := c.post(ctx, watcher.Batch{Provider: c.provider(), Signals: batch})
				if err != nil {
					if !isRefusal(err) {
						c.q.putBack(batch)
					}
					fail("signals", err)
					continue
				}
				for _, sg := range batch {
					// Metadata only: identity, kinds, version, managers.
					c.log.Debug("signal", "identity", sg.IdentityJSON, "kinds", sg.Kinds, "rv", sg.ResourceVersion,
						"managers", sg.Managers, "echo", sg.Echo)
				}
				c.answered(ans)
				c.logSignals(len(batch), ans)
				if ans.Signals.Building {
					c.hold(batch)
				}
				ok()
				continue
			}
			due, reason, dropped := c.q.takeResync()
			if !due {
				break
			}
			at := time.Now()
			items, have := c.resyncItems()
			if !have {
				break // no watch set yet: the first one resyncs anyway
			}
			ans, err := c.post(ctx, watcher.Batch{Provider: c.provider(), Resync: &watcher.Resync{Items: items, ObservedAt: at}})
			if err != nil {
				if !isRefusal(err) {
					c.q.requestResync(reason)
				}
				fail("resync", err)
				continue
			}
			c.metrics.resync(c.cfg.Provider, causeOf(reason))
			c.answered(ans)
			c.logResync(reason, len(items), dropped, ans)
			ok()
		}
	}
}

// post sends a batch and counts it.
func (c *Controller) post(ctx context.Context, b watcher.Batch) (watcher.Answer, error) {
	ans, err := c.engine.Post(ctx, b)
	c.metrics.post(c.cfg.Provider, err, ans.Sent)
	return ans, err
}

// answered reads what every answer says beyond its counts: the source's
// watch set version, which cuts the long poll short when it is not the one
// held, and the refusals worth an operator's attention.
func (c *Controller) answered(a watcher.Answer) {
	c.metrics.answer(c.cfg.Provider, a)
	if a.HasVersion {
		c.mu.Lock()
		stale := c.haveSet && a.WatchSetVersion != c.version
		c.mu.Unlock()
		if stale {
			select {
			case c.refetch <- struct{}{}:
			default:
			}
		}
	}
	if a.Events.Invalid > 0 {
		c.warnf("events.invalid", "the engine refused some events as malformed or past a bound; check --source and the watcher's version",
			"invalid", a.Events.Invalid, "received", a.Events.Received)
	}
	if a.Signals.Invalid > 0 {
		c.warnf("signals.invalid", "the engine refused some signals as invalid: an identity it cannot parse, or a provider type the drift source is not registered for",
			"invalid", a.Signals.Invalid)
	}
	if a.Resync.Invalid > 0 {
		c.warnf("resync.invalid", "the engine refused some resync items as invalid", "invalid", a.Resync.Invalid)
	}
	if a.Signals.Unknown > 0 {
		c.warnf("signals.unknown", "the engine manages none of some signalled objects; normal for a moment after the watch set changes, otherwise check --provider",
			"unknown", a.Signals.Unknown)
	}
	if a.Events.Unbound > 0 {
		c.warn.log(c.log, slog.LevelInfo, "events.unbound", "no workspace binds this provider type to the drift source yet; events went nowhere",
			"unbound", a.Events.Unbound)
	}
}

func (c *Controller) warnf(key, msg string, attrs ...any) {
	c.warn.log(c.log, slog.LevelWarn, key, msg, attrs...)
}

// hold keeps signals the engine dropped while a workspace was building its
// identity table, to queue them again once the watch set moves (apply). A
// resync would not do: the newly built table holds no resource version to
// compare against, so the engine would record the objects and mark nothing.
func (c *Controller) hold(batch []watcher.Signal) {
	c.mu.Lock()
	defer c.mu.Unlock()
	c.held = append(c.held, batch...)
	c.log.Info("the engine is building an identity table; holding signals until the watch set moves", "signals", len(batch))
}

func isRefusal(err error) bool {
	return errors.Is(err, watcher.ErrNotRegistered) || errors.Is(err, watcher.ErrUnauthorized)
}

// refuseOn handles an error that is the engine's refusal: a source that is
// not registered (404), or credentials refused (401, 403). It stops every
// informer and drops what is queued, since nothing can be delivered and the
// watch set is no longer known; the watch-set loop keeps asking with backoff
// and starts over when the engine answers. It reports whether err was one.
func (c *Controller) refuseOn(err error) bool {
	var why refusal
	switch {
	case errors.Is(err, watcher.ErrNotRegistered):
		why = notRegistered
	case errors.Is(err, watcher.ErrUnauthorized):
		why = unauthorized
	default:
		return false
	}
	c.metrics.refusal(c.cfg.Provider, string(why), 1)
	c.mu.Lock()
	changed := c.refused != why
	c.refused = why
	c.stopInformersLocked()
	c.targets, c.parsed, c.items = map[objKey]*target{}, nil, nil
	c.haveSet, c.syncWait, c.held = false, 0, nil
	c.mu.Unlock()
	c.q.clear()
	// A long poll still waiting would answer an unchanged version and leave
	// nothing watched: start the next read from a snapshot.
	select {
	case c.refetch <- struct{}{}:
	default:
	}
	if !changed {
		return true
	}
	switch why {
	case notRegistered:
		c.log.Error("the drift source is not registered at the engine for this provider type; stopped watching, asking again with backoff", "err", err)
	case unauthorized:
		c.log.Error("the engine refused the watcher's credentials; stopped watching, asking again with backoff (check the token file)", "err", err)
	}
	return true
}

// accepted clears a refusal once the engine answers a watch set read again.
func (c *Controller) accepted() {
	c.mu.Lock()
	was := c.refused
	c.refused = notRefused
	c.mu.Unlock()
	if was != notRefused {
		c.log.Info("the engine answers the watcher again; resuming", "was", string(was))
	}
}

func (c *Controller) stopInformersLocked() {
	for k, r := range c.informers {
		r.cancel()
		delete(c.informers, k)
	}
	c.metrics.informersRunning(c.cfg.Provider, 0)
}

// logSignals and logResync report the engine's counts; answered warns about
// the ones an operator needs: unknown or invalid above zero is the first sign
// of a watcher posting the wrong provider spelling (a state Terraform wrote
// names registry.terraform.io; OpenTofu's, registry.opentofu.org).
func (c *Controller) logSignals(sent int, a watcher.Answer) {
	c.log.Info("signals sent", "sent", sent, "accepted", a.Signals.Accepted, "unknown", a.Signals.Unknown, "invalid", a.Signals.Invalid,
		"marked", a.Signals.Marked, "overflowed", a.Signals.Overflowed, "building", a.Signals.Building, "unbound", a.Events.Unbound)
}

func (c *Controller) logResync(reason string, sent, dropped int, a watcher.Answer) {
	c.log.Info("resync sent", "reason", reason, "items", sent, "dropped_signals", dropped, "moved", a.Resync.Moved,
		"deleted", a.Resync.Deleted, "recorded", a.Resync.Recorded, "unknown", a.Resync.Unknown, "invalid", a.Resync.Invalid,
		"overflowed", a.Resync.Overflowed, "uncovered", a.Resync.Uncovered, "unbound", a.Events.Unbound)
}

// causeOf maps a resync's reason to the metric's few causes.
func causeOf(reason string) string {
	for _, p := range []struct{ prefix, cause string }{
		{"startup", "startup"},
		{"watch set", "watch_set"},
		{"relist", "relist"},
		{"list failed", "list_failed"},
		{"queue overflow", "overflow"},
		{"engine outage", "outage"},
		{"periodic", "periodic"},
	} {
		if strings.HasPrefix(reason, p.prefix) {
			return p.cause
		}
	}
	return "other"
}

// warnLimiter logs a message at most once per interval per key, and at Debug
// in between, so a steady stream of the same count does not flood the log.
type warnLimiter struct {
	mu    sync.Mutex
	every time.Duration
	last  map[string]time.Time
}

func (w *warnLimiter) log(l *slog.Logger, level slog.Level, key, msg string, attrs ...any) {
	w.mu.Lock()
	now := time.Now()
	due := now.Sub(w.last[key]) >= w.every
	if due {
		w.last[key] = now
	}
	w.mu.Unlock()
	if !due {
		level = slog.LevelDebug
	}
	l.Log(context.Background(), level, msg, append(attrs, "count", key)...)
}

type backoff struct{ d time.Duration }

func (b *backoff) next(lo, hi time.Duration) time.Duration {
	switch {
	case b.d == 0:
		b.d = lo
	case b.d < hi:
		b.d *= 2
	}
	if b.d > hi {
		b.d = hi
	}
	return b.d
}

func (b *backoff) reset() { b.d = 0 }

// sleep waits d, and reports false if ctx ended first.
func sleep(ctx context.Context, d time.Duration) bool {
	t := time.NewTimer(d)
	defer t.Stop()
	select {
	case <-ctx.Done():
		return false
	case <-t.C:
		return true
	}
}

// Stats is a point-in-time view for tests and logs.
type Stats struct {
	Version   int64
	Informers []string
	Targets   int
	Held      int
}

func (c *Controller) Stats() Stats {
	c.mu.Lock()
	defer c.mu.Unlock()
	s := Stats{Version: c.version, Targets: len(c.targets), Held: len(c.held)}
	for k := range c.informers {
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
