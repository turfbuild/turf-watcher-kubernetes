package controller

import (
	"context"
	"fmt"
	"time"

	apierrors "k8s.io/apimachinery/pkg/api/errors"
	"k8s.io/apimachinery/pkg/api/meta"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/apis/meta/v1/unstructured"
	"k8s.io/apimachinery/pkg/fields"
	"k8s.io/apimachinery/pkg/runtime"
	"k8s.io/apimachinery/pkg/runtime/schema"
	"k8s.io/apimachinery/pkg/watch"
	"k8s.io/client-go/tools/cache"

	"github.com/turfbuild/turf-watcher-kubernetes/watcher"
)

// informerKey is one informer: a kind, at the version the identities name,
// in one namespace ("" for a cluster-scoped kind). Per namespace rather than
// cluster-wide, so a workspace that manages three ConfigMaps in one namespace
// lists that namespace's ConfigMaps, not the cluster's.
type informerKey struct {
	GVK       schema.GroupVersionKind
	Namespace string
}

// objKey is one watched object.
type objKey struct {
	informerKey
	Name string
}

type targetState int

const (
	// unknown: not observed since its informer started syncing.
	unknown targetState = iota
	absent
	present
)

// target is the controller's record of one watched object: what the engine
// calls it (every identity JSON naming it; normally one) and the last
// observation, from which the next event is classified.
type target struct {
	ids   []string
	state targetState
	obs   observation
}

// parsedItem is one watch set item, decoded and resolved.
type parsedItem struct {
	json string
	key  *objKey // nil when the item could not be placed
	// uncovered or notServed, when key is nil: why.
	uncovered string
	notServed string
}

// informerRun is one running informer. A watch set change that alters an
// informer's names stops it and starts a new run; events from a stopped run
// are ignored by pointer comparison.
type informerRun struct {
	key     informerKey
	names   map[string]bool
	gvr     schema.GroupVersionResource
	content bool
	cancel  context.CancelFunc
	reg     cache.ResourceEventHandlerRegistration

	// Guarded by Controller.mu.
	seen    map[string]bool // names observed since the run started
	synced  bool
	lists   int    // successful lists; every one after the first is a relist
	listErr string // the last list's failure, until a list succeeds
	gone    bool   // that failure was 404: the kind is no longer served
}

// mapResult is a kind's resolution, taken outside the controller's lock
// because it may cost a discovery round trip.
type mapResult struct {
	mapping   *meta.RESTMapping
	notServed bool
	err       error
}

// apply installs a watch set: it resolves the kinds, reconciles the
// informers, and arranges a resync once they have synced. A version that
// moved also queues again any signals held while a workspace was building its
// identity table.
func (c *Controller) apply(ws watcher.WatchSet) {
	c.mu.Lock()
	moved := !c.haveSet || ws.Version != c.version
	var held []watcher.Signal
	if moved {
		held, c.held = c.held, nil
	}
	if ws.Provider != "" && ws.Provider != c.wire {
		c.log.Info("posting the provider type as the engine spells it", "engine", ws.Provider)
		c.wire = ws.Provider
	}
	c.metrics.watchSet(c.cfg.Provider, ws.Version, len(ws.Items))
	if c.haveSet && sameIdentities(c.items, ws.Items) {
		// The version moved for something this provider type does not see
		// (the version is the source's, not the type's): nothing to watch
		// differently, so no resync either.
		c.version, c.items = ws.Version, ws.Items
		c.mu.Unlock()
		c.requeue(held)
		c.log.Debug("watch set version moved with the same identities", "version", ws.Version)
		return
	}
	first := !c.haveSet
	c.mu.Unlock()
	c.requeue(held)
	mappings := c.resolve(ws.Items)
	c.mu.Lock()
	defer c.mu.Unlock()
	c.haveSet, c.version, c.items = true, ws.Version, ws.Items
	c.rebuildLocked(mappings)
	c.log.Info("watch set applied", "version", ws.Version, "items", len(ws.Items), "informers", len(c.informers))
	c.syncWait = ws.Version
	reason := fmt.Sprintf("watch set version %d", ws.Version)
	if first {
		reason = "startup: " + reason
	}
	go c.awaitSynced(ws.Version, reason)
}

// requeue queues held signals again.
func (c *Controller) requeue(held []watcher.Signal) {
	if len(held) == 0 {
		return
	}
	c.log.Info("the watch set moved; sending again the signals held while the engine was building", "signals", len(held))
	c.q.putBack(held)
	c.q.poke()
}

// reresolve looks every kind up afresh (one not served before may be now)
// and reconciles the informers against the same watch set. An informer it
// starts is reported uncovered until it syncs, so a resync follows once it
// has.
func (c *Controller) reresolve() {
	c.mu.Lock()
	items, version := c.items, c.version
	c.mu.Unlock()
	c.clients.Mapper.Reset()
	mappings := c.resolve(items)
	c.mu.Lock()
	defer c.mu.Unlock()
	if c.version != version {
		return // a newer watch set was applied meanwhile, with fresh mappings
	}
	if c.rebuildLocked(mappings) > 0 && c.syncWait == 0 {
		c.syncWait = version
		go c.awaitSynced(version, "periodic: informers started for kinds served again")
	}
}

func (c *Controller) resolve(items []watcher.WatchItem) map[schema.GroupVersionKind]mapResult {
	out := map[schema.GroupVersionKind]mapResult{}
	for _, it := range items {
		id, err := watcher.ParseIdentity(it.IdentityJSON)
		if err != nil {
			continue
		}
		gvk := schema.GroupVersionKind{Group: id.Group(), Version: id.Version(), Kind: id.Kind}
		if _, done := out[gvk]; done {
			continue
		}
		m, err := c.clients.Mapper.RESTMapping(gvk.GroupKind(), gvk.Version)
		switch {
		case err == nil:
			out[gvk] = mapResult{mapping: m}
		case meta.IsNoMatchError(err):
			out[gvk] = mapResult{notServed: true, err: err}
		default:
			out[gvk] = mapResult{err: err}
		}
	}
	return out
}

// rebuildLocked reconciles the targets and informers with c.items, and
// reports how many informers it started.
func (c *Controller) rebuildLocked(mappings map[schema.GroupVersionKind]mapResult) int {
	parsed := make([]parsedItem, len(c.items))
	desired := map[informerKey]map[string]bool{}
	resources := map[informerKey]schema.GroupVersionResource{}
	targets := map[objKey]*target{}
	for i, it := range c.items {
		p := parsedItem{json: it.IdentityJSON}
		id, err := watcher.ParseIdentity(it.IdentityJSON)
		if err != nil {
			p.uncovered = "identity does not parse: " + err.Error()
			parsed[i] = p
			continue
		}
		gvk := schema.GroupVersionKind{Group: id.Group(), Version: id.Version(), Kind: id.Kind}
		m := mappings[gvk]
		switch {
		case m.notServed:
			p.notServed = fmt.Sprintf("the API server does not serve %s %s", id.APIVersion, id.Kind)
		case m.err != nil:
			p.uncovered = fmt.Sprintf("cannot resolve %s %s: %v", id.APIVersion, id.Kind, m.err)
		}
		if m.mapping == nil {
			parsed[i] = p
			continue
		}
		ns := id.Namespace
		if m.mapping.Scope.Name() == meta.RESTScopeNameNamespace {
			if ns == "" {
				ns = metav1.NamespaceDefault
			}
		} else {
			ns = ""
		}
		k := objKey{informerKey{gvk, ns}, id.Name}
		p.key = &k
		parsed[i] = p
		if desired[k.informerKey] == nil {
			desired[k.informerKey] = map[string]bool{}
		}
		desired[k.informerKey][id.Name] = true
		resources[k.informerKey] = m.mapping.Resource
		t := targets[k]
		if t == nil {
			if old := c.targets[k]; old != nil {
				t = &target{state: old.state, obs: old.obs}
			} else {
				t = &target{}
			}
			targets[k] = t
		}
		if !contains(t.ids, it.IdentityJSON) {
			t.ids = append(t.ids, it.IdentityJSON)
		}
	}
	for k, r := range c.informers {
		if want, ok := desired[k]; !ok || !sameSet(want, r.names) {
			r.cancel()
			delete(c.informers, k)
		}
	}
	c.targets, c.parsed = targets, parsed
	started := 0
	for k, names := range desired {
		if _, ok := c.informers[k]; !ok {
			c.startLocked(k, names, resources[k])
			started++
		}
	}
	c.metrics.informersRunning(c.cfg.Provider, len(c.informers))
	return started
}

// startLocked starts one informer. It holds only snapshots (observe.go), and
// it lists and watches only what it must: with one name, the server filters
// by field selector; with several, the informer filters every list and event
// before it stores anything, so its cache holds the watched objects and no
// others.
func (c *Controller) startLocked(k informerKey, names map[string]bool, gvr schema.GroupVersionResource) {
	ctx, cancel := context.WithCancel(c.ctx)
	run := &informerRun{
		key: k, names: names, gvr: gvr, content: c.content[k.GVK.GroupKind()],
		cancel: cancel, seen: map[string]bool{},
	}
	var example runtime.Object = &metav1.PartialObjectMetadata{}
	transform := metadataTransform
	if run.content {
		example, transform = &unstructured.Unstructured{}, contentTransform
	}
	inf := cache.NewSharedIndexInformer(c.listWatch(run), example, 0, cache.Indexers{})
	// Neither call can fail on an informer that has not started.
	_ = inf.SetTransform(transform)
	_ = inf.SetWatchErrorHandlerWithContext(func(_ context.Context, _ *cache.Reflector, err error) {
		c.listFailed(run, err)
	})
	reg, _ := inf.AddEventHandler(cache.ResourceEventHandlerFuncs{
		AddFunc:    func(o any) { c.onUpsert(run, o) },
		UpdateFunc: func(_, o any) { c.onUpsert(run, o) },
		DeleteFunc: func(o any) { c.onDelete(run, o) },
	})
	run.reg = reg
	c.informers[k] = run
	go inf.RunWithContext(ctx)
	go c.awaitRunSynced(ctx, run)
}

// noWatchList opts an informer out of the streaming list (WatchListClient).
// The watcher needs to see every relist, because a relist is what follows a
// broken or expired (410) watch, and each one ends in a resync (listed). With
// the streaming list, a relist is a watch like any other and the ListWatch
// cannot tell.
type noWatchList struct{ *cache.ListWatch }

func (noWatchList) IsWatchListSemanticsUnSupported() bool { return true }

func (c *Controller) listWatch(run *informerRun) cache.ListerWatcher {
	sel := func(o *metav1.ListOptions) {
		if len(run.names) == 1 {
			for n := range run.names {
				o.FieldSelector = fields.OneTermEqualSelector("metadata.name", n).String()
			}
		}
	}
	ns := run.key.Namespace
	list := func(ctx context.Context, o metav1.ListOptions) (runtime.Object, error) {
		sel(&o)
		var out runtime.Object
		if run.content {
			l, err := c.clients.Dynamic.Resource(run.gvr).Namespace(ns).List(ctx, o)
			if err != nil {
				return nil, err
			}
			kept := l.Items[:0]
			for _, it := range l.Items {
				if run.names[it.GetName()] {
					kept = append(kept, it)
				}
			}
			l.Items = kept
			out = l
		} else {
			l, err := c.clients.Metadata.Resource(run.gvr).Namespace(ns).List(ctx, o)
			if err != nil {
				return nil, err
			}
			kept := l.Items[:0]
			for _, it := range l.Items {
				if run.names[it.GetName()] {
					kept = append(kept, it)
				}
			}
			l.Items = kept
			out = l
		}
		c.listed(run)
		return out, nil
	}
	watchFn := func(ctx context.Context, o metav1.ListOptions) (watch.Interface, error) {
		sel(&o)
		var w watch.Interface
		var err error
		if run.content {
			w, err = c.clients.Dynamic.Resource(run.gvr).Namespace(ns).Watch(ctx, o)
		} else {
			w, err = c.clients.Metadata.Resource(run.gvr).Namespace(ns).Watch(ctx, o)
		}
		if err != nil {
			return nil, err
		}
		return watch.Filter(w, func(e watch.Event) (watch.Event, bool) {
			if e.Type == watch.Bookmark || e.Type == watch.Error {
				return e, true
			}
			m, err := meta.Accessor(e.Object)
			return e, err == nil && run.names[m.GetName()]
		}), nil
	}
	return noWatchList{&cache.ListWatch{ListWithContextFunc: list, WatchFuncWithContext: watchFn}}
}

// listed is called after every successful list. The first is the run's
// startup, which the watch set's own resync covers. Every later one is a
// relist after the watch broke or expired, while the watcher may have been blind:
// it asks for a resync, after a settle so that the relist's own differences
// reach the queue as signals first.
func (c *Controller) listed(run *informerRun) {
	c.mu.Lock()
	defer c.mu.Unlock()
	if c.informers[run.key] != run {
		return
	}
	run.lists++
	recovered := run.listErr != ""
	run.listErr, run.gone = "", false
	if run.lists > 1 || recovered {
		reason := "relist " + run.key.String()
		time.AfterFunc(c.cfg.RelistSettle, func() { c.q.requestResync(reason) })
	}
}

// listFailed is the informer's watch error handler: client-go calls it when a
// list (or a watch that could not start) fails, and then backs off and
// retries by itself. The error is the API server's status message and carries
// no object. A 401 needs nothing here: the reflector's retry is the request
// after which an exec credential plugin refreshes its token.
func (c *Controller) listFailed(run *informerRun, err error) {
	c.mu.Lock()
	defer c.mu.Unlock()
	if c.informers[run.key] != run {
		return
	}
	var msg string
	gone := false
	switch {
	case apierrors.IsForbidden(err):
		msg = fmt.Sprintf("forbidden: the watcher's service account needs get, list and watch on %s", run.gvr.String())
	case apierrors.IsNotFound(err):
		msg, gone = fmt.Sprintf("the API server no longer serves %s", run.key.GVK.String()), true
	default:
		msg = "list failed: " + err.Error()
	}
	first := run.listErr == ""
	run.listErr, run.gone = msg, gone
	if first {
		c.log.Warn("cannot list a watched kind; retrying", "informer", run.key.String(), "err", err)
		c.q.requestResync("list failed " + run.key.String())
	}
}

// awaitRunSynced waits for a run's handler to have seen its initial list,
// then settles every target the list did not contain.
func (c *Controller) awaitRunSynced(ctx context.Context, run *informerRun) {
	if !cache.WaitForCacheSync(ctx.Done(), run.reg.HasSynced) {
		return
	}
	c.mu.Lock()
	defer c.mu.Unlock()
	if c.informers[run.key] != run {
		return
	}
	run.synced = true
	for k, t := range c.targets {
		if k.informerKey != run.key || run.seen[k.Name] {
			continue
		}
		switch t.state {
		case present:
			// Gone while this informer was being (re)started.
			t.state = absent
			c.emitLocked(t, []watcher.ChangeKind{watcher.Deleted}, nil, "")
		case unknown:
			t.state = absent
		}
	}
}

// awaitSynced asks for the watch set's resync once every informer has synced
// or is failing to list, or at SyncTimeout, whichever is first.
func (c *Controller) awaitSynced(version int64, reason string) {
	deadline := time.Now().Add(c.cfg.SyncTimeout)
	for {
		c.mu.Lock()
		if c.syncWait != version || c.ctx.Err() != nil {
			c.mu.Unlock()
			return
		}
		done := true
		for _, r := range c.informers {
			if !r.synced && r.listErr == "" {
				done = false
				break
			}
		}
		if done || time.Now().After(deadline) {
			c.syncWait = 0
			c.mu.Unlock()
			c.q.requestResync(reason)
			return
		}
		c.mu.Unlock()
		time.Sleep(50 * time.Millisecond)
	}
}

func (c *Controller) onUpsert(run *informerRun, o any) {
	s, ok := o.(*snapshot)
	if !ok {
		return
	}
	c.mu.Lock()
	defer c.mu.Unlock()
	if c.informers[run.key] != run {
		return
	}
	t := c.targets[objKey{run.key, s.Name}]
	if t == nil {
		return
	}
	run.seen[s.Name] = true
	switch t.state {
	case unknown:
		// First sight since the run started: the resync reports it.
		t.state, t.obs = present, s.Obs
	case absent:
		t.state, t.obs = present, s.Obs
		c.emitLocked(t, []watcher.ChangeKind{watcher.Created}, movedManagers(nil, s.Obs.Managers), s.ResourceVersion)
	case present:
		kinds, managers := classify(t.obs, s.Obs, run.content)
		t.obs = s.Obs
		if len(kinds) > 0 {
			c.emitLocked(t, kinds, managers, s.ResourceVersion)
		}
	}
}

func (c *Controller) onDelete(run *informerRun, o any) {
	rv := ""
	s, ok := o.(*snapshot)
	if ok {
		rv = s.ResourceVersion
	} else if d, isD := o.(cache.DeletedFinalStateUnknown); isD {
		// Learned by relisting: the final object is unknown, and so is its
		// resource version.
		s, ok = d.Obj.(*snapshot)
	}
	if !ok {
		return
	}
	c.mu.Lock()
	defer c.mu.Unlock()
	if c.informers[run.key] != run {
		return
	}
	t := c.targets[objKey{run.key, s.Name}]
	if t == nil {
		return
	}
	delete(run.seen, s.Name)
	switch t.state {
	case present:
		t.state = absent
		c.emitLocked(t, []watcher.ChangeKind{watcher.Deleted}, nil, rv)
	case unknown:
		t.state = absent
	}
}

func (c *Controller) emitLocked(t *target, kinds []watcher.ChangeKind, managers []string, rv string) {
	now := time.Now()
	for _, id := range t.ids {
		c.q.add(watcher.Signal{
			IdentityJSON:    id,
			Kinds:           unionKinds(nil, kinds),
			ResourceVersion: rv,
			Managers:        managers,
			Echo:            isEcho(managers, c.own),
			ObservedAt:      now,
		})
	}
}

// resyncItems reports every watch set item as the watcher sees it now, in the
// watch set's order. ok is false before the first watch set.
func (c *Controller) resyncItems() ([]watcher.ResyncItem, bool) {
	c.mu.Lock()
	defer c.mu.Unlock()
	if !c.haveSet {
		return nil, false
	}
	out := make([]watcher.ResyncItem, 0, len(c.parsed))
	for _, p := range c.parsed {
		it := watcher.ResyncItem{IdentityJSON: p.json}
		switch {
		case p.uncovered != "":
			it.Uncovered, it.Reason = true, p.uncovered
		case p.notServed != "":
			it.Absent, it.Reason = true, p.notServed
		case p.key != nil:
			run, t := c.informers[p.key.informerKey], c.targets[*p.key]
			switch {
			case run != nil && run.gone:
				it.Absent, it.Reason = true, run.listErr
			case run != nil && run.listErr != "":
				it.Uncovered, it.Reason = true, run.listErr
			case t == nil || t.state == unknown:
				it.Uncovered, it.Reason = true, "watch not yet synced"
			case t.state == absent:
				it.Absent = true
			default:
				it.ResourceVersion = t.obs.ResourceVersion
			}
		}
		out = append(out, it)
	}
	return out, true
}

// sameIdentities says whether two watch sets name the same identities in the
// same order (the engine sorts them). Resource versions are not compared:
// they are the engine's last-seen values and move without the set moving.
func sameIdentities(a, b []watcher.WatchItem) bool {
	if len(a) != len(b) {
		return false
	}
	for i := range a {
		if a[i].IdentityJSON != b[i].IdentityJSON {
			return false
		}
	}
	return true
}

func sameSet(a, b map[string]bool) bool {
	if len(a) != len(b) {
		return false
	}
	for k := range a {
		if !b[k] {
			return false
		}
	}
	return true
}

func contains(ss []string, s string) bool {
	for _, x := range ss {
		if x == s {
			return true
		}
	}
	return false
}
