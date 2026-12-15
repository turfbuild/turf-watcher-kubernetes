package controller

import (
	"context"
	"fmt"
	"io"
	"log/slog"
	"net/http"
	"net/http/httptest"
	"reflect"
	"sort"
	"strings"
	"sync"
	"testing"
	"time"

	apierrors "k8s.io/apimachinery/pkg/api/errors"
	"k8s.io/apimachinery/pkg/api/meta"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/apis/meta/v1/unstructured"
	"k8s.io/apimachinery/pkg/runtime"
	"k8s.io/apimachinery/pkg/runtime/schema"
	"k8s.io/apimachinery/pkg/watch"
	dynamicfake "k8s.io/client-go/dynamic/fake"
	metadatafake "k8s.io/client-go/metadata/fake"
	clienttesting "k8s.io/client-go/testing"

	"github.com/turfbuild/turf-watcher-go/feed"
	"github.com/turfbuild/turf-watcher-go/signals"
	"github.com/turfbuild/turf-watcher-go/signalstest"
	"github.com/turfbuild/turf-watcher-go/watcher"
)

const (
	provider = "hashicorp/kubernetes"
	// canonical is how the engine spells provider, and so how every event
	// names it once a watch set has been read.
	canonical = "registry.opentofu.org/hashicorp/kubernetes"
	source    = "test-cluster"
)

var (
	deployGVR = schema.GroupVersionResource{Group: "apps", Version: "v1", Resource: "deployments"}
	jobGVR    = schema.GroupVersionResource{Group: "batch", Version: "v1", Resource: "jobs"}
	cmGVR     = schema.GroupVersionResource{Version: "v1", Resource: "configmaps"}
	widgetGVK = schema.GroupVersionKind{Group: "example.com", Version: "v1", Kind: "Widget"}
)

// testMapper is a static mapper a test can extend, to serve a kind later.
type testMapper struct {
	mu sync.Mutex
	m  *meta.DefaultRESTMapper
}

func newTestMapper() *testMapper {
	m := meta.NewDefaultRESTMapper(nil)
	m.Add(schema.GroupVersionKind{Group: "apps", Version: "v1", Kind: "Deployment"}, meta.RESTScopeNamespace)
	m.Add(schema.GroupVersionKind{Group: "batch", Version: "v1", Kind: "Job"}, meta.RESTScopeNamespace)
	m.Add(schema.GroupVersionKind{Version: "v1", Kind: "ConfigMap"}, meta.RESTScopeNamespace)
	m.Add(schema.GroupVersionKind{Version: "v1", Kind: "Namespace"}, meta.RESTScopeRoot)
	return &testMapper{m: m}
}

func (m *testMapper) RESTMapping(gk schema.GroupKind, versions ...string) (*meta.RESTMapping, error) {
	m.mu.Lock()
	defer m.mu.Unlock()
	return m.m.RESTMapping(gk, versions...)
}

func (m *testMapper) Reset() {}

func (m *testMapper) serve(gvk schema.GroupVersionKind, scope meta.RESTScope) {
	m.mu.Lock()
	defer m.mu.Unlock()
	m.m.Add(gvk, scope)
}

type harness struct {
	t      *testing.T
	eng    *signalstest.Server
	md     *metadatafake.FakeMetadataClient
	dyn    *dynamicfake.FakeDynamicClient
	mapper *testMapper
	c      *Controller
	done   chan struct{}
}

func newHarness(t *testing.T, cfg Config, mdObjs []runtime.Object, dynObjs ...runtime.Object) *harness {
	return newHarnessLimits(t, cfg, signals.Limits{}, mdObjs, dynObjs...)
}

// newHarnessLimits runs a controller against the in-memory endpoint, over
// HTTP through the real client, whose per-post bounds are limits.
func newHarnessLimits(t *testing.T, cfg Config, limits signals.Limits, mdObjs []runtime.Object, dynObjs ...runtime.Object) *harness {
	t.Helper()
	scheme := metadatafake.NewTestScheme()
	if err := metav1.AddMetaToScheme(scheme); err != nil {
		t.Fatal(err)
	}
	h := &harness{
		t: t, eng: signalstest.New(source, false), mapper: newTestMapper(), done: make(chan struct{}),
		md:  metadatafake.NewSimpleMetadataClient(scheme, mdObjs...),
		dyn: dynamicfake.NewSimpleDynamicClientWithCustomListKinds(runtime.NewScheme(), map[schema.GroupVersionResource]string{cmGVR: "ConfigMapList"}, dynObjs...),
	}
	srv := httptest.NewServer(h.eng)
	eng, err := signals.New(signals.Config{URL: srv.URL, Source: source, Limits: limits})
	if err != nil {
		t.Fatal(err)
	}
	cfg.Feed.Provider, cfg.Feed.Source = provider, source
	cfg.Feed.CoalesceWindow, cfg.RelistSettle = 20*time.Millisecond, 50*time.Millisecond
	cfg.Feed.MinBackoff, cfg.Feed.MaxBackoff = 10*time.Millisecond, 50*time.Millisecond
	if cfg.SyncTimeout == 0 {
		cfg.SyncTimeout = 3 * time.Second
	}
	if cfg.Feed.HeartbeatInterval == 0 {
		cfg.Feed.HeartbeatInterval = time.Hour
	}
	cfg.Feed.Logger = slog.New(slog.NewTextHandler(io.Discard, nil))
	if testing.Verbose() {
		cfg.Feed.Logger = slog.New(slog.NewTextHandler(&testWriter{t}, &slog.HandlerOptions{Level: slog.LevelDebug}))
	}
	c, err := New(cfg, eng, Clients{Dynamic: h.dyn, Metadata: h.md, Mapper: h.mapper})
	if err != nil {
		t.Fatal(err)
	}
	h.c = c
	ctx, cancel := context.WithCancel(context.Background())
	go func() { _ = c.Run(ctx); close(h.done) }()
	t.Cleanup(func() {
		cancel()
		<-h.done
		srv.CloseClientConnections()
		srv.Close()
		if v := h.eng.Violations(); len(v) > 0 {
			t.Errorf("the watcher broke the endpoint's contract: %v", v)
		}
	})
	return h
}

// testWriter sends log lines to the test's log, so a failing test shows them.
type testWriter struct{ t *testing.T }

func (w *testWriter) Write(p []byte) (int, error) {
	w.t.Log(strings.TrimRight(string(p), "\n"))
	return len(p), nil
}

// idOf is an object as the engine names it, held by a typed resource where there
// is one.
func idOf(apiVersion, kind, ns, name string) watcher.Object {
	typ := map[string]string{"ConfigMap": "kubernetes_config_map_v1", "Deployment": "kubernetes_deployment_v1",
		"Job": "kubernetes_job_v1", "Namespace": "kubernetes_namespace_v1"}[kind]
	if typ == "" {
		typ = "kubernetes_manifest"
	}
	identity := fmt.Sprintf(`{"api_version":%q,"kind":%q,"name":%q,"namespace":%q}`, apiVersion, kind, name, ns)
	if ns == "" {
		identity = fmt.Sprintf(`{"api_version":%q,"kind":%q,"name":%q}`, apiVersion, kind, name)
	}
	return watcher.Object{ResourceType: typ, IdentityJSON: identity}
}

func pom(apiVersion, kind, ns, name, rv string, gen int64, labels map[string]string, mf ...metav1.ManagedFieldsEntry) *metav1.PartialObjectMetadata {
	return &metav1.PartialObjectMetadata{
		TypeMeta: metav1.TypeMeta{APIVersion: apiVersion, Kind: kind},
		ObjectMeta: metav1.ObjectMeta{Name: name, Namespace: ns, ResourceVersion: rv, Generation: gen,
			Labels: labels, ManagedFields: mf},
	}
}

func cmObj(ns, name, rv string, data map[string]any, mf ...map[string]any) *unstructured.Unstructured {
	md := map[string]any{"name": name, "namespace": ns, "resourceVersion": rv}
	if len(mf) > 0 {
		var l []any
		for _, m := range mf {
			l = append(l, m)
		}
		md["managedFields"] = l
	}
	return &unstructured.Unstructured{Object: map[string]any{"apiVersion": "v1", "kind": "ConfigMap", "metadata": md, "data": data}}
}

func (h *harness) mdUpdate(gvr schema.GroupVersionResource, o *metav1.PartialObjectMetadata) {
	h.t.Helper()
	if _, err := h.md.Resource(gvr).Namespace(o.Namespace).(metadatafake.MetadataClient).UpdateFake(o, metav1.UpdateOptions{}); err != nil {
		h.t.Fatal(err)
	}
}

func (h *harness) mdCreate(gvr schema.GroupVersionResource, o *metav1.PartialObjectMetadata) {
	h.t.Helper()
	if _, err := h.md.Resource(gvr).Namespace(o.Namespace).(metadatafake.MetadataClient).CreateFake(o, metav1.CreateOptions{}); err != nil {
		h.t.Fatal(err)
	}
}

// awaitWatches waits until n watches have been opened on gvr in ns: the fake
// tracker replays nothing, so a change made before the watch opens is lost.
func (h *harness) awaitWatches(fake *clienttesting.Fake, gvr schema.GroupVersionResource, ns string, n int) {
	h.t.Helper()
	ok := h.eng.Await(3*time.Second, func() bool {
		count := 0
		for _, a := range fake.Actions() {
			if a.GetVerb() == "watch" && a.GetResource() == gvr && a.GetNamespace() == ns {
				count++
			}
		}
		return count >= n
	})
	if !ok {
		h.t.Fatalf("no watch %d on %s in %q", n, gvr, ns)
	}
}

// awaitResync waits for a resync (after the first `after`) satisfying cond.
func (h *harness) awaitResync(after int, cond func([]watcher.ResyncItem) bool) []watcher.ResyncItem {
	h.t.Helper()
	var got []watcher.ResyncItem
	ok := h.eng.Await(5*time.Second, func() bool {
		rs := h.eng.Resyncs()
		for _, r := range rs[min(after, len(rs)):] {
			if cond(r.Items) {
				got = r.Items
				return true
			}
		}
		return false
	})
	if !ok {
		h.t.Fatalf("no resync matched; got %+v", h.eng.Resyncs())
	}
	return got
}

func allCovered(items []watcher.ResyncItem) bool {
	for _, it := range items {
		if it.Uncovered {
			return false
		}
	}
	return true
}

// awaitSignal waits for a signal on id after the first `after` signals.
func (h *harness) awaitSignal(after int, id watcher.Object, cond func(watcher.Signal) bool) watcher.Signal {
	h.t.Helper()
	var got watcher.Signal
	ok := h.eng.Await(5*time.Second, func() bool {
		ss := h.eng.Signals()
		for _, s := range ss[min(after, len(ss)):] {
			if s.Object == id && cond(s) {
				got = s
				return true
			}
		}
		return false
	})
	if !ok {
		h.t.Fatalf("no signal on %s matched; got %+v", id, h.eng.Signals())
	}
	return got
}

func anySignal(watcher.Signal) bool { return true }

// quiet asserts that no signal arrives for d.
func (h *harness) quiet(after int, d time.Duration) {
	h.t.Helper()
	time.Sleep(d)
	if ss := h.eng.Signals(); len(ss) > after {
		h.t.Fatalf("unexpected signals: %+v", ss[after:])
	}
}

func kinds(ks ...watcher.ChangeKind) []watcher.ChangeKind { return ks }

// A Deployment's life through a metadata-only informer: spec by the provider
// (echo), status only (nothing), a label by someone else, deletion.
func TestDeploymentSignals(t *testing.T) {
	tf1 := mfe("Terraform", "Apply", "", 100, `{"f:spec":{"f:replicas":{}}}`)
	kcm1 := mfe("kube-controller-manager", "Update", "status", 100, `{"f:status":{}}`)
	d := pom("apps/v1", "Deployment", "app", "web", "10", 1, nil, tf1, kcm1)
	h := newHarness(t, Config{}, []runtime.Object{d})
	id := idOf("apps/v1", "Deployment", "app", "web")
	h.eng.SetWatchSet(provider, id)

	items := h.awaitResync(0, allCovered)
	if !reflect.DeepEqual(items, []watcher.ResyncItem{{Object: id, ResourceVersion: "10"}}) {
		t.Fatalf("first resync = %+v", items)
	}
	h.awaitWatches(&h.md.Fake, deployGVR, "app", 1)

	// The provider scales it: generation moves, Terraform's entry moves.
	h.mdUpdate(deployGVR, pom("apps/v1", "Deployment", "app", "web", "11", 2, nil,
		mfe("Terraform", "Apply", "", 200, `{"f:spec":{"f:replicas":{}}}`), kcm1))
	s := h.awaitSignal(0, id, anySignal)
	if !reflect.DeepEqual(s.Kinds, kinds(watcher.Spec)) || !s.Echo || s.ResourceVersion != "11" ||
		!reflect.DeepEqual(s.Managers, []string{"Terraform"}) {
		t.Errorf("spec signal = %+v", s)
	}
	// The engine's spelling of the provider type, echoed.
	if ps := h.eng.SignalProviders(); ps[0] != canonical {
		t.Errorf("signal names provider %q, want %q", ps[0], canonical)
	}

	// The controller-manager reports status: nothing.
	n := len(h.eng.Signals())
	h.mdUpdate(deployGVR, pom("apps/v1", "Deployment", "app", "web", "12", 2, nil,
		mfe("Terraform", "Apply", "", 200, `{"f:spec":{"f:replicas":{}}}`),
		mfe("kube-controller-manager", "Update", "status", 300, `{"f:status":{"f:readyReplicas":{}}}`)))
	h.quiet(n, 200*time.Millisecond)

	// Someone labels it.
	h.mdUpdate(deployGVR, pom("apps/v1", "Deployment", "app", "web", "13", 2, map[string]string{"team": "x"},
		mfe("Terraform", "Apply", "", 200, `{"f:spec":{"f:replicas":{}}}`),
		mfe("kube-controller-manager", "Update", "status", 300, `{"f:status":{"f:readyReplicas":{}}}`),
		mfe("kubectl-label", "Update", "", 400, `{"f:metadata":{"f:labels":{"f:team":{}}}}`)))
	s = h.awaitSignal(n, id, anySignal)
	if !reflect.DeepEqual(s.Kinds, kinds(watcher.Metadata)) || s.Echo || !reflect.DeepEqual(s.Managers, []string{"kubectl-label"}) {
		t.Errorf("label signal = %+v", s)
	}

	n = len(h.eng.Signals())
	if err := h.md.Resource(deployGVR).Namespace("app").Delete(context.Background(), "web", metav1.DeleteOptions{}); err != nil {
		t.Fatal(err)
	}
	s = h.awaitSignal(n, id, anySignal)
	if !reflect.DeepEqual(s.Kinds, kinds(watcher.Deleted)) || s.Echo {
		t.Errorf("delete signal = %+v", s)
	}
}

// A ConfigMap goes through a content informer: its data moving is DATA, and
// nothing of the body reaches a signal.
func TestConfigMapData(t *testing.T) {
	tf := map[string]any{"manager": "HashiCorp", "operation": "Update", "time": "2026-11-14T00:00:00Z", "fieldsType": "FieldsV1", "fieldsV1": map[string]any{"f:data": map[string]any{}}}
	h := newHarness(t, Config{}, nil, cmObj("app", "conf", "5", map[string]any{"k": "v"}, tf))
	id := idOf("v1", "ConfigMap", "app", "conf")
	h.eng.SetWatchSet(provider, id)
	h.awaitResync(0, allCovered)
	h.awaitWatches(&h.dyn.Fake, cmGVR, "app", 1)

	edit := map[string]any{"manager": "kubectl-edit", "operation": "Update", "time": "2026-11-14T01:00:00Z", "fieldsType": "FieldsV1", "fieldsV1": map[string]any{"f:data": map[string]any{"f:k": map[string]any{}}}}
	if _, err := h.dyn.Resource(cmGVR).Namespace("app").Update(context.Background(), cmObj("app", "conf", "6", map[string]any{"k": "secret-value"}, tf, edit), metav1.UpdateOptions{}); err != nil {
		t.Fatal(err)
	}
	s := h.awaitSignal(0, id, anySignal)
	if !reflect.DeepEqual(s.Kinds, kinds(watcher.Data)) || s.Echo || !reflect.DeepEqual(s.Managers, []string{"kubectl-edit"}) {
		t.Errorf("data signal = %+v", s)
	}
	if got := fmt.Sprintf("%+v", h.eng.Signals()); containsStr(got, "secret-value") {
		t.Errorf("a signal carries content: %s", got)
	}
	for _, p := range h.eng.Posts() {
		if containsStr(string(p.Body), "secret-value") {
			t.Errorf("a post carries content: %s", p.Body)
		}
	}
}

func containsStr(s, sub string) bool {
	for i := 0; i+len(sub) <= len(s); i++ {
		if s[i:i+len(sub)] == sub {
			return true
		}
	}
	return false
}

// A watched identity that does not exist is absent; its creation is a
// signal, an echo when the provider created it.
func TestAbsentThenCreated(t *testing.T) {
	h := newHarness(t, Config{}, nil)
	id := idOf("batch/v1", "Job", "app", "migrate")
	h.eng.SetWatchSet(provider, id)
	items := h.awaitResync(0, allCovered)
	if !reflect.DeepEqual(items, []watcher.ResyncItem{{Object: id, Absent: true}}) {
		t.Fatalf("resync = %+v", items)
	}
	h.awaitWatches(&h.md.Fake, jobGVR, "app", 1)
	h.mdCreate(jobGVR, pom("batch/v1", "Job", "app", "migrate", "3", 1, nil, mfe("HashiCorp", "Update", "", 1, `{"f:spec":{}}`)))
	s := h.awaitSignal(0, id, anySignal)
	if !reflect.DeepEqual(s.Kinds, kinds(watcher.Created)) || !s.Echo || s.ResourceVersion != "3" {
		t.Errorf("created signal = %+v", s)
	}
}

// One Deployment held by two resource types, and once more under an identity
// spelled another way, is one informer and an object for each: every change is
// signalled for all of them, and a resync reports all of them.
func TestSeveralNamesForOneObject(t *testing.T) {
	h := newHarness(t, Config{}, []runtime.Object{pom("apps/v1", "Deployment", "default", "web", "10", 1, nil)})
	v1 := idOf("apps/v1", "Deployment", "default", "web")
	legacy := watcher.Object{ResourceType: "kubernetes_deployment", IdentityJSON: v1.IdentityJSON}
	manifest := watcher.Object{ResourceType: "kubernetes_manifest", IdentityJSON: `{"api_version":"apps/v1","kind":"Deployment","name":"web","namespace":""}`}
	names := []watcher.Object{legacy, v1, manifest}
	h.eng.SetWatchSet(provider, names...)
	items := h.awaitResync(0, allCovered)
	for i, o := range names {
		if len(items) != 3 || items[i] != (watcher.ResyncItem{Object: o, ResourceVersion: "10"}) {
			t.Fatalf("first resync = %+v", items)
		}
	}
	if got := h.c.Stats().Informers; len(got) != 1 {
		t.Errorf("informers = %v, want one", got)
	}
	h.awaitWatches(&h.md.Fake, deployGVR, "default", 1)
	h.mdUpdate(deployGVR, pom("apps/v1", "Deployment", "default", "web", "11", 2, nil))
	for _, o := range names {
		if s := h.awaitSignal(0, o, anySignal); s.ResourceVersion != "11" || !reflect.DeepEqual(s.Kinds, kinds(watcher.Spec)) {
			t.Errorf("signal = %+v", s)
		}
	}
	if n := len(h.eng.Signals()); n != 3 {
		t.Errorf("%d signals, want 3", n)
	}
}

// A kind the server does not serve is absent with a reason, does not stop the
// watcher watching the rest, and is picked up by the periodic lookup once
// served, with a resync of its own.
func TestUnservedKind(t *testing.T) {
	w := pom("example.com/v1", "Widget", "", "w1", "8", 1, nil)
	h := newHarness(t, Config{Feed: feed.Config{ResyncInterval: 100 * time.Millisecond}},
		[]runtime.Object{w, pom("v1", "Namespace", "", "app", "2", 0, nil)})
	wid, nsid := idOf("example.com/v1", "Widget", "", "w1"), idOf("v1", "Namespace", "", "app")
	h.eng.SetWatchSet(provider, wid, nsid)
	items := h.awaitResync(0, allCovered)
	if !items[0].Absent || items[0].Reason == "" || items[1].ResourceVersion != "2" {
		t.Fatalf("resync = %+v", items)
	}

	h.mapper.serve(widgetGVK, meta.RESTScopeRoot)
	n := len(h.eng.Resyncs())
	items = h.awaitResync(n, func(it []watcher.ResyncItem) bool { return it[0].ResourceVersion == "8" })
	if items[0].Absent || items[0].Uncovered {
		t.Errorf("served widget = %+v", items[0])
	}
}

// A watch set change starts and stops only the informers it must: adding a
// namespace starts one, removing a kind stops one, and adding a name to an
// informer restarts that informer alone — without a spurious signal for the
// objects it was already watching.
func TestWatchSetAdjustsInformers(t *testing.T) {
	a1 := pom("apps/v1", "Deployment", "a", "a1", "1", 1, nil)
	a2 := pom("apps/v1", "Deployment", "a", "a2", "1", 1, nil)
	b1 := pom("apps/v1", "Deployment", "b", "b1", "1", 1, nil)
	j := pom("batch/v1", "Job", "a", "j", "1", 1, nil)
	h := newHarness(t, Config{}, []runtime.Object{a1, a2, b1, j})
	ida1, ida2 := idOf("apps/v1", "Deployment", "a", "a1"), idOf("apps/v1", "Deployment", "a", "a2")
	idb1, idj := idOf("apps/v1", "Deployment", "b", "b1"), idOf("batch/v1", "Job", "a", "j")

	runs := func() map[string]*informerRun {
		h.c.in.mu.Lock()
		defer h.c.in.mu.Unlock()
		out := map[string]*informerRun{}
		for k, r := range h.c.in.informers {
			out[k.String()] = r
		}
		return out
	}
	keys := func(m map[string]*informerRun) []string {
		var ks []string
		for k := range m {
			ks = append(ks, k)
		}
		sort.Strings(ks)
		return ks
	}

	h.eng.SetWatchSet(provider, ida1, idj)
	h.awaitResync(0, allCovered)
	r1 := runs()
	if got := keys(r1); !reflect.DeepEqual(got, []string{"apps/v1 Deployment in a", "batch/v1 Job in a"}) {
		t.Fatalf("informers = %v", got)
	}

	n := len(h.eng.Resyncs())
	h.eng.SetWatchSet(provider, ida1, idb1)
	h.awaitResync(n, func(it []watcher.ResyncItem) bool { return len(it) == 2 && allCovered(it) })
	r2 := runs()
	if got := keys(r2); !reflect.DeepEqual(got, []string{"apps/v1 Deployment in a", "apps/v1 Deployment in b"}) {
		t.Fatalf("informers = %v", got)
	}
	if r2["apps/v1 Deployment in a"] != r1["apps/v1 Deployment in a"] {
		t.Error("an unrelated informer was restarted")
	}

	n = len(h.eng.Resyncs())
	h.eng.SetWatchSet(provider, ida1, ida2, idb1)
	items := h.awaitResync(n, func(it []watcher.ResyncItem) bool { return len(it) == 3 && allCovered(it) })
	r3 := runs()
	if r3["apps/v1 Deployment in a"] == r2["apps/v1 Deployment in a"] {
		t.Error("the informer whose names changed was not restarted")
	}
	if r3["apps/v1 Deployment in b"] != r2["apps/v1 Deployment in b"] {
		t.Error("an unrelated informer was restarted")
	}
	for _, it := range items {
		if it.ResourceVersion != "1" {
			t.Errorf("resync item = %+v", it)
		}
	}
	h.quiet(0, 150*time.Millisecond)
}

// An expired watch (410) makes the informer relist; what moved while it was
// blind is signalled, and a resync follows.
func TestRelistAfterGoneResyncs(t *testing.T) {
	h := newHarness(t, Config{}, []runtime.Object{pom("apps/v1", "Deployment", "app", "web", "1", 1, nil)})
	fw := watch.NewFake()
	first := true
	var mu sync.Mutex
	h.md.PrependWatchReactor("deployments", func(clienttesting.Action) (bool, watch.Interface, error) {
		mu.Lock()
		defer mu.Unlock()
		if first {
			first = false
			return true, fw, nil
		}
		return false, nil, nil
	})
	id := idOf("apps/v1", "Deployment", "app", "web")
	h.eng.SetWatchSet(provider, id)
	h.awaitResync(0, allCovered)
	h.awaitWatches(&h.md.Fake, deployGVR, "app", 1)

	// Changed behind the watcher's back (fw never delivers it), then the watch
	// expires.
	if err := h.md.Tracker().Update(deployGVR, pom("apps/v1", "Deployment", "app", "web", "2", 2, nil), "app"); err != nil {
		t.Fatal(err)
	}
	n := len(h.eng.Resyncs())
	fw.Error(&apierrors.NewResourceExpired("too old resource version").ErrStatus)
	s := h.awaitSignal(0, id, anySignal)
	if !reflect.DeepEqual(s.Kinds, kinds(watcher.Spec)) || s.ResourceVersion != "2" {
		t.Errorf("signal after relist = %+v", s)
	}
	h.awaitResync(n, func(it []watcher.ResyncItem) bool { return it[0].ResourceVersion == "2" })
}

// A list the watcher is forbidden is uncovered, not absent.
func TestForbiddenIsUncovered(t *testing.T) {
	h := newHarness(t, Config{SyncTimeout: 300 * time.Millisecond}, nil)
	h.md.PrependReactor("list", "jobs", func(clienttesting.Action) (bool, runtime.Object, error) {
		return true, nil, apierrors.NewForbidden(schema.GroupResource{Group: "batch", Resource: "jobs"}, "", fmt.Errorf("no"))
	})
	id := idOf("batch/v1", "Job", "app", "j")
	h.eng.SetWatchSet(provider, id)
	items := h.awaitResync(0, func(it []watcher.ResyncItem) bool { return it[0].Uncovered })
	if items[0].Absent || !containsStr(items[0].Reason, "forbidden") {
		t.Errorf("forbidden item = %+v", items[0])
	}
}

// An informer that syncs after its resync went out, which reported its objects
// as not yet synced, asks for another: the engine keeps an object uncovered
// until it is told otherwise.
func TestLateSyncResyncs(t *testing.T) {
	h := newHarness(t, Config{SyncTimeout: 200 * time.Millisecond}, []runtime.Object{pom("apps/v1", "Deployment", "app", "web", "1", 1, nil)})
	var once sync.Once
	h.md.PrependReactor("list", "deployments", func(clienttesting.Action) (bool, runtime.Object, error) {
		once.Do(func() { time.Sleep(700 * time.Millisecond) })
		return false, nil, nil
	})
	id := idOf("apps/v1", "Deployment", "app", "web")
	h.eng.SetWatchSet(provider, id)
	items := h.awaitResync(0, func(it []watcher.ResyncItem) bool { return it[0].Uncovered })
	if items[0].Reason != "watch not yet synced" {
		t.Fatalf("first resync = %+v", items)
	}
	h.awaitResync(1, func(it []watcher.ResyncItem) bool { return it[0].ResourceVersion == "1" && !it[0].Uncovered })
}

// While the engine is down signals queue; past the outage window they are
// dropped, and a resync goes out when it is back.
func TestEngineOutageFallsBackToResync(t *testing.T) {
	h := newHarness(t, Config{Feed: feed.Config{OutageResync: 200 * time.Millisecond}}, []runtime.Object{pom("apps/v1", "Deployment", "app", "web", "1", 1, nil)})
	id := idOf("apps/v1", "Deployment", "app", "web")
	h.eng.SetWatchSet(provider, id)
	h.awaitResync(0, allCovered)
	h.awaitWatches(&h.md.Fake, deployGVR, "app", 1)

	h.eng.SetDown(true)
	n := len(h.eng.Resyncs())
	h.mdUpdate(deployGVR, pom("apps/v1", "Deployment", "app", "web", "2", 2, nil))
	time.Sleep(400 * time.Millisecond)
	h.eng.SetDown(false)
	h.awaitResync(n, func(it []watcher.ResyncItem) bool { return it[0].ResourceVersion == "2" })
	if ss := h.eng.Signals(); len(ss) != 0 {
		t.Errorf("signals survived the outage window: %+v", ss)
	}
}

// Heartbeats flow on their interval.
func TestHeartbeat(t *testing.T) {
	h := newHarness(t, Config{Feed: feed.Config{HeartbeatInterval: 30 * time.Millisecond}}, nil)
	if !h.eng.Await(2*time.Second, func() bool { return h.eng.Heartbeats() >= 3 }) {
		t.Errorf("heartbeats = %d", h.eng.Heartbeats())
	}
}

// A queue overflow in the controller ends in a resync, not a blocked handler.
func TestOverflowResyncs(t *testing.T) {
	var objs []runtime.Object
	var ids []watcher.Object
	for i := range 5 {
		name := fmt.Sprintf("d%d", i)
		objs = append(objs, pom("apps/v1", "Deployment", "app", name, "1", 1, nil))
		ids = append(ids, idOf("apps/v1", "Deployment", "app", name))
	}
	h := newHarness(t, Config{Feed: feed.Config{MaxPending: 2}}, objs)
	h.eng.SetWatchSet(provider, ids...)
	h.awaitResync(0, allCovered)
	h.awaitWatches(&h.md.Fake, deployGVR, "app", 1)
	h.eng.SetDown(true) // hold the queue so it fills
	n := len(h.eng.Resyncs())
	for i := range 5 {
		h.mdUpdate(deployGVR, pom("apps/v1", "Deployment", "app", fmt.Sprintf("d%d", i), "2", 2, nil))
	}
	time.Sleep(100 * time.Millisecond)
	h.eng.SetDown(false)
	h.awaitResync(n, func(it []watcher.ResyncItem) bool {
		for _, x := range it {
			if x.ResourceVersion != "2" {
				return false
			}
		}
		return true
	})
	if got := len(h.eng.Signals()); got > 2 {
		t.Errorf("%d signals sent; the queue holds 2", got)
	}
}

// An unbuilt watch set is polled, never applied: no informer, no resync, until
// the engine's table is built.
func TestUnbuiltWatchSetIsPolled(t *testing.T) {
	h := newHarness(t, Config{}, []runtime.Object{pom("apps/v1", "Deployment", "app", "web", "1", 1, nil)})
	h.eng.SetUnbuilt(provider)
	time.Sleep(300 * time.Millisecond)
	if rs := h.eng.Resyncs(); len(rs) != 0 {
		t.Fatalf("resync before the table was built: %+v", rs)
	}
	if s := h.c.Stats(); len(s.Informers) != 0 {
		t.Fatalf("informers before the table was built: %v", s.Informers)
	}
	id := idOf("apps/v1", "Deployment", "app", "web")
	h.eng.SetWatchSetSilently(provider, id) // built; only a poll sees it
	h.awaitResync(0, func(it []watcher.ResyncItem) bool { return len(it) == 1 && it[0].ResourceVersion == "1" })
	if n := h.eng.UnbuiltResyncs(); n != 0 {
		t.Errorf("%d resyncs reached an unbuilt engine", n)
	}
}

// A heartbeat's answer carrying another watch set version than the one held
// cuts a long poll whose wake-up was lost.
func TestHeartbeatRefetchesAStaleWatchSet(t *testing.T) {
	h := newHarness(t, Config{Feed: feed.Config{HeartbeatInterval: 50 * time.Millisecond}},
		[]runtime.Object{pom("apps/v1", "Deployment", "app", "a", "1", 1, nil), pom("apps/v1", "Deployment", "app", "b", "1", 1, nil)})
	ida, idb := idOf("apps/v1", "Deployment", "app", "a"), idOf("apps/v1", "Deployment", "app", "b")
	h.eng.SetWatchSet(provider, ida)
	h.awaitResync(0, allCovered)
	n := len(h.eng.Resyncs())
	h.eng.SetWatchSetSilently(provider, ida, idb)
	h.awaitResync(n, func(it []watcher.ResyncItem) bool { return len(it) == 2 && allCovered(it) })
	if v := h.c.Stats().Version; v != 2 {
		t.Errorf("held version = %d, want 2", v)
	}
}

// A resync larger than a post's item bound goes in several resync events,
// together the whole set, in order.
func TestResyncIsChunked(t *testing.T) {
	var objs []runtime.Object
	var ids []watcher.Object
	for i := range 5 {
		name := fmt.Sprintf("d%d", i)
		objs = append(objs, pom("apps/v1", "Deployment", "app", name, "1", 1, nil))
		ids = append(ids, idOf("apps/v1", "Deployment", "app", name))
	}
	h := newHarnessLimits(t, Config{}, signals.Limits{ResyncItems: 2}, objs)
	h.eng.SetWatchSet(provider, ids...)
	if !h.eng.Await(5*time.Second, func() bool { return len(h.eng.Resyncs()) >= 3 }) {
		t.Fatalf("resyncs = %+v", h.eng.Resyncs())
	}
	var got []watcher.Object
	for i, r := range h.eng.Resyncs()[:3] {
		if want := []int{2, 2, 1}[i]; len(r.Items) != want {
			t.Errorf("chunk %d has %d items, want %d", i, len(r.Items), want)
		}
		for _, it := range r.Items {
			got = append(got, it.Object)
		}
	}
	if !reflect.DeepEqual(got, ids) {
		t.Errorf("chunks together = %v", got)
	}
}

// A watch set version that moves with the same objects (the version is
// the source's) costs no resync.
func TestIdenticalWatchSetSkipsResync(t *testing.T) {
	h := newHarness(t, Config{}, []runtime.Object{pom("apps/v1", "Deployment", "app", "web", "1", 1, nil)})
	id := idOf("apps/v1", "Deployment", "app", "web")
	h.eng.SetWatchSet(provider, id)
	h.awaitResync(0, allCovered)
	n := len(h.eng.Resyncs())
	h.eng.SetWatchSet(provider, id)
	if !h.eng.Await(2*time.Second, func() bool { return h.c.Stats().Version == 2 }) {
		t.Fatalf("version %d not taken", h.c.Stats().Version)
	}
	time.Sleep(300 * time.Millisecond)
	if rs := h.eng.Resyncs(); len(rs) != n {
		t.Errorf("an identical watch set resynced: %+v", rs[n:])
	}
}

// awaitReady waits until Ready answers as want (nil for ready, or an error
// containing want).
func (h *harness) awaitReady(want string) {
	h.t.Helper()
	var err error
	ok := h.eng.Await(5*time.Second, func() bool {
		err = h.c.Ready()
		if want == "" {
			return err == nil
		}
		return err != nil && strings.Contains(err.Error(), want)
	})
	if !ok {
		h.t.Fatalf("Ready() = %v, want %q", err, want)
	}
}

// A signal's answer carrying another watch set version than the one held
// re-reads the watch set, with no heartbeat to help.
func TestAnswerVersionRefetches(t *testing.T) {
	h := newHarness(t, Config{},
		[]runtime.Object{pom("apps/v1", "Deployment", "app", "a", "1", 1, nil), pom("apps/v1", "Deployment", "app", "b", "1", 1, nil)})
	ida, idb := idOf("apps/v1", "Deployment", "app", "a"), idOf("apps/v1", "Deployment", "app", "b")
	h.eng.SetWatchSet(provider, ida)
	h.awaitResync(0, allCovered)
	h.awaitWatches(&h.md.Fake, deployGVR, "app", 1)
	n := len(h.eng.Resyncs())
	h.eng.SetWatchSetSilently(provider, ida, idb)
	h.mdUpdate(deployGVR, pom("apps/v1", "Deployment", "app", "a", "2", 2, nil))
	h.awaitSignal(0, ida, anySignal)
	h.awaitResync(n, func(it []watcher.ResyncItem) bool { return len(it) == 2 && allCovered(it) })
	if v := h.c.Stats().Version; v != h.eng.Version() {
		t.Errorf("held version = %d, want %d", v, h.eng.Version())
	}
}

// Signals the engine could not take while a workspace was building its
// identity table are sent again once the watch set moves, even when the move
// leaves the identities as they were.
func TestBuildingResendsAfterTheWatchSetMoves(t *testing.T) {
	h := newHarness(t, Config{}, []runtime.Object{pom("apps/v1", "Deployment", "app", "web", "1", 1, nil)})
	id := idOf("apps/v1", "Deployment", "app", "web")
	h.eng.SetWatchSet(provider, id)
	h.awaitResync(0, allCovered)
	h.awaitWatches(&h.md.Fake, deployGVR, "app", 1)

	h.eng.SetBuilding(1)
	h.mdUpdate(deployGVR, pom("apps/v1", "Deployment", "app", "web", "2", 2, nil))
	if !h.eng.Await(5*time.Second, func() bool { return h.c.Stats().Held == 1 }) {
		t.Fatalf("the dropped signal was not held: %+v", h.c.Stats())
	}
	if ss := h.eng.Signals(); len(ss) != 0 {
		t.Fatalf("the endpoint took signals while building: %+v", ss)
	}
	h.quiet(0, 200*time.Millisecond)

	h.eng.SetWatchSet(provider, id) // the table is built: the version moves
	s := h.awaitSignal(0, id, anySignal)
	if !reflect.DeepEqual(s.Kinds, kinds(watcher.Spec)) || s.ResourceVersion != "2" {
		t.Errorf("resent signal = %+v", s)
	}
	if held := h.c.Stats().Held; held != 0 {
		t.Errorf("%d signals still held", held)
	}
}

// A drift source that is not registered (404) stops every informer and makes
// the watcher unready; registered again, it watches and resyncs from scratch.
func TestNotRegisteredStopsAndRecovers(t *testing.T) {
	h := newHarness(t, Config{}, []runtime.Object{pom("apps/v1", "Deployment", "app", "web", "1", 1, nil)})
	id := idOf("apps/v1", "Deployment", "app", "web")
	h.eng.SetWatchSet(provider, id)
	h.awaitResync(0, allCovered)
	h.awaitReady("")

	h.eng.SetRegistered(false) // wakes the long poll, which answers 404
	h.awaitReady("not registered")
	if !h.eng.Await(5*time.Second, func() bool { return len(h.c.Stats().Informers) == 0 }) {
		t.Fatalf("informers still running: %v", h.c.Stats().Informers)
	}

	n := len(h.eng.Resyncs())
	h.eng.SetRegistered(true)
	h.awaitResync(n, func(it []watcher.ResyncItem) bool { return len(it) == 1 && it[0].ResourceVersion == "1" })
	h.awaitReady("")
	if got := h.c.Stats().Informers; len(got) != 1 {
		t.Errorf("informers after recovery = %v", got)
	}
}

// Refused credentials (401, 403) make the watcher unready until the engine
// takes them again.
func TestUnauthorizedIsNotReady(t *testing.T) {
	for _, code := range []int{http.StatusUnauthorized, http.StatusForbidden} {
		t.Run(fmt.Sprint(code), func(t *testing.T) {
			h := newHarness(t, Config{}, []runtime.Object{pom("apps/v1", "Deployment", "app", "web", "1", 1, nil)})
			id := idOf("apps/v1", "Deployment", "app", "web")
			h.eng.SetWatchSet(provider, id)
			h.awaitResync(0, allCovered)
			h.awaitReady("")

			h.eng.SetStatus(code) // wakes the long poll, which answers code
			h.awaitReady("credentials")
			if got := h.c.Stats().Informers; len(got) != 0 {
				t.Errorf("informers running while refused: %v", got)
			}
			n := len(h.eng.Resyncs())
			h.eng.SetStatus(0)
			h.awaitResync(n, allCovered)
			h.awaitReady("")
		})
	}
}

// A long poll answered as capped waits CappedWait before asking again.
func TestCappedLongPollWaits(t *testing.T) {
	h := newHarness(t, Config{Feed: feed.Config{CappedWait: 300 * time.Millisecond}}, nil)
	h.eng.SetWatchSet(provider, idOf("batch/v1", "Job", "app", "j"))
	h.awaitResync(0, func([]watcher.ResyncItem) bool { return true })
	h.eng.SetCapped(true)
	n := len(h.eng.WatchSetCalls())
	time.Sleep(time.Second)
	if got := len(h.eng.WatchSetCalls()) - n; got > 6 {
		t.Errorf("%d watch set reads in a second while capped; want a pause between them", got)
	}
}

// Before any watch set there is no heartbeat, and the readiness probe waits
// for the first one. Heartbeats then name the provider as the engine spells it.
func TestNotReadyBeforeTheWatchSet(t *testing.T) {
	h := newHarness(t, Config{Feed: feed.Config{HeartbeatInterval: 30 * time.Millisecond}}, nil)
	h.eng.SetUnbuilt(provider)
	time.Sleep(200 * time.Millisecond)
	if n := h.eng.Heartbeats(); n != 0 {
		t.Errorf("%d heartbeats before a built watch set", n)
	}
	if err := h.c.Ready(); err == nil {
		t.Error("ready before a built watch set")
	}
	h.eng.SetWatchSet(provider)
	h.awaitReady("")
	if !h.eng.Await(2*time.Second, func() bool {
		hb := h.eng.HeartbeatEvents()
		return len(hb) > 0 && hb[len(hb)-1].Provider == canonical
	}) {
		t.Errorf("heartbeats after the watch set do not echo the engine's spelling: %+v", h.eng.HeartbeatEvents())
	}
}

// Two provider types share one engine client and one endpoint, each with its
// own informers and resyncs.
func TestTwoProviderTypes(t *testing.T) {
	h := newHarness(t, Config{}, []runtime.Object{pom("apps/v1", "Deployment", "app", "web", "1", 1, nil)})
	const other = "hashicorp/helm"
	srv := httptest.NewServer(h.eng)
	t.Cleanup(func() { srv.CloseClientConnections(); srv.Close() })
	eng, err := signals.New(signals.Config{URL: srv.URL, Source: source})
	if err != nil {
		t.Fatal(err)
	}
	c2, err := New(Config{Feed: feed.Config{Provider: other, Source: source, CoalesceWindow: 20 * time.Millisecond, HeartbeatInterval: time.Hour,
		MinBackoff: 10 * time.Millisecond, MaxBackoff: 50 * time.Millisecond, Logger: slog.New(slog.NewTextHandler(io.Discard, nil))}},
		eng, Clients{Dynamic: h.dyn, Metadata: h.md, Mapper: h.mapper})
	if err != nil {
		t.Fatal(err)
	}
	ctx, cancel := context.WithCancel(context.Background())
	done := make(chan struct{})
	go func() { _ = c2.Run(ctx); close(done) }()
	t.Cleanup(func() { cancel(); <-done })

	id := idOf("apps/v1", "Deployment", "app", "web")
	h.eng.SetWatchSet(provider, id)
	h.eng.SetWatchSet(other, idOf("v1", "Namespace", "", "app"))
	byType := func() map[string]int {
		out := map[string]int{}
		for _, r := range h.eng.Resyncs() {
			out[r.Provider]++
		}
		return out
	}
	if !h.eng.Await(5*time.Second, func() bool { m := byType(); return m[canonical] > 0 && m["registry.opentofu.org/"+other] > 0 }) {
		t.Fatalf("resyncs by type = %v", byType())
	}
}
