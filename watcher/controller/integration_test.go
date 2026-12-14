package controller_test

// The watcher against a real API server and the in-memory turf.Signals
// endpoint. Opt-in (TURF_WATCHER_INTEGRATION=1, or `make testint`), because it
// starts kube-apiserver and etcd (envtest; KUBEBUILDER_ASSETS, from
// `setup-envtest use -p path`) or talks to a cluster
// (TURF_WATCHER_TEST_KUBECONFIG, e.g. a kind cluster). Asked for, a missing
// prerequisite fails the run; never a skip.
//
// envtest has no controller-manager, so there the status churn a rollout
// produces is written by the test itself, as kube-controller-manager on the
// status subresource. On a kind cluster the real one writes it, and the
// deployment's revision annotation shows what the watcher does with a
// controller's own metadata writes.

import (
	"context"
	"fmt"
	"io"
	"log/slog"
	"math/rand/v2"
	"net/http/httptest"
	"os"
	"reflect"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	apierrors "k8s.io/apimachinery/pkg/api/errors"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/apis/meta/v1/unstructured"
	"k8s.io/apimachinery/pkg/runtime/schema"
	"k8s.io/apimachinery/pkg/types"
	"k8s.io/apimachinery/pkg/watch"
	"k8s.io/client-go/discovery"
	"k8s.io/client-go/discovery/cached/memory"
	"k8s.io/client-go/dynamic"
	"k8s.io/client-go/metadata"
	"k8s.io/client-go/rest"
	"k8s.io/client-go/restmapper"
	"k8s.io/client-go/tools/clientcmd"
	"sigs.k8s.io/controller-runtime/pkg/envtest"

	"github.com/turfbuild/turf-watcher-go/feed"
	"github.com/turfbuild/turf-watcher-go/signals"
	"github.com/turfbuild/turf-watcher-go/signalstest"
	"github.com/turfbuild/turf-watcher-go/watcher"
	"github.com/turfbuild/turf-watcher-kubernetes/watcher/controller"
)

const (
	itProvider = "hashicorp/kubernetes"
	itSource   = "it-cluster"
)

var (
	itDeploy = schema.GroupVersionResource{Group: "apps", Version: "v1", Resource: "deployments"}
	itCM     = schema.GroupVersionResource{Version: "v1", Resource: "configmaps"}
	itNS     = schema.GroupVersionResource{Version: "v1", Resource: "namespaces"}
)

func restConfig(t *testing.T) (*rest.Config, bool) {
	t.Helper()
	if os.Getenv("TURF_WATCHER_INTEGRATION") != "1" {
		t.Skip("set TURF_WATCHER_INTEGRATION=1 (make testint) to run against a real API server")
	}
	if kc := os.Getenv("TURF_WATCHER_TEST_KUBECONFIG"); kc != "" {
		cfg, err := clientcmd.BuildConfigFromFlags("", kc)
		if err != nil {
			t.Fatalf("TURF_WATCHER_TEST_KUBECONFIG: %v", err)
		}
		return cfg, true
	}
	if os.Getenv("KUBEBUILDER_ASSETS") == "" {
		t.Fatal("TURF_WATCHER_INTEGRATION=1 needs KUBEBUILDER_ASSETS (setup-envtest use -p path) or TURF_WATCHER_TEST_KUBECONFIG")
	}
	env := &envtest.Environment{}
	cfg, err := env.Start()
	if err != nil {
		t.Fatalf("envtest: %v", err)
	}
	t.Cleanup(func() { _ = env.Stop() })
	return cfg, false
}

// killableMetadata wraps the metadata client so the test can break every
// open watch with a 410, as an expired resource version would, and mute
// events first so a change goes unseen until the relist.
type killableMetadata struct {
	metadata.Interface
	mu      sync.Mutex
	watches []*killableWatch
	mute    atomic.Bool
}

func (k *killableMetadata) Resource(gvr schema.GroupVersionResource) metadata.Getter {
	return killableGetter{k, k.Interface.Resource(gvr)}
}

type killableGetter struct {
	k *killableMetadata
	metadata.Getter
}

func (g killableGetter) Namespace(ns string) metadata.ResourceInterface {
	return killableRI{g.Getter.Namespace(ns), g.k}
}

func (g killableGetter) Watch(ctx context.Context, opts metav1.ListOptions) (watch.Interface, error) {
	return killableRI{g.Getter, g.k}.Watch(ctx, opts)
}

type killableRI struct {
	metadata.ResourceInterface
	k *killableMetadata
}

func (r killableRI) Watch(ctx context.Context, opts metav1.ListOptions) (watch.Interface, error) {
	w, err := r.ResourceInterface.Watch(ctx, opts)
	if err != nil {
		return nil, err
	}
	kw := &killableWatch{inner: w, out: make(chan watch.Event), stop: make(chan struct{})}
	go kw.pump(&r.k.mute)
	r.k.mu.Lock()
	r.k.watches = append(r.k.watches, kw)
	r.k.mu.Unlock()
	return kw, nil
}

func (k *killableMetadata) killAll() int {
	k.mu.Lock()
	defer k.mu.Unlock()
	n := 0
	for _, w := range k.watches {
		if w.kill() {
			n++
		}
	}
	k.watches = nil
	return n
}

type killableWatch struct {
	inner watch.Interface
	out   chan watch.Event
	stop  chan struct{}
	once  sync.Once
	dead  atomic.Bool
}

func (w *killableWatch) pump(mute *atomic.Bool) {
	defer close(w.out)
	for {
		select {
		case <-w.stop:
			return
		case e, ok := <-w.inner.ResultChan():
			if !ok {
				return
			}
			if mute.Load() && e.Type != watch.Bookmark {
				continue
			}
			select {
			case w.out <- e:
			case <-w.stop:
				return
			}
		}
	}
}

func (w *killableWatch) kill() bool {
	if w.dead.Load() {
		return false
	}
	gone := apierrors.NewResourceExpired("too old resource version (killed by the test)").ErrStatus
	select {
	case w.out <- watch.Event{Type: watch.Error, Object: &gone}:
	case <-time.After(2 * time.Second):
	}
	w.Stop()
	return true
}

func (w *killableWatch) Stop() {
	w.once.Do(func() { w.dead.Store(true); close(w.stop); w.inner.Stop() })
}

func (w *killableWatch) ResultChan() <-chan watch.Event { return w.out }

type itWatcher struct {
	t      *testing.T
	eng    *signalstest.Server
	md     *killableMetadata
	srv    *httptest.Server
	cancel context.CancelFunc
	done   chan struct{}
}

func startWatcher(t *testing.T, cfg *rest.Config, eng *signalstest.Server) *itWatcher {
	t.Helper()
	dyn := dynamic.NewForConfigOrDie(cfg)
	md := &killableMetadata{Interface: metadata.NewForConfigOrDie(cfg)}
	mapper := restmapper.NewDeferredDiscoveryRESTMapper(memory.NewMemCacheClient(discovery.NewDiscoveryClientForConfigOrDie(cfg)))
	log := slog.New(slog.NewTextHandler(io.Discard, nil))
	if testing.Verbose() {
		log = slog.New(slog.NewTextHandler(os.Stderr, nil))
	}
	srv := httptest.NewServer(eng)
	client, err := signals.New(signals.Config{URL: srv.URL, Source: itSource})
	if err != nil {
		t.Fatal(err)
	}
	c, err := controller.New(controller.Config{
		Feed: feed.Config{Provider: itProvider, Source: itSource, CoalesceWindow: 500 * time.Millisecond,
			HeartbeatInterval: time.Second, Logger: log},
		RelistSettle: time.Second,
	}, client, controller.Clients{Dynamic: dyn, Metadata: md, Mapper: mapper})
	if err != nil {
		t.Fatal(err)
	}
	ctx, cancel := context.WithCancel(context.Background())
	f := &itWatcher{t: t, eng: eng, md: md, srv: srv, cancel: cancel, done: make(chan struct{})}
	go func() { _ = c.Run(ctx); close(f.done) }()
	return f
}

func (f *itWatcher) stop() {
	f.cancel()
	<-f.done
	f.srv.CloseClientConnections()
	f.srv.Close()
	if v := f.eng.Violations(); len(v) > 0 {
		f.t.Errorf("the watcher broke the endpoint's contract: %v", v)
	}
}

func itObject(resourceType, apiVersion, kind, ns, name string) watcher.Object {
	identity := fmt.Sprintf(`{"api_version":%q,"kind":%q,"name":%q,"namespace":%q}`, apiVersion, kind, name, ns)
	if ns == "" {
		identity = fmt.Sprintf(`{"api_version":%q,"kind":%q,"name":%q}`, apiVersion, kind, name)
	}
	return watcher.Object{ResourceType: resourceType, IdentityJSON: identity}
}

func (f *itWatcher) awaitSignal(after int, id watcher.Object, d time.Duration, cond func(watcher.Signal) bool) watcher.Signal {
	f.t.Helper()
	var got watcher.Signal
	if !f.eng.Await(d, func() bool {
		ss := f.eng.Signals()
		for _, s := range ss[min(after, len(ss)):] {
			if s.Object == id && cond(s) {
				got = s
				return true
			}
		}
		return false
	}) {
		f.t.Fatalf("no matching signal on %s; signals since %d: %+v", id, after, f.eng.Signals()[min(after, len(f.eng.Signals())):])
	}
	f.t.Logf("signal: kinds=%v rv=%s managers=%v echo=%v id=%s", got.Kinds, got.ResourceVersion, got.Managers, got.Echo, got.Object)
	return got
}

func (f *itWatcher) awaitResync(after int, d time.Duration, cond func([]watcher.ResyncItem) bool) []watcher.ResyncItem {
	f.t.Helper()
	var got []watcher.ResyncItem
	if !f.eng.Await(d, func() bool {
		rs := f.eng.Resyncs()
		for _, r := range rs[min(after, len(rs)):] {
			if cond(r.Items) {
				got = r.Items
				return true
			}
		}
		return false
	}) {
		f.t.Fatalf("no matching resync; got %+v", f.eng.Resyncs())
	}
	f.t.Logf("resync: %+v", got)
	return got
}

func signalsOn(ss []watcher.Signal, id watcher.Object) []watcher.Signal {
	var out []watcher.Signal
	for _, s := range ss {
		if s.Object == id {
			out = append(out, s)
		}
	}
	return out
}

func TestIntegration(t *testing.T) {
	cfg, real := restConfig(t)
	ctx := context.Background()
	dyn := dynamic.NewForConfigOrDie(cfg)
	ns := fmt.Sprintf("turf-watcher-it-%06d", rand.IntN(1000000))
	if _, err := dyn.Resource(itNS).Create(ctx, &unstructured.Unstructured{Object: map[string]any{
		"apiVersion": "v1", "kind": "Namespace", "metadata": map[string]any{"name": ns},
	}}, metav1.CreateOptions{}); err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = dyn.Resource(itNS).Delete(context.Background(), ns, metav1.DeleteOptions{}) })

	deployID := itObject("kubernetes_deployment_v1", "apps/v1", "Deployment", ns, "web")
	cmID := itObject("kubernetes_config_map_v1", "v1", "ConfigMap", ns, "conf")
	widgetID := itObject("kubernetes_manifest", "example.com/v1", "Widget", "", "w1")

	eng := signalstest.New(itSource, false)
	eng.SetWatchSet(itProvider, deployID, cmID, widgetID)
	f := startWatcher(t, cfg, eng)

	// Startup: nothing exists yet, and Widget is not served.
	items := f.awaitResync(0, 30*time.Second, func(it []watcher.ResyncItem) bool {
		for _, x := range it {
			if x.Uncovered {
				return false
			}
		}
		return true
	})
	if !items[0].Absent || !items[1].Absent || !items[2].Absent || items[2].Reason == "" {
		t.Fatalf("startup resync = %+v", items)
	}

	// The provider creates both, by server-side apply as Terraform (what
	// kubernetes_manifest does): CREATED, echo.
	apply := func(gvr schema.GroupVersionResource, name string, obj map[string]any, manager string) {
		t.Helper()
		if _, err := dyn.Resource(gvr).Namespace(ns).Apply(ctx, name, &unstructured.Unstructured{Object: obj},
			metav1.ApplyOptions{FieldManager: manager, Force: true}); err != nil {
			t.Fatal(err)
		}
	}
	deployment := func(replicas int64) map[string]any {
		return map[string]any{
			"apiVersion": "apps/v1", "kind": "Deployment",
			"metadata": map[string]any{"name": "web", "namespace": ns},
			"spec": map[string]any{
				"replicas": replicas,
				"selector": map[string]any{"matchLabels": map[string]any{"app": "web"}},
				"template": map[string]any{
					"metadata": map[string]any{"labels": map[string]any{"app": "web"}},
					"spec": map[string]any{"containers": []any{map[string]any{
						"name": "web", "image": "registry.k8s.io/pause:3.10",
					}}},
				},
			},
		}
	}
	configMap := func(v string) map[string]any {
		return map[string]any{
			"apiVersion": "v1", "kind": "ConfigMap",
			"metadata": map[string]any{"name": "conf", "namespace": ns},
			"data":     map[string]any{"k": v},
		}
	}
	apply(itDeploy, "web", deployment(1), "Terraform")
	apply(itCM, "conf", configMap("v1"), "Terraform")
	if s := f.awaitSignal(0, deployID, 20*time.Second, func(s watcher.Signal) bool { return contains(s.Kinds, watcher.Created) }); !s.Echo {
		t.Errorf("created deployment not an echo: %+v", s)
	}
	if s := f.awaitSignal(0, cmID, 20*time.Second, func(s watcher.Signal) bool { return contains(s.Kinds, watcher.Created) }); !s.Echo {
		t.Errorf("created configmap not an echo: %+v", s)
	}

	// Let the rollout's own writes land. On kind that is the controller-
	// manager (status, and the revision annotation); on envtest the test
	// writes the status itself.
	if !real {
		u, err := dyn.Resource(itDeploy).Namespace(ns).Get(ctx, "web", metav1.GetOptions{})
		if err != nil {
			t.Fatal(err)
		}
		_ = unstructured.SetNestedField(u.Object, int64(1), "status", "replicas")
		_ = unstructured.SetNestedField(u.Object, int64(1), "status", "observedGeneration")
		if _, err := dyn.Resource(itDeploy).Namespace(ns).UpdateStatus(ctx, u, metav1.UpdateOptions{FieldManager: "kube-controller-manager"}); err != nil {
			t.Fatal(err)
		}
	}
	time.Sleep(5 * time.Second)
	settled := len(eng.Signals())
	for _, s := range signalsOn(eng.Signals(), deployID) {
		t.Logf("deployment signal during rollout: kinds=%v managers=%v echo=%v", s.Kinds, s.Managers, s.Echo)
	}

	// kubectl scale, through the scale subresource: SPEC, not an echo. The
	// controller-manager's status updates that follow produce nothing.
	if _, err := dyn.Resource(itDeploy).Namespace(ns).Patch(ctx, "web", types.MergePatchType,
		[]byte(`{"spec":{"replicas":3}}`), metav1.PatchOptions{FieldManager: "kubectl"}, "scale"); err != nil {
		t.Fatal(err)
	}
	s := f.awaitSignal(settled, deployID, 20*time.Second, func(watcher.Signal) bool { return true })
	if !reflect.DeepEqual(s.Kinds, []watcher.ChangeKind{watcher.Spec}) || s.Echo || !reflect.DeepEqual(s.Managers, []string{"kubectl"}) {
		t.Errorf("scale signal = %+v", s)
	}
	if !real {
		u, _ := dyn.Resource(itDeploy).Namespace(ns).Get(ctx, "web", metav1.GetOptions{})
		_ = unstructured.SetNestedField(u.Object, int64(3), "status", "replicas")
		_ = unstructured.SetNestedField(u.Object, int64(2), "status", "observedGeneration")
		if _, err := dyn.Resource(itDeploy).Namespace(ns).UpdateStatus(ctx, u, metav1.UpdateOptions{FieldManager: "kube-controller-manager"}); err != nil {
			t.Fatal(err)
		}
	}
	time.Sleep(8 * time.Second)
	if extra := signalsOn(eng.Signals()[settled:], deployID); len(extra) != 1 {
		t.Errorf("scaling produced %d signals on the deployment, want 1 (status churn must be silent): %+v", len(extra), extra)
	}

	// kubectl label: METADATA.
	n := len(eng.Signals())
	if _, err := dyn.Resource(itDeploy).Namespace(ns).Patch(ctx, "web", types.MergePatchType,
		[]byte(`{"metadata":{"labels":{"team":"x"}}}`), metav1.PatchOptions{FieldManager: "kubectl-label"}); err != nil {
		t.Fatal(err)
	}
	s = f.awaitSignal(n, deployID, 20*time.Second, func(watcher.Signal) bool { return true })
	if !reflect.DeepEqual(s.Kinds, []watcher.ChangeKind{watcher.Metadata}) || s.Echo {
		t.Errorf("label signal = %+v", s)
	}

	// kubectl edit of the ConfigMap's data: DATA, not an echo; then the
	// provider puts it back by server-side apply: DATA, echo.
	n = len(eng.Signals())
	if _, err := dyn.Resource(itCM).Namespace(ns).Patch(ctx, "conf", types.MergePatchType,
		[]byte(`{"data":{"k":"edited"}}`), metav1.PatchOptions{FieldManager: "kubectl-edit"}); err != nil {
		t.Fatal(err)
	}
	s = f.awaitSignal(n, cmID, 20*time.Second, func(watcher.Signal) bool { return true })
	if !reflect.DeepEqual(s.Kinds, []watcher.ChangeKind{watcher.Data}) || s.Echo {
		t.Errorf("edit signal = %+v", s)
	}
	n = len(eng.Signals())
	apply(itCM, "conf", configMap("v1"), "Terraform")
	s = f.awaitSignal(n, cmID, 20*time.Second, func(watcher.Signal) bool { return true })
	if !reflect.DeepEqual(s.Kinds, []watcher.ChangeKind{watcher.Data}) || !s.Echo {
		t.Errorf("revert signal = %+v", s)
	}

	// Kill the watch: mute it, change the deployment unseen, then expire it.
	// The relist finds the change, and a resync follows.
	n, r := len(eng.Signals()), len(eng.Resyncs())
	f.md.mute.Store(true)
	if _, err := dyn.Resource(itDeploy).Namespace(ns).Patch(ctx, "web", types.MergePatchType,
		[]byte(`{"metadata":{"annotations":{"while":"blind"}}}`), metav1.PatchOptions{FieldManager: "kubectl-annotate"}); err != nil {
		t.Fatal(err)
	}
	time.Sleep(time.Second)
	if got := signalsOn(eng.Signals()[n:], deployID); len(got) != 0 {
		t.Fatalf("muted watch still delivered: %+v", got)
	}
	f.md.mute.Store(false)
	if killed := f.md.killAll(); killed == 0 {
		t.Fatal("no watch to kill")
	}
	// METADATA, and SPEC too: the Deployment strategy moves the generation
	// when the annotations move, not only the spec.
	s = f.awaitSignal(n, deployID, 30*time.Second, func(watcher.Signal) bool { return true })
	if !contains(s.Kinds, watcher.Metadata) || !reflect.DeepEqual(s.Managers, []string{"kubectl-annotate"}) {
		t.Errorf("signal after relist = %+v", s)
	}
	f.awaitResync(r, 30*time.Second, func(it []watcher.ResyncItem) bool { return it[0].ResourceVersion == s.ResourceVersion })

	// Delete the ConfigMap: DELETED.
	n = len(eng.Signals())
	if err := dyn.Resource(itCM).Namespace(ns).Delete(ctx, "conf", metav1.DeleteOptions{}); err != nil {
		t.Fatal(err)
	}
	f.awaitSignal(n, cmID, 20*time.Second, func(s watcher.Signal) bool { return reflect.DeepEqual(s.Kinds, []watcher.ChangeKind{watcher.Deleted}) })

	// Restart the watcher with a change made while it was down: the startup
	// resync carries the new resource version.
	f.stop()
	u, err := dyn.Resource(itDeploy).Namespace(ns).Patch(ctx, "web", types.MergePatchType,
		[]byte(`{"metadata":{"labels":{"team":"y"}}}`), metav1.PatchOptions{FieldManager: "kubectl-label"})
	if err != nil {
		t.Fatal(err)
	}
	eng2 := signalstest.New(itSource, false)
	eng2.SetWatchSet(itProvider, deployID, cmID, widgetID)
	f2 := startWatcher(t, cfg, eng2)
	defer f2.stop()
	items = f2.awaitResync(0, 30*time.Second, func(it []watcher.ResyncItem) bool { return it[0].ResourceVersion != "" })
	if items[0].ResourceVersion != u.GetResourceVersion() || !items[1].Absent {
		t.Errorf("restart resync = %+v, want deployment at %s and the configmap absent", items, u.GetResourceVersion())
	}
	if eng.Heartbeats() == 0 {
		t.Error("no heartbeats")
	}
}

func contains(ks []watcher.ChangeKind, k watcher.ChangeKind) bool {
	for _, x := range ks {
		if x == k {
			return true
		}
	}
	return false
}
