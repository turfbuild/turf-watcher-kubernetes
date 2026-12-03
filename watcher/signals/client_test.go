package signals_test

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"net"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"reflect"
	"regexp"
	"strings"
	"testing"
	"time"

	"github.com/turfbuild/turf-watcher-kubernetes/watcher"
	"github.com/turfbuild/turf-watcher-kubernetes/watcher/signals"
	"github.com/turfbuild/turf-watcher-kubernetes/watcher/signalstest"
)

const (
	source    = "prod-east"
	provider  = "hashicorp/kubernetes"
	canonical = "registry.opentofu.org/hashicorp/kubernetes"
	deployID  = `{"api_version":"apps/v1","kind":"Deployment","name":"checkout","namespace":"shop"}`
	cmID      = `{"api_version":"v1","kind":"ConfigMap","name":"flags","namespace":"shop"}`
	widgetID  = `{"api_version":"example.io/v1","kind":"Widget","name":"w1","namespace":"shop"}`
)

func setup(t *testing.T, cfg signals.Config, scopesOff bool) (*signals.Client, *signalstest.Server) {
	t.Helper()
	fake := signalstest.New(source, scopesOff)
	srv := httptest.NewServer(fake)
	t.Cleanup(func() { srv.CloseClientConnections(); srv.Close() })
	cfg.URL, cfg.Source = srv.URL, source
	c, err := signals.New(cfg)
	if err != nil {
		t.Fatal(err)
	}
	return c, fake
}

var idPattern = regexp.MustCompile(`^[0-9a-f]{16}-[0-9]+$`)

// events decodes a recorded post into generic events, checks every id and
// strips it, so what remains can be compared with a golden value.
func events(t *testing.T, p signalstest.Post) []map[string]any {
	t.Helper()
	var out []map[string]any
	if err := json.Unmarshal(p.Body, &out); err != nil {
		t.Fatalf("the body is not a JSON array: %v: %s", err, p.Body)
	}
	seen := map[string]bool{}
	for _, ev := range out {
		id, _ := ev["id"].(string)
		if !idPattern.MatchString(id) || seen[id] {
			t.Errorf("event id %q: want <instance>-<counter>, unique", id)
		}
		seen[id] = true
		delete(ev, "id")
	}
	return out
}

// One signal, one resync and one heartbeat, as the wire spells them.
func TestEventShapes(t *testing.T) {
	c, fake := setup(t, signals.Config{}, false)
	fake.SetWatchSet(provider, deployID, cmID, widgetID)
	at := time.Date(2026, 11, 22, 19, 4, 11, 0, time.UTC)
	ans, err := c.Post(context.Background(), watcher.Batch{
		Provider: canonical,
		Signals: []watcher.Signal{{IdentityJSON: deployID, Kinds: []watcher.ChangeKind{watcher.Spec}, ResourceVersion: "8812345",
			Managers: []string{"kubectl-edit"}, ObservedAt: at}},
		Resync: &watcher.Resync{ObservedAt: at, Items: []watcher.ResyncItem{
			{IdentityJSON: deployID, ResourceVersion: "8812399"},
			{IdentityJSON: cmID, Absent: true},
			{IdentityJSON: widgetID, Uncovered: true, Reason: "forbidden"},
		}},
		Heartbeat: true, HeartbeatAt: at,
	})
	if err != nil {
		t.Fatal(err)
	}
	posts := fake.Posts()
	if len(posts) != 1 {
		t.Fatalf("%d posts, want 1", len(posts))
	}
	if posts[0].ContentType != "application/cloudevents-batch+json" {
		t.Errorf("content type %q", posts[0].ContentType)
	}
	golden := `[
	  {"specversion":"1.0","type":"build.turf.signal","source":"prod-east","time":"2026-11-22T19:04:11Z",
	   "data":{"provider":"registry.opentofu.org/hashicorp/kubernetes",
	     "identity":{"api_version":"apps/v1","kind":"Deployment","name":"checkout","namespace":"shop"},
	     "kinds":["spec"],"resource_version":"8812345","managers":["kubectl-edit"],"echo":false}},
	  {"specversion":"1.0","type":"build.turf.resync","source":"prod-east","time":"2026-11-22T19:04:11Z",
	   "data":{"provider":"registry.opentofu.org/hashicorp/kubernetes","items":[
	     {"identity":{"api_version":"apps/v1","kind":"Deployment","name":"checkout","namespace":"shop"},"resource_version":"8812399"},
	     {"identity":{"api_version":"v1","kind":"ConfigMap","name":"flags","namespace":"shop"},"absent":true},
	     {"identity":{"api_version":"example.io/v1","kind":"Widget","name":"w1","namespace":"shop"},"uncovered":true,"reason":"forbidden"}]}},
	  {"specversion":"1.0","type":"build.turf.heartbeat","source":"prod-east","time":"2026-11-22T19:04:11Z",
	   "data":{"provider":"registry.opentofu.org/hashicorp/kubernetes"}}
	]`
	var want []map[string]any
	if err := json.Unmarshal([]byte(golden), &want); err != nil {
		t.Fatal(err)
	}
	if got := events(t, posts[0]); !reflect.DeepEqual(got, want) {
		gb, _ := json.MarshalIndent(got, "", "  ")
		t.Errorf("events =\n%s", gb)
	}
	if ans.Signals.Accepted != 1 || ans.Resync.Recorded != 2 || ans.Resync.Unknown != 0 || ans.Resync.Uncovered != 1 ||
		ans.Heartbeats.Accepted != 1 || !ans.HasVersion || ans.WatchSetVersion != fake.Version() {
		t.Errorf("answer = %+v", ans)
	}
	if want := (watcher.SentCounts{Posts: 1, Signals: 1, Resyncs: 1, ResyncItems: 3, Heartbeats: 1}); ans.Sent != want {
		t.Errorf("sent = %+v, want %+v", ans.Sent, want)
	}
}

// An empty resync still goes, with items as an empty array.
func TestEmptyResync(t *testing.T) {
	c, fake := setup(t, signals.Config{}, false)
	fake.SetWatchSet(provider)
	if _, err := c.Post(context.Background(), watcher.Batch{Provider: provider, Resync: &watcher.Resync{}}); err != nil {
		t.Fatal(err)
	}
	if !strings.Contains(string(fake.Posts()[0].Body), `"items":[]`) {
		t.Errorf("body = %s", fake.Posts()[0].Body)
	}
}

// The watch set's identity bytes come back in every event as a JSON object,
// exactly as the engine served them, whatever their key order.
func TestIdentityEchoedVerbatim(t *testing.T) {
	c, fake := setup(t, signals.Config{}, false)
	odd := `{"name":"checkout","namespace":"shop","kind":"Deployment","api_version":"apps/v1"}`
	fake.SetItems(provider, true, []watcher.WatchItem{{IdentityJSON: odd, ResourceVersion: "7"}})
	ws, err := c.WatchSet(context.Background(), provider, -1)
	if err != nil {
		t.Fatal(err)
	}
	if len(ws.Items) != 1 || ws.Items[0].IdentityJSON != odd || ws.Items[0].ResourceVersion != "7" || ws.Provider != canonical || !ws.Built {
		t.Fatalf("watch set = %+v", ws)
	}
	if _, err := c.Post(context.Background(), watcher.Batch{Provider: ws.Provider,
		Signals: []watcher.Signal{{IdentityJSON: ws.Items[0].IdentityJSON, Kinds: []watcher.ChangeKind{watcher.Deleted}}},
		Resync:  &watcher.Resync{Items: []watcher.ResyncItem{{IdentityJSON: ws.Items[0].IdentityJSON, Absent: true}}},
	}); err != nil {
		t.Fatal(err)
	}
	body := string(fake.Posts()[0].Body)
	if n := strings.Count(body, `"identity":`+odd); n != 2 {
		t.Errorf("identity echoed %d times verbatim, want 2: %s", n, body)
	}
	for _, ev := range fake.Posts()[0].Events {
		var d map[string]json.RawMessage
		_ = json.Unmarshal(ev.Data, &d)
		raw := d["identity"]
		if ev.Type == signals.TypeResync {
			var r struct{ Items []map[string]json.RawMessage }
			_ = json.Unmarshal(ev.Data, &r)
			raw = r.Items[0]["identity"]
		}
		if len(raw) == 0 || raw[0] != '{' {
			t.Errorf("%s identity is not an object: %s", ev.Type, raw)
		}
	}
}

// An identity that is not a JSON object is never sent.
func TestIdentityMustBeAnObject(t *testing.T) {
	c, fake := setup(t, signals.Config{}, false)
	_, err := c.Post(context.Background(), watcher.Batch{Provider: provider,
		Signals: []watcher.Signal{{IdentityJSON: `"apps/v1 Deployment shop/checkout"`}}})
	if err == nil || len(fake.Posts()) != 0 {
		t.Errorf("err = %v, posts = %d", err, len(fake.Posts()))
	}
}

func identities(n int) []string {
	out := make([]string, n)
	for i := range out {
		out[i] = fmt.Sprintf(`{"api_version":"v1","kind":"ConfigMap","name":"c%05d","namespace":"n"}`, i)
	}
	return out
}

// A batch over a post's bounds goes in several posts, in order: at most
// 1,000 events, 16 resyncs and 16 heartbeats a post, and 1,000 items a
// resync.
func TestSplitting(t *testing.T) {
	cases := []struct {
		name                         string
		signals, resyncItems         int
		heartbeat                    bool
		wantPosts                    []watcher.SentCounts
		wantResyncEvents, wantEvents int
	}{
		{name: "2,500 signals", signals: 2500,
			wantPosts: []watcher.SentCounts{{Posts: 1, Signals: 1000}, {Posts: 1, Signals: 1000}, {Posts: 1, Signals: 500}}},
		{name: "a resync of 2,500 items", resyncItems: 2500,
			wantPosts: []watcher.SentCounts{{Posts: 1, Resyncs: 3, ResyncItems: 2500}}},
		{name: "a resync of 20,000 items", resyncItems: 20000,
			wantPosts: []watcher.SentCounts{{Posts: 1, Resyncs: 16, ResyncItems: 16000}, {Posts: 1, Resyncs: 4, ResyncItems: 4000}}},
		{name: "999 signals, a resync of 1,500 items and a heartbeat", signals: 999, resyncItems: 1500, heartbeat: true,
			wantPosts: []watcher.SentCounts{{Posts: 1, Signals: 999, Resyncs: 1, ResyncItems: 1000}, {Posts: 1, Resyncs: 1, ResyncItems: 500, Heartbeats: 1}}},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			c, fake := setup(t, signals.Config{}, false)
			ids := identities(max(tc.signals, tc.resyncItems))
			fake.SetWatchSet(provider, ids...)
			b := watcher.Batch{Provider: provider, Heartbeat: tc.heartbeat}
			for _, id := range ids[:tc.signals] {
				b.Signals = append(b.Signals, watcher.Signal{IdentityJSON: id, Kinds: []watcher.ChangeKind{watcher.Data}})
			}
			if tc.resyncItems > 0 {
				b.Resync = &watcher.Resync{}
				for _, id := range ids[:tc.resyncItems] {
					b.Resync.Items = append(b.Resync.Items, watcher.ResyncItem{IdentityJSON: id, ResourceVersion: "1"})
				}
			}
			ans, err := c.Post(context.Background(), b)
			if err != nil {
				t.Fatal(err)
			}
			posts := fake.Posts()
			if len(posts) != len(tc.wantPosts) {
				t.Fatalf("%d posts, want %d", len(posts), len(tc.wantPosts))
			}
			var total watcher.SentCounts
			for i, p := range posts {
				var got watcher.SentCounts
				got.Posts = 1
				for _, ev := range p.Events {
					switch ev.Type {
					case signals.TypeSignal:
						got.Signals++
					case signals.TypeResync:
						var d signals.ResyncData
						_ = json.Unmarshal(ev.Data, &d)
						got.Resyncs++
						got.ResyncItems += len(d.Items)
					case signals.TypeHeartbeat:
						got.Heartbeats++
					}
				}
				if got != tc.wantPosts[i] {
					t.Errorf("post %d carried %+v, want %+v", i, got, tc.wantPosts[i])
				}
				total.Posts += got.Posts
				total.Signals += got.Signals
				total.Resyncs += got.Resyncs
				total.ResyncItems += got.ResyncItems
				total.Heartbeats += got.Heartbeats
			}
			if ans.Sent != total {
				t.Errorf("answer's sent = %+v, want %+v", ans.Sent, total)
			}
			if ans.Signals.Accepted != tc.signals || ans.Resync.Recorded != tc.resyncItems || ans.Events.Invalid != 0 {
				t.Errorf("answer = %+v", ans)
			}
			if v := fake.Violations(); len(v) > 0 {
				t.Errorf("violations: %v", v)
			}
			// The items arrive whole and in order.
			var got []string
			for _, r := range fake.Resyncs() {
				for _, it := range r.Items {
					got = append(got, it.IdentityJSON)
				}
			}
			if !reflect.DeepEqual(got, ids[:tc.resyncItems]) && tc.resyncItems > 0 {
				t.Errorf("resync items arrived out of order or incomplete (%d of %d)", len(got), tc.resyncItems)
			}
		})
	}
}

// Every event id is unique across posts and batches.
func TestEventIDsAreUnique(t *testing.T) {
	c, fake := setup(t, signals.Config{}, false)
	fake.SetWatchSet(provider)
	for range 3 {
		if _, err := c.Post(context.Background(), watcher.Batch{Provider: provider, Heartbeat: true}); err != nil {
			t.Fatal(err)
		}
	}
	seen := map[string]bool{}
	for _, p := range fake.Posts() {
		for _, ev := range p.Events {
			if seen[ev.ID] {
				t.Errorf("id %s repeated", ev.ID)
			}
			seen[ev.ID] = true
		}
	}
}

func TestPaths(t *testing.T) {
	post, ws := signals.Paths("prod-east", false)
	if post != "/restate/scope/prod-east/call/turf.Signals/prod-east/Post" || ws != "/restate/scope/prod-east/call/turf.Signals/prod-east/WatchSet" {
		t.Errorf("scoped paths = %s, %s", post, ws)
	}
	post, ws = signals.Paths("prod-east", true)
	if post != "/turf.Signals/prod-east/Post" || ws != "/turf.Signals/prod-east/WatchSet" {
		t.Errorf("unscoped paths = %s, %s", post, ws)
	}
	for _, off := range []bool{false, true} {
		t.Run(fmt.Sprintf("scopes off %v", off), func(t *testing.T) {
			c, fake := setup(t, signals.Config{ScopesOff: off}, off)
			fake.SetWatchSet(provider, deployID)
			if _, err := c.WatchSet(context.Background(), provider, -1); err != nil {
				t.Fatal(err)
			}
			if _, err := c.Post(context.Background(), watcher.Batch{Provider: provider, Heartbeat: true}); err != nil {
				t.Fatal(err)
			}
			wantPost, _ := signals.Paths(source, off)
			if got := fake.Posts()[0].Path; got != wantPost {
				t.Errorf("posted to %s, want %s", got, wantPost)
			}
		})
	}
	// The wrong form for the engine is a 400, not a refusal.
	c, _ := setup(t, signals.Config{ScopesOff: true}, false)
	_, err := c.Post(context.Background(), watcher.Batch{Provider: provider, Heartbeat: true})
	var se *signals.StatusError
	if !errors.As(err, &se) || se.Code != http.StatusBadRequest || errors.Is(err, watcher.ErrNotRegistered) {
		t.Errorf("unscoped call to a scoped engine: %v", err)
	}
}

// The token file is read on every request, so a rotated token is used at
// once; without a token file there is no Authorization header.
func TestToken(t *testing.T) {
	path := filepath.Join(t.TempDir(), "token")
	if err := os.WriteFile(path, []byte("first\n"), 0o600); err != nil {
		t.Fatal(err)
	}
	c, fake := setup(t, signals.Config{TokenFile: path}, false)
	fake.SetWatchSet(provider)
	post := func() {
		t.Helper()
		if _, err := c.Post(context.Background(), watcher.Batch{Provider: provider, Heartbeat: true}); err != nil {
			t.Fatal(err)
		}
	}
	post()
	// The kubelet rotates a projected token by swapping a symlink; a rename
	// over the file is the same to a reader.
	tmp := path + ".new"
	if err := os.WriteFile(tmp, []byte("second"), 0o600); err != nil {
		t.Fatal(err)
	}
	if err := os.Rename(tmp, path); err != nil {
		t.Fatal(err)
	}
	post()
	if _, err := c.WatchSet(context.Background(), provider, -1); err != nil {
		t.Fatal(err)
	}
	ps := fake.Posts()
	if got := []string{ps[0].Header.Get("Authorization"), ps[1].Header.Get("Authorization")}; !reflect.DeepEqual(got, []string{"Bearer first", "Bearer second"}) {
		t.Errorf("Authorization = %q", got)
	}
	if got := fake.WatchSetCalls()[0].Header.Get("Authorization"); got != "Bearer second" {
		t.Errorf("WatchSet's Authorization = %q", got)
	}

	// A token file that disappears fails the request rather than sending
	// none.
	if err := os.Remove(path); err != nil {
		t.Fatal(err)
	}
	if _, err := c.Post(context.Background(), watcher.Batch{Provider: provider, Heartbeat: true}); err == nil {
		t.Error("a missing token file did not fail the request")
	}

	c2, fake2 := setup(t, signals.Config{}, false)
	fake2.SetWatchSet(provider)
	if _, err := c2.Post(context.Background(), watcher.Batch{Provider: provider, Heartbeat: true}); err != nil {
		t.Fatal(err)
	}
	if _, err := c2.WatchSet(context.Background(), provider, -1); err != nil {
		t.Fatal(err)
	}
	if _, ok := fake2.Posts()[0].Header["Authorization"]; ok {
		t.Error("an Authorization header without a token file")
	}
	if _, ok := fake2.WatchSetCalls()[0].Header["Authorization"]; ok {
		t.Error("an Authorization header on WatchSet without a token file")
	}
}

// 404 is ErrNotRegistered and 401/403 ErrUnauthorized, on both handlers; any
// other failure is neither.
func TestStatusErrors(t *testing.T) {
	c, fake := setup(t, signals.Config{}, false)
	fake.SetWatchSet(provider)
	call := func() (error, error) {
		_, perr := c.Post(context.Background(), watcher.Batch{Provider: provider, Heartbeat: true})
		_, werr := c.WatchSet(context.Background(), provider, -1)
		return perr, werr
	}
	fake.SetRegistered(false)
	for _, err := range func() []error { p, w := call(); return []error{p, w} }() {
		if !errors.Is(err, watcher.ErrNotRegistered) || errors.Is(err, watcher.ErrUnauthorized) {
			t.Errorf("unregistered: %v", err)
		}
	}
	// Registered for another type only: the watch set read is a 404 too.
	fake.SetRegistered(true, "hashicorp/helm")
	if _, err := c.WatchSet(context.Background(), provider, -1); !errors.Is(err, watcher.ErrNotRegistered) {
		t.Errorf("not registered for the type: %v", err)
	}
	fake.SetRegistered(true)
	for _, code := range []int{http.StatusUnauthorized, http.StatusForbidden} {
		fake.SetStatus(code)
		p, w := call()
		for _, err := range []error{p, w} {
			if !errors.Is(err, watcher.ErrUnauthorized) || errors.Is(err, watcher.ErrNotRegistered) {
				t.Errorf("%d: %v", code, err)
			}
		}
	}
	fake.SetStatus(http.StatusServiceUnavailable)
	p, w := call()
	for _, err := range []error{p, w} {
		if err == nil || errors.Is(err, watcher.ErrUnauthorized) || errors.Is(err, watcher.ErrNotRegistered) {
			t.Errorf("503: %v", err)
		}
	}
	fake.SetStatus(0)
	if p, w := call(); p != nil || w != nil {
		t.Errorf("serving again: %v, %v", p, w)
	}
}

// Without a version the read answers at once; with the current version it
// waits for a change or the ceiling.
func TestLongPoll(t *testing.T) {
	c, fake := setup(t, signals.Config{Ceiling: 300 * time.Millisecond}, false)
	fake.SetWatchSet(provider, deployID)
	ws, err := c.WatchSet(context.Background(), provider, -1)
	if err != nil {
		t.Fatal(err)
	}
	if calls := fake.WatchSetCalls(); calls[0].Request.Version != nil || calls[0].Request.CeilingMs != 0 || calls[0].Request.Provider != provider {
		t.Errorf("snapshot request = %+v", calls[0].Request)
	}

	// The ceiling: unchanged, timed out.
	start := time.Now()
	got, err := c.WatchSet(context.Background(), provider, ws.Version)
	if err != nil {
		t.Fatal(err)
	}
	if !got.TimedOut || got.Version != ws.Version || len(got.Items) != 1 || time.Since(start) < 250*time.Millisecond {
		t.Errorf("after the ceiling: %+v in %v", got, time.Since(start))
	}
	if r := fake.WatchSetCalls()[1].Request; r.Version == nil || *r.Version != ws.Version || r.CeilingMs != 300 {
		t.Errorf("long poll request = %+v", r)
	}

	// A change wakes it.
	c2, fake2 := setup(t, signals.Config{Ceiling: time.Minute}, false)
	fake2.SetWatchSet(provider, deployID)
	ws, _ = c2.WatchSet(context.Background(), provider, -1)
	done := make(chan watcher.WatchSet, 1)
	go func() {
		got, err := c2.WatchSet(context.Background(), provider, ws.Version)
		if err != nil {
			t.Error(err)
		}
		done <- got
	}()
	fake2.Await(2*time.Second, func() bool { return len(fake2.WatchSetCalls()) == 2 })
	time.Sleep(50 * time.Millisecond)
	fake2.SetWatchSet(provider, deployID, cmID)
	select {
	case got := <-done:
		if got.TimedOut || got.Version != ws.Version+1 || len(got.Items) != 2 {
			t.Errorf("woken: %+v", got)
		}
	case <-time.After(5 * time.Second):
		t.Fatal("the long poll did not wake")
	}

	// A stale version answers at once.
	start = time.Now()
	if got, err := c2.WatchSet(context.Background(), provider, ws.Version); err != nil || got.Version != ws.Version+1 || time.Since(start) > time.Second {
		t.Errorf("stale version: %+v, %v", got, err)
	}

	// Cancelling the context ends it.
	ctx, cancel := context.WithTimeout(context.Background(), 100*time.Millisecond)
	defer cancel()
	if _, err := c2.WatchSet(ctx, provider, ws.Version+1); !errors.Is(err, context.DeadlineExceeded) {
		t.Errorf("cancelled long poll: %v", err)
	}
}

// Too many waiters: the engine answers a long poll at once, capped.
func TestCapped(t *testing.T) {
	c, fake := setup(t, signals.Config{}, false)
	fake.SetWatchSet(provider, deployID)
	fake.SetCapped(true)
	ws, _ := c.WatchSet(context.Background(), provider, -1)
	start := time.Now()
	got, err := c.WatchSet(context.Background(), provider, ws.Version)
	if err != nil {
		t.Fatal(err)
	}
	if !got.Capped || got.TimedOut || time.Since(start) > time.Second {
		t.Errorf("capped answer = %+v after %v", got, time.Since(start))
	}
}

// An unbuilt watch set, and signals answered as building.
func TestBuilding(t *testing.T) {
	c, fake := setup(t, signals.Config{}, false)
	fake.SetUnbuilt(provider)
	ws, err := c.WatchSet(context.Background(), provider, -1)
	if err != nil || ws.Built {
		t.Fatalf("unbuilt: %+v, %v", ws, err)
	}
	fake.SetWatchSet(provider, deployID)
	fake.SetBuilding(1)
	ans, err := c.Post(context.Background(), watcher.Batch{Provider: provider,
		Signals: []watcher.Signal{{IdentityJSON: deployID, Kinds: []watcher.ChangeKind{watcher.Spec}}}})
	if err != nil || !ans.Signals.Building || ans.Signals.Accepted != 0 {
		t.Errorf("building answer = %+v, %v", ans, err)
	}
}

// An engine on a unix socket.
func TestUnixSocket(t *testing.T) {
	dir, err := os.MkdirTemp("", "sig")
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = os.RemoveAll(dir) })
	sock := filepath.Join(dir, "ingress.sock")
	l, err := net.Listen("unix", sock)
	if err != nil {
		t.Fatal(err)
	}
	fake := signalstest.New(source, false)
	fake.SetWatchSet(provider, deployID)
	srv := &http.Server{Handler: fake, ReadHeaderTimeout: time.Second}
	go func() { _ = srv.Serve(l) }()
	t.Cleanup(func() { _ = srv.Close() })
	c, err := signals.New(signals.Config{URL: "unix:" + sock, Source: source})
	if err != nil {
		t.Fatal(err)
	}
	if ws, err := c.WatchSet(context.Background(), provider, -1); err != nil || len(ws.Items) != 1 {
		t.Errorf("over a socket: %+v, %v", ws, err)
	}
}

func TestNewValidates(t *testing.T) {
	for _, cfg := range []signals.Config{
		{URL: "http://engine:8080", Source: "Prod"},
		{URL: "http://engine:8080", Source: "-prod"},
		{URL: "http://engine:8080", Source: strings.Repeat("a", 37)},
		{URL: "engine:8080", Source: "prod"},
		{URL: "unix:relative.sock", Source: "prod"},
		{URL: "", Source: "prod"},
	} {
		if _, err := signals.New(cfg); err == nil {
			t.Errorf("New(%+v) accepted", cfg)
		}
	}
	if _, err := signals.New(signals.Config{URL: "https://engine.example/ingress/", Source: strings.Repeat("a", 36)}); err != nil {
		t.Error(err)
	}
}
