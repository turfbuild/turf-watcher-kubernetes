// Package signalstest is an in-memory turf.Signals endpoint for tests: an
// http.Handler that serves one drift source's Post and WatchSet the way the
// Turf engine does, records everything it is sent, and lets a test change the
// watch set, the source's registration, and the answers.
//
// It follows the engine's contract where a watcher can tell: the paths, the
// content type, the 404 for an unregistered source or provider type, a watch
// set versioned per source with long polls that wake on a change or time out
// at their ceiling, events refused when their source is not the URL's, the
// per-post bounds (counted invalid, as the engine counts them, and also noted
// in Violations), and signals counted accepted, unknown or invalid against the
// watch set. It routes nothing: there are no workspaces behind it.
package signalstest

import (
	"bytes"
	"encoding/json"
	"fmt"
	"io"
	"mime"
	"net/http"
	"slices"
	"strings"
	"sync"
	"time"

	"github.com/turfbuild/turf-watcher-kubernetes/watcher"
	"github.com/turfbuild/turf-watcher-kubernetes/watcher/signals"
)

const (
	defaultCeiling = 30 * time.Second
	maxCeiling     = 5 * time.Minute
)

// Server is the fake endpoint for one drift source. The zero value is not
// usable; call New.
type Server struct {
	source    string
	scopesOff bool
	postPath  string
	wsPath    string

	mu         sync.Mutex
	registered bool
	covers     map[string]bool // nil: every provider type
	version    int64
	sets       map[string]*set // by canonical provider type
	changed    chan struct{}   // closed and replaced when a long poll should wake

	status        int // when not 0, every request is answered with it
	building      int // posts still to answer signals.building
	capped        bool
	ceilingCap    time.Duration
	posts         []Post
	watchSetCalls []WatchSetCall
	violations    []string
	signals       []watcher.Signal
	signalTypes   []string
	resyncs       []Resync
	heartbeats    []Heartbeat
	unbuiltRsyncs int

	notify chan struct{}
}

type set struct {
	built bool
	items []watcher.WatchItem
	index map[string]bool // canonicalJSON of every item's identity
}

func newSet(built bool, items []watcher.WatchItem) *set {
	st := &set{built: built, items: items, index: make(map[string]bool, len(items))}
	for _, it := range items {
		st.index[canonicalJSON(it.IdentityJSON)] = true
	}
	return st
}

// Post is one request to Post as received.
type Post struct {
	Path        string
	Header      http.Header
	ContentType string
	Body        json.RawMessage
	Events      []signals.Event
}

// WatchSetCall is one request to WatchSet as received.
type WatchSetCall struct {
	Header  http.Header
	Request signals.WatchSetRequest
}

// Resync is one resync event as received.
type Resync struct {
	Provider string
	Items    []watcher.ResyncItem
	Time     time.Time
}

// Heartbeat is one heartbeat event as received.
type Heartbeat struct {
	Provider string
	Time     time.Time
}

// New serves drift source as registered, for every provider type, with
// scopes on unless scopesOff.
func New(source string, scopesOff bool) *Server {
	s := &Server{source: source, scopesOff: scopesOff, registered: true, sets: map[string]*set{},
		changed: make(chan struct{}), notify: make(chan struct{}, 1), ceilingCap: maxCeiling}
	s.postPath, s.wsPath = signals.Paths(source, scopesOff)
	return s
}

// Canonical spells a provider type as the engine answers it: a source address
// with no hostname takes registry.opentofu.org.
func Canonical(provider string) string {
	if strings.Count(provider, "/") == 1 {
		return "registry.opentofu.org/" + provider
	}
	return provider
}

// SetWatchSet replaces provider's watch set with these identities, marks it
// built, moves the source's version and wakes every long poll.
func (s *Server) SetWatchSet(provider string, identities ...string) {
	s.setWatchSet(provider, true, true, identities)
}

// SetWatchSetSilently is SetWatchSet with every long poll left asleep, as if
// the wake-up were lost: only a fresh read or a post's answer shows it.
func (s *Server) SetWatchSetSilently(provider string, identities ...string) {
	s.setWatchSet(provider, true, false, identities)
}

// SetUnbuilt makes provider's watch set unbuilt (some workspace's table is not
// read yet) and moves the version.
func (s *Server) SetUnbuilt(provider string) {
	s.setWatchSet(provider, false, true, nil)
}

// SetItems replaces provider's watch set with items and moves the version.
func (s *Server) SetItems(provider string, built bool, items []watcher.WatchItem) {
	s.mu.Lock()
	defer s.mu.Unlock()
	s.sets[Canonical(provider)] = newSet(built, slices.Clone(items))
	s.bumpLocked(true)
}

func (s *Server) setWatchSet(provider string, built, wake bool, identities []string) {
	s.mu.Lock()
	defer s.mu.Unlock()
	var items []watcher.WatchItem
	for _, id := range identities {
		items = append(items, watcher.WatchItem{IdentityJSON: id})
	}
	s.sets[Canonical(provider)] = newSet(built, items)
	s.bumpLocked(wake)
}

// Unbind removes provider's watch set, as if no workspace bound the type, and
// moves the version.
func (s *Server) Unbind(provider string) {
	s.mu.Lock()
	defer s.mu.Unlock()
	delete(s.sets, Canonical(provider))
	s.bumpLocked(true)
}

func (s *Server) bumpLocked(wake bool) {
	s.version++
	if wake {
		s.wakeLocked()
	}
}

func (s *Server) wakeLocked() {
	close(s.changed)
	s.changed = make(chan struct{})
}

// SetRegistered registers the source (for the provider types given, or every
// type when none is) or removes it. Either moves the version and wakes the
// long polls, which then answer 404 if the source is gone.
func (s *Server) SetRegistered(registered bool, providers ...string) {
	s.mu.Lock()
	defer s.mu.Unlock()
	s.registered = registered
	s.covers = nil
	if len(providers) > 0 {
		s.covers = map[string]bool{}
		for _, p := range providers {
			s.covers[Canonical(p)] = true
		}
	}
	s.bumpLocked(true)
}

// SetStatus answers every request with code (401, 403, 503, …) until it is
// set back to 0.
func (s *Server) SetStatus(code int) {
	s.mu.Lock()
	defer s.mu.Unlock()
	s.status = code
	s.wakeLocked()
}

// SetDown answers every request 503 (down) or serves again.
func (s *Server) SetDown(down bool) {
	if down {
		s.SetStatus(http.StatusServiceUnavailable)
	} else {
		s.SetStatus(0)
	}
}

// SetBuilding makes the next n posts that carry signals answer
// signals.building, dropping their signals as the engine does when a
// workspace has no table yet.
func (s *Server) SetBuilding(n int) {
	s.mu.Lock()
	defer s.mu.Unlock()
	s.building = n
}

// SetCapped makes every long poll answer at once with capped set.
func (s *Server) SetCapped(capped bool) {
	s.mu.Lock()
	defer s.mu.Unlock()
	s.capped = capped
}

// SetCeilingCap lowers the most a long poll waits, so a test of the ceiling
// need not wait 30 s.
func (s *Server) SetCeilingCap(d time.Duration) {
	s.mu.Lock()
	defer s.mu.Unlock()
	s.ceilingCap = d
}

// Version is the source's current version.
func (s *Server) Version() int64 {
	s.mu.Lock()
	defer s.mu.Unlock()
	return s.version
}

func (s *Server) ServeHTTP(w http.ResponseWriter, r *http.Request) {
	if r.Method != http.MethodPost {
		http.Error(w, "POST only", http.StatusMethodNotAllowed)
		return
	}
	switch r.URL.Path {
	case s.postPath:
		s.servePost(w, r)
	case s.wsPath:
		s.serveWatchSet(w, r)
	default:
		if otherPost, otherWS := signals.Paths(s.source, !s.scopesOff); r.URL.Path == otherPost || r.URL.Path == otherWS {
			http.Error(w, "the path's scope form does not match this engine's", http.StatusBadRequest)
			return
		}
		http.Error(w, "no such drift source or handler", http.StatusNotFound)
	}
}

func (s *Server) servePost(w http.ResponseWriter, r *http.Request) {
	body, err := io.ReadAll(r.Body)
	if err != nil {
		http.Error(w, err.Error(), http.StatusBadRequest)
		return
	}
	ct := r.Header.Get("Content-Type")
	s.mu.Lock()
	defer s.mu.Unlock()
	rec := Post{Path: r.URL.Path, Header: r.Header.Clone(), ContentType: ct, Body: append(json.RawMessage(nil), body...)}
	_ = json.Unmarshal(body, &rec.Events)
	s.posts = append(s.posts, rec)
	defer s.poke()
	if s.status != 0 {
		http.Error(w, http.StatusText(s.status), s.status)
		return
	}
	if mt, _, err := mime.ParseMediaType(ct); err != nil || (mt != signals.ContentTypeBatch && mt != "application/json") {
		http.Error(w, fmt.Sprintf("content type %q: a post is a CloudEvents batch", ct), http.StatusUnsupportedMediaType)
		return
	}
	if !s.registered {
		http.Error(w, fmt.Sprintf("no drift source %q is registered", s.source), http.StatusNotFound)
		return
	}
	var raw []json.RawMessage
	if err := json.Unmarshal(body, &raw); err != nil {
		http.Error(w, "the body is not a CloudEvents batch: "+err.Error(), http.StatusBadRequest)
		return
	}
	var ans signals.AnswerJSON
	ans.Events.Received = len(raw)
	if len(raw) > signals.MaxEvents {
		s.violations = append(s.violations, fmt.Sprintf("%d events in one post", len(raw)))
		ans.Events.Invalid += len(raw) - signals.MaxEvents
		raw = raw[:signals.MaxEvents]
	}
	building := false
	resyncs := 0
	beats := map[string]bool{}
	for _, r := range raw {
		var ev signals.Event
		if err := json.Unmarshal(r, &ev); err != nil {
			ans.Events.Invalid++
			continue
		}
		switch {
		case ev.SpecVersion != "1.0", ev.ID == "", ev.Source == "":
			ans.Events.Invalid++
			s.violations = append(s.violations, "malformed envelope: "+string(r))
			continue
		case ev.Source != s.source:
			ans.Events.Invalid++
			s.violations = append(s.violations, fmt.Sprintf("source %q is not %q", ev.Source, s.source))
			continue
		}
		at, _ := time.Parse(time.RFC3339Nano, ev.Time)
		switch ev.Type {
		case signals.TypeSignal:
			var d signals.SignalData
			if err := decodeData(ev.Data, &d); err != nil {
				ans.Signals.Invalid++
				continue
			}
			typ, ok := s.typeLocked(d.Provider)
			if !ok {
				ans.Signals.Invalid++
				continue
			}
			id, ok := identityString(d.Identity)
			if !ok {
				ans.Signals.Invalid++
				continue
			}
			st := s.sets[typ]
			if st == nil {
				ans.Events.Unbound++
				continue
			}
			sig := watcher.Signal{IdentityJSON: id, ResourceVersion: d.ResourceVersion, Managers: d.Managers, Echo: d.Echo, ObservedAt: at}
			for _, k := range d.Kinds {
				sig.Kinds = append(sig.Kinds, watcher.ChangeKind(k))
			}
			if s.building > 0 || !st.built {
				building = true
				continue
			}
			s.signals = append(s.signals, sig)
			s.signalTypes = append(s.signalTypes, d.Provider)
			if st.holds(id) {
				ans.Signals.Accepted++
				ans.Signals.Marked++
			} else {
				ans.Signals.Unknown++
			}
		case signals.TypeResync:
			if resyncs == signals.MaxResyncs {
				ans.Events.Invalid++
				s.violations = append(s.violations, fmt.Sprintf("more than %d resyncs in one post", signals.MaxResyncs))
				continue
			}
			var d signals.ResyncData
			if err := decodeData(ev.Data, &d); err != nil {
				ans.Resync.Invalid++
				continue
			}
			typ, ok := s.typeLocked(d.Provider)
			if !ok {
				ans.Resync.Invalid++
				continue
			}
			resyncs++
			if len(d.Items) > signals.MaxResyncItems {
				s.violations = append(s.violations, fmt.Sprintf("%d items in one resync", len(d.Items)))
				ans.Resync.Invalid += len(d.Items) - signals.MaxResyncItems
				d.Items = d.Items[:signals.MaxResyncItems]
			}
			st := s.sets[typ]
			if st == nil {
				ans.Events.Unbound++
				continue
			}
			if !st.built {
				s.unbuiltRsyncs++
			}
			rs := Resync{Provider: d.Provider, Time: at, Items: []watcher.ResyncItem{}}
			for _, it := range d.Items {
				id, ok := identityString(it.Identity)
				if !ok {
					ans.Resync.Invalid++
					continue
				}
				rs.Items = append(rs.Items, watcher.ResyncItem{IdentityJSON: id, ResourceVersion: it.ResourceVersion,
					Absent: it.Absent, Uncovered: it.Uncovered, Reason: it.Reason})
				switch {
				case it.Uncovered:
					ans.Resync.Uncovered++
				case !st.holds(id):
					ans.Resync.Unknown++
				default:
					ans.Resync.Recorded++
				}
			}
			s.resyncs = append(s.resyncs, rs)
		case signals.TypeHeartbeat:
			var d signals.HeartbeatData
			if err := decodeData(ev.Data, &d); err != nil {
				ans.Heartbeats.Invalid++
				continue
			}
			typ, ok := s.typeLocked(d.Provider)
			if !ok {
				ans.Heartbeats.Invalid++
				continue
			}
			if !beats[typ] && len(beats) == signals.MaxHeartbeats {
				ans.Events.Invalid++
				s.violations = append(s.violations, fmt.Sprintf("more than %d heartbeats in one post", signals.MaxHeartbeats))
				continue
			}
			beats[typ] = true
			s.heartbeats = append(s.heartbeats, Heartbeat{Provider: d.Provider, Time: at})
			if s.sets[typ] == nil {
				ans.Events.Unbound++
				continue
			}
			ans.Heartbeats.Accepted++
		default:
			ans.Events.Ignored++
		}
	}
	if building {
		ans.Signals.Building = true
		if s.building > 0 {
			s.building--
		}
	}
	v := s.version
	ans.WatchSetVersion = &v
	writeJSON(w, ans)
}

// typeLocked reads an event's provider: a provider type the registration
// covers, and never an alias.
func (s *Server) typeLocked(provider string) (string, bool) {
	if provider == "" || strings.HasPrefix(provider, "provider[") && strings.Contains(provider, "].") {
		return "", false
	}
	typ := Canonical(provider)
	if s.covers != nil && !s.covers[typ] {
		return "", false
	}
	return typ, true
}

func (st *set) holds(id string) bool { return st.index[canonicalJSON(id)] }

func (s *Server) serveWatchSet(w http.ResponseWriter, r *http.Request) {
	body, err := io.ReadAll(r.Body)
	if err != nil {
		http.Error(w, err.Error(), http.StatusBadRequest)
		return
	}
	var req signals.WatchSetRequest
	if err := json.Unmarshal(body, &req); err != nil {
		http.Error(w, "the request does not decode: "+err.Error(), http.StatusBadRequest)
		return
	}
	s.mu.Lock()
	s.watchSetCalls = append(s.watchSetCalls, WatchSetCall{Header: r.Header.Clone(), Request: req})
	s.poke()
	ceiling := defaultCeiling
	if req.CeilingMs > 0 {
		ceiling = time.Duration(req.CeilingMs) * time.Millisecond
	}
	ceiling = min(ceiling, s.ceilingCap)
	s.mu.Unlock()

	if !strings.HasPrefix(r.Header.Get("Content-Type"), "application/json") {
		http.Error(w, "WatchSet takes application/json", http.StatusUnsupportedMediaType)
		return
	}
	timer := time.NewTimer(ceiling)
	defer timer.Stop()
	timedOut := false
	for {
		s.mu.Lock()
		if s.status != 0 {
			code := s.status
			s.mu.Unlock()
			http.Error(w, http.StatusText(code), code)
			return
		}
		typ, ok := s.typeLocked(req.Provider)
		if !s.registered || !ok {
			s.mu.Unlock()
			http.Error(w, fmt.Sprintf("drift source %q is not registered for %s", s.source, req.Provider), http.StatusNotFound)
			return
		}
		held := req.Version != nil && *req.Version == s.version
		if !held || timedOut || s.capped {
			out := signals.WatchSetJSON{Version: s.version, Provider: typ, Built: true, Items: []signals.WatchItemJSON{}}
			if st := s.sets[typ]; st != nil {
				out.Built = st.built
				for _, it := range st.items {
					out.Items = append(out.Items, signals.WatchItemJSON{Identity: json.RawMessage(it.IdentityJSON), ResourceVersion: it.ResourceVersion})
				}
			}
			out.TimedOut = held && timedOut
			out.Capped = held && !timedOut && s.capped
			s.mu.Unlock()
			writeJSON(w, out)
			return
		}
		ch := s.changed
		s.mu.Unlock()
		select {
		case <-r.Context().Done():
			return
		case <-ch:
		case <-timer.C:
			timedOut = true
		}
	}
}

func (s *Server) poke() {
	select {
	case s.notify <- struct{}{}:
	default:
	}
}

// Posts, Signals, Resyncs, Heartbeats, WatchSetCalls and Violations return
// copies of what has been recorded. Signals and Resyncs hold only what the
// engine would have taken: not those dropped while building.
func (s *Server) Posts() []Post {
	s.mu.Lock()
	defer s.mu.Unlock()
	return slices.Clone(s.posts)
}

func (s *Server) Signals() []watcher.Signal {
	s.mu.Lock()
	defer s.mu.Unlock()
	return slices.Clone(s.signals)
}

// SignalProviders is the provider each recorded signal named, in order.
func (s *Server) SignalProviders() []string {
	s.mu.Lock()
	defer s.mu.Unlock()
	return slices.Clone(s.signalTypes)
}

func (s *Server) Resyncs() []Resync {
	s.mu.Lock()
	defer s.mu.Unlock()
	return slices.Clone(s.resyncs)
}

func (s *Server) Heartbeats() int {
	s.mu.Lock()
	defer s.mu.Unlock()
	return len(s.heartbeats)
}

func (s *Server) HeartbeatEvents() []Heartbeat {
	s.mu.Lock()
	defer s.mu.Unlock()
	return slices.Clone(s.heartbeats)
}

func (s *Server) WatchSetCalls() []WatchSetCall {
	s.mu.Lock()
	defer s.mu.Unlock()
	return slices.Clone(s.watchSetCalls)
}

// Violations lists every way a post broke the contract: a bound exceeded, a
// malformed envelope, a source other than the URL's.
func (s *Server) Violations() []string {
	s.mu.Lock()
	defer s.mu.Unlock()
	return slices.Clone(s.violations)
}

// UnbuiltResyncs counts resyncs received for a watch set that was not built,
// which the engine would not have delivered to that workspace.
func (s *Server) UnbuiltResyncs() int {
	s.mu.Lock()
	defer s.mu.Unlock()
	return s.unbuiltRsyncs
}

// Await polls cond after every request (and every 50ms) until it holds or
// timeout passes, and reports whether it held.
func (s *Server) Await(timeout time.Duration, cond func() bool) bool {
	deadline := time.After(timeout)
	tick := time.NewTicker(50 * time.Millisecond)
	defer tick.Stop()
	for {
		if cond() {
			return true
		}
		select {
		case <-deadline:
			return cond()
		case <-s.notify:
		case <-tick.C:
		}
	}
}

func decodeData(data json.RawMessage, v any) error {
	data = bytes.TrimSpace(data)
	if len(data) == 0 || data[0] != '{' {
		return fmt.Errorf("data is not a JSON object")
	}
	return json.Unmarshal(data, v)
}

// identityString is an identity as it arrived, compacted; ok is false unless
// it is a JSON object.
func identityString(raw json.RawMessage) (string, bool) {
	raw = bytes.TrimSpace(raw)
	if len(raw) == 0 || raw[0] != '{' {
		return "", false
	}
	var b bytes.Buffer
	if err := json.Compact(&b, raw); err != nil {
		return "", false
	}
	return b.String(), true
}

// canonicalJSON is an identity with sorted keys and no nulls, for matching.
func canonicalJSON(s string) string {
	var m map[string]any
	if json.Unmarshal([]byte(s), &m) != nil {
		return s
	}
	for k, v := range m {
		if v == nil {
			delete(m, k)
		}
	}
	b, _ := json.Marshal(m)
	return string(b)
}

func writeJSON(w http.ResponseWriter, v any) {
	w.Header().Set("Content-Type", "application/json")
	_ = json.NewEncoder(w).Encode(v)
}
