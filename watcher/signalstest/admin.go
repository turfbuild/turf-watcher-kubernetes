package signalstest

import (
	"bytes"
	"encoding/json"
	"fmt"
	"net/http"
	"os"

	"github.com/turfbuild/turf-watcher-kubernetes/watcher"
	"github.com/turfbuild/turf-watcher-kubernetes/watcher/signals"
)

// WatchSetSpec is one provider type's watch set as the admin endpoint and a
// watch set file spell it. Built defaults to true.
type WatchSetSpec struct {
	Provider string                  `json:"provider"`
	Built    *bool                   `json:"built,omitempty"`
	Items    []signals.WatchItemJSON `json:"items"`
}

// Apply installs the spec's watch set and moves the version.
func (s *Server) Apply(spec WatchSetSpec) error {
	if spec.Provider == "" {
		return fmt.Errorf("a watch set names its provider type")
	}
	built := spec.Built == nil || *spec.Built
	items := make([]watcher.WatchItem, 0, len(spec.Items))
	for _, it := range spec.Items {
		id := bytes.TrimSpace(it.Identity)
		if len(id) == 0 || id[0] != '{' {
			return fmt.Errorf("an identity is not a JSON object: %s", id)
		}
		var b bytes.Buffer
		if err := json.Compact(&b, id); err != nil {
			return err
		}
		items = append(items, watcher.WatchItem{IdentityJSON: b.String(), ResourceVersion: it.ResourceVersion})
	}
	s.SetItems(spec.Provider, built, items)
	return nil
}

// LoadWatchSetFile applies a JSON file holding one WatchSetSpec or an array
// of them.
func (s *Server) LoadWatchSetFile(path string) error {
	b, err := os.ReadFile(path)
	if err != nil {
		return err
	}
	specs, err := decodeSpecs(b)
	if err != nil {
		return fmt.Errorf("%s: %w", path, err)
	}
	for _, sp := range specs {
		if err := s.Apply(sp); err != nil {
			return fmt.Errorf("%s: %w", path, err)
		}
	}
	return nil
}

func decodeSpecs(b []byte) ([]WatchSetSpec, error) {
	b = bytes.TrimSpace(b)
	if len(b) > 0 && b[0] == '[' {
		var specs []WatchSetSpec
		return specs, json.Unmarshal(b, &specs)
	}
	var sp WatchSetSpec
	if err := json.Unmarshal(b, &sp); err != nil {
		return nil, err
	}
	return []WatchSetSpec{sp}, nil
}

// Received is what GET /admin/received answers: every request the endpoint
// saw, with its headers, so a test can assert what was (and was not) sent.
type Received struct {
	Posts         []ReceivedPost     `json:"posts"`
	WatchSetCalls []ReceivedWatchSet `json:"watch_set_calls"`
	Violations    []string           `json:"violations"`
	Version       int64              `json:"version"`
}

type ReceivedPost struct {
	Path        string          `json:"path"`
	Headers     http.Header     `json:"headers"`
	ContentType string          `json:"content_type"`
	Events      []signals.Event `json:"events"`
}

type ReceivedWatchSet struct {
	Headers http.Header             `json:"headers"`
	Request signals.WatchSetRequest `json:"request"`
}

// Received gathers what the endpoint has seen.
func (s *Server) Received() Received {
	out := Received{Posts: []ReceivedPost{}, WatchSetCalls: []ReceivedWatchSet{}, Violations: s.Violations(), Version: s.Version()}
	for _, p := range s.Posts() {
		out.Posts = append(out.Posts, ReceivedPost{Path: p.Path, Headers: p.Header, ContentType: p.ContentType, Events: p.Events})
	}
	for _, c := range s.WatchSetCalls() {
		out.WatchSetCalls = append(out.WatchSetCalls, ReceivedWatchSet{Headers: c.Header, Request: c.Request})
	}
	if out.Violations == nil {
		out.Violations = []string{}
	}
	return out
}

// Admin is the endpoint's control surface, for a test that runs it out of
// process:
//
//   - PUT /admin/watch-set takes a WatchSetSpec, or an array of them;
//   - PUT /admin/registered takes {"registered": bool, "providers": [...]};
//   - PUT /admin/status takes {"code": n}, answering every request with n
//     (0 serves normally);
//   - GET /admin/received answers Received.
func (s *Server) Admin() http.Handler {
	mux := http.NewServeMux()
	mux.HandleFunc("PUT /admin/watch-set", func(w http.ResponseWriter, r *http.Request) {
		var buf bytes.Buffer
		if _, err := buf.ReadFrom(r.Body); err != nil {
			http.Error(w, err.Error(), http.StatusBadRequest)
			return
		}
		specs, err := decodeSpecs(buf.Bytes())
		if err != nil {
			http.Error(w, err.Error(), http.StatusBadRequest)
			return
		}
		for _, sp := range specs {
			if err := s.Apply(sp); err != nil {
				http.Error(w, err.Error(), http.StatusBadRequest)
				return
			}
		}
		writeJSON(w, map[string]int64{"version": s.Version()})
	})
	mux.HandleFunc("PUT /admin/registered", func(w http.ResponseWriter, r *http.Request) {
		var req struct {
			Registered bool     `json:"registered"`
			Providers  []string `json:"providers"`
		}
		if err := json.NewDecoder(r.Body).Decode(&req); err != nil {
			http.Error(w, err.Error(), http.StatusBadRequest)
			return
		}
		s.SetRegistered(req.Registered, req.Providers...)
		writeJSON(w, map[string]int64{"version": s.Version()})
	})
	mux.HandleFunc("PUT /admin/status", func(w http.ResponseWriter, r *http.Request) {
		var req struct {
			Code int `json:"code"`
		}
		if err := json.NewDecoder(r.Body).Decode(&req); err != nil {
			http.Error(w, err.Error(), http.StatusBadRequest)
			return
		}
		s.SetStatus(req.Code)
		w.WriteHeader(http.StatusNoContent)
	})
	mux.HandleFunc("GET /admin/received", func(w http.ResponseWriter, _ *http.Request) {
		writeJSON(w, s.Received())
	})
	return mux
}
