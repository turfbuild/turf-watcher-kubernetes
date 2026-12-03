// Package signals is the watcher's client of the Turf engine's turf.Signals
// endpoint: plain HTTP and JSON, one drift source per client.
//
// Two handlers, both POST, under the engine's ingress:
//
//   - Post takes a CloudEvents batch (application/cloudevents-batch+json) of
//     signals, resyncs and heartbeats, and answers the engine's counts and the
//     source's watch set version;
//   - WatchSet takes {provider, version?, ceiling_ms?} and answers the watch
//     set for that provider type, at once or by long poll.
//
// With scopes on (the engine's default) both live under
// /restate/scope/<source>/call/turf.Signals/<source>/; with scopes off under
// /turf.Signals/<source>/ (Paths).
//
// Authentication is a bearer token read from a file on every request, so a
// projected service account token the kubelet rotates is picked up without a
// restart. No file, no header.
package signals

import (
	"bytes"
	"context"
	"crypto/rand"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net"
	"net/http"
	"net/url"
	"os"
	"path/filepath"
	"strconv"
	"strings"
	"sync/atomic"
	"time"

	"github.com/turfbuild/turf-watcher-kubernetes/watcher"
)

// Config configures a Client.
type Config struct {
	// URL is the engine's ingress: http(s)://host[:port][/prefix], or
	// unix:/absolute/socket/path for an engine on the same host.
	URL string
	// Source is the drift source this watcher feeds, as registered.
	Source string
	// ScopesOff addresses an engine run with scopes off.
	ScopesOff bool
	// TokenFile, when set, holds the bearer token. It is read again on every
	// request; a request fails if it cannot be read.
	TokenFile string
	// Ceiling is how long a watch set long poll may wait at the engine before
	// it answers unchanged; zero takes the engine's default (30 s). The engine
	// caps it at 5 minutes.
	Ceiling time.Duration
	// CallTimeout bounds every post. Zero is 30 s. A long poll is bounded by
	// its ceiling and its context instead.
	CallTimeout time.Duration
	// UserAgent is sent on every request.
	UserAgent string
	// Limits bound one post. Zero fields, and any above the engine's own
	// bounds, take the engine's.
	Limits Limits
}

// Limits bound what one post carries; a batch over them is split.
type Limits struct {
	Events, Resyncs, ResyncItems, Heartbeats int
}

func (l Limits) withDefaults() Limits {
	clamp := func(v *int, max int) {
		if *v <= 0 || *v > max {
			*v = max
		}
	}
	clamp(&l.Events, MaxEvents)
	clamp(&l.Resyncs, MaxResyncs)
	clamp(&l.ResyncItems, MaxResyncItems)
	clamp(&l.Heartbeats, MaxHeartbeats)
	return l
}

// defaultCeiling and maxCeiling are the engine's long poll ceiling when none
// is asked for, and the most it grants.
const (
	defaultCeiling = 30 * time.Second
	maxCeiling     = 5 * time.Minute
)

// Client is a watcher.Engine for one drift source. It is safe for concurrent
// use: one client serves every provider type's controller.
type Client struct {
	cfg          Config
	http         *http.Client
	base         string
	post, wsPath string
	instance     string
	seq          atomic.Uint64
}

var _ watcher.Engine = (*Client)(nil)

// New validates cfg and builds the client.
func New(cfg Config) (*Client, error) {
	if !watcher.ValidSourceName(cfg.Source) {
		return nil, fmt.Errorf("drift source %q: want lower-case letters, digits and '-', at most 36, starting and ending with a letter or digit", cfg.Source)
	}
	hc, base, err := httpClient(cfg.URL)
	if err != nil {
		return nil, err
	}
	if cfg.CallTimeout <= 0 {
		cfg.CallTimeout = 30 * time.Second
	}
	cfg.Limits = cfg.Limits.withDefaults()
	var b [8]byte
	if _, err := rand.Read(b[:]); err != nil {
		return nil, err
	}
	c := &Client{cfg: cfg, http: hc, base: base, instance: hex.EncodeToString(b[:])}
	c.post, c.wsPath = Paths(cfg.Source, cfg.ScopesOff)
	return c, nil
}

// WatchSet reads one provider type's watch set; see watcher.Engine.
func (c *Client) WatchSet(ctx context.Context, provider string, since int64) (watcher.WatchSet, error) {
	req := WatchSetRequest{Provider: provider}
	// A snapshot is bounded like a post; a long poll by its ceiling as the
	// engine applies it, plus as much again for the round trip, so a
	// connection that died silently cannot hold it forever.
	bound := c.cfg.CallTimeout
	if since >= 0 {
		req.Version = &since
		req.CeilingMs = c.cfg.Ceiling.Milliseconds()
		ceiling := c.cfg.Ceiling
		if ceiling <= 0 {
			ceiling = defaultCeiling
		}
		bound += min(ceiling, maxCeiling)
	}
	body, err := json.Marshal(req)
	if err != nil {
		return watcher.WatchSet{}, err
	}
	ctx, cancel := context.WithTimeout(ctx, bound)
	defer cancel()
	var out WatchSetJSON
	if err := c.do(ctx, "WatchSet", c.wsPath, "application/json", body, &out); err != nil {
		return watcher.WatchSet{}, err
	}
	ws := watcher.WatchSet{Version: out.Version, Provider: out.Provider, Built: out.Built,
		TimedOut: out.TimedOut, Capped: out.Capped, Items: make([]watcher.WatchItem, 0, len(out.Items))}
	for _, it := range out.Items {
		id := bytes.TrimSpace(it.Identity)
		if len(id) == 0 || id[0] != '{' {
			return watcher.WatchSet{}, fmt.Errorf("turf.Signals/WatchSet: an item's identity is not a JSON object: %s", truncate(string(id)))
		}
		ws.Items = append(ws.Items, watcher.WatchItem{IdentityJSON: string(id), ResourceVersion: it.ResourceVersion})
	}
	return ws, nil
}

// Post sends a batch, split across as many posts as the limits require, in
// order: signals, then the resync, then the heartbeat.
func (c *Client) Post(ctx context.Context, b watcher.Batch) (watcher.Answer, error) {
	events, err := c.events(b)
	if err != nil {
		return watcher.Answer{}, err
	}
	var total watcher.Answer
	for _, p := range c.split(events) {
		body, err := json.Marshal(p.events)
		if err != nil {
			return total, err
		}
		var out AnswerJSON
		callCtx, cancel := context.WithTimeout(ctx, c.cfg.CallTimeout)
		err = c.do(callCtx, "Post", c.post, ContentTypeBatch, body, &out)
		cancel()
		if err != nil {
			return total, err
		}
		a := toAnswer(out)
		a.Sent = p.sent
		a.Sent.Posts = 1
		total.Add(a)
	}
	return total, nil
}

// typedEvent is an event with what it counts toward, for splitting.
type typedEvent struct {
	ev    Event
	typ   string
	items int
}

type post struct {
	events []Event
	sent   watcher.SentCounts
}

// events turns a batch into CloudEvents, a resync into as many events as its
// items need.
func (c *Client) events(b watcher.Batch) ([]typedEvent, error) {
	if b.Provider == "" {
		return nil, errors.New("a batch names its provider type")
	}
	var out []typedEvent
	add := func(typ string, at time.Time, data any, items int) error {
		raw, err := json.Marshal(data)
		if err != nil {
			return err
		}
		ev := Event{SpecVersion: specVersion, Type: typ, Source: c.cfg.Source, ID: c.nextID(), Data: raw}
		if !at.IsZero() {
			ev.Time = at.UTC().Format(time.RFC3339Nano)
		}
		out = append(out, typedEvent{ev: ev, typ: typ, items: items})
		return nil
	}
	for _, s := range b.Signals {
		id, err := identity(s.IdentityJSON)
		if err != nil {
			return nil, err
		}
		d := SignalData{Provider: b.Provider, Identity: id, Kinds: make([]string, 0, len(s.Kinds)),
			ResourceVersion: s.ResourceVersion, Managers: s.Managers, Echo: s.Echo}
		for _, k := range s.Kinds {
			d.Kinds = append(d.Kinds, string(k))
		}
		if err := add(TypeSignal, s.ObservedAt, d, 0); err != nil {
			return nil, err
		}
	}
	if b.Resync != nil {
		items := b.Resync.Items
		for start := 0; start == 0 || start < len(items); start += c.cfg.Limits.ResyncItems {
			end := min(start+c.cfg.Limits.ResyncItems, len(items))
			d := ResyncData{Provider: b.Provider, Items: make([]ResyncItemData, 0, end-start)}
			for _, it := range items[start:end] {
				id, err := identity(it.IdentityJSON)
				if err != nil {
					return nil, err
				}
				d.Items = append(d.Items, ResyncItemData{Identity: id, ResourceVersion: it.ResourceVersion,
					Absent: it.Absent, Uncovered: it.Uncovered, Reason: it.Reason})
			}
			if err := add(TypeResync, b.Resync.ObservedAt, d, end-start); err != nil {
				return nil, err
			}
			if end == len(items) {
				break
			}
		}
	}
	if b.Heartbeat {
		at := b.HeartbeatAt
		if at.IsZero() {
			at = time.Now()
		}
		if err := add(TypeHeartbeat, at, HeartbeatData{Provider: b.Provider}, 0); err != nil {
			return nil, err
		}
	}
	return out, nil
}

// split packs events into posts within the limits, keeping their order.
func (c *Client) split(events []typedEvent) []post {
	l := c.cfg.Limits
	var out []post
	var cur post
	flush := func() {
		if len(cur.events) > 0 {
			out = append(out, cur)
		}
		cur = post{}
	}
	for _, e := range events {
		full := len(cur.events) == l.Events ||
			(e.typ == TypeResync && cur.sent.Resyncs == l.Resyncs) ||
			(e.typ == TypeHeartbeat && cur.sent.Heartbeats == l.Heartbeats)
		if full {
			flush()
		}
		cur.events = append(cur.events, e.ev)
		switch e.typ {
		case TypeSignal:
			cur.sent.Signals++
		case TypeResync:
			cur.sent.Resyncs++
			cur.sent.ResyncItems += e.items
		case TypeHeartbeat:
			cur.sent.Heartbeats++
		}
	}
	flush()
	return out
}

// nextID is an event id unique per source: this client's random instance id
// and a counter.
func (c *Client) nextID() string {
	return c.instance + "-" + strconv.FormatUint(c.seq.Add(1), 10)
}

// identity is a watch set identity as the event's JSON object, its bytes as
// the engine served them.
func identity(s string) (json.RawMessage, error) {
	raw := bytes.TrimSpace([]byte(s))
	if len(raw) == 0 || raw[0] != '{' || !json.Valid(raw) {
		return nil, fmt.Errorf("identity %s is not a JSON object", truncate(s))
	}
	return raw, nil
}

func toAnswer(o AnswerJSON) watcher.Answer {
	a := watcher.Answer{
		Events:     watcher.EventCounts{Received: o.Events.Received, Invalid: o.Events.Invalid, Ignored: o.Events.Ignored, Unbound: o.Events.Unbound},
		Signals:    watcher.SignalCounts{Accepted: o.Signals.Accepted, Unknown: o.Signals.Unknown, Invalid: o.Signals.Invalid, Marked: o.Signals.Marked, Overflowed: o.Signals.Overflowed, Building: o.Signals.Building},
		Resync:     watcher.ResyncCounts{Moved: o.Resync.Moved, Deleted: o.Resync.Deleted, Recorded: o.Resync.Recorded, Unknown: o.Resync.Unknown, Invalid: o.Resync.Invalid, Overflowed: o.Resync.Overflowed, Uncovered: o.Resync.Uncovered},
		Heartbeats: watcher.HeartbeatCounts{Accepted: o.Heartbeats.Accepted, Invalid: o.Heartbeats.Invalid},
	}
	if o.WatchSetVersion != nil {
		a.WatchSetVersion, a.HasVersion = *o.WatchSetVersion, true
	}
	return a
}

// do posts body to path and decodes the answer into out.
func (c *Client) do(ctx context.Context, handler, path, contentType string, body []byte, out any) error {
	req, err := http.NewRequestWithContext(ctx, http.MethodPost, c.base+path, bytes.NewReader(body))
	if err != nil {
		return err
	}
	req.Header.Set("Content-Type", contentType)
	req.Header.Set("Accept", "application/json")
	if c.cfg.UserAgent != "" {
		req.Header.Set("User-Agent", c.cfg.UserAgent)
	}
	if c.cfg.TokenFile != "" {
		tok, err := os.ReadFile(c.cfg.TokenFile)
		if err != nil {
			return fmt.Errorf("reading the token file: %w", err)
		}
		if t := strings.TrimSpace(string(tok)); t != "" {
			req.Header.Set("Authorization", "Bearer "+t)
		}
	}
	res, err := c.http.Do(req)
	if err != nil {
		return err
	}
	defer func() { _ = res.Body.Close() }()
	b, err := io.ReadAll(io.LimitReader(res.Body, 64<<20))
	if err != nil {
		return err
	}
	if res.StatusCode != http.StatusOK {
		// The engine's message, never a request body: requests hold no object
		// content in the first place.
		return &StatusError{Handler: handler, Code: res.StatusCode, Message: truncate(strings.TrimSpace(string(b)))}
	}
	if err := json.Unmarshal(b, out); err != nil {
		return fmt.Errorf("turf.Signals/%s: the answer does not decode: %v", handler, err)
	}
	return nil
}

// StatusError is a non-200 answer. It unwraps to watcher.ErrNotRegistered for
// a 404 and watcher.ErrUnauthorized for a 401 or 403.
type StatusError struct {
	Handler string
	Code    int
	Message string
}

func (e *StatusError) Error() string {
	return fmt.Sprintf("turf.Signals/%s: HTTP %d: %s", e.Handler, e.Code, e.Message)
}

func (e *StatusError) Unwrap() error {
	switch e.Code {
	case http.StatusNotFound:
		return watcher.ErrNotRegistered
	case http.StatusUnauthorized, http.StatusForbidden:
		return watcher.ErrUnauthorized
	}
	return nil
}

func truncate(s string) string {
	if len(s) > 512 {
		return s[:512] + "…"
	}
	return s
}

// httpClient reads the engine's address: an http(s) URL is used as it is,
// unix:<absolute path> dials that socket.
func httpClient(addr string) (*http.Client, string, error) {
	if addr == "" {
		return nil, "", errors.New("no engine URL")
	}
	if p, ok := strings.CutPrefix(addr, "unix:"); ok {
		if !filepath.IsAbs(p) {
			return nil, "", fmt.Errorf("engine URL %q: a socket path must be absolute", addr)
		}
		p = filepath.Clean(p)
		tr := &http.Transport{
			DialContext: func(ctx context.Context, _, _ string) (net.Conn, error) {
				var d net.Dialer
				return d.DialContext(ctx, "unix", p)
			},
			MaxIdleConns:    10,
			IdleConnTimeout: 90 * time.Second,
		}
		return &http.Client{Transport: tr}, "http://localhost", nil
	}
	u, err := url.Parse(addr)
	if err != nil || (u.Scheme != "http" && u.Scheme != "https") || u.Host == "" {
		return nil, "", fmt.Errorf("engine URL %q: want http(s)://host[:port] or unix:/absolute/socket/path", addr)
	}
	return &http.Client{Transport: http.DefaultTransport.(*http.Transport).Clone()}, strings.TrimSuffix(addr, "/"), nil
}
