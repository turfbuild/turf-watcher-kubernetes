package signals

import "encoding/json"

// The wire turf.Signals speaks: CloudEvents 1.0 in the JSON format, batch
// mode, with the data of each type below, and JSON answers in snake_case.
// Both sides ignore attributes and fields they do not know.

const (
	specVersion = "1.0"

	// TypeSignal, TypeResync and TypeHeartbeat are the CloudEvents types the
	// watcher sends.
	TypeSignal    = "build.turf.signal"
	TypeResync    = "build.turf.resync"
	TypeHeartbeat = "build.turf.heartbeat"

	// ContentTypeBatch is a post's content type.
	ContentTypeBatch = "application/cloudevents-batch+json"

	// MaxEvents is the most events the engine reads from one post; it counts
	// the rest invalid.
	MaxEvents = 1000
	// MaxResyncs is the most resync events one post may carry.
	MaxResyncs = 16
	// MaxResyncItems is the most items one resync event may carry.
	MaxResyncItems = 1000
	// MaxHeartbeats is the most heartbeat events one post may carry.
	MaxHeartbeats = 16
)

// Event is one CloudEvent as posted.
type Event struct {
	SpecVersion string          `json:"specversion"`
	Type        string          `json:"type"`
	Source      string          `json:"source"`
	ID          string          `json:"id"`
	Time        string          `json:"time,omitempty"`
	Data        json.RawMessage `json:"data"`
}

// SignalData is build.turf.signal's data.
type SignalData struct {
	Provider        string          `json:"provider"`
	Identity        json.RawMessage `json:"identity"`
	Kinds           []string        `json:"kinds"`
	ResourceVersion string          `json:"resource_version,omitempty"`
	Managers        []string        `json:"managers,omitempty"`
	Echo            bool            `json:"echo"`
}

// ResyncData is build.turf.resync's data.
type ResyncData struct {
	Provider string           `json:"provider"`
	Items    []ResyncItemData `json:"items"`
}

// ResyncItemData is one resync item: present with its resource version,
// absent, or uncovered with a reason.
type ResyncItemData struct {
	Identity        json.RawMessage `json:"identity"`
	ResourceVersion string          `json:"resource_version,omitempty"`
	Absent          bool            `json:"absent,omitempty"`
	Uncovered       bool            `json:"uncovered,omitempty"`
	Reason          string          `json:"reason,omitempty"`
}

// HeartbeatData is build.turf.heartbeat's data.
type HeartbeatData struct {
	Provider string `json:"provider"`
}

// AnswerJSON is the answer to a post.
type AnswerJSON struct {
	WatchSetVersion *int64 `json:"watch_set_version,omitempty"`
	Events          struct {
		Received int `json:"received"`
		Invalid  int `json:"invalid"`
		Ignored  int `json:"ignored"`
		Unbound  int `json:"unbound"`
	} `json:"events"`
	Signals struct {
		Accepted   int  `json:"accepted"`
		Unknown    int  `json:"unknown"`
		Invalid    int  `json:"invalid"`
		Marked     int  `json:"marked"`
		Overflowed int  `json:"overflowed"`
		Building   bool `json:"building,omitempty"`
	} `json:"signals"`
	Resync struct {
		Moved      int `json:"moved"`
		Deleted    int `json:"deleted"`
		Recorded   int `json:"recorded"`
		Unknown    int `json:"unknown"`
		Invalid    int `json:"invalid"`
		Overflowed int `json:"overflowed"`
		Uncovered  int `json:"uncovered"`
	} `json:"resync"`
	Heartbeats struct {
		Accepted int `json:"accepted"`
		Invalid  int `json:"invalid"`
	} `json:"heartbeats"`
}

// WatchSetRequest asks for one provider type's watch set, long-polling past
// Version when it is set.
type WatchSetRequest struct {
	Provider  string `json:"provider"`
	Version   *int64 `json:"version,omitempty"`
	CeilingMs int64  `json:"ceiling_ms,omitempty"`
}

// WatchSetJSON is the watch set as the engine answers it.
type WatchSetJSON struct {
	Version  int64           `json:"version"`
	Provider string          `json:"provider"`
	Built    bool            `json:"built"`
	Items    []WatchItemJSON `json:"items"`
	TimedOut bool            `json:"timed_out,omitempty"`
	Capped   bool            `json:"capped,omitempty"`
}

// WatchItemJSON is one watch set item: the identity as a JSON object.
type WatchItemJSON struct {
	Identity        json.RawMessage `json:"identity"`
	ResourceVersion string          `json:"resource_version,omitempty"`
}

// Paths are where a drift source's two handlers live on the engine's ingress.
// With scopes on (the engine's default) each call is scoped by the source's
// own name.
func Paths(source string, scopesOff bool) (post, watchSet string) {
	base := "/turf.Signals/" + source
	if !scopesOff {
		base = "/restate/scope/" + source + "/call" + base
	}
	return base + "/Post", base + "/WatchSet"
}
