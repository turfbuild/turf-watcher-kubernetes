// Package watcher is the vocabulary between Turf watcher for Kubernetes and
// the Turf engine's turf.Signals endpoint: the watch set the engine serves for
// a drift source, and the signals, resyncs and heartbeats the watcher posts
// back.
//
// The watcher is read-only and dials out. It holds no state the engine needs:
// it is told what to watch (WatchSet), reports that something moved (Signal),
// and says so explicitly whenever it may have missed a move (Resync).
// Everything it sends is metadata. An object's body never leaves the process,
// and a Secret's never leaves the informer: the controller reduces every
// object to its metadata and digests before it is stored
// (controller/observe.go).
//
// Engine is the seam: the controller is written against it, and package
// signals implements it over HTTP. Package signalstest is an in-memory
// endpoint for tests.
package watcher

import (
	"context"
	"errors"
	"regexp"
	"time"
)

// Engine is what a controller needs from the engine, for one drift source.
// Every call names a provider type: one source may be watched for several
// (hashicorp/kubernetes, hashicorp/helm), one controller each.
type Engine interface {
	// WatchSet reads the source's watch set for a provider type. A negative
	// since asks for it at once. Otherwise the call long-polls: it answers
	// when the source's version is no longer since, or when the engine's
	// ceiling fires (TimedOut, the set unchanged), or when ctx ends. A set
	// that is not Built is not an empty one: see WatchSet.Built.
	WatchSet(ctx context.Context, provider string, since int64) (WatchSet, error)
	// Post sends one batch and answers the engine's counts, summed over the
	// posts the batch took: an implementation splits a batch that exceeds
	// what one post may carry. An error part-way leaves the earlier posts
	// delivered; resending them is harmless, since every event is a hint the
	// engine checks.
	Post(ctx context.Context, b Batch) (Answer, error)
}

// ErrNotRegistered is the engine's 404: the drift source is not registered,
// is not registered for the provider type asked about, or was removed.
var ErrNotRegistered = errors.New("the drift source is not registered at the engine")

// ErrUnauthorized is a 401 or 403, from the engine or from a proxy in front
// of it: the watcher's token was missing, expired or refused.
var ErrUnauthorized = errors.New("the engine refused the watcher's credentials")

// WatchSet is the engine's list of what one provider type's workspaces manage
// through this drift source, versioned so the watcher can long-poll for the
// next one.
type WatchSet struct {
	// Version is the drift source's counter, the same one every post's answer
	// carries. It moves for any change to the source, so it can move without
	// this provider type's items changing.
	Version int64
	// Provider is the provider type as the engine spells it (canonical, such
	// as registry.opentofu.org/hashicorp/kubernetes). The watcher echoes it in
	// every event.
	Provider string
	Items    []WatchItem
	// Built is false until every workspace's identity table has been read
	// once. Items is then incomplete because something has not been read yet,
	// not because nothing is managed.
	Built bool
	// TimedOut: a long poll reached its ceiling with nothing moved.
	TimedOut bool
	// Capped: the engine held too many long polls and answered at once; wait
	// a little before asking again.
	Capped bool
}

// WatchItem is one managed object's resource identity, as the engine serves
// it. IdentityJSON is the JSON object exactly as the engine sent it: the
// watcher echoes it in every signal and resync item and never rebuilds it
// from the live object, so the engine's exact match holds.
type WatchItem struct {
	IdentityJSON string
	// ResourceVersion is the last resource version reported for the object,
	// or empty. The watcher does not rely on it: a watch set change is always
	// followed by a resync, and the engine compares.
	ResourceVersion string
}

// ChangeKind says what moved on an object. A signal carries one or more.
type ChangeKind string

const (
	// Deleted: the object is gone.
	Deleted ChangeKind = "deleted"
	// Created: an identity the watcher had seen absent now exists.
	Created ChangeKind = "created"
	// Spec: metadata.generation moved.
	Spec ChangeKind = "spec"
	// Metadata: labels or annotations moved.
	Metadata ChangeKind = "metadata"
	// Data: the content moved on an object whose kind keeps no generation
	// (ConfigMap, Secret, Service, RBAC): detected by a digest of everything
	// but metadata and status, computed in-process and never sent.
	Data ChangeKind = "data"
)

// Signal is one watched object that moved. Metadata only.
type Signal struct {
	// IdentityJSON is the watch set's identity, verbatim.
	IdentityJSON string
	// Kinds is the union of what moved over the coalescing window, sorted.
	Kinds []ChangeKind
	// ResourceVersion is the latest seen. Empty only for a deletion the
	// watcher learned of by relisting, when the final object is unknown.
	ResourceVersion string
	// Managers are the field managers whose managedFields entries moved:
	// the entry is new, or its fields or timestamp changed. Entries on the
	// status subresource are left out. Sorted, distinct.
	Managers []string
	// Echo: every manager that moved is one of the provider's own, so this
	// is most likely the engine's own apply coming back.
	Echo bool
	// ObservedAt is when the watcher saw the latest event folded into this
	// signal.
	ObservedAt time.Time
}

// ResyncItem is one watch set identity as the watcher sees it at resync time.
type ResyncItem struct {
	IdentityJSON    string
	ResourceVersion string
	// Absent: the object does not exist, or its kind is not served.
	Absent bool
	// Uncovered: the watcher cannot see this identity right now (its kind is
	// forbidden to it, its watch has not synced, or the identity does not
	// parse). Neither present nor absent; the engine counts it and dirties
	// nothing on its account.
	Uncovered bool
	// Reason says why an item is uncovered or why its kind is absent.
	Reason string
}

// Resync is the whole watch set as the watcher saw it at ObservedAt. An empty
// one is still sent: it is also the watcher's word that it looked again.
type Resync struct {
	Items      []ResyncItem
	ObservedAt time.Time
}

// Batch is what a controller posts at once, for one provider type: signals,
// then a resync, then a heartbeat, in that order, so a resync's resource
// versions are never older than a signal that precedes it in the same post.
type Batch struct {
	// Provider is the provider type: the engine's spelling once a watch set
	// has been read, the configured one before.
	Provider string
	Signals  []Signal
	// Resync, when not nil, reports the whole watch set.
	Resync *Resync
	// Heartbeat says the watcher is alive and watching this provider type.
	Heartbeat bool
	// HeartbeatAt is the heartbeat's time; zero means now.
	HeartbeatAt time.Time
}

// Answer is the engine's account of a batch, summed over the posts it took.
type Answer struct {
	// WatchSetVersion is the source's version as the last post found it; a
	// watcher holding another re-reads its watch set. HasVersion is false
	// when no answer carried one.
	WatchSetVersion int64
	HasVersion      bool

	Events     EventCounts
	Signals    SignalCounts
	Resync     ResyncCounts
	Heartbeats HeartbeatCounts

	// Sent is what the batch went out as.
	Sent SentCounts
}

// EventCounts is what happened to the envelopes, before any per-type count.
type EventCounts struct {
	Received int
	// Invalid: malformed, a source other than the URL's, or past a per-post
	// bound.
	Invalid int
	// Ignored: a type the engine does not know.
	Ignored int
	// Unbound: a provider type no workspace binds to this source yet.
	Unbound int
}

// SignalCounts is the engine's account of the signals.
type SignalCounts struct {
	// Accepted: some workspace manages the object. Unknown: none does, which
	// is normal for a moment after a watch set change. Invalid: the identity
	// does not parse, or the provider type is not one the source covers.
	Accepted, Unknown, Invalid int
	// Marked and Overflowed are summed over the workspaces that took a
	// signal.
	Marked, Overflowed int
	// Building: some workspace had no identity table yet and was sent
	// nothing. The signals are to be sent again once the watch set moves.
	Building bool
}

// ResyncCounts is the engine's account of the resync items.
type ResyncCounts struct {
	Moved, Deleted, Recorded, Unknown, Invalid, Overflowed, Uncovered int
}

// HeartbeatCounts is the engine's account of the heartbeats.
type HeartbeatCounts struct {
	Accepted, Invalid int
}

// SentCounts counts the events and posts a batch went out as.
type SentCounts struct {
	Posts, Signals, Resyncs, ResyncItems, Heartbeats int
}

// Add sums another answer into a, keeping the later version.
func (a *Answer) Add(b Answer) {
	if b.HasVersion {
		a.WatchSetVersion, a.HasVersion = b.WatchSetVersion, true
	}
	a.Events.Received += b.Events.Received
	a.Events.Invalid += b.Events.Invalid
	a.Events.Ignored += b.Events.Ignored
	a.Events.Unbound += b.Events.Unbound
	a.Signals.Accepted += b.Signals.Accepted
	a.Signals.Unknown += b.Signals.Unknown
	a.Signals.Invalid += b.Signals.Invalid
	a.Signals.Marked += b.Signals.Marked
	a.Signals.Overflowed += b.Signals.Overflowed
	a.Signals.Building = a.Signals.Building || b.Signals.Building
	a.Resync.Moved += b.Resync.Moved
	a.Resync.Deleted += b.Resync.Deleted
	a.Resync.Recorded += b.Resync.Recorded
	a.Resync.Unknown += b.Resync.Unknown
	a.Resync.Invalid += b.Resync.Invalid
	a.Resync.Overflowed += b.Resync.Overflowed
	a.Resync.Uncovered += b.Resync.Uncovered
	a.Heartbeats.Accepted += b.Heartbeats.Accepted
	a.Heartbeats.Invalid += b.Heartbeats.Invalid
	a.Sent.Posts += b.Sent.Posts
	a.Sent.Signals += b.Sent.Signals
	a.Sent.Resyncs += b.Sent.Resyncs
	a.Sent.ResyncItems += b.Sent.ResyncItems
	a.Sent.Heartbeats += b.Sent.Heartbeats
}

// SourceNamePattern is what a drift source may be called: lower-case letters,
// digits and '-', starting and ending with a letter or digit, at most 36
// characters. The name is a path segment of the endpoint's URL and, on an
// engine that scopes, a scope.
const SourceNamePattern = `^[a-z0-9]([a-z0-9-]{0,34}[a-z0-9])?$`

var sourceName = regexp.MustCompile(SourceNamePattern)

// ValidSourceName reports whether name matches SourceNamePattern.
func ValidSourceName(name string) bool { return sourceName.MatchString(name) }
