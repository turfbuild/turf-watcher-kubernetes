package controller

import (
	"sync"

	"github.com/turfbuild/turf-watcher-kubernetes/watcher"
)

// queue holds the signals waiting to be sent, coalesced by identity, and the
// "resync needed" flag that stands in for whatever it had to drop.
//
// add never blocks and never fails, because it runs on an informer's handler:
// a handler that blocked would stall that informer's whole event stream, and
// the reflector's watch behind it. When the queue is full, a signal for an
// identity it does not already hold is dropped and a resync is asked for
// instead. A resync reports every identity's resource version, which subsumes
// any dropped signal except for its kinds and managers, and those are hints:
// the engine reads the object before it believes anything.
type queue struct {
	mu      sync.Mutex
	max     int
	own     map[string]bool
	pending map[string]*watcher.Signal // by identity JSON
	order   []string                   // first-arrival order of pending's keys

	resync       bool
	resyncReason string
	dropped      int // signals dropped to overflow since the last resync was taken

	wake chan struct{} // capacity 1: a poke, not a count
}

func newQueue(max int, own map[string]bool) *queue {
	return &queue{max: max, own: own, pending: map[string]*watcher.Signal{}, wake: make(chan struct{}, 1)}
}

func (q *queue) poke() {
	select {
	case q.wake <- struct{}{}:
	default:
	}
}

// add folds s into the pending signal for its identity, or queues it.
func (q *queue) add(s watcher.Signal) {
	q.mu.Lock()
	defer q.mu.Unlock()
	if p, ok := q.pending[s.IdentityJSON]; ok {
		*p = q.merge(*p, s)
		q.poke()
		return
	}
	if len(q.pending) >= q.max {
		q.dropped++
		q.requestLocked("queue overflow")
		return
	}
	c := s
	q.pending[s.IdentityJSON] = &c
	q.order = append(q.order, s.IdentityJSON)
	q.poke()
}

// merge coalesces two signals for one identity: the union of their kinds and
// managers, the resource version of the later one, and an echo only if the
// union of managers is still all the provider's own.
func (q *queue) merge(a, b watcher.Signal) watcher.Signal {
	later, earlier := b, a
	if a.ObservedAt.After(b.ObservedAt) {
		later, earlier = a, b
	}
	out := later
	if out.ResourceVersion == "" {
		out.ResourceVersion = earlier.ResourceVersion
	}
	out.Kinds = unionKinds(a.Kinds, b.Kinds)
	out.Managers = unionStrings(a.Managers, b.Managers)
	out.Echo = isEcho(out.Managers, q.own)
	return out
}

// requestResync asks for a resync at the next flush.
func (q *queue) requestResync(reason string) {
	q.mu.Lock()
	defer q.mu.Unlock()
	q.requestLocked(reason)
}

func (q *queue) requestLocked(reason string) {
	if !q.resync {
		q.resync, q.resyncReason = true, reason
	}
	q.poke()
}

// take removes up to n pending signals, oldest first.
func (q *queue) take(n int) []watcher.Signal {
	q.mu.Lock()
	defer q.mu.Unlock()
	if n > len(q.order) {
		n = len(q.order)
	}
	out := make([]watcher.Signal, 0, n)
	for _, k := range q.order[:n] {
		out = append(out, *q.pending[k])
		delete(q.pending, k)
	}
	q.order = append([]string(nil), q.order[n:]...)
	return out
}

// putBack returns a batch that could not be sent, merging with whatever
// arrived for the same identities meanwhile. The batch goes back to the
// front. What no longer fits is dropped for a resync, as in add.
func (q *queue) putBack(batch []watcher.Signal) {
	q.mu.Lock()
	defer q.mu.Unlock()
	var front []string
	for _, s := range batch {
		if p, ok := q.pending[s.IdentityJSON]; ok {
			*p = q.merge(s, *p)
			continue
		}
		if len(q.pending) >= q.max {
			q.dropped++
			q.requestLocked("queue overflow")
			continue
		}
		c := s
		q.pending[s.IdentityJSON] = &c
		front = append(front, s.IdentityJSON)
	}
	q.order = append(front, q.order...)
}

// dropAll discards every pending signal for a resync: the engine has been
// unreachable for longer than the watcher buffers for.
func (q *queue) dropAll(reason string) {
	q.mu.Lock()
	defer q.mu.Unlock()
	q.dropped += len(q.order)
	q.pending, q.order = map[string]*watcher.Signal{}, nil
	q.requestLocked(reason)
}

// clear discards every pending signal and any resync asked for: the engine
// refuses the watcher, and whatever it next accepts starts from a fresh watch
// set and its own resync.
func (q *queue) clear() {
	q.mu.Lock()
	defer q.mu.Unlock()
	q.pending, q.order = map[string]*watcher.Signal{}, nil
	q.resync, q.resyncReason, q.dropped = false, "", 0
}

// takeResync reports whether a resync is due, and why, and clears the flag.
// The caller puts it back with requestResync if the resync then fails.
func (q *queue) takeResync() (bool, string, int) {
	q.mu.Lock()
	defer q.mu.Unlock()
	if !q.resync {
		return false, "", 0
	}
	r, d := q.resyncReason, q.dropped
	q.resync, q.resyncReason, q.dropped = false, "", 0
	return true, r, d
}

func (q *queue) len() int {
	q.mu.Lock()
	defer q.mu.Unlock()
	return len(q.order)
}
