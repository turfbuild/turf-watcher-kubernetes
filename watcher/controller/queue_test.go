package controller

import (
	"reflect"
	"testing"
	"time"

	"github.com/turfbuild/turf-watcher-kubernetes/watcher"
)

var own = map[string]bool{"Terraform": true, "HashiCorp": true}

func sig(id, rv string, at int, kinds []watcher.ChangeKind, managers ...string) watcher.Signal {
	return watcher.Signal{IdentityJSON: id, ResourceVersion: rv, Kinds: kinds, Managers: managers,
		Echo: isEcho(managers, own), ObservedAt: time.Unix(int64(at), 0)}
}

// Many events on one object inside the window become one signal: the latest
// resource version, the union of kinds and managers, and an echo only if the
// union is all the provider's.
func TestQueueCoalesces(t *testing.T) {
	q := newQueue(10, own)
	q.add(sig("a", "1", 1, []watcher.ChangeKind{watcher.Spec}, "Terraform"))
	q.add(sig("b", "7", 2, []watcher.ChangeKind{watcher.Data}))
	q.add(sig("a", "2", 3, []watcher.ChangeKind{watcher.Metadata}, "kubectl-label"))
	q.add(sig("a", "3", 4, []watcher.ChangeKind{watcher.Spec}, "Terraform"))
	got := q.take(10)
	if len(got) != 2 {
		t.Fatalf("took %d signals, want 2: %+v", len(got), got)
	}
	a := got[0]
	if a.IdentityJSON != "a" || a.ResourceVersion != "3" {
		t.Errorf("first = %s@%s, want a@3 (arrival order, latest version)", a.IdentityJSON, a.ResourceVersion)
	}
	if !reflect.DeepEqual(a.Kinds, []watcher.ChangeKind{watcher.Metadata, watcher.Spec}) {
		t.Errorf("kinds = %v", a.Kinds)
	}
	if !reflect.DeepEqual(a.Managers, []string{"Terraform", "kubectl-label"}) || a.Echo {
		t.Errorf("managers = %v echo = %v; want the union and no echo", a.Managers, a.Echo)
	}
	if q.len() != 0 {
		t.Errorf("queue not drained")
	}
}

func TestQueueEchoSurvivesCoalescing(t *testing.T) {
	q := newQueue(10, own)
	q.add(sig("a", "1", 1, []watcher.ChangeKind{watcher.Spec}, "Terraform"))
	q.add(sig("a", "2", 2, []watcher.ChangeKind{watcher.Metadata}, "HashiCorp"))
	if got := q.take(1)[0]; !got.Echo {
		t.Errorf("echo lost: %+v", got)
	}
}

// A full queue never blocks: a new identity is dropped and a resync asked for;
// an identity already queued still coalesces.
func TestQueueOverflowDropsToResync(t *testing.T) {
	q := newQueue(2, own)
	q.add(sig("a", "1", 1, []watcher.ChangeKind{watcher.Spec}))
	q.add(sig("b", "1", 1, []watcher.ChangeKind{watcher.Spec}))
	if due, _, _ := q.takeResync(); due {
		t.Fatal("resync due before overflow")
	}
	q.add(sig("c", "1", 1, []watcher.ChangeKind{watcher.Spec}))
	q.add(sig("a", "2", 2, []watcher.ChangeKind{watcher.Metadata}))
	due, reason, dropped := q.takeResync()
	if !due || reason != "queue overflow" || dropped != 1 {
		t.Errorf("takeResync = %v %q %d; want true, overflow, 1", due, reason, dropped)
	}
	got := q.take(10)
	if len(got) != 2 || got[0].ResourceVersion != "2" {
		t.Errorf("after overflow: %+v", got)
	}
	if due, _, _ := q.takeResync(); due {
		t.Error("takeResync did not clear the flag")
	}
}

// A failed batch goes back to the front, merged with what arrived meanwhile,
// keeping the later resource version.
func TestQueuePutBack(t *testing.T) {
	q := newQueue(10, own)
	q.add(sig("a", "1", 1, []watcher.ChangeKind{watcher.Spec}))
	q.add(sig("b", "1", 1, []watcher.ChangeKind{watcher.Spec}))
	batch := q.take(10)
	q.add(sig("c", "1", 3, []watcher.ChangeKind{watcher.Data}))
	q.add(sig("a", "5", 3, []watcher.ChangeKind{watcher.Metadata}))
	q.putBack(batch)
	got := q.take(10)
	var ids []string
	for _, s := range got {
		ids = append(ids, s.IdentityJSON+"@"+s.ResourceVersion)
	}
	if !reflect.DeepEqual(ids, []string{"b@1", "c@1", "a@5"}) {
		t.Errorf("order after putBack = %v", ids)
	}
	if !reflect.DeepEqual(got[2].Kinds, []watcher.ChangeKind{watcher.Metadata, watcher.Spec}) {
		t.Errorf("merged kinds = %v", got[2].Kinds)
	}
}

func TestQueueDropAll(t *testing.T) {
	q := newQueue(10, own)
	q.add(sig("a", "1", 1, []watcher.ChangeKind{watcher.Spec}))
	q.dropAll("engine outage")
	if q.len() != 0 {
		t.Error("dropAll left signals")
	}
	if due, reason, dropped := q.takeResync(); !due || reason != "engine outage" || dropped != 1 {
		t.Errorf("takeResync = %v %q %d", due, reason, dropped)
	}
}
