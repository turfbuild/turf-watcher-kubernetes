package controller

import (
	"sort"

	"github.com/turfbuild/turf-watcher-kubernetes/watcher"
)

// statusSubresource is left out of the managers a signal names: an entry on
// it records a status writer (the controller-manager, an operator), which
// cannot have moved the generation, the labels, the annotations or the
// content. Keeping it would make every change to a Deployment that rolled out
// look like a change by kube-controller-manager, and nothing would ever be an
// echo. An entry on another subresource (scale) is kept: `kubectl scale`
// writes through it.
const statusSubresource = "status"

// classify says what moved between two observations of one object, and which
// field managers moved it. No kinds means nothing a signal is for moved: a
// status-only update, or one that touched only metadata the watcher does not
// report (finalizers, owner references).
//
// content says whether the object's kind is tracked by content digest. A kind
// that is not, and whose objects keep no generation (the server leaves
// metadata.generation at 0), has no way to show a spec change through
// metadata alone; for those a move of any non-status managedFields entry,
// with labels and annotations unchanged, is reported as DATA. It is coarser
// than a digest (a write that changes only finalizers counts), and it is what
// keeps an unlisted kind from going silently unwatched.
func classify(prev, next observation, content bool) (kinds []watcher.ChangeKind, managers []string) {
	if prev.ResourceVersion == next.ResourceVersion {
		return nil, nil
	}
	managers = movedManagers(prev.Managers, next.Managers)
	if prev.Generation != next.Generation {
		kinds = append(kinds, watcher.Spec)
	}
	if prev.Labels != next.Labels || prev.Annotations != next.Annotations {
		kinds = append(kinds, watcher.Metadata)
	}
	switch {
	case content && prev.Content != next.Content:
		kinds = append(kinds, watcher.Data)
	case !content && next.Generation == 0 && len(kinds) == 0 && len(managers) > 0:
		kinds = append(kinds, watcher.Data)
	}
	if len(kinds) == 0 {
		return nil, nil
	}
	return kinds, managers
}

// movedManagers names the managers that wrote between prev and next, status
// entries aside: an entry that is new, whose timestamp moved, or whose field
// set changed without shrinking. An entry that only shrank with its timestamp
// unchanged names nobody, and neither does a removed one: the server took
// those fields from it and gave them to whoever did write (a `kubectl scale`
// takes spec.replicas from Terraform's apply entry, and Terraform did not
// write). Sorted and distinct.
func movedManagers(prev, next map[mfKey]mfStamp) []string {
	set := map[string]bool{}
	for k, st := range next {
		if k.Subresource == statusSubresource {
			continue
		}
		old, ok := prev[k]
		switch {
		case !ok, old.Time != st.Time:
			set[k.Manager] = true
		case old.Fields != st.Fields && st.Leaves >= old.Leaves:
			set[k.Manager] = true
		}
	}
	return sortedKeys(set)
}

// isEcho says whether every manager that moved is one of the provider's own.
// Nobody moving (a deletion, or managedFields disabled) is not an echo.
func isEcho(managers []string, own map[string]bool) bool {
	if len(managers) == 0 {
		return false
	}
	for _, m := range managers {
		if !own[m] {
			return false
		}
	}
	return true
}

func sortedKeys(set map[string]bool) []string {
	if len(set) == 0 {
		return nil
	}
	out := make([]string, 0, len(set))
	for k := range set {
		out = append(out, k)
	}
	sort.Strings(out)
	return out
}

// unionKinds and unionStrings merge two sorted lists into a sorted, distinct
// one.
func unionKinds(a, b []watcher.ChangeKind) []watcher.ChangeKind {
	set := map[string]bool{}
	for _, k := range a {
		set[string(k)] = true
	}
	for _, k := range b {
		set[string(k)] = true
	}
	var out []watcher.ChangeKind
	for _, k := range sortedKeys(set) {
		out = append(out, watcher.ChangeKind(k))
	}
	return out
}

func unionStrings(a, b []string) []string {
	set := map[string]bool{}
	for _, s := range a {
		set[s] = true
	}
	for _, s := range b {
		set[s] = true
	}
	return sortedKeys(set)
}
