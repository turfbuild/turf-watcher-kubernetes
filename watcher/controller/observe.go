package controller

import (
	"encoding/json"
	"fmt"
	"hash/fnv"

	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/apis/meta/v1/unstructured"
	"k8s.io/apimachinery/pkg/runtime"
	"k8s.io/client-go/tools/cache"
)

// What the watcher keeps of an object, and how it gets there.
//
// Every informer runs a transform (SetTransform) that reduces the object it
// receives to a snapshot before the informer stores it or hands it to a
// handler: the name, the resource version, the generation, and digests. Nothing
// else survives. That holds for the metadata-only informers, whose objects
// carry little to begin with, and it is the point for the content informers,
// which have to receive a Secret's data to notice it moved: the digest is taken
// in the transform and the body is dropped there, so it is never in the
// informer's cache, never in the controller's state, and never in a log line.
//
// A digest is 64-bit FNV-1a over canonical JSON (encoding/json sorts map
// keys). It is a change detector, not a commitment: it never leaves the
// process, so nothing outside can test a guess against it, and a collision
// costs one missed signal, which the engine's sweep backstops.

// mfKey names one managedFields entry. The API server keeps one entry per
// (manager, operation, subresource).
type mfKey struct {
	Manager, Operation, Subresource string
}

// mfStamp is what can move on a managedFields entry: its timestamp and the
// field set it owns.
type mfStamp struct {
	Time   int64 // unix seconds; the server records seconds
	Fields uint64
	// Leaves counts the entry's field paths, so classify can tell an entry
	// that only lost fields to another manager from one whose owner wrote.
	Leaves int
}

// observation is the watcher's whole record of one object.
type observation struct {
	ResourceVersion string
	Generation      int64
	Labels          uint64
	Annotations     uint64
	// Content digests everything but metadata and status, for a kind the
	// watcher tracks by content (Config.ContentKinds); 0 otherwise.
	Content  uint64
	Managers map[mfKey]mfStamp
}

// snapshot is the object as an informer stores it: enough metadata to be keyed
// and versioned, and the observation. It implements runtime.Object so a
// transform can return it; nothing serializes it.
type snapshot struct {
	metav1.TypeMeta
	metav1.ObjectMeta
	Obs observation
}

func (s *snapshot) DeepCopyObject() runtime.Object {
	c := *s
	c.ObjectMeta = *s.DeepCopy()
	c.Obs.Managers = make(map[mfKey]mfStamp, len(s.Obs.Managers))
	for k, v := range s.Obs.Managers {
		c.Obs.Managers[k] = v
	}
	return &c
}

// observeMeta digests the metadata every object has.
func observeMeta(m metav1.Object) observation {
	o := observation{
		ResourceVersion: m.GetResourceVersion(),
		Generation:      m.GetGeneration(),
		Labels:          digestMap(m.GetLabels()),
		Annotations:     digestMap(m.GetAnnotations()),
		Managers:        map[mfKey]mfStamp{},
	}
	for _, e := range m.GetManagedFields() {
		var st mfStamp
		if e.Time != nil {
			st.Time = e.Time.Unix()
		}
		if e.FieldsV1 != nil {
			raw := e.FieldsV1.GetRawBytes()
			st.Fields = digestBytes(raw)
			st.Leaves = countLeaves(raw)
		}
		o.Managers[mfKey{e.Manager, string(e.Operation), e.Subresource}] = st
	}
	return o
}

func newSnapshot(m metav1.Object, obs observation) *snapshot {
	return &snapshot{ObjectMeta: metav1.ObjectMeta{
		Name:            m.GetName(),
		Namespace:       m.GetNamespace(),
		UID:             m.GetUID(),
		ResourceVersion: m.GetResourceVersion(),
		Generation:      m.GetGeneration(),
	}, Obs: obs}
}

// metadataTransform is the transform of a metadata-only informer.
func metadataTransform(obj any) (any, error) {
	switch o := obj.(type) {
	case *snapshot, cache.DeletedFinalStateUnknown:
		return obj, nil
	case *metav1.PartialObjectMetadata:
		return newSnapshot(o, observeMeta(o)), nil
	default:
		return nil, fmt.Errorf("metadata informer received a %T", obj)
	}
}

// contentTransform is the transform of a content informer: it digests the
// object's content and drops the object.
func contentTransform(obj any) (any, error) {
	switch o := obj.(type) {
	case *snapshot, cache.DeletedFinalStateUnknown:
		return obj, nil
	case *unstructured.Unstructured:
		obs := observeMeta(o)
		obs.Content = contentDigest(o.Object)
		return newSnapshot(o, obs), nil
	default:
		return nil, fmt.Errorf("content informer received a %T", obj)
	}
}

// contentDigest digests an object's top-level fields other than apiVersion,
// kind, metadata and status: data, binaryData, type and immutable on a
// ConfigMap or Secret, spec on a Service, rules on a Role, subjects and
// roleRef on a binding.
func contentDigest(obj map[string]any) uint64 {
	rest := make(map[string]any, len(obj))
	for k, v := range obj {
		switch k {
		case "apiVersion", "kind", "metadata", "status":
		default:
			rest[k] = v
		}
	}
	return digest(rest)
}

// countLeaves counts the leaf paths of a FieldsV1 set: the empty objects at
// its tips. A set that does not parse counts as 0.
func countLeaves(raw []byte) int {
	var v map[string]any
	if json.Unmarshal(raw, &v) != nil {
		return 0
	}
	var walk func(map[string]any) int
	walk = func(m map[string]any) int {
		n := 0
		for k, c := range m {
			if k == "." {
				n++
				continue
			}
			if cm, ok := c.(map[string]any); ok && len(cm) > 0 {
				n += walk(cm)
			} else {
				n++
			}
		}
		return n
	}
	return walk(v)
}

// digestMap digests labels or annotations, an empty map and an absent one
// alike.
func digestMap(m map[string]string) uint64 {
	if len(m) == 0 {
		return 0
	}
	return digest(m)
}

// digest is the FNV-1a of v's JSON. A value that does not marshal digests to
// a constant, which is safe (nothing the API server sends fails to marshal) and
// keeps an error path from ever carrying content.
func digest(v any) uint64 {
	b, err := json.Marshal(v)
	if err != nil {
		return 1
	}
	return digestBytes(b)
}

func digestBytes(b []byte) uint64 {
	h := fnv.New64a()
	h.Write(b)
	return h.Sum64()
}
