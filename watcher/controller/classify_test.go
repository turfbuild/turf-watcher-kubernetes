package controller

import (
	"reflect"
	"testing"

	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/apis/meta/v1/unstructured"

	"github.com/turfbuild/turf-watcher-kubernetes/watcher"
)

func mfe(manager, op, sub string, t int64, fields string) metav1.ManagedFieldsEntry {
	tm := metav1.Unix(t, 0)
	return metav1.ManagedFieldsEntry{
		Manager: manager, Operation: metav1.ManagedFieldsOperationType(op), Subresource: sub,
		Time: &tm, FieldsType: "FieldsV1", FieldsV1: metav1.NewFieldsV1(fields),
	}
}

func om(rv string, gen int64, labels, ann map[string]string, mf ...metav1.ManagedFieldsEntry) *metav1.ObjectMeta {
	return &metav1.ObjectMeta{Name: "x", ResourceVersion: rv, Generation: gen, Labels: labels, Annotations: ann, ManagedFields: mf}
}

func TestClassify(t *testing.T) {
	tfSpec := mfe("Terraform", "Apply", "", 100, `{"f:spec":{"f:replicas":{},"f:template":{}}}`)
	tfSpecLater := mfe("Terraform", "Apply", "", 200, `{"f:spec":{"f:replicas":{},"f:template":{}}}`)
	kcmStatus := mfe("kube-controller-manager", "Update", "status", 100, `{"f:status":{}}`)
	kcmStatusLater := mfe("kube-controller-manager", "Update", "status", 300, `{"f:status":{"f:readyReplicas":{}}}`)
	kubectlLabel := mfe("kubectl-label", "Update", "", 400, `{"f:metadata":{"f:labels":{"f:team":{}}}}`)
	kubectlScale := mfe("kubectl", "Update", "scale", 500, `{"f:spec":{"f:replicas":{}}}`)

	base := observeMeta(om("1", 1, map[string]string{"app": "a"}, nil, tfSpec, kcmStatus))
	cases := []struct {
		name     string
		next     *metav1.ObjectMeta
		content  bool
		kinds    []watcher.ChangeKind
		managers []string
		echo     bool
	}{
		{name: "same resource version", next: om("1", 2, nil, nil)},
		{name: "status only: nothing",
			next: om("2", 1, map[string]string{"app": "a"}, nil, tfSpec, kcmStatusLater)},
		{name: "spec by the provider: an echo",
			next:  om("2", 2, map[string]string{"app": "a"}, nil, tfSpecLater, kcmStatusLater),
			kinds: []watcher.ChangeKind{watcher.Spec}, managers: []string{"Terraform"}, echo: true},
		{name: "scale through the subresource: not an echo",
			next:  om("2", 2, map[string]string{"app": "a"}, nil, tfSpec, kcmStatus, kubectlScale),
			kinds: []watcher.ChangeKind{watcher.Spec}, managers: []string{"kubectl"}},
		{name: "scale takes replicas from the provider's entry: the provider did not write",
			next: om("2", 2, map[string]string{"app": "a"}, nil,
				mfe("Terraform", "Apply", "", 100, `{"f:spec":{"f:template":{}}}`), kcmStatus, kubectlScale),
			kinds: []watcher.ChangeKind{watcher.Spec}, managers: []string{"kubectl"}},
		{name: "label by kubectl",
			next:  om("2", 1, map[string]string{"app": "a", "team": "x"}, nil, tfSpec, kcmStatus, kubectlLabel),
			kinds: []watcher.ChangeKind{watcher.Metadata}, managers: []string{"kubectl-label"}},
		{name: "annotation moved",
			next:  om("2", 1, map[string]string{"app": "a"}, map[string]string{"n": "1"}, tfSpec, kcmStatus),
			kinds: []watcher.ChangeKind{watcher.Metadata}},
		{name: "spec and label together",
			next:  om("2", 2, map[string]string{"app": "b"}, nil, tfSpecLater, kcmStatus, kubectlLabel),
			kinds: []watcher.ChangeKind{watcher.Spec, watcher.Metadata}, managers: []string{"Terraform", "kubectl-label"}},
	}
	own := map[string]bool{"Terraform": true, "HashiCorp": true}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			kinds, managers := classify(base, observeMeta(tc.next), tc.content)
			if !reflect.DeepEqual(kinds, tc.kinds) {
				t.Errorf("kinds = %v, want %v", kinds, tc.kinds)
			}
			if !reflect.DeepEqual(managers, tc.managers) {
				t.Errorf("managers = %v, want %v", managers, tc.managers)
			}
			if got := len(kinds) > 0 && isEcho(managers, own); got != tc.echo {
				t.Errorf("echo = %v, want %v", got, tc.echo)
			}
		})
	}
}

// A ConfigMap keeps no generation: its data moving is DATA by digest, and a
// label moving is METADATA alone.
func TestClassifyContent(t *testing.T) {
	cm := func(rv string, data map[string]any, labels map[string]any) observation {
		u := &unstructured.Unstructured{Object: map[string]any{
			"apiVersion": "v1", "kind": "ConfigMap",
			"metadata": map[string]any{"name": "c", "namespace": "d", "resourceVersion": rv, "labels": labels},
			"data":     data,
		}}
		s, err := contentTransform(u)
		if err != nil {
			t.Fatal(err)
		}
		return s.(*snapshot).Obs
	}
	a := cm("1", map[string]any{"k": "v"}, nil)
	if kinds, _ := classify(a, cm("2", map[string]any{"k": "w"}, nil), true); !reflect.DeepEqual(kinds, []watcher.ChangeKind{watcher.Data}) {
		t.Errorf("data edit: kinds = %v, want [DATA]", kinds)
	}
	if kinds, _ := classify(a, cm("2", map[string]any{"k": "v"}, map[string]any{"l": "1"}), true); !reflect.DeepEqual(kinds, []watcher.ChangeKind{watcher.Metadata}) {
		t.Errorf("label edit: kinds = %v, want [METADATA]", kinds)
	}
	// The transform keeps nothing of the body.
	s, _ := contentTransform(&unstructured.Unstructured{Object: map[string]any{
		"apiVersion": "v1", "kind": "Secret",
		"metadata": map[string]any{"name": "s", "namespace": "d", "resourceVersion": "1"},
		"data":     map[string]any{"password": "aHVudGVyMg=="},
	}})
	snap := s.(*snapshot)
	if snap.Obs.Content == 0 || snap.Annotations != nil || snap.Labels != nil || snap.ManagedFields != nil {
		t.Errorf("snapshot kept more than its digests: %+v", snap)
	}
}

// A kind outside the content list that keeps no generation still reports a
// non-status writer as DATA, rather than going unwatched.
func TestClassifyNoGenerationFallback(t *testing.T) {
	a := observeMeta(om("1", 0, nil, nil, mfe("HashiCorp", "Update", "", 1, `{"f:spec":{}}`)))
	b := observeMeta(om("2", 0, nil, nil, mfe("HashiCorp", "Update", "", 2, `{"f:spec":{"f:x":{}}}`)))
	kinds, managers := classify(a, b, false)
	if !reflect.DeepEqual(kinds, []watcher.ChangeKind{watcher.Data}) || !reflect.DeepEqual(managers, []string{"HashiCorp"}) {
		t.Errorf("kinds, managers = %v, %v; want [DATA], [HashiCorp]", kinds, managers)
	}
	// A status writer alone is still nothing.
	c := observeMeta(om("3", 0, nil, nil, mfe("HashiCorp", "Update", "", 2, `{"f:spec":{"f:x":{}}}`), mfe("lb", "Update", "status", 3, `{}`)))
	if kinds, _ := classify(b, c, false); kinds != nil {
		t.Errorf("status writer on a no-generation kind: kinds = %v, want none", kinds)
	}
}

func TestIsEcho(t *testing.T) {
	own := map[string]bool{"Terraform": true, "HashiCorp": true}
	for _, tc := range []struct {
		managers []string
		want     bool
	}{
		{nil, false},
		{[]string{"Terraform"}, true},
		{[]string{"HashiCorp", "Terraform"}, true},
		{[]string{"Terraform", "kubectl-edit"}, false},
	} {
		if got := isEcho(tc.managers, own); got != tc.want {
			t.Errorf("isEcho(%v) = %v, want %v", tc.managers, got, tc.want)
		}
	}
}
