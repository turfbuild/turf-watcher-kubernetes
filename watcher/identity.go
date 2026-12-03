package watcher

import (
	"encoding/json"
	"fmt"
	"strings"
)

// Identity is a hashicorp/kubernetes resource identity, decoded.
//
// Every resource family of the provider that carries identity uses the same
// attribute names (checked against v3.5.0's source):
//
//   - kubernetes_manifest (manifest/provider/resourceidentity.go): always all
//     four, namespace "" for a cluster-scoped object.
//   - the SDKv2 typed resources (kubernetes/resourceidentity.go) and the
//     framework ones (internal/framework/provider/common/identity.go):
//     api_version, kind, name, plus namespace on a namespaced kind only; a
//     cluster-scoped kind has no namespace attribute at all.
//
// So namespace may be absent, null or empty, and all three mean the same: not
// given. The controller resolves a missing namespace on a namespaced kind to
// "default", as the provider's own import does.
type Identity struct {
	APIVersion string
	Kind       string
	Namespace  string
	Name       string
}

// ParseIdentity decodes an identity_json value. Unknown attributes are
// ignored, so a later identity version that adds one still parses.
func ParseIdentity(s string) (Identity, error) {
	var raw map[string]any
	if err := json.Unmarshal([]byte(s), &raw); err != nil {
		return Identity{}, fmt.Errorf("identity is not a JSON object: %w", err)
	}
	str := func(k string) (string, error) {
		switch v := raw[k].(type) {
		case nil:
			return "", nil
		case string:
			return v, nil
		default:
			return "", fmt.Errorf("identity attribute %q is %T, want a string", k, v)
		}
	}
	var id Identity
	var err error
	if id.APIVersion, err = str("api_version"); err != nil {
		return Identity{}, err
	}
	if id.Kind, err = str("kind"); err != nil {
		return Identity{}, err
	}
	if id.Namespace, err = str("namespace"); err != nil {
		return Identity{}, err
	}
	if id.Name, err = str("name"); err != nil {
		return Identity{}, err
	}
	if id.APIVersion == "" || id.Kind == "" || id.Name == "" {
		return Identity{}, fmt.Errorf("identity needs api_version, kind and name")
	}
	return id, nil
}

// Group and Version split APIVersion: "v1" is the core group.
func (id Identity) Group() string {
	if g, _, ok := strings.Cut(id.APIVersion, "/"); ok {
		return g
	}
	return ""
}

func (id Identity) Version() string {
	if _, v, ok := strings.Cut(id.APIVersion, "/"); ok {
		return v
	}
	return id.APIVersion
}

func (id Identity) String() string {
	if id.Namespace == "" {
		return id.APIVersion + " " + id.Kind + " " + id.Name
	}
	return id.APIVersion + " " + id.Kind + " " + id.Namespace + "/" + id.Name
}
