package main

import (
	"reflect"
	"strings"
	"testing"
	"time"

	"k8s.io/apimachinery/pkg/runtime/schema"

	"github.com/turfbuild/turf-watcher-go/feed"

	"github.com/turfbuild/turf-watcher-kubernetes/watcher/controller"
)

// The defaults are the watcher's, whichever package defines the flag.
func TestFlags(t *testing.T) {
	o, err := parseFlags([]string{"--engine-url", "http://engine:8080", "--source", "prod-east"})
	if err != nil {
		t.Fatal(err)
	}
	if !reflect.DeepEqual(*o.providers, []string{"hashicorp/kubernetes"}) || *o.source != "prod-east" || *o.syncTimeout != time.Minute ||
		!reflect.DeepEqual(splitList(*o.ownManagers), controller.DefaultOwnManagers) || *o.kubeconfig != "" || *o.kubeContext != "" {
		t.Errorf("defaults = %+v", o)
	}
	if ks, err := parseKinds(*o.contentKinds); err != nil || !reflect.DeepEqual(ks, controller.DefaultContentKinds) {
		t.Errorf("content kinds = %v, %v", ks, err)
	}
	want := feed.Config{Provider: "p", Source: "s", CoalesceWindow: 2 * time.Second, HeartbeatInterval: 30 * time.Second,
		ResyncInterval: 10 * time.Minute, OutageResync: 2 * time.Minute, MaxPending: 10000}
	if got := o.Feed("p", "s", nil, nil); !reflect.DeepEqual(got, want) {
		t.Errorf("feed defaults = %+v", got)
	}

	o, err = parseFlags([]string{"--engine-url", "http://e", "--source", "s1",
		"--provider", "hashicorp/helm", "--provider", "registry.terraform.io/hashicorp/kubernetes,hashicorp/helm"})
	if err != nil {
		t.Fatal(err)
	}
	if !reflect.DeepEqual(*o.providers, []string{"hashicorp/helm", "registry.terraform.io/hashicorp/kubernetes"}) {
		t.Errorf("providers = %v", *o.providers)
	}

	t.Setenv("TURF_WATCHER_SOURCE", "env-source")
	t.Setenv("TURF_WATCHER_PROVIDER", "hashicorp/helm")
	t.Setenv("TURF_WATCHER_HEARTBEAT", "5s")
	t.Setenv("TURF_WATCHER_SYNC_TIMEOUT", "7s")
	o, err = parseFlags(nil)
	if err != nil {
		t.Fatal(err)
	}
	if *o.source != "env-source" || !reflect.DeepEqual(*o.providers, []string{"hashicorp/helm"}) ||
		o.Feed("p", "s", nil, nil).HeartbeatInterval != 5*time.Second || *o.syncTimeout != 7*time.Second {
		t.Errorf("from the environment: %+v", o)
	}
	// A flag overrides the environment.
	o, err = parseFlags([]string{"--provider", "hashicorp/kubernetes"})
	if err != nil {
		t.Fatal(err)
	}
	if !reflect.DeepEqual(*o.providers, []string{"hashicorp/kubernetes"}) {
		t.Errorf("flag over environment: %v", *o.providers)
	}
}

func TestVersionFlag(t *testing.T) {
	// --version needs none of the required flags.
	o, err := parseFlags([]string{"--version"})
	if err != nil {
		t.Fatal(err)
	}
	if !o.showVersion {
		t.Error("--version not recorded")
	}
	if err := run([]string{"--version"}); err != nil {
		t.Errorf("run --version: %v", err)
	}
}

// Every case fails before anything starts.
func TestFlagErrors(t *testing.T) {
	for _, tc := range []struct {
		args []string
		want string
	}{
		{[]string{"--source", "s"}, "--engine-url"},
		{[]string{"--engine-url", "http://e"}, "--source"},
		{[]string{"--engine-url", "http://e", "--source", "Prod_East"}, "drift source"},
		{[]string{"--engine-url", "http://e", "--source", "s", "--provider", `provider["registry.opentofu.org/hashicorp/kubernetes"].eks`}, "alias"},
		{[]string{"--engine-url", "http://e", "--source", "s", "--provider", ""}, "at least one"},
		{[]string{"--engine-url", "http://e", "--source", "s", "--content-kinds", ".apps"}, "content kind"},
		{[]string{"--engine-url", "http://e", "--source", "s", "--token-file", "/nonexistent/token"}, "--token-file"},
	} {
		if err := run(tc.args); err == nil || !strings.Contains(err.Error(), tc.want) {
			t.Errorf("%v: err = %v, want %q", tc.args, err, tc.want)
		}
	}
	t.Setenv("TURF_WATCHER_COALESCE", "soon")
	if err := run([]string{"--engine-url", "http://e", "--source", "s"}); err == nil || !strings.Contains(err.Error(), "TURF_WATCHER_COALESCE") {
		t.Errorf("a bad duration in the environment: %v", err)
	}
}

func TestParseKinds(t *testing.T) {
	got, err := parseKinds("ConfigMap, Role.rbac.authorization.k8s.io")
	want := []schema.GroupKind{{Kind: "ConfigMap"}, {Group: "rbac.authorization.k8s.io", Kind: "Role"}}
	if err != nil || !reflect.DeepEqual(got, want) {
		t.Errorf("parseKinds = %v, %v", got, err)
	}
	// Empty is no kinds, not the default ones.
	if got, err := parseKinds(""); err != nil || got == nil || len(got) != 0 {
		t.Errorf("parseKinds(\"\") = %#v, %v", got, err)
	}
}
