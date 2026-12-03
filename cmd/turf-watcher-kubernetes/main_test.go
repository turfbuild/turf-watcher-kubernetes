package main

import (
	"os"
	"path/filepath"
	"reflect"
	"strings"
	"testing"
	"time"
)

func TestFlags(t *testing.T) {
	o, err := parseFlags([]string{"--engine-url", "http://engine:8080", "--source", "prod-east"})
	if err != nil {
		t.Fatal(err)
	}
	if !reflect.DeepEqual(o.providers, []string{"hashicorp/kubernetes"}) || o.tokenFile != defaultTokenFile || o.tokenFileSet ||
		o.probeAddr != ":8081" || o.metricsAddr != ":8080" || o.coalesce != 2*time.Second || o.heartbeat != 30*time.Second ||
		o.resync != 10*time.Minute || o.outage != 2*time.Minute || o.maxPending != 10000 || o.scopesOff {
		t.Errorf("defaults = %+v", o)
	}

	o, err = parseFlags([]string{"--engine-url", "http://e", "--source", "s1",
		"--provider", "hashicorp/helm", "--provider", "registry.terraform.io/hashicorp/kubernetes,hashicorp/helm", "--scopes-off"})
	if err != nil {
		t.Fatal(err)
	}
	if !reflect.DeepEqual(o.providers, []string{"hashicorp/helm", "registry.terraform.io/hashicorp/kubernetes"}) || !o.scopesOff {
		t.Errorf("providers = %v, scopes off = %v", o.providers, o.scopesOff)
	}

	t.Setenv("TURF_WATCHER_ENGINE_URL", "http://from-env")
	t.Setenv("TURF_WATCHER_SOURCE", "env-source")
	t.Setenv("TURF_WATCHER_PROVIDER", "hashicorp/helm")
	t.Setenv("TURF_WATCHER_HEARTBEAT", "5s")
	t.Setenv("TURF_WATCHER_METRICS_ADDRESS", "")
	o, err = parseFlags(nil)
	if err != nil {
		t.Fatal(err)
	}
	if o.engineURL != "http://from-env" || o.source != "env-source" || !reflect.DeepEqual(o.providers, []string{"hashicorp/helm"}) ||
		o.heartbeat != 5*time.Second || o.metricsAddr != "" {
		t.Errorf("from the environment: %+v", o)
	}
	// A flag overrides the environment.
	o, err = parseFlags([]string{"--provider", "hashicorp/kubernetes"})
	if err != nil {
		t.Fatal(err)
	}
	if !reflect.DeepEqual(o.providers, []string{"hashicorp/kubernetes"}) {
		t.Errorf("flag over environment: %v", o.providers)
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

func TestFlagErrors(t *testing.T) {
	for _, tc := range []struct {
		args []string
		want string
	}{
		{[]string{"--source", "s"}, "--engine-url"},
		{[]string{"--engine-url", "http://e"}, "--source"},
		{[]string{"--engine-url", "http://e", "--source", "Prod_East"}, "drift source"},
		{[]string{"--engine-url", "http://e", "--source", "s", "--provider", `provider["registry.opentofu.org/hashicorp/kubernetes"].eks`}, "alias"},
	} {
		if _, err := parseFlags(tc.args); err == nil || !strings.Contains(err.Error(), tc.want) {
			t.Errorf("%v: err = %v, want %q", tc.args, err, tc.want)
		}
	}
	t.Setenv("TURF_WATCHER_COALESCE", "soon")
	if _, err := parseFlags([]string{"--engine-url", "http://e", "--source", "s"}); err == nil || !strings.Contains(err.Error(), "TURF_WATCHER_COALESCE") {
		t.Errorf("a bad duration in the environment: %v", err)
	}
}

func TestTokenFile(t *testing.T) {
	missing := filepath.Join(t.TempDir(), "absent")
	// Missing at the default path: no token.
	if got, err := resolveTokenFile(&options{tokenFile: missing}); err != nil || got != "" {
		t.Errorf("missing default: %q, %v", got, err)
	}
	// Set explicitly and missing: an error.
	if _, err := resolveTokenFile(&options{tokenFile: missing, tokenFileSet: true}); err == nil {
		t.Error("an explicit missing token file was accepted")
	}
	present := filepath.Join(t.TempDir(), "token")
	if err := os.WriteFile(present, []byte("t"), 0o600); err != nil {
		t.Fatal(err)
	}
	if got, err := resolveTokenFile(&options{tokenFile: present}); err != nil || got != present {
		t.Errorf("present: %q, %v", got, err)
	}
	if got, err := resolveTokenFile(&options{tokenFile: ""}); err != nil || got != "" {
		t.Errorf("none: %q, %v", got, err)
	}

	o, err := parseFlags([]string{"--engine-url", "http://e", "--source", "s", "--token-file", present})
	if err != nil || !o.tokenFileSet {
		t.Errorf("--token-file not marked set: %+v, %v", o, err)
	}
}
