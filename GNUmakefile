# The next unreleased version, so a local build never carries a published
# version number. RELEASING.md bumps it after each release.
VERSION             ?= 0.3.0-dev
ENVTEST_K8S_VERSION ?= 1.37.0
SETUP_ENVTEST       ?= go run sigs.k8s.io/controller-runtime/tools/setup-envtest@release-0.25
# renovate: datasource=go depName=github.com/golangci/golangci-lint/v2
GOLANGCI_LINT       ?= go run github.com/golangci/golangci-lint/v2/cmd/golangci-lint@v2.15.0
# renovate: datasource=go depName=github.com/yannh/kubeconform
KUBECONFORM         ?= go run github.com/yannh/kubeconform/cmd/kubeconform@v0.8.0
IMAGE               ?= turf-watcher-kubernetes:dev
CHART               := charts/turf-watcher-kubernetes
CRD_SCHEMAS         := https://raw.githubusercontent.com/datreeio/CRDs-catalog/main/{{.Group}}/{{.ResourceKind}}_{{.ResourceAPIVersion}}.json

# Evaluated only by the targets that use it: downloads kube-apiserver and
# etcd on first use.
KUBEBUILDER_ASSETS = $(shell $(SETUP_ENVTEST) use $(ENVTEST_K8S_VERSION) -p path)

default: build

.PHONY: build
build:
	go build -ldflags "-X main.version=$(VERSION)" -o bin/ ./cmd/turf-watcher-kubernetes github.com/turfbuild/turf-watcher-go/cmd/fake-signals

# Unit tests: client-go fakes and the in-memory endpoint, no cluster. The
# integration test skips without TURF_WATCHER_INTEGRATION.
.PHONY: test
test:
	go test ./... -count=1 -race

# The watcher against a real kube-apiserver and etcd (envtest), or against the
# cluster TURF_WATCHER_TEST_KUBECONFIG names (a kind cluster adds the real
# controller-manager's status churn). The test writes only inside a namespace
# it creates and deletes; the watcher itself only reads.
.PHONY: testint
testint:
	@if [ -n "$(TURF_WATCHER_TEST_KUBECONFIG)" ]; then \
	  TURF_WATCHER_INTEGRATION=1 go test ./watcher/controller/ -run TestIntegration -v -count=1 -timeout 10m $(TESTARGS); \
	else \
	  TURF_WATCHER_INTEGRATION=1 KUBEBUILDER_ASSETS="$(KUBEBUILDER_ASSETS)" \
	    go test ./watcher/controller/ -run TestIntegration -v -count=1 -timeout 10m $(TESTARGS); \
	fi

# The chart's watcher behind examples/envoy on a throwaway kind cluster,
# against the in-memory turf.Signals endpoint. Needs docker, kind, kubectl,
# helm, jq and envsubst. KEEP=1 keeps the cluster.
.PHONY: teste2e
teste2e:
	./hack/e2e.sh

# The watcher's image, for the local platform.
.PHONY: image
image:
	docker build -t $(IMAGE) --build-arg VERSION=$(VERSION) .

# The chart: lint, render each ci/ values file through kubeconform, and check
# that the schema refuses a missing engine.url, a missing source and a bad
# source name.
.PHONY: chart
chart:
	helm lint $(CHART) -f $(CHART)/ci/default-values.yaml
	helm lint $(CHART) -f $(CHART)/ci/narrowed-rbac-values.yaml
	helm template turf-watcher $(CHART) --namespace turf-system -f $(CHART)/ci/default-values.yaml \
	  | $(KUBECONFORM) -strict -summary -schema-location default -schema-location '$(CRD_SCHEMAS)' -
	helm template turf-watcher $(CHART) --namespace turf-system -f $(CHART)/ci/narrowed-rbac-values.yaml \
	  | $(KUBECONFORM) -strict -summary -schema-location default -schema-location '$(CRD_SCHEMAS)' -
	./hack/chart-refusals.sh $(CHART)

.PHONY: fmt
fmt:
	gofmt -w .

.PHONY: lint
lint:
	go vet ./...
	test -z "$$(gofmt -l .)"
	$(GOLANGCI_LINT) run ./...
