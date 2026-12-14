# CLAUDE.md

This file provides guidance to Claude Code (claude.ai/code) when working with code in this repository.

Turf watcher for Kubernetes: one process watches one cluster and feeds one drift source
registered at the Turf engine. It long-polls the source's watch set, keeps informers for
the objects it names, and posts CloudEvents batches to the engine's `turf.Signals`
endpoint. It only reads from the cluster and only dials out. The wire contract is
`docs/protocol.md` in the shared library, turf-watcher-go; the README is the user-facing
spec and must stay in sync with the code (flags, values, what leaves the cluster, timing,
metrics).

## Commands

```sh
make build    # bin/turf-watcher-kubernetes, bin/fake-signals
make test     # go test ./... -race; the integration test skips without its env
make lint     # go vet, gofmt check, golangci-lint (pinned in GNUmakefile)
make testint  # the controller against envtest (kube-apiserver + etcd 1.37, downloaded on first use)
make chart    # helm lint, kubeconform on both ci/ values files, schema refusals
make image    # the image, local platform
make teste2e  # hack/e2e.sh: the chart + examples/envoy + fake-signals on a throwaway kind cluster, ~5 min
```

A single test: `go test ./watcher/controller/ -run TestClassify -count=1`, or
`make testint TESTARGS='-run TestIntegration/...'`. `TURF_WATCHER_TEST_KUBECONFIG` points
`make testint` at a real cluster instead of envtest. `KEEP=1 make teste2e` keeps the kind
cluster; its kubeconfig is `.e2e/kubeconfig`.

Workflows:
- `ci.yml`: lint, unit, envtest, chart, a multi-platform image build, the kind test, and a
  release dry run (image to a local OCI layout, chart packaged with its digest).
- `govulncheck.yml`: the source, on push, PRs and daily.
- `security.yml`: the organization's reusable scan.
- `release.yml`: a `v*` tag pushes, signs and attests the image and the chart, and creates
  a draft release. `RELEASING.md` is the checklist.

## Architecture

The platform-neutral half is the library `github.com/turfbuild/turf-watcher-go`: the shared
types (`watcher`), the HTTP client (`signals`), the watch-set loop, queue, delivery,
heartbeats and their metrics (`feed`), what `main` needs (`daemon`), and the in-memory
endpoint (`signalstest`, `cmd/fake-signals`). A change to any of those, or to the wire, goes
there. This repository has:

- `cmd/turf-watcher-kubernetes`: the flags that are this watcher's own, and one
  `controller.Controller` per `--provider`, sharing one engine client. `daemon` supplies the
  common flags (each with a `TURF_WATCHER_*` variable), probes on `:8081` (`/healthz` process
  only, `/readyz` from `Controller.Ready`) and metrics on `:8080`.
- `watcher/controller`: the `feed.Input` for Kubernetes. Informers per (kind, namespace),
  classification against the input's own record of each object, resyncs of every item's
  resource version, the `turf_watcher_informers` gauge, and `hashicorp/kubernetes` identities
  (`identity.go`). Content kinds get full informers whose transform digests and drops the body
  before caching.
- `charts/turf-watcher-kubernetes`: the Helm chart. `examples/envoy`: the authenticating
  proxy, run unmodified (filled with `envsubst`) by the kind test.

## Constraints

- **Read-only.** Never add a create, update, patch or delete call against the cluster.
- **A resource type and an identity name an object**, and both go back byte for byte. Never
  rebuild an identity from the object. Several names can be one object in the cluster; each is
  signalled and reported.
- **Uncovered is not absent.** An object the watcher cannot see (forbidden, unknown kind,
  unsynced) is reported `uncovered` with a reason, never `absent`.
- **No content leaves the process.** Signals carry metadata only; bodies are digested in the
  informer transform and dropped before caching. Never log or send a body, a label or
  annotation value, or a digest.
- **One replica.** The chart fixes one replica with `Recreate`; there is no leader election.
- **The chart accepts no licence and sets no `*_ACCEPT_EULA` variable.**
- **The e2e test runs `examples/envoy/envoy.yaml` itself.** Keep its placeholders
  `envsubst`-fillable; never fork a test copy. Do not weaken an e2e assertion to pass.
- **Releases.** go.mod's `toolchain` line is the Go that builds releases, and the
  Dockerfile's builder image matches it. Image and chart versions are the tag without its
  `v`. A pushed version is never pushed again.
- **Workflows** pin every action to a full commit SHA with a `# vX.Y.Z` comment.
  `permissions: {}` sits at the top, with grants per job, and checkouts use
  `persist-credentials: false`. A tool version pinned in a workflow, the makefile or a
  `hack/` script carries a `# renovate:` comment.
- No licence headers in source files; `LICENSE` (Apache-2.0) and `NOTICE` cover the repo.
- This repo is public and standalone. Code, comments and docs describe behaviour. They name
  no downstream consumer, internal project or ticket id.
