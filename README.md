# Turf watcher for Kubernetes

Turf watcher for Kubernetes runs in a cluster, watches the objects that Turf workspaces
manage there through the `hashicorp/kubernetes` provider, and tells the Turf engine within
seconds when one changes. The engine confirms each change by reading the resource through
its provider before it reports drift. The watcher only reads (get, list, watch), and it only
dials out: nothing connects to it but the kubelet's probes and a metrics scraper.

> The watcher needs Turf 1.7.1 or later, so upgrade the engine first. With an older engine it
> stays not ready and says so, from the time a workspace binds the source. A watcher before
> 0.3.0 works with both.

## How it fits

<p align="center"><img src="docs/architecture.svg" width="900" alt="Two EKS clusters, prod-us-west-2 and prod-us-east-1, each run a turf-watcher that sends signals, resyncs and heartbeats with its service account token to an authenticating proxy; the proxy strips the token and forwards to turf.Signals on the Turf engine, which binds the workspace's two kubernetes provider instances, west and east, to the drift sources prod-us-west-2 and prod-us-east-1 and confirms each signal with a read through the provider."></p>

One workspace on the management plane manages both clusters, through one `provider` block
with an instance for each:

```hcl
variable "clusters" {
  type    = map(object({ config_path = string }))
  default = {
    west = { config_path = "~/.kube/west" }
    east = { config_path = "~/.kube/east" }
  }
}

provider "kubernetes" {
  alias       = "cluster"
  for_each    = var.clusters
  config_path = each.value.config_path
}

resource "kubernetes_deployment_v1" "web" {
  for_each = var.clusters
  provider = kubernetes.cluster[each.key]
  # ...
}
```

`for_each` on a `provider` block needs Turf 1.7 or later. On an earlier release, write one
aliased block per cluster (`west`, `east`) and bind `kubernetes.west` and `kubernetes.east`.

1. An operator registers a **drift source** at the engine, one per cluster:

   ```sh
   turf-engine drift source add prod-us-west-2 --provider hashicorp/kubernetes \
     --description "EKS prod-us-west-2, account 111122223333"
   turf-engine drift source add prod-us-east-1 --provider hashicorp/kubernetes \
     --description "EKS prod-us-east-1, account 111122223333"
   ```

2. A workspace **binds** each of its provider instances to its cluster's source
   (`kubernetes.cluster["west"]` to `prod-us-west-2`, `kubernetes.cluster["east"]` to
   `prod-us-east-1`). One source binds to one provider instance, so the block's two
   instances each need their own. The objects an instance manages become its source's
   **watch set**. With the Turf MCP server, that is one call to the `drift` tool:

   ```json
   { "enabled": true,
     "sources": [ { "provider": "kubernetes.cluster[\"west\"]", "source": "prod-us-west-2" },
                  { "provider": "kubernetes.cluster[\"east\"]", "source": "prod-us-east-1" } ] }
   ```

3. **The watcher feeds the source.** It long-polls the watch set, opens an informer per
   kind and namespace the set names, and posts what it sees as CloudEvents: a signal per
   change, a resync of its whole view when it may have missed events, and a heartbeat
   every 30 seconds. It never names a workspace; the engine routes each event to the
   workspaces that manage the object.

The wire contract is the [drift signals protocol](https://github.com/turfbuild/turf-watcher-go/blob/v0.1.0/docs/protocol.md).

## Install

```sh
helm install turf-watcher oci://ghcr.io/turfbuild/charts/turf-watcher-kubernetes \
  --namespace turf-system --create-namespace \
  --set engine.url=https://signals.example.com \
  --set source=prod-us-east-1 \
  --set token.audience=https://signals.example.com
```

`engine.url` is the authenticating proxy in front of the engine's ingress (below), and
`source` is the drift source's name as registered. The install notes print the two values
the proxy needs. The pod becomes ready once it has read a watch set and its informers have
synced:

```sh
kubectl -n turf-system rollout status deployment/turf-watcher
```

## Authentication

The watcher sends a bearer token on every request: a projected service account token
for its own service account, minted for `token.audience` (default: `engine.url`) and
rotated by the kubelet. It reads the file on every request, so a rotated token is used
without a restart.

The engine checks no credential itself. Run a proxy in front of it that verifies the token
against the cluster's service account issuer and admits it to this source's two paths and
nothing else. It needs:

- the **subject**: `system:serviceaccount:<namespace>:<service account>`, for the install
  above `system:serviceaccount:turf-system:turf-watcher`;
- the **audience**: `token.audience`;
- the cluster's **issuer** and **keys**:
  `kubectl get --raw /.well-known/openid-configuration` and
  `kubectl get --raw /openid/v1/jwks`.

[`examples/envoy`](examples/envoy) is a tested Envoy configuration that does this and
strips the token before forwarding, so no credential reaches the engine.

While the source is not registered at the engine (404) or the proxy refuses the token
(401, 403), the watcher stops its informers, reports not ready, and asks again with
backoff. The pod is not restarted; liveness checks the process only.

## Values

| Value | Default | |
|---|---|---|
| `engine.url` | (required) | The proxy in front of the engine's ingress, `http(s)://host[:port]`. |
| `engine.scopes` | `true` | `false` for an engine run with scopes off (other paths). |
| `source` | (required) | The drift source's name: lower-case letters, digits and `-`, at most 36. |
| `providers` | `[hashicorp/kubernetes]` | Provider types to watch for, as the source is registered with them. |
| `token.audience` | `engine.url` | The service account token's audience. |
| `token.expirationSeconds` | `3600` | The token's lifetime; at least 600. |
| `image.repository` | `ghcr.io/turfbuild/turf-watcher-kubernetes` | |
| `image.tag` | the chart's `appVersion` | |
| `image.digest` | the released image's digest | When set, the image is pulled by digest. |
| `image.pullPolicy` | `IfNotPresent` | |
| `imagePullSecrets` | `[]` | |
| `rbac.create` | `true` | Create the ClusterRole and its binding. |
| `rbac.rules` | get, list, watch on `*`/`*` | What the watcher may read. |
| `serviceAccount.create` | `true` | |
| `serviceAccount.name` | the release's full name | |
| `serviceAccount.annotations` | `{}` | |
| `resources` | requests 10m CPU, 32Mi; limit 256Mi | |
| `nodeSelector`, `tolerations`, `affinity` | empty | |
| `podAnnotations`, `podLabels` | `{}` | |
| `priorityClassName` | `""` | |
| `extraArgs` | `[]` | Extra flags (Settings, below), for tuning. |
| `extraEnv` | `[]` | Extra environment variables. |
| `metrics.enabled` | `true` | Serve metrics on port 8080, with a Service. |
| `metrics.service.port` | `8080` | |
| `metrics.serviceMonitor.enabled` | `false` | Create a Prometheus Operator ServiceMonitor. |
| `metrics.serviceMonitor.interval`, `.labels` | `30s`, `{}` | |

The chart runs one replica with the `Recreate` strategy. There is no leader election, and
a second replica would send every signal twice. The pod runs as uid 65532 with a read-only
root filesystem, no capabilities and the `RuntimeDefault` seccomp profile.

## RBAC

The default ClusterRole grants get, list and watch on everything, Secrets included, and
nothing else. The watcher lists and watches per kind and namespace, and discovery is open
to every authenticated user, so it needs exactly:

- get, list and watch on each kind the watch set names, in each namespace it names it in;
- for a cluster-scoped kind, the same on that resource.

Narrow `rbac.rules` to the kinds your workspaces manage:

```yaml
rbac:
  rules:
    - apiGroups: [""]
      resources: [configmaps, services]
      verbs: [get, list, watch]
    - apiGroups: [apps]
      resources: [deployments]
      verbs: [get, list, watch]
```

Or set `rbac.create=false` and bind the service account to namespaced Roles yourself. A
kind the watcher may not list is reported to the engine as `uncovered` with the API's
reason, never as `absent`, and the watcher keeps retrying it.

## What leaves the cluster

Sent to the engine:

- resource types and identities, exactly as the watch set gave them (`api_version`, `kind`, `namespace`, `name`)
- resource versions
- change kinds: `created`, `deleted`, `spec`, `metadata`, `data`
- the names of the field managers that wrote, and whether the change looks like the
  provider's own (`echo`)
- timestamps, event ids, and for an uncovered item the API's error message, which names no
  object content

Never sent: object bodies, Secret or ConfigMap data, label and annotation values, digests.

Most kinds are watched through metadata-only informers. A kind whose objects keep no
`metadata.generation` shows a content change in no metadata, so the kinds in
`--content-kinds` (ConfigMap, Secret, Service, ServiceAccount, Endpoints,
PersistentVolume, PersistentVolumeClaim and the four RBAC kinds) are read whole. A
transform in the informer takes a 64-bit digest of everything but `metadata` and `status`
and drops the body before the informer caches it. Bodies are never cached, logged or sent,
but they do cross the wire from the API server, and a namespace's Secrets are listed to find
the few the watch set names.

### Field managers

`echo` is set when every field manager that wrote is one of `--own-managers`, by default
the two that `hashicorp/kubernetes` writes as. A signal that merges several changes is an echo
only if each of them was.

| Resource | Field manager | Operation |
|---|---|---|
| `kubernetes_manifest` | `Terraform` (`field_manager.name` overrides it) | `Apply` |
| `kubernetes_labels`, `kubernetes_annotations`, `kubernetes_env`, `kubernetes_config_map_v1_data`, `kubernetes_secret_v1_data`, `kubernetes_node_taint` | `Terraform` (their `field_manager` overrides it) | `Apply` |
| typed resources: `kubernetes_deployment_v1`, `kubernetes_config_map_v1`, ... | `HashiCorp` | `Update` |

The typed resources send no field manager, so the API server names the entry after the
provider's user agent up to its first `/`: `HashiCorp`. Entries on the `status` subresource
are left out, and an entry that only shrank without its timestamp moving did not write (the
server moved its fields to the manager that did).

## Timing

- A change is sent after a 2-second coalescing window (`--coalesce`), so a burst on one
  object becomes one signal.
- A heartbeat goes every 30 seconds (`--heartbeat`). A workspace counts the source as live
  while it has heard from it within 90 seconds.
- A resync is sent at startup, when the watch set changes, after an informer relists (a
  broken or expired watch), after a list fails, after the queue overflows
  (`--max-pending`, 10,000 objects), after the engine was unreachable for 2 minutes
  (`--outage-resync`), and every 10 minutes (`--resync`).
- A watch set change waits up to a minute (`--sync-timeout`) for new informers to sync;
  any that have not are reported uncovered.

## What is not covered

- `helm_release`. The watcher follows `hashicorp/kubernetes` identities only.
- The patch resources (`kubernetes_labels` and the like) record no identity, so they are not
  in a watch set. Their target is covered only when another resource manages it.
- One process watches one cluster. Run one watcher per cluster, each feeding its own source.
- Sources fed by webhooks rather than a watcher.

## Settings

Every flag has an environment variable. The chart sets the required ones from its values;
pass the rest with `extraArgs` or `extraEnv`.

| Flag | Environment | Default | |
|---|---|---|---|
| `--engine-url` | `TURF_WATCHER_ENGINE_URL` | (required) | `http(s)://host[:port]` or `unix:/absolute/socket/path` |
| `--source` | `TURF_WATCHER_SOURCE` | (required) | The drift source, as registered. |
| `--provider` | `TURF_WATCHER_PROVIDER` | `hashicorp/kubernetes` | Repeatable or comma-separated. A bare type means `registry.opentofu.org`; a state Terraform wrote names `registry.terraform.io/hashicorp/kubernetes`. |
| `--scopes-off` | `TURF_WATCHER_SCOPES_OFF` | `false` | Address an engine run with scopes off. |
| `--token-file` | `TURF_WATCHER_TOKEN_FILE` | `/var/run/secrets/turf.build/watcher/token` | Read on every request. A file missing at the default path sends no token; one set explicitly must exist. |
| `--probe-address` | `TURF_WATCHER_PROBE_ADDRESS` | `:8081` | `/healthz` and `/readyz`. |
| `--metrics-address` | `TURF_WATCHER_METRICS_ADDRESS` | `:8080` | `/metrics`; empty disables. |
| `--own-managers` | `TURF_WATCHER_OWN_MANAGERS` | `Terraform,HashiCorp` | Field managers whose changes are echoes. |
| `--content-kinds` | `TURF_WATCHER_CONTENT_KINDS` | ConfigMap, Secret, Service, ... | `Kind[.group]` tracked by content digest. |
| `--coalesce` | `TURF_WATCHER_COALESCE` | `2s` | |
| `--heartbeat` | `TURF_WATCHER_HEARTBEAT` | `30s` | |
| `--resync` | `TURF_WATCHER_RESYNC` | `10m` | |
| `--sync-timeout` | `TURF_WATCHER_SYNC_TIMEOUT` | `1m` | |
| `--outage-resync` | `TURF_WATCHER_OUTAGE_RESYNC` | `2m` | |
| `--watch-ceiling` | `TURF_WATCHER_WATCH_CEILING` | `0` (the engine's: 30s, at most 5m) | How long a watch set long poll waits. |
| `--max-pending` | `TURF_WATCHER_MAX_PENDING` | `10000` | Queue bound per provider type. |
| `--log-format` | `TURF_WATCHER_LOG_FORMAT` | `json` | `json` or `text`. |
| `--log-level` | `TURF_WATCHER_LOG_LEVEL` | `info` | `debug` logs every signal's metadata, never content. |
| `--kubeconfig`, `--context` | `TURF_WATCHER_KUBECONFIG`, `TURF_WATCHER_CONTEXT` | in-cluster | For development. |
| `--version` | | | Print the version and exit. |

## Metrics

On `--metrics-address`, at `/metrics`. Every one has a `provider` label, the provider type,
and a `source` label, the drift source:

| Metric | |
|---|---|
| `turf_watcher_posts_total{outcome}` | Posts to the engine: `ok`, `error`, `not_registered`, `unauthorized`. |
| `turf_watcher_events_sent_total{type}` | Events the engine answered for: `signal`, `resync`, `heartbeat`. |
| `turf_watcher_refusals_total{reason}` | Refusals and events the engine could not place. |
| `turf_watcher_resyncs_total{cause}` | Resyncs delivered, by cause. |
| `turf_watcher_informers` | Informers running. |
| `turf_watcher_watch_set_version` | The watch set version last applied. |
| `turf_watcher_watch_set_items` | Objects in that watch set. |

Plus the Go and process collectors.

## Verifying a release

The release workflow signs the image and the chart with keyless cosign, and attests their
build provenance (and the image's SBOM) with GitHub attestations:

```sh
v=0.2.0
cosign verify ghcr.io/turfbuild/turf-watcher-kubernetes:$v \
  --certificate-identity "https://github.com/turfbuild/turf-watcher-kubernetes/.github/workflows/release.yml@refs/tags/v$v" \
  --certificate-oidc-issuer https://token.actions.githubusercontent.com
gh attestation verify oci://ghcr.io/turfbuild/turf-watcher-kubernetes:$v --repo turfbuild/turf-watcher-kubernetes
gh attestation verify oci://ghcr.io/turfbuild/charts/turf-watcher-kubernetes:$v --repo turfbuild/turf-watcher-kubernetes
```

A released chart's default values pin the image by digest. See [RELEASING.md](RELEASING.md).

## Building and testing

```sh
make build     # bin/turf-watcher-kubernetes and bin/fake-signals
make test      # unit tests
make lint      # go vet, gofmt, golangci-lint
make testint   # against envtest's kube-apiserver and etcd
make chart     # helm lint, kubeconform, schema checks
make image     # the image, for the local platform
make teste2e   # the chart behind examples/envoy on a kind cluster (docker, kind, kubectl, helm, jq, envsubst)
```

The parts every Turf watcher shares, such as the engine client, the queue and delivery, come
from [turf-watcher-go](https://github.com/turfbuild/turf-watcher-go). This repository has the
Kubernetes half.

`make teste2e` runs the watcher from the chart against that library's `fake-signals`, an
in-memory stand-in for the engine's endpoint, behind the Envoy example, and checks resyncs,
signals, heartbeats, the proxy's answers, narrowed RBAC, watch set changes and readiness.
`KEEP=1` keeps the cluster.

## Community

Questions and discussion on [Discord](https://turf.build/discord/). Bugs and feature
requests in [issues](https://github.com/turfbuild/turf-watcher-kubernetes/issues).

## License

[Apache-2.0](LICENSE).
