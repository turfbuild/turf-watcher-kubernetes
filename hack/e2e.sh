#!/usr/bin/env bash
# jq programs and envsubst variable lists are single-quoted on purpose.
# shellcheck disable=SC2016
# The end-to-end test on a throwaway kind cluster: the chart's watcher, behind
# examples/envoy/envoy.yaml (this same file, filled in), feeding fake-signals,
# an in-memory stand-in for the Turf engine's turf.Signals endpoint.
#
#   make teste2e            # or hack/e2e.sh
#   KEEP=1 hack/e2e.sh      # keep the cluster afterwards
#
# Needs docker, kind, kubectl, helm, jq and envsubst. The cluster's kubeconfig
# stays in .e2e/, so the caller's kubeconfig is never touched.
set -euo pipefail

root=$(cd "$(dirname "$0")/.." && pwd)
work=$root/.e2e
kubeconfig=$work/kubeconfig
cluster=${KIND_CLUSTER_NAME:-turf-watcher-e2e-$(date +%s)}

source_name=kind-e2e
audience=https://signals.e2e.test
provider=hashicorp/kubernetes
watcher_image=turf-watcher-kubernetes:e2e
fake_image=fake-signals:e2e
# renovate: datasource=docker depName=envoyproxy/envoy
envoy_image=envoyproxy/envoy:v1.40.2
# renovate: datasource=docker depName=curlimages/curl
curl_image=curlimages/curl:8.23.0

for tool in docker kind kubectl helm jq envsubst; do
  command -v "$tool" >/dev/null || { echo "e2e: $tool is not on PATH" >&2; exit 2; }
done
if kind get clusters 2>/dev/null | grep -qx "$cluster"; then
  echo "e2e: kind cluster $cluster already exists; delete it or set KIND_CLUSTER_NAME" >&2
  exit 2
fi
mkdir -p "$work"
rm -f "$kubeconfig"

k() { kubectl --kubeconfig "$kubeconfig" "$@"; }
log() { printf '\n== %s\n' "$*"; }

results=()
failed=0
pass() { results+=("PASS  $1"); echo "PASS  $1"; }
fail() { results+=("FAIL  $1${2:+: $2}"); echo "FAIL  $1${2:+: $2}"; failed=1; }

dump() {
  set +e
  log "diagnostics"
  k get pods -A -o wide
  k -n turf-system describe pods
  echo "--- watcher log"; k -n turf-system logs deploy/turf-watcher --tail=300
  echo "--- envoy log"; k -n engine logs deploy/envoy --tail=200
  echo "--- fake-signals log"; k -n engine logs deploy/fake-signals --tail=100
  set -e
}

cleanup() {
  local code=$?
  if [ "$failed" = 1 ] || [ "$code" != 0 ]; then dump || true; fi
  if [ "${KEEP:-}" = 1 ]; then
    echo "e2e: kept kind cluster $cluster; kubeconfig $kubeconfig"
  else
    kind delete cluster --name "$cluster" --kubeconfig "$kubeconfig" >/dev/null 2>&1 || true
  fi
  exit "$code"
}

# --- images -----------------------------------------------------------------
log "building images"
docker build -q -t "$watcher_image" --build-arg VERSION=e2e "$root" >/dev/null
docker build -q -t "$fake_image" -f "$root/hack/fake-signals.Dockerfile" "$root" >/dev/null
arch=$(docker version -f '{{.Server.Arch}}')
for img in "$envoy_image" "$curl_image"; do
  docker pull -q --platform "linux/$arch" "$img" >/dev/null
done

# --- cluster ----------------------------------------------------------------
log "creating kind cluster $cluster"
created=
for attempt in 1 2 3; do
  if kind create cluster --name "$cluster" --kubeconfig "$kubeconfig" --wait 3m ${KIND_NODE_IMAGE:+--image "$KIND_NODE_IMAGE"}; then
    created=1
    break
  fi
  kind delete cluster --name "$cluster" --kubeconfig "$kubeconfig" >/dev/null 2>&1 || true
  echo "e2e: cluster creation failed (attempt $attempt); retrying in 60s" >&2
  sleep 60
done
[ -n "$created" ] || { echo "e2e: could not create the kind cluster" >&2; exit 1; }
trap cleanup EXIT
# Saved for the node's platform only: kind load docker-image imports every
# platform of a pulled multi-platform image, and Docker's containerd store
# holds just the one it pulled.
for img in "$watcher_image" "$fake_image" "$envoy_image" "$curl_image"; do
  docker save --platform "linux/$arch" -o "$work/image.tar" "$img"
  kind load image-archive "$work/image.tar" --name "$cluster" >/dev/null
done
rm -f "$work/image.tar"

# --- the engine side: fake-signals behind Envoy ------------------------------
log "deploying fake-signals and envoy"
k create namespace engine >/dev/null
k create namespace e2e-app >/dev/null
k create namespace e2e-client >/dev/null

k apply -f - >/dev/null <<EOF
apiVersion: apps/v1
kind: Deployment
metadata: {name: fake-signals, namespace: engine}
spec:
  replicas: 1
  selector: {matchLabels: {app: fake-signals}}
  template:
    metadata: {labels: {app: fake-signals}}
    spec:
      containers:
        - name: fake
          image: $fake_image
          imagePullPolicy: Never
          args: [--source=$source_name, --providers=$provider, --address=:8090]
          ports: [{containerPort: 8090}]
          readinessProbe: {tcpSocket: {port: 8090}, periodSeconds: 2}
---
apiVersion: v1
kind: Service
metadata: {name: fake-signals, namespace: engine}
spec:
  selector: {app: fake-signals}
  ports: [{port: 8090, targetPort: 8090}]
EOF

issuer=$(k get --raw /.well-known/openid-configuration | jq -r .issuer)
jwks=$(k get --raw /openid/v1/jwks | jq -c .)
subject=system:serviceaccount:turf-system:turf-watcher
JWT_ISSUER=$issuer JWT_AUDIENCE=$audience JWKS=$jwks WATCHER_SUBJECT=$subject SOURCE=$source_name \
  ENGINE_HOST=fake-signals.engine.svc.cluster.local ENGINE_PORT=8090 \
  envsubst '$JWT_ISSUER $JWT_AUDIENCE $JWKS $WATCHER_SUBJECT $SOURCE $ENGINE_HOST $ENGINE_PORT' \
  <"$root/examples/envoy/envoy.yaml" >"$work/envoy.yaml"
if grep -n '^[^#]*\${' "$work/envoy.yaml"; then
  echo "e2e: placeholders left in the filled envoy.yaml" >&2
  exit 1
fi
k -n engine create configmap envoy --from-file=envoy.yaml="$work/envoy.yaml" >/dev/null
k apply -f - >/dev/null <<EOF
apiVersion: apps/v1
kind: Deployment
metadata: {name: envoy, namespace: engine}
spec:
  replicas: 1
  selector: {matchLabels: {app: envoy}}
  template:
    metadata: {labels: {app: envoy}}
    spec:
      containers:
        - name: envoy
          image: $envoy_image
          imagePullPolicy: Never
          args: [-c, /etc/envoy/envoy.yaml, --log-level, info]
          ports: [{containerPort: 8080}]
          readinessProbe: {tcpSocket: {port: 8080}, periodSeconds: 2}
          volumeMounts: [{name: config, mountPath: /etc/envoy, readOnly: true}]
      volumes: [{name: config, configMap: {name: envoy}}]
---
apiVersion: v1
kind: Service
metadata: {name: envoy, namespace: engine}
spec:
  selector: {app: envoy}
  ports: [{port: 8080, targetPort: 8080}]
EOF

# A client pod for the admin endpoint and the proxy checks, and a second
# service account whose token the proxy must refuse.
k apply -f - >/dev/null <<EOF
apiVersion: v1
kind: ServiceAccount
metadata: {name: intruder, namespace: e2e-client}
---
apiVersion: v1
kind: Pod
metadata: {name: toolbox, namespace: e2e-client}
spec:
  containers:
    - name: curl
      image: $curl_image
      imagePullPolicy: Never
      command: [sleep, infinity]
EOF

# The objects the watch set names. The Deployment runs fake-signals only
# because that image is already loaded; what it runs does not matter.
k apply -f - >/dev/null <<EOF
apiVersion: v1
kind: ConfigMap
metadata: {name: flags, namespace: e2e-app}
data: {mode: blue}
---
apiVersion: v1
kind: ConfigMap
metadata: {name: late, namespace: e2e-app}
data: {mode: green}
---
apiVersion: v1
kind: Secret
metadata: {name: creds, namespace: e2e-app}
stringData: {password: not-a-real-one}
---
apiVersion: apps/v1
kind: Deployment
metadata: {name: web, namespace: e2e-app}
spec:
  replicas: 1
  selector: {matchLabels: {app: web}}
  template:
    metadata: {labels: {app: web}}
    spec:
      containers:
        - name: web
          image: $fake_image
          imagePullPolicy: Never
          args: [--source=web, --address=:9999]
EOF

k -n engine rollout status deploy/fake-signals --timeout=180s >/dev/null
k -n engine rollout status deploy/envoy --timeout=180s >/dev/null
k -n e2e-client wait pod/toolbox --for=condition=Ready --timeout=180s >/dev/null

# --- the watcher ------------------------------------------------------------
log "installing the chart"
helm --kubeconfig "$kubeconfig" install turf-watcher "$root/charts/turf-watcher-kubernetes" \
  --namespace turf-system --create-namespace \
  --set engine.url=http://envoy.engine.svc:8080 \
  --set source=$source_name \
  --set token.audience=$audience \
  --set image.repository=turf-watcher-kubernetes --set image.tag=e2e --set image.pullPolicy=Never \
  --set 'extraArgs={--heartbeat=5s,--log-level=debug}' >"$work/helm-install.txt"
grep -q "subject:  $subject" "$work/helm-install.txt" || fail "NOTES print the token's subject" "$(cat "$work/helm-install.txt")"
grep -q "audience: $audience" "$work/helm-install.txt" || fail "NOTES print the token's audience"

# --- helpers ----------------------------------------------------------------
tb() { k -n e2e-client exec toolbox -- "$@"; }
admin() { # method path [json]
  if [ $# -ge 3 ]; then
    tb curl -sS --fail-with-body -X "$1" -H 'Content-Type: application/json' --data "$3" "http://fake-signals.engine.svc:8090$2"
  else
    tb curl -sS --fail-with-body -X "$1" "http://fake-signals.engine.svc:8090$2"
  fi
}
received() { admin GET /admin/received >"$work/received.json" && cat "$work/received.json"; }
# What the proxy answers, the body and then the status on its own line:
# proxy_answer path method token [curl args...]
proxy_answer() {
  local path=$1 method=$2 token=$3
  shift 3
  local auth=()
  if [ -n "$token" ]; then auth=(-H "Authorization: Bearer $token"); fi
  tb curl -s -w '\n%{http_code}' -X "$method" ${auth[@]+"${auth[@]}"} -H 'Content-Type: application/json' \
    --data "{\"provider\":\"$provider\"}" "$@" "http://envoy.engine.svc:8080$path"
}
# await seconds description command...: polls until the command succeeds.
await() {
  local secs=$1 what=$2
  shift 2
  local end=$((SECONDS + secs))
  while [ $SECONDS -lt $end ]; do
    if "$@" >/dev/null 2>&1; then pass "$what"; return 0; fi
    sleep 2
  done
  if "$@" >/dev/null 2>&1; then pass "$what"; return 0; fi
  fail "$what" "not within ${secs}s"
}
pod_field() { k -n turf-system get pod -l app.kubernetes.io/instance=turf-watcher -o jsonpath="{.items[0].$1}"; }
ready() { [ "$(pod_field 'status.conditions[?(@.type=="Ready")].status')" = True ]; }
not_ready() { [ "$(pod_field 'status.conditions[?(@.type=="Ready")].status')" = False ]; }

# The watched objects, as a message names them.
object() { printf '{"resource_type":"%s","identity":%s}' "$1" "$2"; }
id_flags=$(object kubernetes_config_map_v1 '{"namespace":"e2e-app","name":"flags","kind":"ConfigMap","api_version":"v1"}')
web='{"api_version":"apps/v1","kind":"Deployment","namespace":"e2e-app","name":"web"}'
id_web=$(object kubernetes_deployment_v1 "$web")
id_web_legacy=$(object kubernetes_deployment "$web") # another workspace's name for it
id_missing=$(object kubernetes_config_map_v1 '{"api_version":"v1","kind":"ConfigMap","name":"missing","namespace":"e2e-app"}')
id_late=$(object kubernetes_config_map_v1 '{"name":"late","api_version":"v1","namespace":"e2e-app","kind":"ConfigMap"}')
id_secret=$(object kubernetes_secret_v1 '{"api_version":"v1","kind":"Secret","name":"creds","namespace":"e2e-app"}')
watch_set() { # object...
  local items
  items=$(printf '%s\n' "$@" | jq -s -c .)
  admin PUT /admin/watch-set "{\"provider\":\"$provider\",\"items\":$items}" >/dev/null
}

# jq over what the fake received. $id arguments are compared as compact JSON
# text, key order included: they must come back exactly as given.
rq() { received | jq -e "$@"; }
resync_has() { # jq condition on an item, given $id
  rq --arg id "$1" "[.posts[].events[] | select(.type == \"build.turf.resync\") | .data.items[]
    | select(({resource_type, identity} | tojson) == \$id) | select($2)] | length > 0"
}
signal_has() { # object, jq condition on .data
  rq --arg id "$1" "[.posts[].events[] | select(.type == \"build.turf.signal\") | .data
    | select(({resource_type, identity} | tojson) == \$id) | select($2)] | length > 0"
}

# --- phase 1: wide RBAC -----------------------------------------------------
log "phase 1: the watcher, the proxy, the protocol"
await 180 "the watcher becomes Ready" ready
pod_uid=$(pod_field metadata.uid)

watch_set "$id_flags" "$id_web_legacy" "$id_web" "$id_missing"
await 90 "resync: the ConfigMap is present with a resource version" \
  resync_has "$id_flags" '(.resource_version // "") != "" and (.absent | not) and (.uncovered | not)'
await 30 "resync: the Deployment is present with a resource version" \
  resync_has "$id_web" '(.resource_version // "") != "" and (.absent | not)'
await 30 "resync: the missing ConfigMap is absent: true" resync_has "$id_missing" '.absent == true'
await 60 "heartbeats arrive (at least 2)" \
  rq '[.posts[].events[] | select(.type == "build.turf.heartbeat")] | length >= 2'
await 30 "the watcher is Ready with the watch set applied" ready

k -n e2e-app patch configmap flags --type merge -p '{"data":{"mode":"red"}}' >/dev/null
await 60 "patch ConfigMap data: a signal with the exact identity and kinds [data]" \
  signal_has "$id_flags" '.kinds == ["data"] and (.resource_version // "") != ""'

k -n e2e-app scale deployment web --replicas=2 >/dev/null
await 60 "scale Deployment: a signal with the exact identity and kind spec" \
  signal_has "$id_web" '(.kinds | index("spec")) != null'
await 30 "and another for the second resource type that holds it" \
  signal_has "$id_web_legacy" '(.kinds | index("spec")) != null'

k -n e2e-app delete configmap flags >/dev/null
await 60 "delete ConfigMap: a signal with kinds [\"deleted\"]" signal_has "$id_flags" '.kinds == ["deleted"]'

received >/dev/null
if jq -e '([.posts[] | select(.path | endswith("/Post"))] | length) > 0 and (.watch_set_calls | length) > 0' "$work/received.json" >/dev/null; then
  pass "the fake received posts and watch set calls on the source's paths"
else
  fail "the fake received posts and watch set calls on the source's paths"
fi
if jq -e '[.posts[].headers, .watch_set_calls[].headers] | all(has("X-Envoy-Expected-Rq-Timeout-Ms"))' "$work/received.json" >/dev/null; then
  pass "every request reached the fake through the proxy"
else
  fail "every request reached the fake through the proxy"
fi
if jq -e '[.posts[].headers, .watch_set_calls[].headers] | map(keys[] | ascii_downcase) | index("authorization") == null' "$work/received.json" >/dev/null; then
  pass "no Authorization header reached the fake"
else
  fail "no Authorization header reached the fake"
fi
if jq -e '.violations == []' "$work/received.json" >/dev/null; then
  pass "no protocol violations recorded by the fake"
else
  fail "no protocol violations recorded by the fake" "$(jq -c .violations "$work/received.json")"
fi

log "the proxy"
own_path=/restate/scope/$source_name/call/turf.Signals/$source_name/WatchSet
tok_watcher=$(k -n turf-system create token turf-watcher --audience "$audience")
tok_wrong_aud=$(k -n turf-system create token turf-watcher --audience https://elsewhere.e2e.test)
tok_intruder=$(k -n e2e-client create token intruder --audience "$audience")
# expect status description path method token [curl args...]; a status of
# 403:<text> also wants <text> in the body, to tell which filter answered.
expect() {
  local want=$1 what=$2 code=${1%%:*} text=
  [ "$want" != "$code" ] && text=${want#*:}
  shift 2
  local out got body
  out=$(proxy_answer "$@") || true
  got=$(printf '%s\n' "$out" | tail -n1)
  body=$(printf '%s\n' "$out" | sed '$d')
  if [ "$got" = "$code" ] && { [ -z "$text" ] || [[ $body == *"$text"* ]]; }; then
    pass "$what -> $code${text:+ ($text)}"
  else
    fail "$what -> $code${text:+ ($text)}" "got $got: $body"
  fi
}
expect 200 "the watcher's token, its own WatchSet path" "$own_path" POST "$tok_watcher"
expect "401:Jwt is missing" "no token" "$own_path" POST ""
expect 401 "a malformed token" "$own_path" POST "not.a.jwt"
# The watcher's header and claims under another token's signature.
expect "401:Jwt verification fails" "a forged signature" "$own_path" POST "${tok_watcher%.*}.${tok_intruder##*.}"
# Envoy's jwt_authn answers a token for another audience 403, not 401: it is
# the one verification failure it reports as Forbidden.
expect "403:Audiences in Jwt are not allowed" "the watcher's token for another audience" "$own_path" POST "$tok_wrong_aud"
expect "403:RBAC: access denied" "another service account's token, same audience" "$own_path" POST "$tok_intruder"
expect "403:RBAC: access denied" "the watcher's token, another source's Post" /restate/scope/other/call/turf.Signals/other/Post POST "$tok_watcher"
expect "403:RBAC: access denied" "the watcher's token, a path outside turf.Signals" /admin/received POST "$tok_watcher"
expect "403:RBAC: access denied" "the watcher's token, another engine service" /restate/scope/$source_name/call/turf.Drift/$source_name/Post POST "$tok_watcher"
expect "403:RBAC: access denied" "the watcher's token, its own path with GET" "$own_path" GET "$tok_watcher"
expect "403:RBAC: access denied" "the watcher's token, a .. path into another source" \
  "/restate/scope/$source_name/call/turf.Signals/$source_name/../../../other/call/turf.Signals/other/Post" POST "$tok_watcher" --path-as-is

log "following the watch set"
watch_set "$id_flags" "$id_web_legacy" "$id_web" "$id_missing" "$id_late"
await 90 "a watch set change: the new ConfigMap appears in a resync" \
  resync_has "$id_late" '(.resource_version // "") != ""'
k -n e2e-app patch configmap late --type merge -p '{"data":{"mode":"yellow"}}' >/dev/null
await 60 "a watch set change: the new ConfigMap is watched (a data signal)" signal_has "$id_late" '.kinds == ["data"]'
if [ "$(pod_field metadata.uid)" = "$pod_uid" ] && [ "$(pod_field 'status.containerStatuses[0].restartCount')" = 0 ]; then
  pass "the watch set change needed no restart"
else
  fail "the watch set change needed no restart"
fi

log "the source unregistered and registered again"
admin PUT /admin/registered '{"registered":false}' >/dev/null
if [ "$(tb curl -s -o /dev/null -w '%{http_code}' -X POST -H 'Content-Type: application/json' --data "{\"provider\":\"$provider\"}" http://fake-signals.engine.svc:8090$own_path)" = 404 ]; then
  pass "the fake answers 404 for the unregistered source"
else
  fail "the fake answers 404 for the unregistered source"
fi
await 90 "unregistered: the watcher is not Ready" not_ready
sleep 10
if not_ready && [ "$(pod_field metadata.uid)" = "$pod_uid" ] && [ "$(pod_field 'status.containerStatuses[0].restartCount')" = 0 ]; then
  pass "unregistered: no restart, still not Ready"
else
  fail "unregistered: no restart, still not Ready"
fi
admin PUT /admin/registered "{\"registered\":true,\"providers\":[\"$provider\"]}" >/dev/null
await 120 "registered again: the watcher is Ready" ready
if [ "$(pod_field metadata.uid)" = "$pod_uid" ] && [ "$(pod_field 'status.containerStatuses[0].restartCount')" = 0 ]; then
  pass "registered again: the same pod, no restart"
else
  fail "registered again: the same pod, no restart"
fi

# --- phase 2: narrowed RBAC -------------------------------------------------
log "phase 2: narrowed RBAC"
cat >"$work/narrow.yaml" <<'EOF'
rbac:
  rules:
    - apiGroups: [""]
      resources: [configmaps]
      verbs: [get, list, watch]
    - apiGroups: [apps]
      resources: [deployments]
      verbs: [get, list, watch]
EOF
helm --kubeconfig "$kubeconfig" upgrade turf-watcher "$root/charts/turf-watcher-kubernetes" \
  --namespace turf-system --reuse-values -f "$work/narrow.yaml" >/dev/null
if k auth can-i list secrets -n e2e-app --as "$subject" >/dev/null 2>&1; then
  fail "the narrowed ClusterRole no longer grants Secrets"
else
  pass "the narrowed ClusterRole no longer grants Secrets"
fi
watch_set "$id_flags" "$id_web_legacy" "$id_web" "$id_missing" "$id_late" "$id_secret"
await 120 "narrowed RBAC: the Secret is uncovered with a reason" \
  resync_has "$id_secret" '.uncovered == true and (.reason // "") != ""'
if resync_has "$id_secret" '.absent == true' >/dev/null 2>&1; then
  fail "narrowed RBAC: the Secret is never reported absent"
else
  pass "narrowed RBAC: the Secret is never reported absent"
fi
await 60 "narrowed RBAC: readable kinds are still present in the same resync" \
  rq --arg s "$id_secret" --arg l "$id_late" '[.posts[].events[] | select(.type == "build.turf.resync") | .data.items
    | select(any(.[]; ({resource_type, identity} | tojson) == $s and .uncovered == true))
    | select(any(.[]; ({resource_type, identity} | tojson) == $l and (.resource_version // "") != ""))] | length > 0'
await 30 "narrowed RBAC: the watcher stays Ready" ready
if [ "$(pod_field metadata.uid)" = "$pod_uid" ]; then
  pass "narrowed RBAC: the same pod throughout"
else
  fail "narrowed RBAC: the same pod throughout"
fi

# --- summary ----------------------------------------------------------------
log "summary"
printf '%s\n' "${results[@]}"
if [ "$failed" = 0 ]; then
  echo "e2e: PASS (${#results[@]} checks)"
else
  echo "e2e: FAIL" >&2
  exit 1
fi
