# An authenticating proxy with Envoy

The Turf engine's `turf.Signals` endpoint checks no credential. Put a proxy in front of
it that does. [`envoy.yaml`](envoy.yaml) is one: a static Envoy configuration that admits
one watcher to one drift source and nothing else on the engine's ingress.

It is tested: `make teste2e` fills in this file and runs it on a kind cluster in front of a
stand-in for the engine.

## What it does

The watcher sends `Authorization: Bearer <token>`, where the token is a projected
service account token from the watched cluster, minted for an audience you choose (the
chart's `token.audience`, which defaults to `engine.url`). Envoy handles each request in
three steps.

1. **`jwt_authn` verifies the token.** The signature must check against the cluster's keys,
   `iss` must be the cluster's service account issuer, `aud` must hold the audience, and
   the token must not be expired. The verified claims go to dynamic metadata
   (`payload_in_metadata: jwt_payload`) for the next filter.
2. **`rbac` admits one subject to one source.** The request is allowed only when the
   token's `iss` is that cluster, its `sub` is the watcher's service account,
   `system:serviceaccount:<namespace>:<name>`, the method is `POST`, and the path is
   exactly the source's `Post` or `WatchSet`:

   ```
   /restate/scope/<source>/call/turf.Signals/<source>/Post
   /restate/scope/<source>/call/turf.Signals/<source>/WatchSet
   ```

   Every other request is denied. Paths are normalized first (`normalize_path`,
   `merge_slashes`, escaped slashes rejected), so a `..` segment cannot reach another
   source.
3. **The router forwards** to the engine, with route and stream idle timeouts of 360
   seconds, above the five-minute ceiling of a watch set long poll.

The token is not forwarded. `jwt_authn` removes it once it is verified (`forward: false`,
the default, spelled out in the file), so no credential reaches the engine or its request
journal. The kind test checks that no request reaching the engine carries an
`Authorization` header.

| Request | Answer | From |
|---|---|---|
| no token, a malformed token, a bad signature, another issuer, an expired token | 401 | `jwt_authn` |
| a valid token for another audience | 403 (`Audiences in Jwt are not allowed`) | `jwt_authn` |
| a valid token for another subject, path or method | 403 (`RBAC: access denied`) | `rbac` |
| the watcher's token, a `POST` to its source's `Post` or `WatchSet` | the engine's answer | |

The watcher treats 401 and 403 alike: it stops watching, reports not ready, and asks again
with backoff.

## Filling it in

The file has placeholders for `envsubst`:

| Placeholder | Value |
|---|---|
| `JWT_ISSUER` | the watched cluster's service account issuer |
| `JWT_AUDIENCE` | the token's audience: the chart's `token.audience`, or its `engine.url` |
| `JWKS` | the cluster's public signing keys, as one line of JSON (`local_jwks` only) |
| `WATCHER_SUBJECT` | `system:serviceaccount:<namespace>:<service account>` |
| `SOURCE` | the drift source's name |
| `ENGINE_HOST`, `ENGINE_PORT` | the engine's ingress |

The chart's install notes print the subject and the audience.

Name the variables when you run `envsubst`, so it touches nothing else:

```sh
envsubst '$JWT_ISSUER $JWT_AUDIENCE $JWKS $WATCHER_SUBJECT $SOURCE $ENGINE_HOST $ENGINE_PORT' \
  < envoy.yaml > envoy.filled.yaml
docker run --rm -v "$PWD/envoy.filled.yaml:/etc/envoy/envoy.yaml:ro" \
  envoyproxy/envoy:v1.40.2 --mode validate -c /etc/envoy/envoy.yaml
```

### A private cluster (kind, on-premises)

Read the issuer and the keys from the API server, with any credential that may:

```sh
export JWT_ISSUER=$(kubectl get --raw /.well-known/openid-configuration | jq -r .issuer)
export JWKS=$(kubectl get --raw /openid/v1/jwks | jq -c .)
export JWT_AUDIENCE=https://signals.example.com
export WATCHER_SUBJECT=system:serviceaccount:turf-system:turf-watcher
export SOURCE=prod-east
export ENGINE_HOST=turf-engine.internal ENGINE_PORT=8080
```

The keys are inline, so fill the file again and restart Envoy when the cluster rotates its
service account signing keys.

### A cloud cluster

A managed cluster publishes its keys at a public URL. Its discovery document names the
issuer and that URL:

```sh
kubectl get --raw /.well-known/openid-configuration | jq '{issuer, jwks_uri}'
```

Replace `local_jwks` with the commented `remote_jwks` block, set `http_uri.uri` to the
`jwks_uri`, and uncomment the `jwks` cluster with the URL's host. Envoy then fetches the keys
itself and follows rotation. `JWKS` is no longer needed.

### TLS

The listener is plain HTTP so the kind test can run the file as it is. In front of a real
engine, give it your certificate: uncomment the `transport_socket` on the filter chain and
mount the certificate and key. Without TLS the token crosses the network in clear.

## More than one source

Each watched cluster is a `jwt_authn` provider (its issuer and keys); each drift source is
an RBAC policy (its watcher's issuer and subject, its two paths). To add a source fed from
a second cluster:

1. add a provider `cluster-b` beside `cluster-a`;
2. let the rule accept either provider:
   `requires: { requires_any: { requirements: [{ provider_name: cluster-a }, { provider_name: cluster-b }] } }`;
3. add a policy `source-b` like `source-a`, with cluster B's issuer, its watcher's subject
   and `source-b`'s paths. The file has it, commented out.

A policy checks the issuer as well as the subject, so a service account in one cluster
cannot pass for a namesake in another. A second source in the same cluster needs only
step 3, with the same issuer.

## Elsewhere

The same three checks fit any gateway or mesh that verifies JWTs and authorizes on claims
and paths. For example:

- **Envoy Gateway**: a `SecurityPolicy` with `jwt.providers` (issuer, audiences,
  `remoteJWKS`) and an `authorization` rule matching the `sub` claim, attached to an
  `HTTPRoute` that matches the source's two paths.
- **Istio**: a `RequestAuthentication` (issuer, `jwksUri` or `jwks`, `audiences`) and an
  `AuthorizationPolicy` that allows `requestPrincipals` of `<issuer>/<subject>` on the two
  paths with method `POST`.

Whatever the proxy, check that it strips the `Authorization` header before forwarding, and
that its timeouts let a five-minute long poll finish.
