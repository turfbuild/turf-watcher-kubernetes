# Releasing

A release is three things, all from one `v*` tag:

- the image `ghcr.io/turfbuild/turf-watcher-kubernetes:<version>`, for linux/amd64 and
  linux/arm64, signed with keyless cosign, with build provenance and an SPDX SBOM attested
  and pushed beside it;
- the chart `oci://ghcr.io/turfbuild/charts/turf-watcher-kubernetes`, version
  `<version>`, whose default values pin that image by digest, signed and attested the same
  way;
- a draft GitHub release carrying the chart package, `install.yaml` (the chart rendered
  with placeholder values) and `SHA256SUMS`, whose files are attested too.

The version is the tag without its `v`: tag `v0.1.0` releases image `0.1.0` and chart
`0.1.0`, whose `appVersion` is also `0.1.0`.

## Setup, once

- **Environment.** The `release` environment admits only `v*` tags. The workflow needs no
  secrets: it signs with the workflow's OIDC identity and pushes with `GITHUB_TOKEN`.
- **Packages.** After the first release, make the `turf-watcher-kubernetes` image package
  and the `charts/turf-watcher-kubernetes` chart package public, and link both to this
  repository.
- **Repository.** Immutable releases on; only admins can create `v*` tags.

## Cutting a release

1. `main` is green: CI (including the kind test), govulncheck and Security.
2. Tag and push. Versions are semver with a `v` prefix. Before 1.0, a change to the chart's
   values or the watcher's behaviour is a minor release, and a fix is a patch.

   ```sh
   git tag -a v0.1.0 -m v0.1.0
   git push origin v0.1.0
   ```

3. The Release workflow pushes and signs the image and the chart, and creates a **draft**
   release. The image and chart are public as soon as they are pushed; the draft holds back
   only the release notes and files.
4. Verify:

   ```sh
   v=0.1.0
   repo=turfbuild/turf-watcher-kubernetes
   id="https://github.com/$repo/.github/workflows/release.yml@refs/tags/v$v"
   issuer=https://token.actions.githubusercontent.com

   # The image: signature, provenance, SBOM.
   cosign verify ghcr.io/turfbuild/turf-watcher-kubernetes:$v \
     --certificate-identity "$id" --certificate-oidc-issuer "$issuer"
   gh attestation verify oci://ghcr.io/turfbuild/turf-watcher-kubernetes:$v --repo $repo
   gh attestation verify oci://ghcr.io/turfbuild/turf-watcher-kubernetes:$v --repo $repo \
     --predicate-type https://spdx.dev/Document/v2.3

   # The chart: signature and provenance, and its values pin the image's digest.
   cosign verify ghcr.io/turfbuild/charts/turf-watcher-kubernetes:$v \
     --certificate-identity "$id" --certificate-oidc-issuer "$issuer"
   gh attestation verify oci://ghcr.io/turfbuild/charts/turf-watcher-kubernetes:$v --repo $repo
   helm pull oci://ghcr.io/turfbuild/charts/turf-watcher-kubernetes --version $v -d /tmp/twk-$v
   helm show values /tmp/twk-$v/turf-watcher-kubernetes-$v.tgz | grep digest
   docker buildx imagetools inspect ghcr.io/turfbuild/turf-watcher-kubernetes:$v | grep Digest

   # The release's files.
   gh release download v$v --repo $repo --dir /tmp/twk-$v-release
   (cd /tmp/twk-$v-release && shasum -a 256 -c SHA256SUMS)
   gh attestation verify /tmp/twk-$v-release/install.yaml --repo $repo
   gh attestation verify /tmp/twk-$v-release/turf-watcher-kubernetes-$v.tgz --repo $repo
   ```

   If anything is wrong, delete the draft and the tag, fix, and release the next patch
   version: an image or chart version, once pushed, is never pushed again.
5. Edit the notes if needed, then publish.
6. Set `VERSION` in `GNUmakefile` to the next version with a `-dev` suffix, and the chart's
   `version` and `appVersion` in `Chart.yaml` to the next version, so a local build never
   carries a published version number.

## Security fixes

govulncheck runs on every push and pull request, and daily, with the Go that builds
releases, `go.mod`'s `toolchain`. The organization's Security workflow scans weekly.

| Finding | Fix |
| --- | --- |
| A vulnerable module | Bump it (Renovate usually opens the PR), then cut a patch release. |
| A Go security release | Renovate bumps `toolchain` in `go.mod` and the builder image in `Dockerfile`. Merge them, then cut a patch release. |
| The base image | Renovate bumps the distroless digest in `Dockerfile`. Merge it, then cut a patch release. |
| A vulnerability in the watcher itself | It arrives by private vulnerability reporting. Open a repository security advisory, fix it, cut a patch release, then publish the advisory with the fixed version. |
