#!/usr/bin/env bash
# Packages the chart for a release: the version as both chart version and
# appVersion, and the released image's digest written into its default values,
# so the chart installs exactly that image. Also renders install.yaml (the
# chart with placeholder values) and writes SHA256SUMS for both.
#
#   hack/release-chart.sh <version> <image digest> <output dir>
#
# The release workflow runs it after pushing the image; CI's release dry run
# runs it with the digest of an image it built and did not push.
set -euo pipefail

version=${1:?version}
digest=${2:?image digest}
out=${3:?output directory}
root=$(cd "$(dirname "$0")/.." && pwd)
name=turf-watcher-kubernetes

if ! [[ $version =~ ^[0-9]+\.[0-9]+\.[0-9]+(-[0-9A-Za-z.-]+)?$ ]]; then
  echo "release-chart: $version is not a semver version" >&2
  exit 1
fi
if ! [[ $digest =~ ^sha256:[a-f0-9]{64}$ ]]; then
  echo "release-chart: $digest is not a sha256 digest" >&2
  exit 1
fi

mkdir -p "$out"
stage=$(mktemp -d)
trap 'rm -rf "$stage"' EXIT
cp -R "$root/charts/$name" "$stage/"

values=$stage/$name/values.yaml
# image.digest is the only key in values.yaml spelled `  digest: ""`.
test "$(grep -c '^  digest: ""$' "$values")" = 1
sed -e "s|^  digest: \"\"\$|  digest: \"$digest\"|" "$values" >"$values.new"
mv "$values.new" "$values"
grep -q "^  digest: \"$digest\"\$" "$values"

helm package "$stage/$name" --version "$version" --app-version "$version" --destination "$out" >/dev/null
chart=$out/$name-$version.tgz

{
  echo "# Turf watcher for Kubernetes $version, rendered from its Helm chart with"
  echo "# placeholder values. Before applying it, replace engine.example.com and"
  echo "# my-source (TURF_WATCHER_ENGINE_URL, TURF_WATCHER_SOURCE and the token's"
  echo "# audience), and create the turf-system namespace."
  helm template turf-watcher "$chart" --namespace turf-system \
    --set engine.url=https://engine.example.com --set source=my-source
} >"$out/install.yaml"
grep -q "turf-watcher-kubernetes:$version@$digest" "$out/install.yaml"

(
  cd "$out"
  if command -v sha256sum >/dev/null; then
    sha256sum "$name-$version.tgz" install.yaml >SHA256SUMS
  else
    shasum -a 256 "$name-$version.tgz" install.yaml >SHA256SUMS
  fi
)
echo "$chart"
