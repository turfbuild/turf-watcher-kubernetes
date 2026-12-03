#!/usr/bin/env bash
# Checks that the chart's schema refuses values it must: a missing engine.url,
# a missing source, and malformed ones.
set -euo pipefail

chart=${1:-charts/turf-watcher-kubernetes}
failed=0

refuse() {
  if helm template x "$chart" "$@" >/dev/null 2>&1; then
    echo "FAIL  the chart accepted: $*"
    failed=1
  else
    echo "PASS  refused: $*"
  fi
}

refuse --set source=prod-east
refuse --set engine.url=https://engine.example.com
refuse --set engine.url=https://engine.example.com --set source=Prod_East
refuse --set engine.url=https://engine.example.com --set source=-prod
refuse --set engine.url=https://engine.example.com --set source=a-name-that-is-longer-than-thirty-six-chars
refuse --set engine.url=engine.example.com --set source=prod-east
refuse --set engine.url=https://engine.example.com --set source=prod-east --set token.expirationSeconds=60

if helm template x "$chart" --set engine.url=https://engine.example.com --set source=prod-east >/dev/null; then
  echo "PASS  accepted: the two required values"
else
  echo "FAIL  the chart refused the two required values"
  failed=1
fi
exit "$failed"
