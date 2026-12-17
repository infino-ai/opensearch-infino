#!/usr/bin/env bash
# Run an image the way the README's quick start does and check that the plugin
# serves it: the node comes up, lists the plugin at the expected version, loaded
# the bridge bundled for its arch, and an index takes writes and answers searches.
# The release workflow runs it on every image before publishing it.
#
#   scripts/smoke-image.sh <image> [<plugin version>]
#
# Env: PORT (default 9200), WAIT_SECONDS (default 300).
set -euo pipefail

IMAGE="${1:?usage: smoke-image.sh <image> [<plugin version>]}"
VERSION="${2:-}"
PORT="${PORT:-9200}"
WAIT_SECONDS="${WAIT_SECONDS:-300}"
NAME="infino-smoke-$$"
# The security plugin wants a strong password: upper, lower, digit and symbol.
PASSWORD="Smoke-$(od -An -N8 -tx1 /dev/urandom | tr -d ' \n')-Aa1!"
URL="https://localhost:$PORT"

api() { curl -sk -u "admin:$PASSWORD" "$@"; }
json() { api -H 'Content-Type: application/json' "$@"; }
fail() {
  echo "smoke: FAILED: $*" >&2
  docker logs "$NAME" 2>&1 | tail -200 >&2 || true
  exit 1
}
trap 'docker rm -f "$NAME" >/dev/null 2>&1 || true' EXIT

echo "smoke: starting $IMAGE"
# Exactly the flags the README's quick start gives.
docker run -d --name "$NAME" -p "$PORT:9200" \
  -e discovery.type=single-node \
  -e OPENSEARCH_INITIAL_ADMIN_PASSWORD="$PASSWORD" \
  "$IMAGE" >/dev/null

deadline=$((SECONDS + WAIT_SECONDS))
until api "$URL/_cluster/health" 2>/dev/null | grep -qE '"status":"(green|yellow)"'; do
  [ "$(docker inspect -f '{{.State.Running}}' "$NAME")" = true ] || fail "the container stopped"
  [ $SECONDS -lt $deadline ] || fail "the node was not healthy within ${WAIT_SECONDS}s"
  sleep 5
done
echo "smoke: the node is up"

plugins="$(api "$URL/_cat/plugins?h=component,version")"
echo "$plugins" | grep -q '^infino-engine ' || fail "_cat/plugins does not list infino-engine: $plugins"
if [ -n "$VERSION" ]; then
  echo "$plugins" | grep -qE "^infino-engine +${VERSION//./\\.} *$" || fail "infino-engine is not at $VERSION: $plugins"
fi
echo "smoke: $(echo "$plugins" | grep '^infino-engine ')"

bridge="$(docker logs "$NAME" 2>&1 | grep -m1 'loading the native bridge' || true)"
echo "$bridge" | grep -q 'bundled with the plugin for linux-' || fail "the node did not load the bundled bridge: ${bridge:-no line}"
echo "smoke: ${bridge##*\[infino\] }"

json -X PUT "$URL/smoke" -d '{"mappings":{"properties":{"msg":{"type":"text"},"n":{"type":"long"}}}}' \
  | grep -q '"acknowledged":true' || fail "could not create an index"
bulk="$(printf '%s\n' \
  '{"index":{"_id":"1"}}' '{"msg":"hello infino","n":1}' \
  '{"index":{"_id":"2"}}' '{"msg":"hello opensearch","n":2}' \
  '{"index":{"_id":"3"}}' '{"msg":"goodbye","n":3}' \
  | api -X POST "$URL/smoke/_bulk?refresh=true" -H 'Content-Type: application/x-ndjson' --data-binary @-)"
echo "$bulk" | grep -q '"errors":false' || fail "the bulk write failed: $bulk"
hits="$(json "$URL/smoke/_search" -d '{"query":{"match":{"msg":"hello"}}}')"
echo "$hits" | grep -qE '"total":\{"value":2,' || fail "a match query did not find the 2 documents: $hits"
count="$(api "$URL/smoke/_count")"
echo "$count" | grep -q '"count":3' || fail "_count is not 3: $count"
echo "smoke: an index took 3 documents and answered a search and a count"
echo "smoke: passed"
