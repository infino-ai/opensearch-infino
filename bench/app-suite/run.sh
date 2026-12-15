#!/usr/bin/env bash
# Run an application's test suite against one opensearch-infino node in proxy
# mode. Dedicated host only: Linux with Docker and the compose plugin. The node
# uses its own compose project, image and container names.
#
#   APP_REPO=<git url> APP_REF=<commit> APP_IMAGE=<build image> \
#   APP_BUILD_CMD=<build and install command> APP_BUILD_OPTS=<build options> \
#   APP_TEST_CMD=<test command> PLUGIN_REF=<commit> \
#   INFINO_URI_BASE=az://<container>/<prefix> INFINO_AZURE_ACCOUNT=<account> \
#     bench/app-suite/run.sh
#
# Each run stores its tables under INFINO_URI_BASE/<run id>, so runs never share
# tables. The application is cloned at APP_REF, built in APP_IMAGE with
# APP_BUILD_CMD, and tested with APP_TEST_CMD in the image that build leaves.
# APP_BUILD_OPTS is exported to both commands. The run exits with the suite's
# status: 0 only when every test passed and the node is still running. Results
# land in $WORK/results/<run id>:
# test.log (the suite's output), node.log, mem.csv (the node container's memory
# every 5 s) and summary.txt.
set -euo pipefail

HERE=$(cd "$(dirname "$0")" && pwd)
WORK=${WORK:-$HOME/app-suite-run}
PLUGIN_REPO=${PLUGIN_REPO:-https://github.com/infino-ai/opensearch-infino.git}
PLUGIN_REF=${PLUGIN_REF:?set PLUGIN_REF to the plugin commit to test}
APP_REPO=${APP_REPO:?set APP_REPO to the application git repository}
APP_REF=${APP_REF:?set APP_REF to the application commit to test}
APP_IMAGE=${APP_IMAGE:?set APP_IMAGE to the application build image}
APP_BUILD_OPTS=${APP_BUILD_OPTS?set APP_BUILD_OPTS to the application build options, or to empty for none}
APP_BUILD_CMD=${APP_BUILD_CMD:?set APP_BUILD_CMD to the application build and install command}
APP_TEST_CMD=${APP_TEST_CMD:?set APP_TEST_CMD to the application test command}
INFINO_URI_BASE=${INFINO_URI_BASE:?set INFINO_URI_BASE, e.g. az://container/prefix}
INFINO_AZURE_ACCOUNT=${INFINO_AZURE_ACCOUNT:-}
OPENSEARCH_VERSION=${OPENSEARCH_VERSION:-3.9.0}
HEAP=${HEAP:-4g}
ES=http://127.0.0.1:9200
NODE_CONTAINER=app-suite-opensearch

RUN_ID=${RUN_ID:-$(date -u +%Y%m%dT%H%M%SZ)}
# Each run gets its own compose project so down -v removes only its own volumes.
# Compose project names are lowercase and allow fewer characters than RUN_ID.
COMPOSE_PROJECT=app-suite-$(printf '%s' "$RUN_ID" | tr '[:upper:]' '[:lower:]' | tr -cd 'a-z0-9_-')
RESULTS=$WORK/results/$RUN_ID
mkdir -p "$RESULTS/tmp"
log() { echo "[app-suite $(date -u +%H:%M:%S)] $*" | tee -a "$RESULTS/summary.txt"; }

# --- The plugin node, proxy mode ---------------------------------------------
if [ ! -d "$WORK/plugin/.git" ]; then
  git clone -q "$PLUGIN_REPO" "$WORK/plugin"
else
  git -C "$WORK/plugin" remote set-url origin "$PLUGIN_REPO"
fi
git -C "$WORK/plugin" fetch -q origin "$PLUGIN_REF"
git -C "$WORK/plugin" checkout -q --detach FETCH_HEAD
plugin_sha=$(git -C "$WORK/plugin" rev-parse HEAD)

uri="${INFINO_URI_BASE%/}/$RUN_ID"
cat > "$WORK/plugin/.env" <<EOF
OPENSEARCH_VERSION=$OPENSEARCH_VERSION
GRADLE_IMAGE=gradle:9-jdk21
# Unused with the security plugin off, but docker-compose.yml requires it.
OPENSEARCH_ADMIN_PASSWORD=$(openssl rand -hex 16)
INFINO_STORAGE=local
INFINO_URI=$uri
INFINO_AZURE_ACCOUNT=$INFINO_AZURE_ACCOUNT
INFINO_DEFAULT_MODE_ENABLED=false
OPENSEARCH_JAVA_OPTS=-Xms$HEAP -Xmx$HEAP
EOF
compose=(docker compose -p "$COMPOSE_PROJECT" --project-directory "$WORK/plugin" -f "$WORK/plugin/docker-compose.yml" -f "$HERE/compose.app-suite.yml")

log "run $RUN_ID: plugin $plugin_sha, OpenSearch $OPENSEARCH_VERSION, proxy mode, storage $uri${INFINO_AZURE_ACCOUNT:+ (account $INFINO_AZURE_ACCOUNT)}, heap $HEAP"

"${compose[@]}" down -v --remove-orphans >/dev/null 2>&1 || true
# The container name is fixed across runs, so remove the previous app-suite
# run's container before up. A developer's `opensearch-infino` container has a
# different name and is left alone.
docker rm -f "$NODE_CONTAINER" >/dev/null 2>&1 || true
log "building and starting the node"
"${compose[@]}" up --build -d --wait --wait-timeout 900

# Every index the node creates must be in proxy mode, on the storage above.
curl -sf -XPUT "$ES/app-suite-run-probe" -H 'Content-Type: application/json' -d '{}' >/dev/null
mode=$(curl -sf "$ES/app-suite-run-probe/_settings?include_defaults=true&flat_settings=true" \
  | python3 -c 'import sys,json; d=json.load(sys.stdin)["app-suite-run-probe"]; print({**d.get("defaults",{}),**d["settings"]}.get("index.infino.mode","<unset>"))')
curl -sf -XDELETE "$ES/app-suite-run-probe" >/dev/null
if [ "$mode" != proxy ]; then
  log "FAIL: a new index's index.infino.mode is '$mode', not proxy"
  exit 2
fi
log "new indices are in proxy mode"

# Container memory every 5 s until the suite ends.
( while true; do
    printf '%s,%s\n' "$(date -u +%s)" "$(docker stats --no-stream --format '{{.MemUsage}}' "$NODE_CONTAINER" | cut -d/ -f1 | tr -d ' ')"
    sleep 5
  done ) > "$RESULTS/mem.csv" 2>/dev/null &
sampler=$!
trap 'kill $sampler 2>/dev/null || true' EXIT

# --- The application ---------------------------------------------------------
if [ ! -d "$WORK/app/.git" ]; then
  git clone -q "$APP_REPO" "$WORK/app"
else
  git -C "$WORK/app" remote set-url origin "$APP_REPO"
fi
git -C "$WORK/app" fetch -q origin "$APP_REF"
git -C "$WORK/app" checkout -q --detach FETCH_HEAD
app_sha=$(git -C "$WORK/app" rev-parse HEAD)
log "application $APP_REPO at $APP_REF resolved to $app_sha in $APP_IMAGE ($APP_BUILD_OPTS)"

# The checkout goes into the image at /app, not a bind mount, so the committed
# image carries the build output as well as the sources. The cache key covers
# the resolved checkout and every setting that affects the build.
settings_hash=$(printf '%s\0' "$APP_REPO" "$APP_IMAGE" "$APP_BUILD_CMD" "$APP_BUILD_OPTS" | sha256sum | cut -c1-12)
built_image=app-suite-built:${app_sha}-${settings_hash}
mounts=(-v "$WORK/app:/src:ro")

if ! docker image inspect "$built_image" >/dev/null 2>&1; then
  log "building application at $app_sha: $APP_BUILD_CMD"
  docker rm -f app-suite-build >/dev/null 2>&1 || true
  docker run --name app-suite-build --network host "${mounts[@]}" \
    -e APP_BUILD_CMD="$APP_BUILD_CMD" -e APP_BUILD_OPTS="$APP_BUILD_OPTS" \
    "$APP_IMAGE" bash -c '
      set -e
      rm -rf /app
      mkdir -p /app
      cp -a /src/. /app/
      cd /app
      git config --global --add safe.directory /app
      bash -c "$APP_BUILD_CMD"
    ' > "$RESULTS/app-build.log" 2>&1 || { log "FAIL: application build, see app-build.log"; tail -30 "$RESULTS/app-build.log"; exit 2; }
  docker commit app-suite-build "$built_image" >/dev/null
  docker rm app-suite-build >/dev/null
else
  log "reusing application build $built_image"
fi
app_run=(docker run --rm --network host -w /app -v "$RESULTS/tmp:/tmp" -e APP_BUILD_OPTS="$APP_BUILD_OPTS" "$built_image")

# --- The suite ---------------------------------------------------------------
log "running the application's test suite: $APP_TEST_CMD"
start=$(date +%s)
set +e
"${app_run[@]}" bash -c "$APP_TEST_CMD" > "$RESULTS/test.log" 2>&1
status=$?
suite_status=$status
set -e
elapsed=$(( $(date +%s) - start ))

# The test container runs as root, so give its /tmp writes back to the user who
# started the run rather than leaving files only sudo can remove.
if ! docker run --rm --user root --entrypoint chown \
    -v "$RESULTS/tmp:/tmp" "$built_image" -R "$(id -u):$(id -g)" /tmp >/dev/null; then
  log "warning: could not change ownership of $RESULTS/tmp"
fi

kill $sampler 2>/dev/null || true
node_state=$(docker inspect -f '{{.State.Status}}' "$NODE_CONTAINER" 2>/dev/null || echo missing)
if [ "$node_state" != running ]; then
  log "FAIL: node container $NODE_CONTAINER is $node_state after the suite"
  if [ "$status" -eq 0 ]; then status=1; fi
fi
docker logs "$NODE_CONTAINER" > "$RESULTS/node.log" 2>&1 || true
peak=$(cut -d, -f2 "$RESULTS/mem.csv" | python3 -c '
import sys
units = {"B": 1, "KiB": 2**10, "MiB": 2**20, "GiB": 2**30}
best = 0
for v in sys.stdin:
    v = v.strip()
    for u in sorted(units, key=len, reverse=True):
        if v.endswith(u):
            best = max(best, float(v[: -len(u)]) * units[u])
            break
print(f"{best / 2**30:.1f} GiB")') || peak=unknown

log "suite exit $suite_status after ${elapsed}s; node container peak memory $peak"
log "results in $RESULTS"
exit $status