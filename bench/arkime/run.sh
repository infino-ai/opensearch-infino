#!/usr/bin/env bash
# Run Arkime's viewer test suite (https://github.com/arkime/arkime/tree/main/tests)
# against one opensearch-infino node in proxy mode. Runs on the test host: Linux
# with Docker and the compose plugin.
#
#   PLUGIN_REF=<commit> INFINO_URI_BASE=az://<container>/<prefix> INFINO_AZURE_ACCOUNT=<account> \
#     bench/arkime/run.sh
#
# Each run stores its tables under INFINO_URI_BASE/<run id>, so runs never share
# tables. Arkime is built and tested in the image and with the build options
# Arkime's own CI runs its viewer tests with. The run exits with the suite's
# status: 0 only when every test passed. Results land in $WORK/results/<run id>:
# viewer.log (the suite's output), node.log, mem.csv (the node container's
# memory every 5 s) and summary.txt.
set -euo pipefail

HERE=$(cd "$(dirname "$0")" && pwd)
WORK=${WORK:-$HOME/arkime-run}
PLUGIN_REPO=${PLUGIN_REPO:-https://github.com/infino-ai/opensearch-infino.git}
PLUGIN_REF=${PLUGIN_REF:?set PLUGIN_REF to the plugin commit to test}
# Arkime main at a commit whose CI run passed (2026-12-11), and the image and
# build options of the CI job that runs the viewer tests (arch-x86_64).
ARKIME_REF=${ARKIME_REF:-b5c0bb4bd4b39550a45f0d11bfcac8d0c468eead}
ARKIME_IMAGE=${ARKIME_IMAGE:-andywick/arkime-build-arch:6.0.0-7}
ARKIME_BUILDOPT=${ARKIME_BUILDOPT:---kafka}
INFINO_URI_BASE=${INFINO_URI_BASE:?set INFINO_URI_BASE, e.g. az://container/prefix}
INFINO_AZURE_ACCOUNT=${INFINO_AZURE_ACCOUNT:-}
OPENSEARCH_VERSION=${OPENSEARCH_VERSION:-3.9.0}
HEAP=${HEAP:-4g}
ES=http://127.0.0.1:9200

RUN_ID=${RUN_ID:-$(date -u +%Y%m%dT%H%M%SZ)}
RESULTS=$WORK/results/$RUN_ID
mkdir -p "$RESULTS/tmp" "$WORK/opt-arkime"
log() { echo "[arkime-run $(date -u +%H:%M:%S)] $*" | tee -a "$RESULTS/summary.txt"; }

# --- The plugin node, proxy mode ---------------------------------------------
if [ ! -d "$WORK/plugin/.git" ]; then
  git clone -q "$PLUGIN_REPO" "$WORK/plugin"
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
compose=(docker compose --project-directory "$WORK/plugin" -f "$WORK/plugin/docker-compose.yml" -f "$HERE/compose.arkime.yml")

log "run $RUN_ID: plugin $plugin_sha, OpenSearch $OPENSEARCH_VERSION, proxy mode, storage $uri${INFINO_AZURE_ACCOUNT:+ (account $INFINO_AZURE_ACCOUNT)}, heap $HEAP"
log "arkime $ARKIME_REF in $ARKIME_IMAGE ($ARKIME_BUILDOPT)"

"${compose[@]}" down -v --remove-orphans >/dev/null 2>&1 || true
log "building and starting the node"
"${compose[@]}" up --build -d --wait --wait-timeout 900

# Every index the node creates must be in proxy mode, on the storage above.
curl -sf -XPUT "$ES/arkime-run-probe" -H 'Content-Type: application/json' -d '{}' >/dev/null
mode=$(curl -sf "$ES/arkime-run-probe/_settings?include_defaults=true&flat_settings=true" \
  | python3 -c 'import sys,json; d=json.load(sys.stdin)["arkime-run-probe"]; print({**d.get("defaults",{}),**d["settings"]}.get("index.infino.mode","<unset>"))')
curl -sf -XDELETE "$ES/arkime-run-probe" >/dev/null
if [ "$mode" != proxy ]; then
  log "FAIL: a new index's index.infino.mode is '$mode', not proxy"
  exit 2
fi
log "new indices are in proxy mode"

# Container memory every 5 s until the suite ends.
( while true; do
    printf '%s,%s\n' "$(date -u +%s)" "$(docker stats --no-stream --format '{{.MemUsage}}' opensearch-infino | cut -d/ -f1 | tr -d ' ')"
    sleep 5
  done ) > "$RESULTS/mem.csv" 2>/dev/null &
sampler=$!
trap 'kill $sampler 2>/dev/null || true' EXIT

# --- Arkime ------------------------------------------------------------------
if [ ! -d "$WORK/arkime/.git" ]; then
  git clone -q https://github.com/arkime/arkime.git "$WORK/arkime"
fi
git -C "$WORK/arkime" fetch -q origin "$ARKIME_REF"
git -C "$WORK/arkime" checkout -q --detach FETCH_HEAD

# The build installs packages into its container (pcre, a newer OpenSSL), and
# the binaries need them, so the tests run in an image of that container, as
# Arkime's CI runs both in one job.
built_image=arkime-built:${ARKIME_REF:0:12}
mounts=(-v "$WORK/arkime:/arkime" -v "$WORK/opt-arkime:/opt/arkime" -w /arkime)

if ! docker image inspect "$built_image" >/dev/null 2>&1; then
  log "building Arkime"
  docker rm -f arkime-build >/dev/null 2>&1 || true
  docker run --name arkime-build --network host "${mounts[@]}" "$ARKIME_IMAGE" bash -c "
    set -e
    git config --global --add safe.directory /arkime
    ./easybutton-build.sh $ARKIME_BUILDOPT
    export PATH=/opt/arkime/bin:\$PATH
    INSTALL_BUNDLE=bundle make install
    rm -rf /opt/arkime/lua && cp -r capture/plugins/lua/samples /opt/arkime/lua
    ldd capture/capture | grep 'not found' && exit 1 || true
  " > "$RESULTS/arkime-build.log" 2>&1 || { log "FAIL: Arkime build, see arkime-build.log"; tail -30 "$RESULTS/arkime-build.log"; exit 2; }
  docker commit arkime-build "$built_image" >/dev/null
  docker rm arkime-build >/dev/null
fi
arkime_run=(docker run --rm --network host "${mounts[@]}" -v "$RESULTS/tmp:/tmp" "$built_image")

# --- The suite ---------------------------------------------------------------
log "running Arkime's viewer tests"
start=$(date +%s)
set +e
"${arkime_run[@]}" bash -c 'export PATH=/opt/arkime/bin:$PATH; cd tests && G_SLICE=always-malloc ./tests.pl --viewer --debug' \
  > "$RESULTS/viewer.log" 2>&1
status=$?
set -e
elapsed=$(( $(date +%s) - start ))

kill $sampler 2>/dev/null || true
docker logs opensearch-infino > "$RESULTS/node.log" 2>&1 || true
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
print(f"{best / 2**30:.1f} GiB")')

log "suite exit $status after ${elapsed}s; node container peak memory $peak"
grep -E '^(Files=|Result:)|Failed|Wstat|Parse errors|not ok' "$RESULTS/viewer.log" | tee -a "$RESULTS/summary.txt" || true
log "results in $RESULTS"
exit $status
