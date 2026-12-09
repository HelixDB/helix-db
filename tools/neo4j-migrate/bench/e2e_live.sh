#!/usr/bin/env bash
# End-to-end correctness of a live migration under failures:
#   1. fresh Helix server (local disk), Neo4j loaded by import.sh with CDC FULL
#   2. live_writer.py mutates Neo4j for DURATION seconds
#   3. the migrator is SIGKILLed mid-snapshot, then resumed
#   4. the Helix server is SIGKILLed mid-snapshot (fast bulk loses its newest
#      acknowledged writes), then restarted while the migrator keeps running
#   5. after the writer stops, replay catches up, the migrator stops on SIGINT
#      (the source stays writable, so that stop is before cutover: exit 75)
#   6. verify compares counts and a sample covering most entities
# Exit status is verify's. Run on the bench box.
set -euo pipefail
cd "$(dirname "$0")"

BIN=${BIN:-/work/tree/target/release/helix-neo4j-migrate}
SERVER=${SERVER:-/work/helix-server}
SCALE=${SCALE:-20000}
DURATION=${DURATION:-90}
TPS=${TPS:-100}
OUT=${OUT:-/work/e2e}
SAMPLE=${SAMPLE:-60000}
RUN_ARGS=${RUN_ARGS:---fast-bulk --range-size 500 --concurrency 4}
export NEO4J_PASSWORD=${NEO4J_PASSWORD:-migration-bench}
export HELIX_URL=${HELIX_URL:-http://127.0.0.1:8080}
export NO_COLOR=1

start_server() {
  HELIX_DATA_DIR="$OUT/data" HELIX_HTTP_ADDR=0.0.0.0:8080 nohup "$SERVER" >>"$OUT/server.log" 2>&1 &
  echo $! >"$OUT/server.pid"
  until curl -sf "$HELIX_URL/readyz" >/dev/null; do sleep 0.2; done
}

pkill -f "$SERVER" || true
pkill -f helix-neo4j-migrate || true
sleep 1
rm -rf "$OUT" && mkdir -p "$OUT/data"
start_server

/work/venv/bin/python live_writer.py --uri "bolt://${NEO4J_URI:-localhost:7687}" --scale "$SCALE" --tps "$TPS" --duration "$DURATION" \
  --json "$OUT/live.json" >"$OUT/live.log" 2>&1 &
WRITER=$!
sleep 3

# shellcheck disable=SC2086
"$BIN" run $RUN_ARGS >"$OUT/run1.log" 2>&1 &
MIGRATOR=$!
sleep "${KILL_MIGRATOR_AFTER:-6}"
kill -9 "$MIGRATOR" || true
echo "migrator killed at $(date +%T)"

# shellcheck disable=SC2086
"$BIN" run $RUN_ARGS --follow >"$OUT/run2.log" 2>&1 &
MIGRATOR=$!
sleep "${KILL_SERVER_AFTER:-8}"
kill -9 "$(cat "$OUT/server.pid")"
echo "helix server killed at $(date +%T)"
sleep 2
start_server
echo "helix server restarted at $(date +%T)"

wait "$WRITER"
echo "live writer done: $(tail -c 400 "$OUT/live.json" | tr '\n' ' ')"
# Let replay drain what the writer produced, then stop cleanly.
until grep -q 'cdc_caught_up=true' <(tail -n 3 "$OUT/run2.log"); do
  kill -0 "$MIGRATOR" 2>/dev/null || { echo "migrator exited early"; tail -30 "$OUT/run2.log"; exit 1; }
  sleep 2
done
sleep 5
kill -INT "$MIGRATOR"
wait "$MIGRATOR" && code=0 || code=$?
[[ $code == 75 ]] || { echo "migrator exited $code, not 75"; tail -30 "$OUT/run2.log"; exit 1; }

"$BIN" verify --sample "$SAMPLE" | tee "$OUT/verify.json"
