#!/usr/bin/env bash
# Throughput of a live migration: the live writer runs against Neo4j for the
# whole snapshot, then stops; replay drains; verify compares a sample.
# Expects a fresh Helix at $HELIX_URL and Neo4j loaded by import.sh.
set -euo pipefail
cd "$(dirname "$0")"
BIN=${BIN:-/work/tree/target/release/helix-neo4j-migrate}
OUT=${OUT:-/work/bench-runs/live}
SCALE=${SCALE:-4000000}
TPS=${TPS:-200}
SAMPLE=${SAMPLE:-20000}
RUN_ARGS=${RUN_ARGS:---fast-bulk --concurrency 32}
export NEO4J_PASSWORD=${NEO4J_PASSWORD:-migration-bench} NO_COLOR=1
mkdir -p "$OUT"

/work/venv/bin/python live_writer.py --uri "bolt://${NEO4J_URI:-localhost:7687}" --scale "$SCALE" \
  --tps "$TPS" --json "$OUT/live.json" >"$OUT/live.log" 2>&1 &
WRITER=$!
# shellcheck disable=SC2086
/usr/bin/time -v "$BIN" run $RUN_ARGS --follow >"$OUT/run.log" 2>&1 &
MIGRATOR=$!
date +%s >"$OUT/start"

alive() { kill -0 "$MIGRATOR" 2>/dev/null || { echo "migrator exited"; tail -20 "$OUT/run.log"; exit 1; }; }
until grep -q 'phase="cdc-follow"' <(tail -n 2 "$OUT/run.log"); do alive; sleep 10; done
date +%s >"$OUT/snapshot_done"
echo "snapshot + first catch-up done after $(( $(cat "$OUT/snapshot_done") - $(cat "$OUT/start") ))s; stopping writer"
kill -INT "$WRITER" 2>/dev/null || true; wait "$WRITER" || true
sleep 15
until grep -q 'cdc_caught_up=true' <(tail -n 1 "$OUT/run.log"); do alive; sleep 5; done
date +%s >"$OUT/drained"
# $MIGRATOR is /usr/bin/time, which ignores SIGINT: signal the migrator itself.
# The source stays writable, so this stop is before cutover: the migrator exits
# 75 (time passes the status through). Anything else is a failure.
pkill -INT -P "$MIGRATOR"
wait "$MIGRATOR" && code=0 || code=$?
[[ $code == 75 ]] || { echo "migrator exited $code, not 75"; tail -30 "$OUT/run.log"; exit 1; }
echo "drained after $(( $(cat "$OUT/drained") - $(cat "$OUT/start") ))s"
"$BIN" verify --sample "$SAMPLE" | tee "$OUT/verify.json"
