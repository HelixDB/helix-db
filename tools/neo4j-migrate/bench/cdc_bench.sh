#!/usr/bin/env bash
# Replay throughput in isolation: build a CDC backlog with the migrator stopped,
# then time the catch-up. Run after e2e_live.sh (same Helix and Neo4j).
#   MODE=fast  -> --fast-bulk (no WAL wait);  MODE=durable -> every replay waits
set -euo pipefail
cd "$(dirname "$0")"
BIN=${BIN:-/work/tree/target/release/helix-neo4j-migrate}
OUT=${OUT:-/work/cdc-bench}
SCALE=${SCALE:-20000}
TPS=${TPS:-500}
DURATION=${DURATION:-120}
MODE=${MODE:-fast}
export NEO4J_PASSWORD=${NEO4J_PASSWORD:-migration-bench} NO_COLOR=1
mkdir -p "$OUT"
/work/venv/bin/python live_writer.py --uri "bolt://${NEO4J_URI:-localhost:7687}" --scale "$SCALE" \
  --tps "$TPS" --duration "$DURATION" --json "$OUT/live-$MODE.json" >"$OUT/live-$MODE.log" 2>&1
ARGS=""; [ "$MODE" = fast ] && ARGS="--fast-bulk"
start=$(date +%s.%N)
# shellcheck disable=SC2086
"$BIN" run $ARGS >"$OUT/run-$MODE.log" 2>&1
end=$(date +%s.%N)
events=$(grep 'phase="final"' "$OUT/run-$MODE.log" | sed -E 's/.*cdc_events=([0-9]+).*/\1/')
echo "mode=$MODE events=$events seconds=$(echo "$end - $start" | bc) events_per_s=$(echo "$events / ($end - $start)" | bc)"
