#!/usr/bin/env bash
# Failure matrix for helix-neo4j-migrate.
#
# Each scenario: fresh Helix data dir, live writer mutating Neo4j, migrator
# running `run --follow`. One fault is injected at a chosen phase, then
# recovery is what an operator or a Kubernetes Job does: a plain restart of
# whatever died. Finally the writer stops, replay must drain to exactly zero
# pending CDC events, the migrator must stop cleanly, and `verify --full` must
# find Neo4j and Helix identical.
#
# PASS requires all of:
#   - the migration completes after (only) plain restarts, no hang
#   - `verify --full` exits 0; dead_letters == 0 in `status` and `verify`
#   - migrator exits are expected: non-zero only right after an injected fault,
#     75 for a graceful stop before cutover, 0 for the stop after cutover
#   - no ERROR / Error lines in the final run's log
#   - the live writer kept committing after every fault
#   - replay-phase faults hit a real backlog (pending_cdc_events > 0)
#
# Per-scenario artifacts in $OUT/<scenario>/: run.N.log (one per migrator
# start), writer.N.log, server.log, faults.txt (phase hit, backlog),
# exits.txt (every migrator exit, classified), writer_checks.txt,
# verify*.json, result.txt. One summary line per scenario in $OUT/summary.txt.
#
# Needs: Neo4j (CDC FULL) in docker container $NEO4J_CONTAINER on $NEO4J_URI,
# helix-server at $SERVER, the migrator at $BIN, /work/venv with the neo4j
# driver, passwordless sudo (iptables, ss -K, mount). Run on the bench box:
#   NEO4J_URI=127.0.0.1:7690 NEO4J_CONTAINER=neo4j-small ./failure_matrix.sh [scenario...]
#   ./failure_matrix.sh --list
# Scenario functions are dispatched by name (scenario_$name, prepare_$name).
# shellcheck disable=SC2329
set -uo pipefail
cd "$(dirname "$0")" || exit 1

BIN=${BIN:-/work/tree/target/release/helix-neo4j-migrate}
SERVER=${SERVER:-/work/helix-server}
NEO4J_CONTAINER=${NEO4J_CONTAINER:-neo4j}
SCALE=${SCALE:-20000}
TPS=${TPS:-100}
OUT=${OUT:-/work/failures}
read -r -a SLOW <<<"${SLOW_ARGS:---range-size 300 --concurrency 2 --batch-rows 300}"
STALL=${STALL:-120}                   # s without progress before a run counts as hung
LEASE_WAIT=${LEASE_WAIT:-240}         # extra stall budget while a run waits out the 180 s lease
LEASE_MIN=${LEASE_MIN:-160}           # earliest acceptable takeover of a paused owner (s)
FAULT_GRACE=${FAULT_GRACE:-180}       # s after a fault (or its healing) a non-zero exit is expected
BACKLOG_SECS=${BACKLOG_SECS:-30}      # SIGSTOP before replay faults, to build a CDC backlog
WRITER_TIMEOUT=${WRITER_TIMEOUT:-30}  # writer must commit again within this after a fault
WAIT_TIMEOUT=${WAIT_TIMEOUT:-900}     # reaching a phase
RECOVER_TIMEOUT=${RECOVER_TIMEOUT:-900}
DRAIN_TIMEOUT=${DRAIN_TIMEOUT:-1800}
STOP_TIMEOUT=${STOP_TIMEOUT:-300}     # graceful SIGINT/SIGTERM stop
VERIFY_TIMEOUT=${VERIFY_TIMEOUT:-3600}
MAX_RESTARTS=${MAX_RESTARTS:-20}
OUTAGE_SECS=${OUTAGE_SECS:-660}       # long Helix outage: longer than the 10 min retry budget
ZOMBIE_PAUSE=${ZOMBIE_PAUSE:-60}      # zombie_resume: pause shorter than the 180 s lease
DISK_SIZE=${DISK_SIZE:-3G}
DISK_HOLD=${DISK_HOLD:-60}
export NEO4J_URI=${NEO4J_URI:-127.0.0.1:7687}
export NEO4J_PASSWORD=${NEO4J_PASSWORD:-migration-bench}
export MIGRATION_STATE_KEY=${MIGRATION_STATE_KEY:-neo4j}
export HELIX_URL=http://127.0.0.1:8080
export NO_COLOR=1
NEO4J_PORT=${NEO4J_URI##*:}

# Log markers of the current run (tracing fmt, NO_COLOR).
NODES_RE='kind=Nodes|phase="nodes"'
RELS_RE='kind=Rels|phase="relationships"'
REPLAY_RE='snapshot complete|phase=Cdc|phase="cdc-'
LEASE_WAIT_MSG='waiting for the previous migrator'

log() { echo "[$(date -u +%T)] $*"; }
ts() { date -u +%T; }

# --- per-scenario state (reset in run_scenario) -----------------------------
DIR=""; DATA_DIR=""; MOUNTED=""; NEO4J_RO=0
MODE=(--fast-bulk)
HELIX_PID=""; HELIX_STARTS=0
WRITER_PID=""; WRITER_LOG=""; WRITER_N=0
MIG_PID=""; MIG_LOG=""; RUN_N=0; RESTARTS=0; UNEXPECTED=0; LAST_EXIT=0
declare -A LOG_OF=() INTENT=() REAPED=()
EXPECT_UNTIL=0; FAULTS=0; FINISHED=0
CTX_STATE=-; CTX_PENDING=-; CTX_REPLAY=0
PHASE_HIT=""; BACKLOG=""; WRITER_RESULTS=""; VERIFY_TOTALS=""
FAILS=(); NOTES=()
P_TOTAL=0; P_PENDING=""; P_SINCE=0; PENDING_NOW=-

fail() { FAILS+=("$1"); log "FAIL: $1"; }
note() { NOTES+=("$1"); log "note: $1"; }

# --- JSON helpers -----------------------------------------------------------
# Print top-level fields of the JSON object on stdin, one token per field
# ('-' when missing or unparsable). The object is the first line starting
# with '{', so log lines on stdout do not break parsing.
jget() {
  python3 -c '
import json, re, sys
t = sys.stdin.read()
m = re.search(r"^\{", t, re.M)
try:
    d = json.JSONDecoder().raw_decode(t[m.start():])[0] if m else {}
except ValueError:
    d = {}
def tok(v):
    if v is None: return "-"
    if isinstance(v, list): return str(len(v))
    if isinstance(v, dict): return json.dumps(v, separators=(",", ":"))
    return str(v).replace(" ", "_")
print(" ".join(tok(d.get(k)) for k in sys.argv[1:]))' "$@"
}

# `status` fields (one token each, '-' if status failed). Never fails.
status_get() {
  local out
  out=$(timeout 120 "$BIN" status 2>/dev/null) || out=""
  jget "$@" <<<"$out"
}

# Compact totals of a verify report for the summary line.
verify_totals() {
  python3 -c '
import json, re, sys
t = open(sys.argv[1]).read()
m = re.search(r"^\{", t, re.M)
try:
    d = json.JSONDecoder().raw_decode(t[m.start():])[0] if m else {}
except ValueError:
    d = {}
parts = [f"{k}={d[k]}" for k in ("nodes_total", "rels_total", "dead_letters") if k in d]
parts += [f"{k}={len(v) if isinstance(v, (list, dict)) else v}" for k, v in d.items() if "mismatch" in k]
print(" ".join(parts) or "unparsable")' "$1" 2>/dev/null || echo unreadable
}

# --- Helix --------------------------------------------------------------------
start_helix() {
  HELIX_STARTS=$((HELIX_STARTS + 1))
  HELIX_DATA_DIR="$DATA_DIR" HELIX_HTTP_ADDR=0.0.0.0:8080 "$SERVER" >>"$DIR/server.log" 2>&1 </dev/null &
  HELIX_PID=$!
  for _ in $(seq 1 600); do
    curl -sf "$HELIX_URL/readyz" >/dev/null && return 0
    kill -0 "$HELIX_PID" 2>/dev/null || break
    sleep 0.2
  done
  log "helix did not become ready"; return 1
}
kill_helix() { [[ -n $HELIX_PID ]] && { kill -9 "$HELIX_PID" 2>/dev/null; wait "$HELIX_PID" 2>/dev/null; }; HELIX_PID=""; }
stop_helix() { # graceful, then forced after 60 s
  [[ -n $HELIX_PID ]] || return 0
  kill -TERM "$HELIX_PID" 2>/dev/null
  for _ in $(seq 1 60); do kill -0 "$HELIX_PID" 2>/dev/null || break; sleep 1; done
  kill_helix
}
# Restart Helix if it died on its own (a supervisor would). Not called while a
# scenario holds Helix down on purpose.
ensure_helix() {
  [[ -n $HELIX_PID ]] && kill -0 "$HELIX_PID" 2>/dev/null && return 0
  if [[ -n $HELIX_PID ]]; then wait "$HELIX_PID" 2>/dev/null; note "helix_died(exit=$?)"; fi
  log "starting helix"; start_helix
}

# --- writer -------------------------------------------------------------------
start_writer() {
  WRITER_N=$((WRITER_N + 1)); WRITER_LOG="$DIR/writer.$WRITER_N.log"
  /work/venv/bin/python live_writer.py --uri "bolt://$NEO4J_URI" --password "$NEO4J_PASSWORD" \
    --scale "$SCALE" --tps "$TPS" --workers 8 >"$WRITER_LOG" 2>&1 </dev/null &
  WRITER_PID=$!
}
stop_writer() { # SIGTERM (prints its report; unlike SIGINT, never ignored before the handler is installed), forced after 60 s
  [[ -n $WRITER_PID ]] || return 0
  kill -TERM "$WRITER_PID" 2>/dev/null
  for _ in $(seq 1 60); do kill -0 "$WRITER_PID" 2>/dev/null || break; sleep 1; done
  kill -9 "$WRITER_PID" 2>/dev/null; wait "$WRITER_PID" 2>/dev/null; WRITER_PID=""
}
writer_alive() { [[ -n $WRITER_PID ]] && kill -0 "$WRITER_PID" 2>/dev/null; }
# Latest '[ Ns] committed=N' report of the current writer (0 before the first).
writer_committed() {
  local v
  v=$(grep -oE 'committed=[0-9]+' "$WRITER_LOG" 2>/dev/null | tail -1)
  v=${v#committed=}; echo "${v:-0}"
}
# True once the current writer reports more commits than now, within WRITER_TIMEOUT.
writer_advances() {
  local base deadline=$((SECONDS + WRITER_TIMEOUT))
  base=$(writer_committed)
  while ((SECONDS < deadline)); do
    sleep 2
    (($(writer_committed) > base)) && return 0
    writer_alive || return 1
  done
  return 1
}
# After a fault heals: the writer must keep committing. Restart it if it died
# or is stuck; a fault with no writes after it fails the scenario.
check_writer() {
  local result=ok
  if ! writer_alive; then result="dead-restarted"; stop_writer; start_writer; fi
  if ! writer_advances; then
    result="stuck-restarted"; stop_writer; start_writer
    writer_advances || { result="NO-WRITES"; fail "no_writes_after_fault$FAULTS"; }
  fi
  WRITER_RESULTS+="${WRITER_RESULTS:+,}$result"
  echo "$(ts) fault=$FAULTS writer=$result committed=$(writer_committed) log=$(basename "$WRITER_LOG")" >>"$DIR/writer_checks.txt"
}

# --- Neo4j --------------------------------------------------------------------
cypher() { # database query
  docker exec "$NEO4J_CONTAINER" cypher-shell -u neo4j -p "$NEO4J_PASSWORD" -d "$1" --format plain "$2"
}
neo4j_ready() {
  for _ in $(seq 1 300); do
    cypher neo4j "RETURN 1" >/dev/null 2>&1 && return 0
    sleep 1
  done
  log "neo4j did not come back"; return 1
}
neo4j_access() { # "READ ONLY" | "READ WRITE"; waits until it applies
  local want=read-only
  [[ $1 == "READ WRITE" ]] && want=read-write
  cypher system "ALTER DATABASE neo4j SET ACCESS $1" >/dev/null || return 1
  for _ in $(seq 1 60); do
    cypher system "SHOW DATABASE neo4j YIELD access" 2>/dev/null | grep -q "$want" && return 0
    sleep 1
  done
  return 1
}

# --- migrator -----------------------------------------------------------------
# Every start gets its own log, so progress and phase are judged only from the
# current run.
start_migrator() {
  RUN_N=$((RUN_N + 1)); ((RUN_N > 1)) && RESTARTS=$((RESTARTS + 1))
  MIG_LOG="$DIR/run.$RUN_N.log"
  "$BIN" run "${SLOW[@]}" "${MODE[@]}" --follow >"$MIG_LOG" 2>&1 </dev/null &
  MIG_PID=$!
  LOG_OF[$MIG_PID]=$MIG_LOG
  echo "$(ts) start run.$RUN_N pid=$MIG_PID" >>"$DIR/exits.txt"
  log "migrator run.$RUN_N started (pid $MIG_PID)"
}
restart_migrator() { # what a Job controller does after an exit
  ((RESTARTS >= MAX_RESTARTS)) && { fail "restart_limit"; return 1; }
  start_migrator
}
migrator_alive() { [[ -n $MIG_PID ]] && kill -0 "$MIG_PID" 2>/dev/null; }

# Collect an exited migrator's status and classify it: our SIGKILL; our
# graceful stop (must be 0); non-zero within FAULT_GRACE of a fault; anything
# else is UNEXPECTED.
reap_migrator() { # pid
  local pid=$1 code verdict err
  [[ -n ${REAPED[$pid]:-} ]] && return 0
  wait "$pid" 2>/dev/null; code=$?
  REAPED[$pid]=1; LAST_EXIT=$code
  case ${INTENT[$pid]:-} in
    kill) verdict=expected-kill ;;
    stop:*) if ((code == ${INTENT[$pid]#stop:})); then verdict=expected-stop; else verdict=UNEXPECTED; fi ;;
    *) if ((code != 0 && SECONDS <= EXPECT_UNTIL)); then verdict=expected-fault; else verdict=UNEXPECTED; fi ;;
  esac
  [[ $verdict == UNEXPECTED ]] && UNEXPECTED=$((UNEXPECTED + 1))
  err=$(grep -E '^Error' "${LOG_OF[$pid]}" 2>/dev/null | tail -1 | cut -c1-200)
  echo "$(ts) exit $(basename "${LOG_OF[$pid]}") pid=$pid status=$code $verdict ${err}" >>"$DIR/exits.txt"
  log "migrator $(basename "${LOG_OF[$pid]}") exited $code ($verdict)"
}
kill_migrator_now() { # [pid]: SIGKILL (resumes a SIGSTOPped one first)
  local pid=${1:-$MIG_PID}
  if kill -0 "$pid" 2>/dev/null; then
    INTENT[$pid]="kill"
    kill -9 "$pid" 2>/dev/null; kill -CONT "$pid" 2>/dev/null
  fi
  reap_migrator "$pid"
}
# Graceful stop of the current run. It must exit with the given status: 0 once
# the migration finished (cutover), 75 for any stop before.
stop_migrator() { # [signal] [status]
  local pid=$MIG_PID deadline=$((SECONDS + STOP_TIMEOUT))
  if ! kill -0 "$pid" 2>/dev/null; then reap_migrator "$pid"; return; fi
  INTENT[$pid]="stop:${2:-0}"
  kill -"${1:-TERM}" "$pid"
  while kill -0 "$pid" 2>/dev/null; do
    if ((SECONDS >= deadline)); then fail "stop_timeout"; INTENT[$pid]="kill"; kill -9 "$pid"; break; fi
    sleep 1
  done
  reap_migrator "$pid"
}
wait_exit() { # pid seconds: true if the process exits in time
  local deadline=$((SECONDS + $2))
  while kill -0 "$1" 2>/dev/null; do ((SECONDS >= deadline)) && return 1; sleep 1; done
}

# nodes + rels + cdc_events of the newest progress line of a run's log.
counters_total() { # [log]
  grep ' progress phase=' "${1:-$MIG_LOG}" 2>/dev/null | tail -1 |
    grep -oE '(^|[[:space:]])(nodes|rels|cdc_events)=[0-9]+' | awk -F= '{ s += $2 } END { print s + 0 }'
}
# Newest phase the current run's log shows.
log_phase() {
  awk -v lease="$LEASE_WAIT_MSG" '
    index($0, lease) { p = "lease-wait" }
    /kind=Nodes/ { p = "nodes" }
    /kind=Rels/ { p = "relationships" }
    /phase=Cdc/ { p = "cdc" }
    /snapshot complete/ { p = "cdc-catch-up" }
    / progress phase=/ && match($0, /phase="[^"]+"/) { p = substr($0, RSTART + 7, RLENGTH - 8) }
    END { print (p == "" ? "?" : p) }' "$MIG_LOG" 2>/dev/null
}
log_errors() { # log: a run that should be clean must have no ERROR line or 'Error:' exit
  local n
  n=$(grep -cE '(^|[[:space:]])ERROR[[:space:]]|^Error' "$1" 2>/dev/null)
  ((n > 0)) || return 0
  grep -nE '(^|[[:space:]])ERROR[[:space:]]|^Error' "$1" | head -50 >"$DIR/errors.$(basename "$1").txt"
  fail "errors_in_$(basename "$1")=$n"
}

# --- supervision --------------------------------------------------------------
stall_limit() {
  if grep -qF -- "$LEASE_WAIT_MSG" "$MIG_LOG" 2>/dev/null; then echo $((STALL + LEASE_WAIT)); else echo "$STALL"; fi
}
supervise_reset() { P_TOTAL=$(counters_total); P_PENDING=""; P_SINCE=$SECONDS; }
# One supervision step (every ~10 s). Restarts a dead Helix or migrator; kills
# and restarts a hung migrator. Returns 0 if the current run progressed since
# the last step (counters grew, pending_cdc_events shrank, or it is fully
# drained), 1 if not (yet), 2 if the restart limit was hit.
supervise_tick() {
  local total pending
  PENDING_NOW=-
  ensure_helix || return 1
  if ! migrator_alive; then
    reap_migrator "$MIG_PID"; restart_migrator || return 2
    supervise_reset; return 1
  fi
  total=$(counters_total)
  read -r pending < <(status_get pending_cdc_events)
  PENDING_NOW=$pending
  if ((total > P_TOTAL)) || [[ $pending == 0 ]] ||
    { [[ $pending =~ ^[0-9]+$ && $P_PENDING =~ ^[0-9]+$ ]] && ((pending < P_PENDING)); }; then
    P_TOTAL=$total; P_PENDING=$pending; P_SINCE=$SECONDS
    return 0
  fi
  [[ $pending =~ ^[0-9]+$ ]] && P_PENDING=$pending
  if ((SECONDS - P_SINCE > $(stall_limit))); then
    log "HANG: $(basename "$MIG_LOG") made no progress for $((SECONDS - P_SINCE))s; killing and restarting"
    fail "hang($(basename "$MIG_LOG"))"
    kill_migrator_now; restart_migrator || return 2
    supervise_reset
  fi
  return 1
}
# After a fault heals: restart whatever died, then require progress.
recover() {
  local deadline=$((SECONDS + RECOVER_TIMEOUT)) rc
  supervise_reset
  while ((SECONDS < deadline)); do
    sleep 10
    supervise_tick; rc=$?
    ((rc == 0)) && return 0
    ((rc == 2)) && return 1
  done
  fail "no_progress_after_fault$FAULTS"; return 1
}
# Writer stopped: replay must show pending_cdc_events == 0 on two polls 10 s apart.
drain() {
  local deadline=$((SECONDS + DRAIN_TIMEOUT)) zeros=0 rc
  log "draining replay"
  supervise_reset
  while ((zeros < 2)); do
    ((SECONDS >= deadline)) && { fail "drain_timeout(pending=$PENDING_NOW)"; return 1; }
    sleep 10
    supervise_tick; rc=$?
    ((rc == 2)) && return 1
    if [[ $PENDING_NOW == 0 ]] && migrator_alive; then zeros=$((zeros + 1)); else zeros=0; fi
  done
  log "drained (pending_cdc_events=0 twice)"
}

# --- faults -------------------------------------------------------------------
# Non-zero migrator exits until now + N seconds count as fault-caused.
fault_window() {
  local until=$((SECONDS + ${1:-$FAULT_GRACE}))
  ((until > EXPECT_UNTIL)) && EXPECT_UNTIL=$until
  return 0
}
# Wait until the current run's log matches; a run that dies first is
# restarted (and its exit is recorded as unexpected).
wait_for() { # label ERE [timeout]
  local deadline=$((SECONDS + ${3:-$WAIT_TIMEOUT}))
  until grep -qE -- "$2" "$MIG_LOG" 2>/dev/null; do
    ((SECONDS >= deadline)) && { fail "phase_not_reached($1)"; return 1; }
    if ! migrator_alive; then reap_migrator "$MIG_PID"; restart_migrator || return 1; fi
    sleep 0.5
  done
}
wait_log() { # fixed-string seconds: wait for the current run's log to contain it
  local deadline=$((SECONDS + $2))
  until grep -qF -- "$1" "$MIG_LOG" 2>/dev/null; do
    ((SECONDS >= deadline)) && return 1
    migrator_alive || return 1
    sleep 1
  done
}
# Checkpoint state right before a fault (status is slow, so it is taken first).
capture_ctx() { read -r CTX_STATE CTX_PENDING < <(status_get state pending_cdc_events); }

at_nodes() { wait_for nodes "$NODES_RE" && sleep "${1:-3}" && capture_ctx; }
at_rels() { wait_for rels "$RELS_RE" && sleep "${1:-5}" && capture_ctx; }
# Replay faults must land on a backlog: pause the migrator while the writer
# keeps writing, measure the backlog while it is paused, then resume it.
at_replay() {
  wait_for replay "$REPLAY_RE" || return 1
  sleep "${1:-3}"
  log "pausing migrator ${BACKLOG_SECS}s to build a replay backlog"
  kill -STOP "$MIG_PID"; sleep "$BACKLOG_SECS"
  capture_ctx; CTX_REPLAY=1
  kill -CONT "$MIG_PID"; sleep 1
}

# Record the fault: phase from the log and status, backlog for replay faults.
mark_fault() { # description [expected-exit window s]
  local phase
  phase=$(log_phase)
  FAULTS=$((FAULTS + 1))
  PHASE_HIT+="${PHASE_HIT:+,}$phase/$CTX_STATE"
  if ((CTX_REPLAY)); then
    BACKLOG+="${BACKLOG:+,}$CTX_PENDING"
    if ! [[ $CTX_PENDING =~ ^[0-9]+$ ]] || ((CTX_PENDING == 0)); then fail "no_backlog_at_fault$FAULTS"; fi
  fi
  echo "$(ts) fault=$FAULTS $1 | run=$(basename "$MIG_LOG") log_phase=$phase status_state=$CTX_STATE" \
    "pending_cdc_events=$CTX_PENDING replay_backlog=$CTX_REPLAY writer_committed=$(writer_committed)" >>"$DIR/faults.txt"
  log "FAULT $FAULTS: $1 (phase $phase/$CTX_STATE, pending $CTX_PENDING)"
  fault_window "${2:-$FAULT_GRACE}"
  CTX_REPLAY=0
}

kill_migrator_at() { # phase-fn
  "$1" || return
  mark_fault "kill -9 migrator"
  kill_migrator_now; restart_migrator # the new run waits out the lease
  check_writer; recover
}
sigterm_at() { # phase-fn
  "$1" || return
  mark_fault "SIGTERM migrator (graceful stop before cutover: exit 75, lease released)"
  stop_migrator TERM 75
  ((LAST_EXIT == 75)) || fail "sigterm_exit=$LAST_EXIT"
  grep -q 'lease released' "$MIG_LOG" || fail "lease_not_released"
  restart_migrator
  # A released lease is taken at once, not after the 180 s takeover wait.
  wait_log 'lease acquired' 60 || fail "restart_waited_for_released_lease"
  check_writer; recover
}
kill_helix_at() { # phase-fn
  "$1" || return
  mark_fault "kill -9 helix"
  kill_helix; sleep 3; start_helix; fault_window
  check_writer; recover
}
kill_neo4j_at() { # phase-fn
  "$1" || return
  mark_fault "docker kill neo4j"
  docker kill "$NEO4J_CONTAINER" >/dev/null; sleep 3
  docker start "$NEO4J_CONTAINER" >/dev/null; neo4j_ready; fault_window
  check_writer; recover
}
restart_neo4j_at() { # phase-fn
  "$1" || return
  mark_fault "docker restart neo4j"
  docker restart -t 30 "$NEO4J_CONTAINER" >/dev/null; neo4j_ready; fault_window
  check_writer; recover
}
partition_at() { # phase-fn port seconds
  "$1" || return
  mark_fault "drop tcp to :$2 for $3s" $(($3 + FAULT_GRACE))
  sudo iptables -I OUTPUT -p tcp --dport "$2" -j DROP
  sleep "$3"
  sudo iptables -D OUTPUT -p tcp --dport "$2" -j DROP
  fault_window; check_writer; recover
}
resets_at() { # phase-fn: reset every TCP connection to Helix every 0.3 s for 20 s
  "$1" || return
  local end killed=0 n
  mark_fault "ss -K connections to :8080 every 0.3s for 20s"
  end=$((SECONDS + 20))
  while ((SECONDS < end)); do
    n=$(sudo ss -H -K dst 127.0.0.1 dport = :8080 2>/dev/null | wc -l)
    killed=$((killed + n)); sleep 0.3
  done
  note "sockets_reset=$killed"
  ((killed > 0)) || fail "no_connections_reset"
  fault_window; check_writer; recover
}

# --- scenarios ----------------------------------------------------------------
# Each runs after a fresh Helix, writer and migrator start. finish() runs
# afterwards unless the scenario set FINISHED=1.

scenario_migrator_kill_nodes() { kill_migrator_at at_nodes; }
scenario_migrator_kill_rels() { kill_migrator_at at_rels; }
scenario_migrator_kill_replay() { kill_migrator_at at_replay; }
scenario_migrator_sigterm_nodes() { sigterm_at at_nodes; }
scenario_migrator_sigterm_rels() { sigterm_at at_rels; }
scenario_migrator_sigterm_replay() { sigterm_at at_replay; }
scenario_helix_kill_nodes() { kill_helix_at at_nodes; }
scenario_helix_kill_rels() { kill_helix_at at_rels; }
scenario_helix_kill_replay() { kill_helix_at at_replay; }
scenario_helix_kill_nodes_durable() { kill_helix_at at_nodes; } # no --fast-bulk (see run_scenario)
scenario_both_kill_rels() {
  at_rels || return
  mark_fault "kill -9 migrator and helix"
  kill_migrator_now; kill_helix; sleep 2
  start_helix; restart_migrator
  check_writer; recover
}
scenario_neo4j_kill_nodes() { kill_neo4j_at at_nodes; }
scenario_neo4j_kill_rels() { kill_neo4j_at at_rels; }
scenario_neo4j_kill_replay() { kill_neo4j_at at_replay; }
scenario_neo4j_restart_replay() { restart_neo4j_at at_replay; }
scenario_partition_helix_rels() { partition_at at_rels 8080 30; }
scenario_partition_helix_replay() { partition_at at_replay 8080 30; }
scenario_partition_neo4j_rels() { partition_at at_rels "$NEO4J_PORT" 30; }
scenario_partition_neo4j_replay() { partition_at at_replay "$NEO4J_PORT" 30; }
scenario_resets_rels() { resets_at at_rels; }
scenario_resets_replay() { resets_at at_replay; }

# Helix down longer than the migrator's 10 min retry budget: it must give up
# (exit), and a plain restart of both must finish the job.
scenario_helix_outage_rels() {
  at_rels || return
  local end exited=no
  mark_fault "helix stopped ${OUTAGE_SECS}s" $((OUTAGE_SECS + FAULT_GRACE))
  stop_helix
  end=$((SECONDS + OUTAGE_SECS))
  while ((SECONDS < end)); do
    if [[ $exited == no ]] && ! migrator_alive; then reap_migrator "$MIG_PID"; exited="yes@$((OUTAGE_SECS - end + SECONDS))s"; fi
    sleep 10
  done
  note "migrator_exited_during_outage=$exited"
  [[ $exited == no ]] && fail "migrator_outlived_retry_budget"
  start_helix; fault_window
  check_writer; recover
}

# Helix on a small loop-mounted filesystem, filled during replay. The
# migrator may exit, but must never dead-letter events because of it.
prepare_disk_full_replay() {
  truncate -s "$DISK_SIZE" "$DIR/disk.img" || return 1
  sudo mkfs.ext4 -q -F -m 0 "$DIR/disk.img" || return 1
  mkdir -p "$DIR/mnt"
  sudo mount -o loop "$DIR/disk.img" "$DIR/mnt" || return 1
  MOUNTED=$DIR/mnt
  sudo chown "$(id -u):$(id -g)" "$MOUNTED"
  DATA_DIR=$MOUNTED/data; mkdir -p "$DATA_DIR"
}
FILL_N=0
fill_disk() { # fallocate filler files until the filesystem refuses more
  local size
  for size in 256M 16M 1M 64K 4K; do
    while fallocate -l "$size" "$MOUNTED/filler.$FILL_N" 2>/dev/null; do FILL_N=$((FILL_N + 1)); done
    rm -f "$MOUNTED/filler.$FILL_N"
  done
}
scenario_disk_full_replay() {
  at_replay || return
  local end exited=no server_off mig_off enospc
  mark_fault "helix disk full for ${DISK_HOLD}s" $((DISK_HOLD + FAULT_GRACE))
  server_off=$(wc -c <"$DIR/server.log"); mig_off=$(wc -c <"$MIG_LOG")
  fill_disk; df -h "$MOUNTED" >>"$DIR/faults.txt"
  end=$((SECONDS + DISK_HOLD))
  while ((SECONDS < end)); do
    sleep 5; fill_disk # keep it full if Helix frees space
    if [[ $exited == no ]] && ! migrator_alive; then reap_migrator "$MIG_PID"; exited=yes; fi
  done
  enospc=$( { tail -c +$((server_off + 1)) "$DIR/server.log"; tail -c +$((mig_off + 1)) "$MIG_LOG"; } |
    grep -ciE 'no space left|os error 28|enospc|disk full')
  note "enospc_lines=$enospc migrator_exited=$exited"
  rm -f "$MOUNTED"/filler.*
  df -h "$MOUNTED" >>"$DIR/faults.txt"
  fault_window; check_writer; recover
}

# Two migrators started together on a fresh checkpoint: exactly one takes the
# lease and writes; the other waits for it and writes nothing.
scenario_simultaneous_start() {
  local first=$MIG_PID second winner loser deadline
  start_migrator; second=$MIG_PID
  mark_fault "second migrator started together with the first" 0
  deadline=$((SECONDS + 120))
  until grep -q 'lease acquired' "${LOG_OF[$first]}" "${LOG_OF[$second]}" 2>/dev/null; do
    ((SECONDS < deadline)) || { fail "no_lease_acquired"; return; }
    sleep 1
  done
  sleep 30
  if grep -q 'lease acquired' "${LOG_OF[$first]}"; then
    winner=$first; loser=$second
  else
    winner=$second; loser=$first
  fi
  grep -q 'lease acquired' "${LOG_OF[$loser]}" && fail "both_acquired_the_lease"
  grep -q "$LEASE_WAIT_MSG" "${LOG_OF[$loser]}" || fail "loser_not_waiting"
  (($(counters_total "${LOG_OF[$loser]}") == 0)) || fail "loser_wrote"
  kill -0 "$loser" 2>/dev/null || fail "loser_exited"
  (($(counters_total "${LOG_OF[$winner]}") > 0)) || fail "winner_no_progress"
  note "winner=$(basename "${LOG_OF[$winner]}")"
  kill_migrator_now "$loser"
  MIG_PID=$winner; MIG_LOG=${LOG_OF[$winner]}
  check_writer; recover
}

# Zombie, takeover first: the paused owner's lease expires, a second run takes
# over after ~180 s, then the first wakes up and must exit on the lost lease.
took_over() { # owner-before: true once the current run owns the checkpoint
  local owner
  read -r owner < <(status_get owner)
  { [[ $owner != - && $1 != - && $owner != "$1" ]]; } || (($(counters_total) > 0))
}
scenario_zombie_takeover_rels() {
  at_rels || return
  local first=$MIG_PID owner0 t0 took ok=0 deadline
  read -r owner0 < <(status_get owner)
  mark_fault "SIGSTOP migrator; second migrator must wait out the lease, then take over"
  kill -STOP "$first"; t0=$SECONDS
  start_migrator
  wait_log "$LEASE_WAIT_MSG" 120 || fail "second_did_not_wait_for_lease"
  deadline=$((t0 + LEASE_WAIT + STALL))
  while ((SECONDS < deadline)) && migrator_alive; do
    took_over "$owner0" && { ok=1; break; }
    sleep 5
  done
  took=$((SECONDS - t0))
  note "takeover_after=${took}s"
  if ((!ok)); then fail "no_takeover"; elif ((took < LEASE_MIN)); then fail "early_takeover(${took}s)"; fi
  log "resuming the first migrator; it must exit on the lost lease"
  fault_window; kill -CONT "$first"
  if wait_exit "$first" 180; then
    reap_migrator "$first"
    ((LAST_EXIT != 0)) || fail "zombie_exit_0"
    grep -qi lease "${LOG_OF[$first]}" || fail "zombie_exit_not_lease"
  else
    fail "zombie_kept_running"; kill_migrator_now "$first"
  fi
  check_writer; recover
}
# Zombie, resumed first: the paused owner wakes before its lease expires; the
# second run must keep waiting past 180 s. Kill the second, the first finishes.
scenario_zombie_resume_rels() {
  at_rels || return
  local first=$MIG_PID second owner0 t0 total0 end
  read -r owner0 < <(status_get owner)
  mark_fault "SIGSTOP migrator ${ZOMBIE_PAUSE}s; second migrator must keep waiting"
  kill -STOP "$first"; t0=$SECONDS
  start_migrator; second=$MIG_PID
  wait_log "$LEASE_WAIT_MSG" 120 || fail "second_did_not_wait_for_lease"
  ((SECONDS < t0 + ZOMBIE_PAUSE)) && sleep $((t0 + ZOMBIE_PAUSE - SECONDS))
  total0=$(counters_total "${LOG_OF[$first]}")
  kill -CONT "$first"
  end=$((SECONDS + LEASE_WAIT))
  while ((SECONDS < end)); do
    kill -0 "$second" 2>/dev/null || { fail "second_exited_while_waiting"; break; }
    kill -0 "$first" 2>/dev/null || { fail "first_exited_after_resume"; break; }
    took_over "$owner0" && { fail "second_took_over_live_lease"; break; }
    sleep 10
  done
  (($(counters_total "${LOG_OF[$first]}") > total0)) || fail "first_no_progress_after_resume"
  kill_migrator_now "$second"
  MIG_PID=$first; MIG_LOG=${LOG_OF[$first]}
  check_writer; recover
}

scenario_repeated_kills() {
  at_nodes 2 || return
  mark_fault "kill -9 migrator (nodes)"; kill_migrator_now; restart_migrator; check_writer
  sleep 4; capture_ctx
  mark_fault "kill -9 helix"; kill_helix; sleep 2; start_helix; fault_window; check_writer; recover
  if at_rels 4; then
    mark_fault "kill -9 migrator (rels)"; kill_migrator_now; restart_migrator; check_writer; recover
  fi
  if at_replay 2; then
    mark_fault "kill -9 helix (replay)"; kill_helix; sleep 2; start_helix; fault_window; check_writer; recover
  fi
}

# Cutover by the README: source read-only with the writer running, drain,
# stop, verify --full, finalize twice.
scenario_cutover() {
  FINISHED=1
  local ro final i
  if wait_for replay "$REPLAY_RE"; then
    capture_ctx
    mark_fault "neo4j READ ONLY with the writer running (cutover)" 0
    if neo4j_access "READ ONLY"; then NEO4J_RO=1; else fail "read_only_failed"; fi
    sleep 15; ro=$(writer_committed); sleep 15
  fi
  stop_writer
  final=$(grep -oE '"committed": [0-9]+' "$WRITER_LOG" | tail -1 | grep -oE '[0-9]+$')
  [[ -n ${ro:-} && -n $final ]] && note "writes_after_read_only=$((final - ro))"
  WRITER_RESULTS=read-only
  drain
  stop_migrator INT
  ((LAST_EXIT == 0)) || fail "final_stop_exit=$LAST_EXIT"
  final_checks
  for i in 1 2; do
    timeout 1800 "$BIN" finalize >"$DIR/finalize.$i.log" 2>&1 || fail "finalize_${i}_exit=$?"
  done
  if ((NEO4J_RO)); then
    if neo4j_access "READ WRITE"; then NEO4J_RO=0; else fail "read_write_failed"; fi
  fi
}

# A fresh run under a new state key must refuse a non-empty Helix, and with
# --allow-existing-data must complete without duplicating anything.
scenario_existing_data_guard() {
  FINISHED=1
  local key log code dead
  wait_for replay "$REPLAY_RE"
  finish
  key="guard-$(date +%s)"
  log=$DIR/run.guard-refuse.log
  MIGRATION_STATE_KEY=$key timeout 900 "$BIN" run "${SLOW[@]}" "${MODE[@]}" >"$log" 2>&1; code=$?
  echo "$(ts) guard refuse run (state key $key) status=$code" >>"$DIR/exits.txt"
  ((code != 0 && code != 124)) || fail "guard_did_not_refuse(status=$code)"
  grep -qi 'existing' "$log" || fail "guard_message_missing"
  log=$DIR/run.guard-allow.log
  MIGRATION_STATE_KEY=$key timeout "$VERIFY_TIMEOUT" "$BIN" run "${SLOW[@]}" "${MODE[@]}" \
    --allow-existing-data >"$log" 2>&1; code=$?
  echo "$(ts) guard allow run (state key $key) status=$code" >>"$DIR/exits.txt"
  ((code == 0)) || fail "guard_allow_status=$code"
  log_errors "$log"
  run_verify verify.after-guard
  read -r dead < <(export MIGRATION_STATE_KEY=$key; status_get dead_letters)
  [[ $dead == 0 ]] || fail "guard_status_dead_letters=$dead"
}

# --- finish -------------------------------------------------------------------
run_verify() { # name: verify --full must pass with zero dead letters
  local f=$DIR/$1.json dead
  timeout "$VERIFY_TIMEOUT" "$BIN" verify --full >"$f" 2>"$DIR/$1.err" || fail "$1_status=$?"
  read -r dead < <(jget dead_letters <"$f")
  [[ $dead == 0 ]] || fail "$1_dead_letters=$dead"
  VERIFY_TOTALS=$(verify_totals "$f")
}
final_checks() {
  local dead
  run_verify verify
  read -r dead < <(status_get dead_letters)
  [[ $dead == 0 ]] || fail "status_dead_letters=$dead"
  log_errors "$MIG_LOG"
}
# Cutover by the README: writer stopped, replay drained, source read-only;
# only then does a stop finish the migration (exit 0).
finish() {
  stop_writer
  drain
  if neo4j_access "READ ONLY"; then NEO4J_RO=1; else fail "read_only_failed"; fi
  stop_migrator INT
  ((LAST_EXIT == 0)) || fail "final_stop_exit=$LAST_EXIT"
  final_checks
}

# --- harness ------------------------------------------------------------------
# Idempotent: kill every process this harness started (by PID, via the job
# table), drop our iptables rules, unmount the small disk, restore Neo4j.
cleanup() {
  local pids pid port
  pids=$(jobs -p)
  for pid in $pids; do kill -9 "$pid" 2>/dev/null; kill -CONT "$pid" 2>/dev/null; done
  wait 2>/dev/null
  MIG_PID=""; HELIX_PID=""; WRITER_PID=""
  for port in 8080 "$NEO4J_PORT"; do
    while sudo -n iptables -C OUTPUT -p tcp --dport "$port" -j DROP 2>/dev/null; do
      sudo -n iptables -D OUTPUT -p tcp --dport "$port" -j DROP
    done
  done
  if [[ -n $MOUNTED ]]; then
    rm -f "$MOUNTED"/filler.*
    sudo -n umount "$MOUNTED" 2>/dev/null || sudo -n umount -l "$MOUNTED"
    rm -f "$DIR/disk.img"; MOUNTED=""
  fi
  if [[ $(docker inspect -f '{{.State.Running}}' "$NEO4J_CONTAINER" 2>/dev/null) != true ]]; then
    docker start "$NEO4J_CONTAINER" >/dev/null 2>&1; neo4j_ready
  fi
  if ((NEO4J_RO)); then neo4j_access "READ WRITE" && NEO4J_RO=0; fi
}

report() { # name
  local verdict=PASS line
  ((UNEXPECTED > 0)) && fail "unexpected_exits"
  ((${#FAILS[@]})) && verdict=FAIL
  line="$verdict $1 restarts=$RESTARTS helix_restarts=$((HELIX_STARTS > 0 ? HELIX_STARTS - 1 : 0))"
  line+=" unexpected_exits=$UNEXPECTED phase=${PHASE_HIT:--} backlog=${BACKLOG:--}"
  line+=" writer=${WRITER_RESULTS:-n/a} verify=[${VERIFY_TOTALS:-none}]"
  ((${#FAILS[@]})) && line+=" fail=$(IFS=,; echo "${FAILS[*]}")"
  ((${#NOTES[@]})) && line+=" notes=$(IFS=,; echo "${NOTES[*]}")"
  log "$line"
  echo "$line" >"$DIR/result.txt"
  echo "$line" >>"$SUMMARY"
}

run_scenario() { # name
  local name=$1
  DIR=$OUT/$name; rm -rf -- "$DIR"; mkdir -p "$DIR"
  DATA_DIR=$DIR/data; mkdir -p "$DATA_DIR"
  MODE=(--fast-bulk); [[ $name == *_durable ]] && MODE=()
  HELIX_PID=""; HELIX_STARTS=0; WRITER_PID=""; WRITER_LOG=""; WRITER_N=0
  MIG_PID=""; MIG_LOG=""; RUN_N=0; RESTARTS=0; UNEXPECTED=0; LAST_EXIT=0
  LOG_OF=(); INTENT=(); REAPED=()
  EXPECT_UNTIL=0; FAULTS=0; FINISHED=0; FILL_N=0
  CTX_STATE=-; CTX_PENDING=-; CTX_REPLAY=0
  PHASE_HIT=""; BACKLOG=""; WRITER_RESULTS=""; VERIFY_TOTALS=""
  FAILS=(); NOTES=()
  log "=== $name"
  if declare -F "prepare_$name" >/dev/null && ! "prepare_$name"; then
    fail "prepare"
  elif start_helix && start_writer && sleep 2; then
    start_migrator
    "scenario_$name"
    ((FINISHED)) || finish
  else
    fail "setup"
  fi
  report "$name"
  cleanup
}

ALL=(migrator_kill_nodes migrator_kill_rels migrator_kill_replay
  migrator_sigterm_nodes migrator_sigterm_rels migrator_sigterm_replay
  helix_kill_nodes helix_kill_rels helix_kill_replay helix_kill_nodes_durable both_kill_rels
  neo4j_kill_nodes neo4j_kill_rels neo4j_kill_replay neo4j_restart_replay
  partition_helix_rels partition_helix_replay partition_neo4j_rels partition_neo4j_replay
  resets_rels resets_replay helix_outage_rels disk_full_replay
  simultaneous_start zombie_takeover_rels zombie_resume_rels repeated_kills cutover
  existing_data_guard)

if [[ ${1:-} == --list ]]; then printf '%s\n' "${ALL[@]}"; exit 0; fi
SCENARIOS=("$@"); ((${#SCENARIOS[@]})) || SCENARIOS=("${ALL[@]}")
for name in "${SCENARIOS[@]}"; do
  declare -F "scenario_$name" >/dev/null || { echo "unknown scenario: $name (see --list)" >&2; exit 2; }
done

# Preflight: never kill what we did not start; refuse to run next to strays.
for tool in "$BIN" "$SERVER"; do [[ -x $tool ]] || { echo "not executable: $tool" >&2; exit 2; }; done
sudo -n true || { echo "needs passwordless sudo" >&2; exit 2; }
if curl -sf "$HELIX_URL/readyz" >/dev/null; then
  echo "something already serves :8080: $(sudo -n ss -Hltnp 'sport = :8080')" >&2; exit 2
fi
if pgrep -x helix-neo4j-mig >/dev/null; then
  echo "a migrator is already running (pids $(pgrep -x helix-neo4j-mig | tr '\n' ' '))" >&2; exit 2
fi
trap cleanup EXIT
trap 'exit 130' INT TERM
DIR=$OUT; mkdir -p "$OUT"
neo4j_ready || exit 1
neo4j_access "READ WRITE" || { echo "cannot set neo4j READ WRITE" >&2; exit 1; }
cleanup

SUMMARY="$OUT/summary.txt"
: >"$SUMMARY"
for name in "${SCENARIOS[@]}"; do run_scenario "$name"; done
log "done"; cat "$SUMMARY"
grep -q '^FAIL' "$SUMMARY" && exit 1
exit 0
