# helix-neo4j-migrate

Moves a live Neo4j database into HelixDB with no downtime until cutover.
It copies a parallel snapshot, then replays Neo4j CDC (change data capture)
until you switch over. It runs as one stateless container: all progress lives
in the target Helix database, so a killed or rescheduled run resumes where it
stopped.

```
Neo4j ──Bolt──▶ helix-neo4j-migrate ──HTTP /v2/query──▶ Helix (self-hosted or Cloud)
   │  1. capture CDC cursor C0                       ▲
   │  2. snapshot nodes, then relationships ─────────┤ checkpoint in _HelixMigration
   │  3. replay CDC from C0 (cursor commits with data)
   └─ 4. mirror Neo4j indexes, keep tailing until cutover
```

## Requirements

- **Neo4j 5.13+ Enterprise or Aura with CDC in FULL mode.** Run this on the
  `system` database before starting:
  `ALTER DATABASE neo4j SET OPTION txLogEnrichment "FULL"`.
  Set `db.tx_log.rotation.retention_policy` to cover the snapshot time plus
  any planned pause.
- **Community edition has no CDC.** Run with `--no-cdc` while the source is
  read-only, so it is an offline migration.
- Helix v0.0.19 or later.

## Run

```bash
# Self-hosted Helix (fast bulk path; see "Durability")
docker run --rm \
  -e NEO4J_URI=neo4j-host:7687 -e NEO4J_USER=neo4j -e NEO4J_PASSWORD=... \
  -e HELIX_URL=http://helix:8080 \
  helix-neo4j-migrate run --fast-bulk --follow

# Helix Cloud (durable writes, gzip, requests under the 2 MiB gateway limit)
docker run --rm \
  -e NEO4J_URI=... -e NEO4J_PASSWORD=... \
  -e HELIX_URL=https://<gateway> -e HELIX_API_KEY=... -e HELIX_DATABASE_ID=... \
  -e HELIX_GZIP=true -e BATCH_BYTES=1500000 \
  helix-neo4j-migrate run --follow
```

On Kubernetes (or a Helix Cloud cluster), run it as a Job next to the database.
One migrator per `--state-key` writes at a time. A second one waits. Without
`--follow`, `run` exits 0 after catch-up and completion of the mirrored
builds. With `--follow`, it exits 0 on a stop after cutover and leaves
outstanding builds to `finalize`.

The Job retries exit `3` (index timeout) and `75` (early stop) from the
checkpoint. Exit `4` requires operator intervention. The [Pod failure
policy](https://kubernetes.io/docs/tasks/job/pod-failure-policy/) fails the
Job immediately for that code and requires `restartPolicy: Never`.

```yaml
apiVersion: batch/v1
kind: Job
metadata: {name: neo4j-migration}
spec:
  parallelism: 1
  backoffLimit: 100
  podFailurePolicy:
    rules:
      - action: FailJob
        onExitCodes:
          containerName: migrate
          operator: In
          values: [4]
  template:
    spec:
      restartPolicy: Never
      containers:
        - name: migrate
          image: helix-neo4j-migrate
          args: ["run", "--follow"]
          envFrom: [{secretRef: {name: neo4j-migration}}]  # NEO4J_*, HELIX_*
```

## Cutover

1. Wait until the progress log shows `cdc_caught_up=true`.
2. Set Neo4j read-only: `ALTER DATABASE neo4j SET ACCESS READ ONLY`.
3. Run `helix-neo4j-migrate status` until `pending_cdc_events` is `0`, which
   means every change has been replayed. Then stop the migrator with SIGTERM
   or ctrl-c. It finishes the current batch, checks that the source is
   read-only with nothing pending, releases its lease and exits 0 (else 75).
   It logs any mirrored index build still running.
4. Run `helix-neo4j-migrate verify --full`, or `--sample N` on very large
   graphs.
   - It checks counts per label and per type.
   - It compares every node's and every relationship's properties and
     endpoints exactly.
   - It fails if any event was dead-lettered.
   - It exits non-zero on any difference.
5. Run `helix-neo4j-migrate finalize`. It first waits for the mirrored index
   builds the checkpoint lists (aborting any blocked by source data). While
   replay runs, mirrored uniqueness constraints are non-unique indexes,
   because one Neo4j transaction can move a unique value between nodes. This
   step checks that every current Neo4j index is active in Helix, then makes
   the constraints unique. It is safe to rerun. **Only switch the app
   over after both verification and `finalize` succeed.**
6. Point the app at Helix. Keep Neo4j read-only as the rollback.

At any time, `helix-neo4j-migrate status` prints the checkpoint, the lease
owner, dead letters and pending events.

### Recovering from index build failures

Keep application writes paused and use the original `--state-key`. A normal
`run` can finish after aborting a blocked mirror so CDC can continue.
Switch over only after `verify --full` and `finalize` both succeed.

- **Exit 3** means the index wait timed out. Check connectivity and the
  listed operations. Retry the same command, increasing
  `--index-wait-timeout-secs` if needed. The timeout leaves running builds intact.
- **Exit 4** means index work is incomplete. If the checkpoint is missing,
  check the key and target database. If the snapshot, catch-up or index
  creation stopped early, resume `run`. A restart catches up on CDC before
  reporting a definition conflict. For older checkpoints that recorded an
  opt-out as pending, repeat `run --no-mirror-indexes` to confirm it.

`run --no-mirror-indexes` skips pending or interrupted index creation
after catch-up. It preserves active indexes and saves the IDs of
unfinished builds. On restart, `run` checks those builds before replay and
aborts any blocked by bad data. While mirroring is disabled, `finalize`
waits for outstanding builds and skips uniqueness conversion. A plain
`run` enables mirroring again. If the checkpoint already says `started`,
the flag leaves mirroring enabled.

If an older checkpoint already saved `disabled` without IDs and replay
fails with `index_build_blocked`, inspect the operation named in the
error. Once you confirm it is the blocked mirrored build, use
`abort_index_operation` in Helix and wait for `aborted`. Resume `run
--no-mirror-indexes` with the same checkpoint.

**After a partial `finalize`**, Helix may already enforce some uniqueness
constraints. Moving a unique value between nodes in one Neo4j transaction
can stop replay with `unique_constraint_violation` if CDC assigns the
value before releasing it. When possible, commit the removal first and let
CDC apply it before assigning the value in a separate transaction.

If replay is already stuck on that move, recover in place.

1. Keep application writes paused and Neo4j read-only. Leave the source
   constraint in place.
2. Drop only the affected unique index in Helix. Pass the matching unique
   definition to `dropIndex` and wait for the drop to finish. Keep the
   `_neo4j_id` index intact.
3. Resume `helix-neo4j-migrate run` with the same `--state-key`. It may
   wait up to 180 seconds for the previous lease to expire before retrying
   the event. Never advance the cursor manually.
4. Confirm `status` shows zero pending CDC events. Run `verify --full`,
   then `finalize` to rebuild the unique index. Keep writes paused until
   both succeed.

For an aborted, unverified or blocked index, inspect the reported definition
and operation ID. Keep Neo4j read-only except for controlled repairs.

1. **With CDC**, briefly allow writes to Neo4j to correct the source data
   or change the index definition. Restore read-only access immediately.
   **With `--no-cdc`**, make the same data correction in both Neo4j and Helix
   and restore Neo4j to read-only. Resuming skips rows already copied.
   If only Helix has incorrect data, repair it to match Neo4j.
2. Run `helix-neo4j-migrate run --retry-indexes` (add `--no-cdc` for an
   offline migration). After catch-up and any pending builds or aborts, the
   migrator reads the current Neo4j definitions. It checks for existing
   builds from an interrupted plan without recreating removed definitions.
   If an active Helix index conflicts with the new definition, reconcile it
   before retrying. With `--follow`, replay continues while previous builds
   settle. Before cutover, confirm that `status` shows zero pending CDC
   events.
3. Run `helix-neo4j-migrate verify --full`, then `helix-neo4j-migrate finalize`.
   If only the final uniqueness conversion blocked and Helix now matches
   the unchanged source, go straight to this step. `finalize` retries a
   blocked unique build once, then aborts it so that it stops rejecting
   writes. The next `finalize` builds it again.

CDC carries no index changes. If you add or redefine a Neo4j index after
mirroring, `finalize` exits `4` and names it. Follow steps 2 and 3. If
`finalize` exits `3` during a uniqueness conversion, its build keeps running.
Finish it with another `finalize` before removing that constraint from Neo4j,
or drop the unique index in Helix yourself.

If Helix predates `get_index_build`, the migrator warns when it cannot
recover a lost operation ID. Opting out saves unresolved definitions for
lookup on the next run. Upgrade Helix and resume with the same checkpoint
to monitor those builds before cutover. On older servers the migrator
still submits only current definitions after catch-up. When you re-enable
mirroring, it leaves uniqueness to `finalize` to preserve any constraints
already converted. `finalize` cannot check for indexes added or redefined
after mirroring and warns instead.

## How Neo4j maps to Helix

| Neo4j | Helix |
|---|---|
| node | node under one label; `_neo4j_id` = `elementId` (unique index per label) |
| several labels | the first `--label-priority` match, else the alphabetically first label; all labels go in `_neo4j_labels` |
| relationship | edge of the same type; `_neo4j_id` = `elementId` (edge equality index) |
| property a Neo4j vector index covers, or a `--vector-properties` name | compact `f32_array` |
| with `--vector-min-dims N` (off by default): any float list of N or more | compact `f32_array` |
| DateTime, LocalDateTime, Date | `date_time` (UTC epoch ms; Date at midnight UTC) |
| Time, LocalTime, Duration | ISO-8601 string |
| Point | `{srid, x, y[, z]}` object |
| uniqueness / range / vector / fulltext index | unique equality / equality / vector / text index, built after the catch-up |

If a node's primary label changes in Neo4j, the migrator re-creates the node
under the new label, together with its relationships (Helix labels are
immutable).

## Guarantees

- **One writer.** A lease (a lease node and a heartbeat node next to the
  checkpoint) names the migrator allowed to write. Taking it is a
  compare-and-set, so two runs started together elect one. Every write
  transaction first reads the lease node and fails as a whole unless this
  run is the owner, so a migrator that was paused, partitioned or slow
  cannot commit after another took over: no stale replay, no checkpoint
  rolled back. A successor waits until the owner's heartbeat is 180 s old,
  or takes a released lease at once.
- **Fixed conversions.** The label policy and the vector settings are stored
  in the checkpoint. Resumes and `verify` convert exactly as the first run did.
- **No lost or duplicated changes.** C0 is captured before the first read, and
  every replay step is idempotent:
  - creates check whether the entity exists first;
  - updates apply the FULL before/after diff;
  - deletes are guarded.
  Each replay transaction also moves the cursor, so replay is exactly-once.
- **Crash-safe snapshot.** A range is checkpointed only once its writes are
  durable. Ranges that may have half-committed are re-run in reconcile mode,
  which writes only rows that are missing.
- **Durability.** By default every write waits for the WAL upload.
  `--fast-bulk` skips that wait during the snapshot only; replay always waits.
  It is self-hosted only.
  To keep checkpoints correct, each checkpoint first makes a durable write,
  then reads back one row per batch. A range whose rows were lost to a Helix
  restart is re-run.

For invalid index values such as a vector of the wrong length, replay
records the event in a `_HelixMigrationRejected` node and advances the
cursor. The `cdc_rejected` counter counts these events. Other errors,
including `unique_constraint_violation`, stop replay at the failing event.

Mirrored index builds are recorded in the checkpoint. Each `run` watches
unfinished builds and aborts those blocked by source data so replay can
continue. `finalize` checks the results again before cutover.

## Failure modes (tested)

`bench/failure_matrix.sh` injects one fault per scenario during a live
migration: a writer changes Neo4j at 100 tps throughout, and every
replay-phase fault runs with a backlog pending. Recovery is at most a plain
restart of whatever died. Every scenario then has to drain fully (zero
pending CDC events) and pass `verify --full`: every node and relationship
compared exactly, with zero dead letters, and every scenario ends with a
cutover stop that must exit 0. All 28 passed on 2026-12-01. After the
in-transaction fence, the lease, kill, SIGTERM, cutover and existing-data
scenarios plus the new simultaneous start were rerun: 8 of 8 pass
(2026-12-02).

| Fault | Phases | Recovery |
|---|---|---|
| Migrator `kill -9`; SIGTERM | nodes, relationships, replay | restart; resumes from the checkpoint |
| Helix `kill -9` (fast-bulk and durable) | nodes, relationships, replay | none; the migrator rides through |
| Migrator and Helix killed together; repeated kills | relationships; all | restart both |
| Neo4j `kill -9`; graceful restart | nodes, relationships, replay | migrator exits; restart it |
| 30 s network partition to Helix or Neo4j | relationships, replay | none |
| TCP connection resets to Helix | relationships, replay | none |
| Helix down 11 min (past the 10 min retry budget) | relationships | migrator exits; restart it |
| Helix disk full | replay | none; nothing dead-lettered |
| Paused migrator plus a second one (lease takeover, and resume before takeover) | relationships | the stale one stops writing |
| Two migrators started together | start | one writes, the other waits |
| Cutover: read-only, drain to 0 pending, `finalize` twice | after the snapshot | none |
| New checkpoint against an already-loaded Helix | after a full run | refused; with `--allow-existing-data`, reconciles without duplicates |

## Known limits

- Neo4j `id()` is used only to split the snapshot into ranges. Sparse node
  ids (heavy deletes in block format) mean more empty probes.
- Zoned DateTimes inside the hour a DST change repeats can land one hour off,
  because neo4rs speaks Bolt 4.4 without the UTC patch.
- Temporals outside chrono's range fail the run, naming the node.
- A Neo4j `VECTOR`-typed property (2025.10+) needs Bolt 6. Convert it to
  `LIST<FLOAT>` first, or extend the source query with `toFloatList`.
- `verify` checks labels and types that exist in Neo4j. Helix-only leftovers
  are not reported.

## Tuning

Every value must be at least 1; zero is refused before the run starts.

| Flag | Default | Notes |
|---|---|---|
| `--concurrency` | 16 | Parallel ranges, each with its own Neo4j session. |
| `--range-size` | 20000 | Internal node ids per range. Relationships are split by their start node. |
| `--batch-bytes` | 8 MiB | Use about 1.5 MB for Helix Cloud. |
| `--batch-rows` | 2000 | Maximum rows per request. |
| `--cdc-batch-events` | 5000 | Maximum events per replay transaction; `--batch-bytes` also bounds it. |
| `--index-wait-timeout-secs` | 21600 (6 hours) | Budget for index creation, retries, aborts and build waits per `run` or `finalize`. Also settable with `INDEX_WAIT_TIMEOUT_SECS`. CDC replay alone does not consume it. |
| `--fetch-size` | 200 | Neo4j rows per round trip. Memory is about fetch size × vector length × 56 B × concurrency. |

The node snapshot also keeps each created node's Helix id, 8 bytes per Neo4j
node id (at most 512 MiB), so relationship batches need no endpoint lookups.
A run resumed after the node snapshot looks endpoints up instead.

Progress lines report `source_busy`, `resolve_busy` and `write_busy`: the
average number of snapshot workers waiting on Neo4j, on endpoint lookups and
on Helix writes. Workers mostly waiting on writes mean Helix sets the pace.

Benchmarks and the e2e failure test are in [`bench/`](bench/README.md).

## Benchmarks (EC2 us-east-2, 2026-12-01)

The source is Neo4j 5.26 Enterprise: a 72 GB store with 8.28M nodes,
48M relationships and 4M 1536-d embeddings. It runs on a c8gd.16xlarge
together with the migrator. The target is one Helix server on an
i8g.2xlarge (8 vCPU) backed by S3, with `--fast-bulk --concurrency 32`.

| Run | Result |
|---|---|
| Quiet source: nodes | 8.28M in 9 min, about 15k/s (about 200 MiB/s while writing embeddings) |
| Quiet source: relationships | 48M in 53 min, about 15k/s |
| Quiet source: whole snapshot | **62 min** |
| Live source: 200 tps for 2h36m (1.87M transactions: creates, updates, deletes, label changes) | snapshot in 60 min; replay drained 26 min after writes stopped; **verify exact**: 8,777,390 nodes and 49,227,156 relationships, 0 mismatches in 20k sampled nodes and 38.7k sampled relationships |
| Final build, live source: 200 tps for 1h59m (1.43M transactions) | snapshot in 62 min; replay drained 28 min after writes stopped; **verify exact**: 9,143,999 nodes and 50,153,502 relationships, 0 mismatches in 19.8k sampled nodes and 38.5k sampled relationships |
| CDC replay, idle Helix | about 1.7k events/s (one Neo4j CDC cursor at 100% of a core) |
| CDC replay, while Helix compacts or bulk-builds a vector index | about 750 events/s |
| Migrator memory (`--fetch-size 200`) | 4 GB peak |

Helix CPU sets the snapshot speed: the 8 vCPU server ran at about 90%,
while Neo4j and the migrator stayed mostly idle. A larger Helix server
loads faster. Replay speed is set by Neo4j, which serves CDC from one
thread. FULL events carry both the before and the after embedding, so a
source writing more than about 1.5k events/s of embedding changes outruns
replay.
