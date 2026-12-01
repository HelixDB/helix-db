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

On Kubernetes, run it as a Job with `parallelism: 1`, `restartPolicy: OnFailure`
and the same environment variables. Run only one migrator per `--state-key`.

## Cutover

1. Wait until the progress log shows `cdc_caught_up=true`.
2. Set Neo4j read-only: `ALTER DATABASE neo4j SET ACCESS READ ONLY`.
3. Wait for `cdc_caught_up=true` again, then stop the migrator with SIGTERM or
   ctrl-c. It finishes the current batch first.
4. Run `helix-neo4j-migrate verify --sample 10000`. It checks counts per label
   and per type, and compares the properties of sampled nodes and edges.
   It exits non-zero on any difference.
5. Point the app at Helix. Keep Neo4j read-only as the rollback.

`helix-neo4j-migrate status` prints the checkpoint at any time.

## How Neo4j maps to Helix

| Neo4j | Helix |
|---|---|
| node | node under one label; `_neo4j_id` = `elementId` (unique index per label) |
| several labels | the first `--label-priority` match, else the alphabetically first label; all labels go in `_neo4j_labels` |
| relationship | edge of the same type; `_neo4j_id` = `elementId` (edge equality index) |
| float list of 64 or more elements, or a `--vector-properties` name | compact `f32_array` |
| DateTime, LocalDateTime, Date | `date_time` (UTC epoch ms; Date at midnight UTC) |
| Time, LocalTime, Duration | ISO-8601 string |
| Point | `{srid, x, y[, z]}` object |
| uniqueness / range / vector / fulltext index | unique equality / equality / vector / text index, built after the catch-up |

If a node's primary label changes in Neo4j, the migrator re-creates the node
under the new label, together with its relationships (Helix labels are
immutable).

## Guarantees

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
  `--fast-bulk` skips that wait during the snapshot; it is self-hosted only.
  To keep checkpoints correct, each checkpoint first makes a durable write,
  then reads back one row per batch. A range whose rows were lost to a Helix
  restart is re-run.

## Tuning

| Flag | Default | Notes |
|---|---|---|
| `--concurrency` | 16 | Parallel ranges, each with its own Neo4j session. |
| `--range-size` | 20000 | Internal node ids per range. Relationships are split by their start node. |
| `--batch-bytes` | 8 MiB | Use about 1.5 MB for Helix Cloud. |
| `--batch-rows` | 2000 | Maximum rows per request. |
| `--cdc-batch-events` | 500 | Maximum events per replay transaction. |

Benchmarks and the e2e failure test are in [`bench/`](bench/README.md).
