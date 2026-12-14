# Durable Write WAL Flush Profiles Validation

## Overview

Ordinary durable writes route through `QueryMode::Execute`, apply immediately on the writer (`CommitDurability::Applied`), and wait at `HelixWriter::await_durable_through` (`crates/db/src/transaction.rs`) until SlateDB's `durable_seq` covers the commit sequence or `close_reason` is set.

Two opt-in low-latency local-disk profiles are supported while leaving object-store defaults unchanged (`WalFlushMode::Interval`, 100 ms):

1. **Interval tuning (`HELIX_WAL_FLUSH_INTERVAL_MS=20` or `5`)**: uses SlateDB's existing periodic WAL flush interval, bounding WAL fsync rate to at most `1000 / interval_ms` per second.
2. **Coalesced foreground WAL flush (`HELIX_WAL_FLUSH_MODE=coalesced`)**: adds a single-flight `ForegroundWalFlusher` (`crates/db/src/transaction/wal_flush.rs`) on `HelixWriter`. Durable writes record their commit sequence and notify the flusher before awaiting `transaction::await_durable_through`. At most one `Db::flush()` runs at a time; concurrent writers that commit while a flush is in flight accumulate in SlateDB's active WAL buffer and flush together on the next pass. `durable_seq`, `close_reason`, and `DURABLE_WAIT_LIMIT` timeout checks are preserved unchanged.

## Benchmark Protocol

Command:

```bash
cargo run --release -p db --example durable_write_latency
```

- Release build (`--release`) on a 17-core Linux host (`rustc 1.100.0`).
- Two storage backends:
  - `local-disk-fsync`: `LocalFileSystem::with_fsync(true)` (the production `HelixDbSource::Disk` backend, with GC boundary files disabled as in `HelixDbSource::Disk`).
  - `s3-sim-25ms`: `InMemory` object store with a synthetic 25 ms PUT latency model (live S3 buckets can also be measured by setting `S3_BUCKET` and standard AWS environment variables).
- Four profiles:
  - `default-100ms`: `flush_interval = 100 ms`, `WalFlushMode::Interval`
  - `interval-20ms`: `flush_interval = 20 ms`, `WalFlushMode::Interval`
  - `interval-5ms`: `flush_interval = 5 ms`, `WalFlushMode::Interval`
  - `coalesced`: `flush_interval = 100 ms`, `WalFlushMode::Coalesced`
- Warm-up: 5 durable writes followed by a 250 ms settle before resetting object-store counters.
- Three workloads:
  - `serial-small`: 1 client, 30 sequential 1-node durable writes.
  - `concurrent-16`: 16 concurrent clients, 15 sequential 1-node durable writes each (240 commits).
  - `mixed-large-batch`: 8 concurrent small-write clients (15 × 1 node = 120 commits) plus 2 concurrent batch clients (10 × 100-node `for_each_param` batches = 20 commits / 2,000 nodes), totaling 140 commits and 2,120 nodes.
- Percentiles use nearest-rank index `ceil((n - 1) * q)`.

## Measured Results

### Local Disk (`LocalFileSystem::with_fsync(true)`)

| Workload | Profile | p50 (ms) | p95 (ms) | p99 (ms) | Commits/s | Nodes/s | WAL fsyncs (rate) | Commits/WAL | WAL bytes |
| --- | --- | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: |
| `serial-small` | `default-100ms` | 101.35 | 104.07 | 105.04 | 10.0 | 10.0 | 30 (10.0 fsyncs/s) | 1.00 | 12,330 |
| `serial-small` | `interval-20ms` | 21.19 | 23.60 | 25.27 | 47.0 | 47.0 | 30 (47.0 fsyncs/s) | 1.00 | 12,330 |
| `serial-small` | `interval-5ms` | 5.83 | 6.87 | 7.85 | 164.9 | 164.9 | 30 (164.9 fsyncs/s) | 1.00 | 12,330 |
| `serial-small` | `coalesced` | 2.40 | 3.68 | 9.50 | 354.5 | 354.5 | 30 (354.5 fsyncs/s) | 1.00 | 12,330 |
| `concurrent-16` | `default-100ms` | 101.13 | 110.81 | 111.23 | 163.7 | 163.7 | 15 (10.2 fsyncs/s) | 16.00 | 60,420 |
| `concurrent-16` | `interval-20ms` | 21.31 | 23.08 | 23.35 | 752.3 | 752.3 | 15 (47.0 fsyncs/s) | 16.00 | 60,420 |
| `concurrent-16` | `interval-5ms` | 6.17 | 9.36 | 9.93 | 2,478.6 | 2,478.6 | 16 (165.2 fsyncs/s) | 15.00 | 60,590 |
| `concurrent-16` | `coalesced` | 5.20 | 6.57 | 6.72 | 3,192.5 | 3,192.5 | 30 (399.1 fsyncs/s) | 8.00 | 62,970 |
| `mixed-large-batch` | `default-100ms` | 100.72 | 103.07 | 103.25 | 95.3 | 1,443.1 | 15 (10.2 fsyncs/s) | 9.33 | 578,582 |
| `mixed-large-batch` | `interval-20ms` | 21.11 | 25.65 | 25.94 | 437.5 | 6,625.0 | 15 (46.9 fsyncs/s) | 9.33 | 578,582 |
| `mixed-large-batch` | `interval-5ms` | 5.86 | 7.67 | 9.69 | 1,586.6 | 24,025.8 | 15 (170.0 fsyncs/s) | 9.33 | 578,582 |
| `mixed-large-batch` | `coalesced` | 3.67 | 5.42 | 6.28 | 2,404.5 | 36,410.9 | 29 (498.1 fsyncs/s) | 4.83 | 580,943 |

Mixed-workload breakdown on local disk (small writes / 100-node batches, p50 / p95 / p99 in ms):

- `default-100ms`: small `100.72 / 103.07 / 103.25`, batch100 `100.75 / 103.13 / 103.13`
- `interval-20ms`: small `21.11 / 25.65 / 25.94`, batch100 `21.52 / 25.80 / 25.80`
- `interval-5ms`: small `5.86 / 7.34 / 7.84`, batch100 `5.98 / 10.02 / 10.02`
- `coalesced`: small `3.66 / 5.29 / 5.51`, batch100 `4.07 / 6.49 / 6.49`

### S3 Latency Model (25 ms Synthetic PUT RTT)

| Workload | Profile | p50 (ms) | p95 (ms) | p99 (ms) | Commits/s | Nodes/s | WAL PUTs (rate) | Commits/WAL | WAL bytes |
| --- | --- | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: |
| `serial-small` | `default-100ms` | 101.02 | 101.85 | 102.04 | 10.1 | 10.1 | 30 (10.1 PUTs/s) | 1.00 | 12,330 |
| `serial-small` | `interval-20ms` | 27.51 | 47.78 | 48.76 | 32.3 | 32.3 | 30 (32.3 PUTs/s) | 1.00 | 12,330 |
| `serial-small` | `interval-5ms` | 27.40 | 32.78 | 32.84 | 35.7 | 35.7 | 30 (35.7 PUTs/s) | 1.00 | 12,330 |
| `serial-small` | `coalesced` | 26.79 | 27.31 | 27.53 | 37.4 | 37.4 | 30 (37.4 PUTs/s) | 1.00 | 12,330 |
| `concurrent-16` | `default-100ms` | 101.09 | 101.97 | 102.69 | 163.6 | 163.6 | 15 (10.2 PUTs/s) | 16.00 | 60,420 |
| `concurrent-16` | `interval-20ms` | 27.99 | 54.36 | 54.53 | 480.8 | 480.8 | 18 (36.1 PUTs/s) | 13.33 | 60,930 |
| `concurrent-16` | `interval-5ms` | 28.13 | 54.59 | 54.83 | 409.7 | 409.7 | 21 (35.9 PUTs/s) | 11.43 | 61,442 |
| `concurrent-16` | `coalesced` | 53.05 | 54.09 | 54.25 | 300.9 | 300.9 | 30 (37.6 PUTs/s) | 8.00 | 62,970 |
| `mixed-large-batch` | `default-100ms` | 101.35 | 102.49 | 103.02 | 95.1 | 1,439.3 | 15 (10.2 PUTs/s) | 9.33 | 578,588 |
| `mixed-large-batch` | `interval-20ms` | 28.03 | 54.59 | 55.02 | 268.7 | 4,068.8 | 18 (34.5 PUTs/s) | 7.78 | 579,110 |
| `mixed-large-batch` | `interval-5ms` | 27.97 | 54.66 | 54.99 | 266.3 | 4,032.6 | 19 (36.1 PUTs/s) | 7.37 | 579,269 |
| `mixed-large-batch` | `coalesced` | 53.04 | 53.74 | 53.81 | 182.1 | 2,758.1 | 29 (37.7 PUTs/s) | 4.83 | 580,943 |

Mixed-workload breakdown on `s3-sim-25ms` (small writes / 100-node batches, p50 / p95 / p99 in ms):

- `default-100ms`: small `101.31 / 102.42 / 102.91`, batch100 `101.65 / 103.02 / 103.02`
- `interval-20ms`: small `28.00 / 54.44 / 54.97`, batch100 `31.25 / 55.02 / 55.02`
- `interval-5ms`: small `27.92 / 54.59 / 54.81`, batch100 `28.61 / 55.11 / 55.11`
- `coalesced`: small `53.02 / 53.65 / 53.81`, batch100 `53.21 / 53.79 / 53.79`

## Key Trade-Offs

- **`coalesced` is for local disks (`HELIX_DATA_DIR`)**: `coalesced` reduced serial durable write p50 from 101.35 ms to 2.40 ms (42.2x vs default, 8.8x vs 20 ms interval, 2.4x vs 5 ms interval), achieved 3,192.5 commits/s under 16 concurrent clients (19.5x vs default, 4.2x vs 20 ms interval), and reached 36,410.9 nodes/s in mixed large batches while keeping small-write p99 at 5.51 ms. The trade-off is a higher fsync rate (~355–498 fsyncs/s under continuous load). Operators who want a hard cap on fsync rate can instead tune `HELIX_WAL_FLUSH_INTERVAL_MS=20` (~47 fsyncs/s) or `5` (~165–170 fsyncs/s).
- **On simulated S3, `coalesced` is slower than `interval-20ms`; object storage keeps the default (`interval`, 100 ms)**: under the 25 ms S3 PUT model, `default-100ms` held WAL PUTs to ~10 PUTs/s (16 commits/WAL under 16 clients), whereas shorter intervals and `coalesced` increased PUT rate by 3.2x–3.7x. Under concurrent and mixed-batch workloads on `s3-sim-25ms`, `coalesced` was slower than the 20 ms interval setting (`concurrent-16`: 53.05 ms p50 and 300.9 commits/s vs 27.99 ms p50 and 480.8 commits/s; `mixed-large-batch`: 53.04 ms p50 and 182.1 commits/s vs 28.03 ms p50 and 268.7 commits/s) because immediate foreground flushing splits synchronized bursts across two alternating flushes (~2 PUT RTTs, 8 commits/WAL). Object-store defaults therefore remain unchanged.
- **Scope — durable write WAL waits only**: WAL flush mode and interval tuning only affect durable write waits (`await_durable_through`). They do not change bulk-load or index rebuild/backfill work (such as post-bulk-load text-index backfill, tracked separately in HelixDB/helix-db#1400).

## Crash-Recovery and Failure Verification

- **Abrupt process termination (`SIGKILL`) and reopen** (`crates/server/tests/durable_write_crash_recovery.rs`): spawns the standalone `server` binary on `HELIX_DATA_DIR`, acknowledges durable HTTP `POST /v2/query` writes (verifying `Server-Timing` reports `durable;dur=`) under both `HELIX_WAL_FLUSH_MODE=coalesced` and `HELIX_WAL_FLUSH_INTERVAL_MS=20`, immediately kills the process with `SIGKILL`, starts a new `server` process on the same directory, and verifies 100% of acknowledged writes survive.
- **Coalescing, failure, shutdown, timeout, and drop safety** (`crates/db/tests/durable_write_flush.rs` and `crates/db/src/execution/interpreter/mutation/tx.rs`):
  - `coalesced_flush_coalesces_concurrent_writers_and_persists_across_reopen`: verifies 48 concurrent commits flush in strictly fewer WAL puts than commits and survive reopen.
  - `coalesced_flush_storage_failure_never_acknowledges_uncertain_commit`: verifies non-retryable WAL upload failure returns an uncertain-commit error and never acknowledges success.
  - `coalesced_flush_shutdown_during_failed_wal_never_returns_success`: verifies shutdown during a failed WAL upload never turns a pending commit into `Ok`.
  - `a_coalesced_durable_write_stops_waiting_for_a_stuck_wal_at_its_limit` and `coalesced_flush_handles_durable_noop_after_applied_write_and_timeouts`: verify stuck WAL uploads time out with `QueryDeadlineExceeded` (uncertain failure class) and become durable once uploads resume.
  - `coalesced_flush_writer_drop_without_close_does_not_hang`: verifies dropping a writer without calling `close()` releases storage cleanly and persists acknowledged writes.
