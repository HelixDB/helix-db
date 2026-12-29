//! Raw storage access contracts for executable interpretation.
//!
//! The planner emits keyspace-aware executable reads. This module is the narrow
//! interpreter boundary that turns those physical read requests into SlateDB
//! raw `get`/`scan` calls and enforces writer-only execution modes.

pub(in crate::execution::interpreter) mod read_cache;

#[cfg(test)]
mod read_admission_tests;

use bytes::Bytes;
use slatedb::DbReadOps;

use super::*;
use crate::encoding::keys;
use crate::{HelixStorage, HelixWriter};

/// Steps over unwanted entries a sorted read takes before it seeks to its
/// next key: about the cost of one seek in steps.
const SORTED_READ_SKIPS: usize = 16;

/// Steps a sorted read may spend per key it has read, a seek costing
/// [`SORTED_READ_SKIPS`] steps, before it stops: past this the rows between
/// its keys cost more than a point get per key, which also runs concurrently.
const SORTED_READ_STEPS_PER_KEY: usize = 8;

/// Bytes of one unwanted entry, key and value, that cost one more step: the
/// scan reads and merges every byte of an entry it steps over, so a large row
/// between two wanted keys, a hub's adjacency row, costs as many small ones.
const SORTED_READ_STEP_BYTES: usize = 1024;

/// The values a sorted read returns (see [`ExecutionContext::read_sorted`]):
/// of every key, or of its leading keys, at least one.
#[derive(Debug, Clone, PartialEq, Eq)]
pub(in crate::execution::interpreter) enum SortedRead {
    /// The scan's steps and seeks cost at most their allowance per key read.
    Within(Vec<Option<Bytes>>),
    /// The scan's steps and seeks cost more than their allowance: the rows
    /// between its keys cost more than point gets of the keys would. It
    /// stopped before the first key it did not read, if any.
    Over(Vec<Option<Bytes>>),
    /// The values it read took more than its byte allowance before its last
    /// key: it stopped before the first key it did not read.
    Full(Vec<Option<Bytes>>),
}

impl<'db> Interpreter<'db> {
    pub(in crate::execution::interpreter) fn ensure_writer(&self) -> Result<()> {
        writer_from_storage(self.db)
            .map(|_| ())
            .map_err(writer_mode_required)
    }
}

impl<'db> ExecutionContext<'db> {
    pub(in crate::execution::interpreter) fn storage_key<'a>(
        &self,
        kind: keys::DataKeyKind<'a>,
    ) -> Bytes {
        keys::DataKey::Data {
            scope: self.tenant_scope,
            kind,
        }
        .to_bytes()
    }

    pub(in crate::execution::interpreter) async fn get_raw(
        &self,
        key: &[u8],
    ) -> Result<Option<Bytes>> {
        self.check_execution_deadline()?;
        #[cfg(test)]
        self.pull_work
            .raw_gets
            .fetch_add(1, std::sync::atomic::Ordering::Relaxed);
        let cache = self.request_read_cache();
        let Some(cached) = cache.and_then(|cache| cache.get(key)) else {
            let _request_memory = self
                .row_memory
                .as_ref()
                .map(|budget| budget.reserve(key.len().saturating_add(size_of::<Bytes>())))
                .transpose()?;
            if let Some(budget) = &self.row_memory {
                budget.record_reads(crate::cypher::StorageReadUsage {
                    point_gets: 1,
                    ..Default::default()
                });
            }
            let key = Bytes::copy_from_slice(key);
            let value = match (
                self.active_write_tx(),
                self.request_read_view(),
                self.db.storage(),
            ) {
                (Some(active), _, _) => active.txn.get(&key).await?,
                (None, Some(view), _) => view.get(&key).await?,
                (None, None, _) => outside_request_view!(
                    relaxed: {
                        match self.db.storage() {
                            HelixStorage::Reader(reader) => reader.get(&key).await?,
                            HelixStorage::Writer(writer) => writer.get(&key).await?,
                        }
                    },
                    closed: return Err(HelixDbError::InvariantViolation(
                        "storage read escaped its request read view".to_string(),
                    )),
                ),
            };
            let value = value
                .map(|bytes| retain_read(bytes, self.row_memory.as_ref()))
                .transpose()?;
            let Some(cache) = cache else {
                return Ok(value);
            };
            cache.insert(&key, &value);
            return Ok(value);
        };
        // The view spends for the reads that reach it, so only a hit does here.
        tokio::task::consume_budget().await;
        Ok(cached)
    }

    pub(in crate::execution::interpreter) async fn multi_get_raw<K>(
        &self,
        keys: &[K],
    ) -> Result<Vec<Option<Bytes>>>
    where
        K: AsRef<[u8]> + Send + Sync,
    {
        self.check_execution_deadline()?;
        #[cfg(test)]
        {
            self.pull_work
                .multi_gets
                .fetch_add(1, std::sync::atomic::Ordering::Relaxed);
            self.pull_work
                .multi_get_keys
                .fetch_add(keys.len(), std::sync::atomic::Ordering::Relaxed);
        }
        let Some(cache) = self.request_read_cache() else {
            return self.multi_get_uncached(keys).await;
        };
        let budget = self.row_budget();
        let _scratch = budget.reserve(keys.len().saturating_mul(
            2 * size_of::<Option<Bytes>>() + size_of::<&K>() + size_of::<usize>(),
        ))?;
        let mut output = Vec::with_capacity(keys.len());
        let mut missing = Vec::with_capacity(keys.len());
        let mut positions = Vec::with_capacity(keys.len());
        for (position, key) in keys.iter().enumerate() {
            match cache.get(key.as_ref()) {
                Some(value) => output.push(value),
                None => {
                    output.push(None);
                    missing.push(key);
                    positions.push(position);
                }
            }
        }
        crate::cooperate::spend(keys.len() - missing.len()).await;
        if missing.is_empty() {
            return Ok(output);
        }
        let values = self.multi_get_uncached(&missing).await?;
        assert_eq!(
            values.len(),
            positions.len(),
            "one raw result per requested key"
        );
        for (position, value) in positions.into_iter().zip(values) {
            cache.insert(keys[position].as_ref(), &value);
            output[position] = value;
        }
        Ok(output)
    }

    async fn multi_get_uncached<K>(&self, keys: &[K]) -> Result<Vec<Option<Bytes>>>
    where
        K: AsRef<[u8]> + Send + Sync,
    {
        self.check_execution_deadline()?;
        // Bound the request/result handle vectors before backend allocation,
        // including all-missing batches that have no value owner to charge.
        let _request_memory = self
            .row_memory
            .as_ref()
            .map(|budget| budget.reserve(keys.len().saturating_mul(2 * size_of::<Option<Bytes>>())))
            .transpose()?;
        if let Some(budget) = &self.row_memory {
            budget.record_reads(crate::cypher::StorageReadUsage {
                multi_get_batches: usize::from(!keys.is_empty()),
                multi_get_keys: keys.len(),
                ..Default::default()
            });
        }
        let batch_reads = self.db.batch_reads();
        let values = match (
            self.active_write_tx(),
            self.request_read_view(),
            self.db.storage(),
        ) {
            (Some(active), _, _) => batch_reads.multi_get(&active.txn, keys).await?,
            (None, Some(view), _) => batch_reads.multi_get(view, keys).await?,
            (None, None, _) => outside_request_view!(
                // Live handles are not one view, so tests read them with one call.
                relaxed: {
                    match self.db.storage() {
                        HelixStorage::Reader(reader) => reader.multi_get(keys).await?,
                        HelixStorage::Writer(writer) => writer.multi_get(keys).await?,
                    }
                },
                closed: return Err(HelixDbError::InvariantViolation(
                    "storage multi-get escaped its request read view".to_string(),
                )),
            ),
        };
        values
            .into_iter()
            .map(|value| {
                value
                    .map(|bytes| retain_read(bytes, self.row_memory.as_ref()))
                    .transpose()
            })
            .collect()
    }

    #[cfg(test)]
    pub(in crate::execution::interpreter) async fn scan_raw_range(
        &self,
        start: Bytes,
        end: Bytes,
    ) -> Result<Vec<(Bytes, Bytes)>> {
        self.scan_raw_range_limited(start, end, None).await
    }

    pub(in crate::execution::interpreter) async fn scan_raw_range_limited(
        &self,
        start: Bytes,
        end: Bytes,
        limit: Option<usize>,
    ) -> Result<Vec<(Bytes, Bytes)>> {
        if limit == Some(0) {
            return Ok(Vec::new());
        }
        self.check_execution_deadline()?;
        if let Some(budget) = &self.row_memory {
            budget.record_reads(crate::cypher::StorageReadUsage {
                scans: 1,
                ..Default::default()
            });
        }
        let (start, end) = keys::DataKey::data_range(self.tenant_scope, start, end);
        if let Some(active) = self.active_write_tx() {
            let mut iter = active.txn.scan(start..end).await?;
            return collect_limited(
                &mut iter,
                limit,
                self.tenant_scope,
                self.execution_control.clone(),
                self.row_memory.as_ref(),
            )
            .await;
        }
        if let Some(view) = self.request_read_view() {
            let mut iter = view.scan(start..end).await?;
            return collect_limited(
                &mut iter,
                limit,
                self.tenant_scope,
                self.execution_control.clone(),
                self.row_memory.as_ref(),
            )
            .await;
        }
        outside_request_view!(
            relaxed: {
                let mut iter = match self.db.storage() {
                    HelixStorage::Reader(reader) => reader.scan(start..end).await?,
                    HelixStorage::Writer(writer) => writer.scan(start..end).await?,
                };
                collect_limited(
                    &mut iter,
                    limit,
                    self.tenant_scope,
                    self.execution_control.clone(),
                    self.row_memory.as_ref(),
                )
                .await
            },
            closed: Err(HelixDbError::InvariantViolation(
                "storage range scan escaped its request read view".to_string(),
            )),
        )
    }

    #[cfg(test)]
    pub(in crate::execution::interpreter) async fn scan_raw_prefix(
        &self,
        prefix: Bytes,
    ) -> Result<Vec<(Bytes, Bytes)>> {
        self.scan_raw_prefix_limited(prefix, None).await
    }

    pub(in crate::execution::interpreter) async fn scan_raw_prefix_limited(
        &self,
        prefix: Bytes,
        limit: Option<usize>,
    ) -> Result<Vec<(Bytes, Bytes)>> {
        if limit == Some(0) {
            return Ok(Vec::new());
        }
        self.check_execution_deadline()?;
        if let Some(budget) = &self.row_memory {
            budget.record_reads(crate::cypher::StorageReadUsage {
                scans: 1,
                ..Default::default()
            });
        }
        let prefix = keys::DataKey::data_prefix(self.tenant_scope, prefix);
        if let Some(active) = self.active_write_tx() {
            let mut iter = active.txn.scan_prefix(prefix, ..).await?;
            return collect_limited(
                &mut iter,
                limit,
                self.tenant_scope,
                self.execution_control.clone(),
                self.row_memory.as_ref(),
            )
            .await;
        }
        if let Some(view) = self.request_read_view() {
            let mut iter = view.scan_prefix(prefix, ..).await?;
            return collect_limited(
                &mut iter,
                limit,
                self.tenant_scope,
                self.execution_control.clone(),
                self.row_memory.as_ref(),
            )
            .await;
        }
        outside_request_view!(
            relaxed: {
                let mut iter = match self.db.storage() {
                    HelixStorage::Reader(reader) => reader.scan_prefix(prefix, ..).await?,
                    HelixStorage::Writer(writer) => writer.scan_prefix(prefix, ..).await?,
                };
                collect_limited(
                    &mut iter,
                    limit,
                    self.tenant_scope,
                    self.execution_control.clone(),
                    self.row_memory.as_ref(),
                )
                .await
            },
            closed: Err(HelixDbError::InvariantViolation(
                "storage prefix scan escaped its request read view".to_string(),
            )),
        )
    }

    /// Opens a resumable scan in the same request snapshot or write transaction.
    pub(in crate::execution::interpreter) async fn open_raw_range(
        &self,
        start: Bytes,
        end: Bytes,
    ) -> Result<slatedb::DbIterator> {
        self.check_execution_deadline()?;
        if let Some(budget) = &self.row_memory {
            budget.record_reads(crate::cypher::StorageReadUsage {
                scans: 1,
                ..Default::default()
            });
        }
        let (start, end) = keys::DataKey::data_range(self.tenant_scope, start, end);
        if let Some(active) = self.active_write_tx() {
            return Ok(active.txn.scan(start..end).await?);
        }
        if let Some(view) = self.request_read_view() {
            return Ok(view.scan(start..end).await?);
        }
        outside_request_view!(
            relaxed: {
                Ok(match self.db.storage() {
                    HelixStorage::Reader(reader) => reader.scan(start..end).await?,
                    HelixStorage::Writer(writer) => writer.scan(start..end).await?,
                })
            },
            closed: Err(HelixDbError::InvariantViolation(
                "storage range scan escaped its request read view".to_string(),
            )),
        )
    }

    /// Opens a resumable scan in the same request snapshot or write transaction.
    pub(in crate::execution::interpreter) async fn open_raw_prefix(
        &self,
        prefix: Bytes,
    ) -> Result<slatedb::DbIterator> {
        self.check_execution_deadline()?;
        if let Some(budget) = &self.row_memory {
            budget.record_reads(crate::cypher::StorageReadUsage {
                scans: 1,
                ..Default::default()
            });
        }
        let prefix = keys::DataKey::data_prefix(self.tenant_scope, prefix);
        if let Some(active) = self.active_write_tx() {
            return Ok(active.txn.scan_prefix(prefix, ..).await?);
        }
        if let Some(view) = self.request_read_view() {
            return Ok(view.scan_prefix(prefix, ..).await?);
        }
        outside_request_view!(
            relaxed: {
                Ok(match self.db.storage() {
                    HelixStorage::Reader(reader) => reader.scan_prefix(prefix, ..).await?,
                    HelixStorage::Writer(writer) => writer.scan_prefix(prefix, ..).await?,
                })
            },
            closed: Err(HelixDbError::InvariantViolation(
                "storage prefix scan escaped its request read view".to_string(),
            )),
        )
    }

    /// Reads the values of the leading `keys`, full storage keys in strictly
    /// ascending order, in this request's view: `None` for an absent key.
    ///
    /// One key costs one point get. More keys cost one forward scan from the
    /// first key to the last, which resolves merge-backed rows (adjacency,
    /// label and pair rows) as a point get does: a run of nearby keys reads
    /// each stored entry between them once, instead of one get per key. The
    /// scan takes at most [`SORTED_READ_SKIPS`] steps over unwanted entries
    /// before seeking to the next wanted key, so a sparse run costs about one
    /// seek per key rather than every entry of its span. An unwanted entry
    /// costs one step plus one per [`SORTED_READ_STEP_BYTES`] of its key and
    /// value, as the scan reads and merges all of it. Values are admitted to
    /// the row budget as point-get values are; every entry the scan reads is
    /// recorded as a scanned row.
    ///
    /// The scan stops before a key once its steps and seeks cost more than
    /// [`SORTED_READ_STEPS_PER_KEY`] steps per key read: the result is then
    /// [`SortedRead::Over`] with the values of the keys before it, at least
    /// one, and the caller reads the rest another way. A scan that reads every
    /// key but ends past that cost is [`SortedRead::Over`] too.
    ///
    /// With `max_bytes`, the scan stops before a key once the values it read
    /// total more than `max_bytes`: the result is then [`SortedRead::Full`]
    /// with the values of the keys before it, at least one. A scan that reads
    /// every key is never full.
    ///
    /// Several keys fail with an invariant violation inside a write
    /// transaction: its scan would record the whole range as read, so another
    /// request's commit to any key in it would fail this one's. Point gets
    /// record only the keys they read.
    pub(in crate::execution::interpreter) async fn read_sorted(
        &self,
        keys: &[Bytes],
        max_bytes: Option<usize>,
    ) -> Result<SortedRead> {
        assert!(
            keys.windows(2).all(|pair| pair[0] < pair[1]),
            "sorted reads take strictly ascending keys"
        );
        let (first, last) = match keys {
            [] => return Ok(SortedRead::Within(Vec::new())),
            [key] => return Ok(SortedRead::Within(vec![self.get_raw(key).await?])),
            [first, .., last] => (first.clone(), last.clone()),
        };
        if self.active_write_tx().is_some() {
            return Err(HelixDbError::InvariantViolation(
                "sorted read scanned inside a write transaction".to_string(),
            ));
        }
        self.check_execution_deadline()?;
        self.row_memory.iter().for_each(|budget| {
            budget.record_reads(crate::cypher::StorageReadUsage {
                scans: 1,
                ..Default::default()
            })
        });
        // Index rows are read again by later batches and requests, as point
        // gets would cache them.
        let options = slatedb::config::ScanOptions {
            cache_blocks: true,
            ..Default::default()
        };
        let mut iter = match self.request_read_view() {
            Some(view) => view.scan_with_options(first..=last, &options).await?,
            None => outside_request_view!(
                relaxed: {
                    match self.db.storage() {
                        HelixStorage::Reader(reader) => {
                            reader.scan_with_options(first..=last, &options).await?
                        }
                        HelixStorage::Writer(writer) => {
                            writer.scan_with_options(first..=last, &options).await?
                        }
                    }
                },
                closed: return Err(HelixDbError::InvariantViolation(
                    "storage sorted read escaped its request read view".to_string(),
                )),
            ),
        };
        let scanned = |entry: &Option<slatedb::KeyValue>| {
            self.row_memory
                .iter()
                .filter(|_| entry.is_some())
                .for_each(|budget| {
                    budget.record_reads(crate::cypher::StorageReadUsage {
                        scan_rows: 1,
                        ..Default::default()
                    })
                });
        };
        let mut entry = iter.next().await?;
        scanned(&entry);
        let mut values = Vec::with_capacity(keys.len());
        // Steps over unwanted entries so far, a seek counting as many.
        let mut cost = 0;
        // Bytes of the values read so far.
        let mut bytes = 0;
        let full = |bytes: usize| max_bytes.is_some_and(|max_bytes| bytes > max_bytes);
        for key in keys {
            if full(bytes) || cost > SORTED_READ_STEPS_PER_KEY * values.len() {
                break;
            }
            self.check_execution_deadline()?;
            // Steps since the last seek.
            let mut skipped = 0;
            let value = loop {
                let Some(kv) = &entry else {
                    break None;
                };
                match kv.key.as_ref().cmp(key.as_ref()) {
                    std::cmp::Ordering::Greater => break None,
                    std::cmp::Ordering::Equal => {
                        let value = retain_read(kv.value.clone(), self.row_memory.as_ref())?;
                        entry = iter.next().await?;
                        scanned(&entry);
                        break Some(value);
                    }
                    std::cmp::Ordering::Less if skipped >= SORTED_READ_SKIPS => {
                        iter.seek(key).await?;
                        skipped = 0;
                        cost += SORTED_READ_SKIPS;
                        entry = iter.next().await?;
                        scanned(&entry);
                    }
                    std::cmp::Ordering::Less => {
                        let step = 1 + (kv.key.len() + kv.value.len()) / SORTED_READ_STEP_BYTES;
                        skipped += step;
                        cost += step;
                        entry = iter.next().await?;
                        scanned(&entry);
                    }
                }
            };
            bytes += value.as_ref().map_or(0, Bytes::len);
            values.push(value);
        }
        Ok(
            match (
                values.len() < keys.len() && full(bytes),
                cost > SORTED_READ_STEPS_PER_KEY * values.len(),
            ) {
                (true, _) => SortedRead::Full(values),
                (false, true) => SortedRead::Over(values),
                (false, false) => SortedRead::Within(values),
            },
        )
    }

    pub(in crate::execution::interpreter) fn writer(&self) -> Result<&HelixWriter> {
        writer_from_storage(self.db).map_err(writer_mode_required)
    }
}

async fn collect_limited(
    iter: &mut slatedb::DbIterator,
    limit: Option<usize>,
    tenant_scope: crate::encoding::keys::scope::DataScope,
    execution_control: crate::execution_control::ExecutionControl,
    budget: Option<&super::rows::memory::Budget>,
) -> Result<Vec<(Bytes, Bytes)>> {
    let mut rows = Vec::new();
    while let Some(kv) = iter.next().await? {
        execution_control.check()?;
        if let Some(budget) = budget {
            budget.record_reads(crate::cypher::StorageReadUsage {
                scan_rows: 1,
                ..Default::default()
            });
        }
        let Some(key) = tenant_scope.strip_key(&kv.key) else {
            return Err(HelixDbError::InvariantViolation(
                "tenant-scoped scan returned key outside tenant prefix".to_string(),
            ));
        };
        let key = retain_read(kv.key.slice(kv.key.len() - key.len()..), budget)?;
        let value = retain_read(kv.value, budget)?;
        rows.push((key, value));
        if limit.is_some_and(|limit| rows.len() >= limit) {
            break;
        }
    }
    Ok(rows)
}

/// Admits a storage-returned value to `budget`, when the request has one,
/// for as long as the value is held.
fn retain_read(bytes: Bytes, budget: Option<&super::rows::memory::Budget>) -> Result<Bytes> {
    let Some(budget) = budget else {
        return Ok(bytes);
    };
    budget.retain_read(bytes)
}

/// A stored record a scan of this request's view already returned: the full
/// storage key and its value, held so the read of that key the scan would
/// otherwise make next can use it instead of storage.
pub(in crate::execution::interpreter) struct ScannedRecord {
    pub(in crate::execution::interpreter) key: Bytes,
    pub(in crate::execution::interpreter) value: Bytes,
}

impl<'db> ExecutionContext<'db> {
    /// [`Self::get_raw`] of a key whose value `record` already holds: the same
    /// deadline check, request read cache, row-budget admission and read
    /// accounting, in the same order, without the storage read. Budget errors,
    /// peak usage and `ResourceUsage` therefore match a storage read.
    pub(in crate::execution::interpreter) fn read_scanned(
        &self,
        record: &ScannedRecord,
    ) -> Result<Option<Bytes>> {
        self.check_execution_deadline()?;
        let cache = self.request_read_cache();
        let Some(cached) = cache.and_then(|cache| cache.get(&record.key)) else {
            let _request_memory = self
                .row_memory
                .as_ref()
                .map(|budget| budget.reserve(record.key.len().saturating_add(size_of::<Bytes>())))
                .transpose()?;
            if let Some(budget) = &self.row_memory {
                budget.record_reads(crate::cypher::StorageReadUsage {
                    point_gets: 1,
                    ..Default::default()
                });
            }
            let value = Some(retain_read(record.value.clone(), self.row_memory.as_ref())?);
            let Some(cache) = cache else {
                return Ok(value);
            };
            cache.insert(&record.key, &value);
            return Ok(value);
        };
        Ok(cached)
    }
}

fn writer_from_storage(db: &HelixDB) -> std::result::Result<&HelixWriter, crate::HelixDbMode> {
    match db.storage() {
        HelixStorage::Writer(writer) => Ok(writer.as_ref()),
        HelixStorage::Reader(_) => Err(db.mode()),
    }
}

fn writer_mode_required(mode: crate::HelixDbMode) -> HelixDbError {
    HelixDbError::WriterModeRequired {
        actual: mode.as_str(),
    }
}

#[cfg(test)]
mod tests {
    use crate::transaction::Mutation;
    use helix_planner::context;

    use super::test_support;
    use super::*;

    #[tokio::test]
    async fn writer_guards_accept_writer_and_reject_read_only_handles() {
        let config = test_support::in_memory_config("storage-writer-guards");
        let writer_db = test_support::open_db_with_config(config.clone()).await;
        let reader_db = test_support::open_reader_with_config(config).await;

        Interpreter::new(&writer_db, context::ParamBindings::default())
            .ensure_writer()
            .unwrap();
        let writer_ctx = ExecutionContext::new(&writer_db, context::ParamBindings::default());
        assert!(writer_ctx.writer().is_ok());

        let err = Interpreter::new(&reader_db, context::ParamBindings::default())
            .ensure_writer()
            .unwrap_err();
        assert!(matches!(err, HelixDbError::WriterModeRequired { .. }));
        let reader_ctx = ExecutionContext::new(&reader_db, context::ParamBindings::default());
        let Err(err) = reader_ctx.writer() else {
            panic!("reader context must reject writer access");
        };
        assert!(matches!(err, HelixDbError::WriterModeRequired { .. }));
    }

    /// Every third key of `storage/sorted/0000..0200` is absent; the rest hold
    /// their index.
    async fn sorted_fixture(name: &str) -> (crate::HelixDB, impl Fn(usize) -> Bytes) {
        let db = test_support::open_db(name).await;
        let key = |index: usize| Bytes::from(format!("storage/sorted/{index:04}"));
        let writer = writer_from_storage(&db).unwrap();
        for index in (0..200).filter(|index: &usize| !index.is_multiple_of(3)) {
            writer
                .db()
                .put(key(index), Bytes::from(index.to_string()))
                .await
                .unwrap();
        }
        (db, key)
    }

    /// A sorted read of several keys is one scan that returns each key's
    /// value, or `None`, whether its keys are adjacent, absent or past every
    /// stored entry. Separated by more entries than it steps over, it seeks,
    /// so it reads far fewer entries than the keys span, and it stops once
    /// its steps and seeks cost more than its allowance per key read, which
    /// it reports as over. One key is one point get, and no keys read
    /// nothing.
    #[tokio::test]
    async fn sorted_reads_step_over_near_entries_and_seek_past_far_ones() {
        let (db, key) = sorted_fixture("storage-sorted-reads").await;
        let mut ctx = ExecutionContext::new(&db, context::ParamBindings::default());
        let budget = crate::query_resources::Budget::new(1024 * 1024);
        ctx.row_memory = Some(budget.clone());
        ctx.enable_request_read_view().await.unwrap();
        let expected = |index: &usize| {
            (!index.is_multiple_of(3) && *index < 200).then(|| Bytes::from(index.to_string()))
        };
        type Outcome = fn(Vec<Option<Bytes>>) -> SortedRead;
        let (within, over): (Outcome, Outcome) = (SortedRead::Within, SortedRead::Over);
        for (wanted, outcome, read, most_entries) in [
            (vec![1, 2], within, 2, 2),
            (vec![0, 1, 3, 4], within, 4, 3),
            (vec![3, 6, 9], within, 3, 4),
            // Two keys, the second after a seek past the stored entries,
            // which spends the allowance of two keys.
            (vec![2, 500, 600], over, 2, SORTED_READ_SKIPS + 2),
            // A seek instead of the 65 entries between the first two keys,
            // then the scan stops.
            (vec![1, 100, 101, 199], over, 2, SORTED_READ_SKIPS + 4),
            // Every stored entry once.
            ((0..200).collect(), within, 200, 133),
        ] {
            let keys = wanted.iter().map(|index| key(*index)).collect::<Vec<_>>();
            let before = budget.reads();
            let values = ctx.read_sorted(&keys, None).await.unwrap();
            let after = budget.reads();
            assert_eq!(
                values,
                outcome(wanted.iter().take(read).map(expected).collect()),
                "{wanted:?}"
            );
            assert_eq!(after.scans - before.scans, 1, "{wanted:?}");
            assert_eq!(after.point_gets, before.point_gets, "{wanted:?}");
            assert!(
                after.scan_rows - before.scan_rows <= most_entries,
                "{wanted:?} read {} entries",
                after.scan_rows - before.scan_rows
            );
        }
        let before = budget.reads();
        assert_eq!(
            ctx.read_sorted(&[key(7)], None).await.unwrap(),
            SortedRead::Within(vec![Some(Bytes::from("7"))])
        );
        assert_eq!(
            ctx.read_sorted(&[], None).await.unwrap(),
            SortedRead::Within(Vec::new())
        );
        let after = budget.reads();
        assert_eq!(
            (
                after.point_gets - before.point_gets,
                after.scans - before.scans
            ),
            (1, 0)
        );
        ctx.close_request_read_view().unwrap();
        assert_eq!(budget.available(), 1024 * 1024);
        db.close().await.unwrap();
    }

    /// An unwanted entry costs a step per [`SORTED_READ_STEP_BYTES`] of it:
    /// one large row between wanted keys, a hub's adjacency row between light
    /// parents, spends the allowance a run of small ones would not, so the
    /// scan stops after it, over, and its caller reads the rest by point
    /// gets. A scan over it that reads every key is over too.
    #[tokio::test]
    async fn sorted_reads_weigh_the_entries_they_step_over_by_size() {
        let db = test_support::open_db("storage-sorted-reads-by-size").await;
        let writer = writer_from_storage(&db).unwrap();
        let key = |name: &str| Bytes::from(format!("storage/sized/{name}"));
        let wanted = ["a0", "a1", "a2", "a3"];
        for name in wanted {
            writer.db().put(key(name), Bytes::from(name)).await.unwrap();
        }
        // Between the first two wanted keys: one row as large as 64 steps, or
        // one under a step.
        let (large, small) = (vec![7; 64 * SORTED_READ_STEP_BYTES], vec![7; 64]);
        writer.db().put(key("a0-large"), large).await.unwrap();
        writer.db().put(key("a1-small"), small).await.unwrap();
        let mut ctx = ExecutionContext::new(&db, context::ParamBindings::default());
        ctx.enable_request_read_view().await.unwrap();
        let keys = wanted.iter().map(|name| key(name)).collect::<Vec<_>>();
        let values = |names: &[&'static str]| {
            names
                .iter()
                .map(|name| Some(Bytes::from(*name)))
                .collect::<Vec<_>>()
        };
        // The large row costs more than two keys' allowance: the scan reads
        // the key after it and stops.
        assert_eq!(
            ctx.read_sorted(&keys, None).await.unwrap(),
            SortedRead::Over(values(&wanted[..2]))
        );
        assert_eq!(
            ctx.read_sorted(&keys[..2], None).await.unwrap(),
            SortedRead::Over(values(&wanted[..2]))
        );
        // Past the large row, the small one costs one step: every key is read.
        assert_eq!(
            ctx.read_sorted(&keys[1..], None).await.unwrap(),
            SortedRead::Within(values(&wanted[1..]))
        );
        ctx.close_request_read_view().unwrap();
        db.close().await.unwrap();
    }

    /// With a byte allowance, a sorted read stops before the key after the
    /// value that takes the values it read past it, and reports itself full:
    /// at least one key, and never when it read every key.
    #[tokio::test]
    async fn sorted_reads_stop_once_their_values_pass_the_byte_allowance() {
        let (db, key) = sorted_fixture("storage-sorted-reads-bytes").await;
        let mut ctx = ExecutionContext::new(&db, context::ParamBindings::default());
        ctx.enable_request_read_view().await.unwrap();
        // Values "1", "2", "4", "5", "7": one byte each, "3" and "6" absent.
        let keys = [1, 2, 3, 4, 5, 6, 7].map(key);
        let values = |indexes: &[usize]| {
            indexes
                .iter()
                .map(|index| (!index.is_multiple_of(3)).then(|| Bytes::from(index.to_string())))
                .collect::<Vec<_>>()
        };
        for (max_bytes, read) in [
            (Some(0), SortedRead::Full(values(&[1]))),
            (Some(1), SortedRead::Full(values(&[1, 2]))),
            // An absent key adds no bytes.
            (Some(2), SortedRead::Full(values(&[1, 2, 3, 4]))),
            (Some(4), SortedRead::Within(values(&[1, 2, 3, 4, 5, 6, 7]))),
            (Some(5), SortedRead::Within(values(&[1, 2, 3, 4, 5, 6, 7]))),
            (None, SortedRead::Within(values(&[1, 2, 3, 4, 5, 6, 7]))),
        ] {
            assert_eq!(
                ctx.read_sorted(&keys, max_bytes).await.unwrap(),
                read,
                "{max_bytes:?}"
            );
        }
        ctx.close_request_read_view().unwrap();
        db.close().await.unwrap();
    }

    /// A sorted read of several keys refuses a write transaction, whose scan
    /// would record its whole range as read; one key is a point get there.
    #[tokio::test]
    async fn sorted_reads_refuse_a_write_transaction() {
        let (db, key) = sorted_fixture("storage-sorted-reads-write-tx").await;
        let mut ctx = ExecutionContext::new(&db, context::ParamBindings::default());
        ctx.enable_request_write_scope().await.unwrap();
        let txn = &ctx.active_write_tx().unwrap().txn;
        txn.put(key(3), Bytes::from_static(b"staged")).unwrap();
        assert_eq!(
            ctx.read_sorted(&[key(3)], None).await.unwrap(),
            SortedRead::Within(vec![Some(Bytes::from_static(b"staged"))])
        );
        assert!(matches!(
            ctx.read_sorted(&[key(2), key(3)], None).await,
            Err(HelixDbError::InvariantViolation(_))
        ));
        ctx.abort_request_write_scope();
        db.close().await.unwrap();
    }

    #[tokio::test]
    #[should_panic(expected = "sorted reads take strictly ascending keys")]
    async fn sorted_reads_reject_unordered_keys() {
        let (db, key) = sorted_fixture("storage-sorted-reads-unordered").await;
        let ctx = ExecutionContext::new(&db, context::ParamBindings::default());
        let _ = ctx.read_sorted(&[key(2), key(2)], None).await;
    }

    #[tokio::test]
    async fn get_raw_reads_present_values_and_preserves_missing_values() {
        let db = test_support::open_db("storage-get-raw").await;
        let ctx = ExecutionContext::new(&db, context::ParamBindings::default());
        let key = b"storage/get/present";
        ctx.writer()
            .unwrap()
            .db()
            .put(key, Bytes::from_static(b"value"))
            .await
            .unwrap();

        assert_eq!(
            ctx.get_raw(key).await.unwrap(),
            Some(Bytes::from_static(b"value"))
        );
        assert_eq!(ctx.get_raw(b"storage/get/missing").await.unwrap(), None);
    }

    #[tokio::test]
    async fn limited_scans_return_nothing_for_a_zero_limit_and_check_the_deadline_first() {
        let db = test_support::open_db("storage-limited-scan").await;
        let ctx = ExecutionContext::new(&db, context::ParamBindings::default());
        let (start, end) = (Bytes::from_static(b"a"), Bytes::from_static(b"z"));
        ctx.fail_deadline_after(0);
        // A zero limit reads nothing, so an expired deadline never fails it.
        assert!(ctx
            .scan_raw_range_limited(start.clone(), end.clone(), Some(0))
            .await
            .unwrap()
            .is_empty());
        assert!(ctx
            .scan_raw_prefix_limited(start.clone(), Some(0))
            .await
            .unwrap()
            .is_empty());
        // Otherwise an expired deadline fails before the scan opens.
        assert!(ctx
            .scan_raw_range_limited(start.clone(), end, Some(1))
            .await
            .is_err());
        assert!(ctx.scan_raw_prefix_limited(start, None).await.is_err());
    }

    #[tokio::test]
    async fn tenant_scoped_raw_reads_and_scans_are_isolated() {
        let db = test_support::open_db("storage-tenant-scope").await;
        let tenant_a =
            crate::encoding::keys::scope::TenantId::from_ulid_str("0000000000000000000000000A")
                .expect("valid tenant");
        let tenant_b =
            crate::encoding::keys::scope::TenantId::from_ulid_str("0000000000000000000000000B")
                .expect("valid tenant");
        let scope_a = crate::DataScope::Tenant(tenant_a);
        let scope_b = crate::DataScope::Tenant(tenant_b);
        let ctx_a = ExecutionContext::new_scoped(&db, context::ParamBindings::default(), scope_a);
        let ctx_b = ExecutionContext::new_scoped(&db, context::ParamBindings::default(), scope_b);
        let legacy_ctx = ExecutionContext::new(&db, context::ParamBindings::default());
        let raw = db.inner_db();

        raw.put(
            keys::DataKey::Data {
                scope: scope_a,
                kind: keys::DataKeyKind::NodeProperty(keys::NodePropertyKey::new(1)),
            }
            .to_bytes(),
            Bytes::from_static(b"a"),
        )
        .await
        .unwrap();
        raw.put(
            keys::DataKey::Data {
                scope: scope_b,
                kind: keys::DataKeyKind::NodeProperty(keys::NodePropertyKey::new(1)),
            }
            .to_bytes(),
            Bytes::from_static(b"b"),
        )
        .await
        .unwrap();
        raw.put(
            keys::DataKey::Data {
                scope: crate::encoding::keys::scope::DataScope::LegacyUnscoped,
                kind: keys::DataKeyKind::NodeProperty(keys::NodePropertyKey::new(1)),
            }
            .to_bytes(),
            Bytes::from_static(b"legacy"),
        )
        .await
        .unwrap();

        let logical_key = keys::DataKeyKind::NodeProperty(keys::NodePropertyKey::new(1));
        assert_eq!(
            ctx_a
                .get_raw(
                    &keys::DataKey::Data {
                        scope: scope_a,
                        kind: logical_key.clone(),
                    }
                    .to_bytes(),
                )
                .await
                .unwrap(),
            Some(Bytes::from_static(b"a"))
        );
        assert_eq!(
            ctx_b
                .get_raw(
                    &keys::DataKey::Data {
                        scope: scope_b,
                        kind: logical_key.clone(),
                    }
                    .to_bytes(),
                )
                .await
                .unwrap(),
            Some(Bytes::from_static(b"b"))
        );
        assert_eq!(
            legacy_ctx
                .get_raw(
                    &keys::DataKey::Data {
                        scope: crate::encoding::keys::scope::DataScope::LegacyUnscoped,
                        kind: logical_key,
                    }
                    .to_bytes(),
                )
                .await
                .unwrap(),
            Some(Bytes::from_static(b"legacy"))
        );

        let scoped_keys = ctx_a
            .scan_raw_prefix(
                keys::DataKeyKind::NodeProperty(keys::NodePropertyKey::new(1)).to_bytes(),
            )
            .await
            .unwrap();
        assert_eq!(
            scoped_keys,
            vec![(
                keys::DataKeyKind::NodeProperty(keys::NodePropertyKey::new(1)).to_bytes(),
                Bytes::from_static(b"a"),
            )]
        );
    }

    #[tokio::test]
    async fn raw_reads_work_against_read_only_handles() {
        let config = test_support::in_memory_config("storage-reader-raw-reads");
        let writer_db = test_support::open_db_with_config(config.clone()).await;
        let raw = writer_db.inner_db();
        for (key, value) in [
            (b"storage/reader/a".as_slice(), b"a".as_slice()),
            (b"storage/reader/b".as_slice(), b"b".as_slice()),
            (b"storage/other/c".as_slice(), b"c".as_slice()),
        ] {
            raw.put(key, Bytes::copy_from_slice(value)).await.unwrap();
        }
        raw.flush().await.unwrap();
        let reader_db = test_support::open_reader_with_config(config).await;
        let ctx = ExecutionContext::new(&reader_db, context::ParamBindings::default());

        assert_eq!(
            ctx.get_raw(b"storage/reader/a").await.unwrap(),
            Some(Bytes::from_static(b"a"))
        );
        assert_eq!(
            ctx.scan_raw_range_limited(
                Bytes::from_static(b"storage/reader/a"),
                Bytes::from_static(b"storage/reader/c"),
                Some(1),
            )
            .await
            .unwrap()
            .into_iter()
            .map(|(key, _)| key)
            .collect::<Vec<_>>(),
            vec![Bytes::from_static(b"storage/reader/a")]
        );
        assert_eq!(
            ctx.scan_raw_prefix_limited(Bytes::from_static(b"storage/reader/"), Some(2))
                .await
                .unwrap()
                .into_iter()
                .map(|(key, _)| key)
                .collect::<Vec<_>>(),
            vec![
                Bytes::from_static(b"storage/reader/a"),
                Bytes::from_static(b"storage/reader/b"),
            ]
        );
    }

    #[tokio::test]
    async fn multi_get_and_prefix_reads_use_the_selected_storage_view() {
        let config = test_support::in_memory_config("storage-multi-get-views");
        let writer_db = test_support::open_db_with_config(config.clone()).await;
        let committed_key = Bytes::from_static(b"storage/multi/committed");
        let missing_key = Bytes::from_static(b"storage/multi/missing");
        writer_db
            .inner_db()
            .put(committed_key.clone(), Bytes::from_static(b"committed"))
            .await
            .unwrap();
        writer_db.inner_db().flush().await.unwrap();

        let writer = ExecutionContext::new(&writer_db, context::ParamBindings::default());
        assert_eq!(
            writer
                .multi_get_raw(&[committed_key.clone(), missing_key.clone()])
                .await
                .unwrap(),
            vec![Some(Bytes::from_static(b"committed")), None]
        );

        let reader_db = test_support::open_reader_with_config(config).await;
        let reader = ExecutionContext::new(&reader_db, context::ParamBindings::default());
        assert_eq!(
            reader
                .multi_get_raw(&[committed_key.clone(), missing_key])
                .await
                .unwrap(),
            vec![Some(Bytes::from_static(b"committed")), None]
        );

        let staged_key = Bytes::from_static(b"storage/multi/staged");
        let mut transaction = ExecutionContext::new(&writer_db, context::ParamBindings::default());
        transaction.enable_request_write_scope().await.unwrap();
        transaction
            .active_write_tx()
            .expect("write scope owns its transaction")
            .txn
            .put(staged_key.clone(), Bytes::from_static(b"staged"))
            .unwrap();
        assert_eq!(
            transaction
                .multi_get_raw(&[committed_key.clone(), staged_key.clone()])
                .await
                .unwrap(),
            vec![
                Some(Bytes::from_static(b"committed")),
                Some(Bytes::from_static(b"staged")),
            ]
        );
        assert_eq!(
            transaction
                .scan_raw_prefix_limited(Bytes::from_static(b"storage/multi/"), None)
                .await
                .unwrap(),
            vec![
                (committed_key, Bytes::from_static(b"committed")),
                (staged_key, Bytes::from_static(b"staged")),
            ]
        );
        transaction.abort_request_write_scope();
    }

    #[tokio::test]
    async fn range_scans_preserve_storage_order_and_apply_limits() {
        let db = test_support::open_db("storage-range-scans").await;
        let ctx = ExecutionContext::new(&db, context::ParamBindings::default());
        for (key, value) in [
            (b"storage/range/1".as_slice(), b"one".as_slice()),
            (b"storage/range/2".as_slice(), b"two".as_slice()),
            (b"storage/range/3".as_slice(), b"three".as_slice()),
            (b"storage/range/4".as_slice(), b"four".as_slice()),
        ] {
            ctx.writer()
                .unwrap()
                .db()
                .put(key, Bytes::copy_from_slice(value))
                .await
                .unwrap();
        }

        let rows = ctx
            .scan_raw_range(
                Bytes::from_static(b"storage/range/1"),
                Bytes::from_static(b"storage/range/4"),
            )
            .await
            .unwrap();
        assert_eq!(
            rows,
            vec![
                (
                    Bytes::from_static(b"storage/range/1"),
                    Bytes::from_static(b"one"),
                ),
                (
                    Bytes::from_static(b"storage/range/2"),
                    Bytes::from_static(b"two"),
                ),
                (
                    Bytes::from_static(b"storage/range/3"),
                    Bytes::from_static(b"three"),
                ),
            ]
        );

        let limited = ctx
            .scan_raw_range_limited(
                Bytes::from_static(b"storage/range/1"),
                Bytes::from_static(b"storage/range/4"),
                Some(2),
            )
            .await
            .unwrap();
        assert_eq!(limited.len(), 2);
        assert_eq!(limited[0].0, Bytes::from_static(b"storage/range/1"));
        assert_eq!(limited[1].0, Bytes::from_static(b"storage/range/2"));

        // An admitted request records one scan and each returned row, and
        // retains the rows only while the caller holds them.
        let mut admitted = ExecutionContext::new(&db, context::ParamBindings::default());
        let budget = crate::query_resources::Budget::new(1024 * 1024);
        admitted.row_memory = Some(budget.clone());
        let rows = admitted
            .scan_raw_range_limited(
                Bytes::from_static(b"storage/range/1"),
                Bytes::from_static(b"storage/range/4"),
                Some(2),
            )
            .await
            .unwrap();
        assert_eq!(rows, limited);
        assert_eq!((budget.reads().scans, budget.reads().scan_rows), (1, 2));
        assert!(budget.available() < 1024 * 1024);
        drop(rows);
        assert_eq!(budget.available(), 1024 * 1024);
    }

    /// With read reuse enabled, a multi-get first admits its lookup scratch.
    /// A batch whose scratch exceeds the budget fails before storage is read
    /// and releases the attempted admission.
    #[tokio::test]
    async fn reused_multi_get_admits_its_scratch_before_reading() {
        let db = test_support::open_db("storage-reused-multi-get-scratch").await;
        let budget = crate::query_resources::Budget::new(4 * 1024);
        let mut ctx = ExecutionContext::new(&db, context::ParamBindings::default());
        ctx.row_memory = Some(budget.clone());
        ctx.enable_request_read_view().await.unwrap();
        ctx.enable_request_read_cache(128 * 1024);
        assert!(ctx.request_read_cache().is_some());
        let admitted = budget.available();
        let keys = (0..1024)
            .map(|id| {
                ctx.storage_key(keys::DataKeyKind::NodeProperty(keys::NodePropertyKey::new(
                    id,
                )))
            })
            .collect::<Vec<_>>();

        assert!(matches!(
            ctx.multi_get_raw(&keys).await,
            Err(HelixDbError::QueryMemoryLimitExceeded)
        ));
        assert_eq!(budget.available(), admitted);
        assert_eq!(budget.reads().multi_get_batches, 0);
        ctx.close_request_read_view().unwrap();
        db.close().await.unwrap();
    }

    #[tokio::test]
    async fn prefix_scans_filter_by_prefix_and_apply_limits() {
        let db = test_support::open_db("storage-prefix-scans").await;
        let ctx = ExecutionContext::new(&db, context::ParamBindings::default());
        for (key, value) in [
            (b"storage/prefix/a".as_slice(), b"a".as_slice()),
            (b"storage/prefix/b".as_slice(), b"b".as_slice()),
            (b"storage/other/c".as_slice(), b"c".as_slice()),
        ] {
            ctx.writer()
                .unwrap()
                .db()
                .put(key, Bytes::copy_from_slice(value))
                .await
                .unwrap();
        }

        let rows = ctx
            .scan_raw_prefix(Bytes::from_static(b"storage/prefix/"))
            .await
            .unwrap();
        assert_eq!(
            rows.into_iter().map(|(key, _)| key).collect::<Vec<_>>(),
            vec![
                Bytes::from_static(b"storage/prefix/a"),
                Bytes::from_static(b"storage/prefix/b"),
            ]
        );

        let limited = ctx
            .scan_raw_prefix_limited(Bytes::from_static(b"storage/prefix/"), Some(1))
            .await
            .unwrap();
        assert_eq!(
            limited.into_iter().map(|(key, _)| key).collect::<Vec<_>>(),
            vec![Bytes::from_static(b"storage/prefix/a")]
        );
    }
}
