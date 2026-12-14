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
                budget.record_reads(crate::query_resources::StorageReadUsage {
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
            budget.record_reads(crate::query_resources::StorageReadUsage {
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
            budget.record_reads(crate::query_resources::StorageReadUsage {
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
            budget.record_reads(crate::query_resources::StorageReadUsage {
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
            budget.record_reads(crate::query_resources::StorageReadUsage {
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
            budget.record_reads(crate::query_resources::StorageReadUsage {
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
            budget.record_reads(crate::query_resources::StorageReadUsage {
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
                    budget.record_reads(crate::query_resources::StorageReadUsage {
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
    budget: Option<&crate::query_resources::Budget>,
) -> Result<Vec<(Bytes, Bytes)>> {
    let mut rows = Vec::new();
    while let Some(kv) = iter.next().await? {
        execution_control.check()?;
        if let Some(budget) = budget {
            budget.record_reads(crate::query_resources::StorageReadUsage {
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
fn retain_read(bytes: Bytes, budget: Option<&crate::query_resources::Budget>) -> Result<Bytes> {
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
                budget.record_reads(crate::query_resources::StorageReadUsage {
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
mod tests;
