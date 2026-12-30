//! Durable queue discovery for startup accounting and reconciliation.
//!
//! Startup reads every queue key of every data scope (one key per generation
//! with outstanding work in the map layout, one row per operation in the row
//! layout) and keeps only each operation's frame, so open holds a few queues'
//! values at a time rather than the whole backlog. Each queue is validated
//! against the canonical record that still names its generation; a scope's
//! records are read only once it yields a queue. Tenant scopes have no
//! registry, so a scan from past each tenant's keyspace finds the next: a
//! tenant costs at most two seeks besides its own queue rows, which is linear
//! in the number of tenant scopes that contain any rows. On a cold cache each
//! seek waits for object storage, so several walks share the tenant keyspace
//! ([`slices`]), at the cost of a few more seeks to share it out.

use std::collections::HashMap;
use std::num::NonZeroUsize;

use futures::StreamExt;
use slatedb::{Db, DbIterator, DbReadOps, DbTransaction, IsolationLevel, KeyValue};
use tokio::sync::Semaphore;

use crate::config::{IndexOperationQueueTuning, QueueLayout};
use crate::encoding::v2::keys::scope::DataScope;
use crate::encoding::v2::keys::{ManagedIndexKey, RecordKind, ScopedKey};
use crate::encoding::v2::values::decode_index_record;
#[cfg(test)]
use crate::encoding::v2::values::indexes::operation_queue::OperationQueue;
use crate::encoding::v2::values::indexes::operation_queue::QueueFamily;
use crate::error::{HelixDbError, Result};
use crate::index_lifecycle::{IndexId, IndexRecordV2, ValidatedDynamicIndexDefinition};

use super::backlog::IndexOperationBacklog;
use super::storage::{discovery_range, stage_queue_delete, DiscoveredQueue, QueueStore};
use super::QueueTarget;

mod slices;
use slices::Slices;

/// Walks of the tenant keyspace a load runs at once. Each mostly waits for
/// one object-store read, so this many keep that many reads in flight.
const TENANT_WALKS: NonZeroUsize = NonZeroUsize::new(16).unwrap();

/// Most queue ranges a load reads at once, whatever the host's memory.
const MAX_QUEUE_READS: usize = 4;

/// Reads and validates one generation queue through `reader`.
///
/// Absence is the empty queue; a present value must decode completely and
/// belong to `family`, otherwise the read fails closed.
#[cfg(test)]
pub(crate) async fn read_queue(
    reader: &(impl DbReadOps + Sync),
    target: QueueTarget,
    family: QueueFamily,
) -> Result<Option<OperationQueue>> {
    let Some(value) = reader.get(target.key()).await? else {
        return Ok(None);
    };
    let queue = OperationQueue::decode(&value)?;
    if queue.family() != family {
        return Err(HelixDbError::IndexCatalogCorruption(format!(
            "operation queue for index {} generation {} holds another family",
            target.index_id.get(),
            target.generation.get()
        )));
    }
    Ok(Some(queue))
}

/// Discovers every data scope with at least one stored row.
#[cfg(any(test, feature = "async-index-benchmark"))]
pub(crate) async fn discover_scopes(reader: &(impl DbReadOps + Sync)) -> Result<Vec<DataScope>> {
    use std::ops::Bound;

    use bytes::Bytes;

    use crate::encoding::v2::keys::scope::{TenantId, TENANT_KEY_PREFIX};

    let mut scopes = vec![DataScope::LegacyUnscoped];
    let mut next = Some(TenantId::from_u128(0));
    while let Some(tenant) = next {
        let mut start = Vec::new();
        DataScope::Tenant(tenant).encode_key_prefix(&mut start);
        let mut rows = reader
            .scan((
                Bound::Included(Bytes::from(start)),
                Bound::Excluded(Bytes::from_static(&[TENANT_KEY_PREFIX + 1])),
            ))
            .await?;
        let Some(row) = rows.next().await? else {
            break;
        };
        let Some((found, _)) = DataScope::strip_tenant_envelope(&row.key) else {
            return Err(HelixDbError::IndexCatalogCorruption(
                "tenant discovery encountered an invalid envelope".to_string(),
            ));
        };
        if found < tenant {
            return Err(HelixDbError::InvariantViolation(
                "tenant discovery did not advance".to_string(),
            ));
        }
        scopes.push(DataScope::Tenant(found));
        next = found.as_u128().checked_add(1).map(TenantId::from_u128);
    }
    Ok(scopes)
}

/// How much of a load runs at once.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) struct LoadConcurrency {
    /// Walks sharing the tenant keyspace.
    pub(crate) walks: NonZeroUsize,
    /// Scopes whose queue range is read at once. A read resolves a whole
    /// queue before its size is known, and holds about twice its bytes.
    pub(crate) queue_reads: NonZeroUsize,
}

impl LoadConcurrency {
    /// The concurrency for a host with `memory_ceiling` bytes whose indexes
    /// each retain at most `max_retained_bytes`: queue reads hold at most
    /// half of its memory, unless one alone holds more. An unknown ceiling
    /// allows one queue read at a time.
    ///
    /// A stored queue may be larger than today's limit, having filled under
    /// an earlier one, so no queue is taken to be smaller than the default
    /// limit allows.
    pub(crate) fn for_host(memory_ceiling: Option<u64>, max_retained_bytes: u64) -> Self {
        let largest_read = IndexOperationQueueTuning::default()
            .max_retained_bytes()
            .get()
            .max(max_retained_bytes)
            .saturating_mul(2);
        let queue_reads = memory_ceiling
            .and_then(|ceiling| usize::try_from(ceiling / 2 / largest_read).ok())
            .and_then(|reads| NonZeroUsize::new(reads.min(MAX_QUEUE_READS)))
            .unwrap_or(NonZeroUsize::MIN);
        Self {
            walks: TENANT_WALKS,
            queue_reads,
        }
    }
}

/// Loads every durable outstanding operation into the ledger.
///
/// Writers call this after the catalog is loaded and before accepting graph
/// writes, so admission starts from exact retained usage. Every queue key in
/// every scope is loaded, including queues of retired generations and
/// dropped indexes, so the publisher can discard work that no canonical
/// record still owns. Each operation's payload is validated in place, never
/// decoded, and only its frame is kept.
///
/// Queues are charged in key order, scope by scope, once every scope is read,
/// so `concurrency` changes neither the ledger nor its admission order, and a
/// load that fails charges nothing. Peak memory is the values and framing of
/// `concurrency.queue_reads` queues (see [`super::storage::QueueDiscovery`])
/// plus the larger of the frames and the ledger they become: each queue's
/// frames are dropped once charged. The exception is a tenant whose first row
/// is its queue, one with no graph data and no index record: finding the
/// tenant resolves that queue, so up to `concurrency.walks` such queues may
/// be held at once, and one is resolved again when another walk claims it. Each walk also holds the blocks its scan opened, and a
/// cold object-store cache the parts they came from.
///
/// Only the ledger is loaded: publication starts with no retained queue,
/// schedule, or held entity, and each target's first attempt reads and
/// groups its queue itself (see [`super::storage::StoredQueue`]).
///
/// # One scan per scope
///
/// Each scope's queue range ([`discovery_range`]) is charged from one scan,
/// which reads every queue once: a queue the catalog does not own (an orphan
/// of a recreated index or a corrupt record) is charged for the publisher to
/// discard, a queue of the other layout fails the load with
/// [`HelixDbError::Config`], and any other key is corruption. A tombstoned
/// queue (see "Delete on drain" on [`QueueStore::stage_acknowledge`]) is not
/// merged, but the scan still steps over its shadowed history in every
/// sorted run that holds it. Reading known queue keys by point get would not
/// save that while the rest of the range is still checked, since a table's
/// index records only each block's first key, and it would read a live
/// queue twice.
///
/// # Drained queues
///
/// The load records each map-layout queue key whose stored history it
/// resolved to the empty queue: it reads as absent, yet every read of it
/// merges that history again. Every walk runs inside this future rather than
/// on a task of its own, since only its own resolutions are observed
/// ([`crate::merge_operator::observe_empty_queue_resolutions`]). The scan
/// opens no transaction, as one held across it would retain every commit
/// made meanwhile in the transaction manager and lengthen each of their
/// conflict checks; [`LoadedBacklog::tombstone_drained`] begins one only once
/// the scan found such a key.
pub(crate) async fn load_backlog(
    reader: &(impl DbReadOps + Sync),
    store: &QueueStore,
    backlog: &IndexOperationBacklog,
    concurrency: LoadConcurrency,
) -> Result<LoadedBacklog> {
    let (queues, empty) = crate::merge_operator::observe_empty_queue_resolutions(read_queues(
        reader,
        store,
        concurrency.walks,
        &Semaphore::new(concurrency.queue_reads.get()),
    ))
    .await;
    let mut queues = queues?;
    queues.sort_by_cached_key(|queue| queue.target.key());
    let mut summary = LoadedQueueSummary::default();
    for queue in queues {
        // Nothing else suspends this loop, and a backlog may hold millions of
        // operations.
        tokio::task::yield_now().await;
        summary.queues += 1;
        summary.operations += queue.frames.len() as u64;
        backlog.load_durable(
            queue.target,
            queue
                .frames
                .iter()
                .map(|frame| (frame.id, frame.entity, frame.retained_bytes)),
        );
    }
    let drained = match store.layout() {
        QueueLayout::Map => empty
            .iter()
            .filter_map(|key| match ManagedIndexKey::parse_data_from_slice(key) {
                Ok(ManagedIndexKey::Data {
                    scope,
                    kind: ScopedKey::IndexOperationQueue(key),
                }) => Some(QueueTarget::new(scope, key.index_id, key.generation)),
                Ok(ManagedIndexKey::Data { .. } | ManagedIndexKey::Global { .. }) | Err(_) => None,
            })
            .collect(),
        // Row-layout queues are rows that acknowledgements delete.
        QueueLayout::Rows => Vec::new(),
    };
    Ok(LoadedBacklog {
        summary,
        drained,
        queue_reads: concurrency.queue_reads,
    })
}

/// Reads every scope's queues through `read`, in no particular order. A
/// tenant's queues are read holding one permit of `queue_reads`.
pub(super) async fn read_queues(
    read: &(impl DbReadOps + Sync),
    store: &QueueStore,
    walks: NonZeroUsize,
    queue_reads: &Semaphore,
) -> Result<Vec<DiscoveredQueue>> {
    let legacy = DataScope::LegacyUnscoped;
    let rows = read.scan(discovery_range(legacy)).await?;
    let mut queues = scope_queues(read, store, legacy, None, rows).await?;
    let slices = Slices::new(walks);
    // A plain loop rather than `stream::iter(..).map(..)`: a closure returning
    // a future that borrows its captures makes rustc unable to prove callers'
    // boxed futures `Send`.
    let mut walking = futures::stream::FuturesUnordered::new();
    for walk in 0..walks.get() {
        walking.push(walk_tenants(read, store, &slices, walk, queue_reads));
    }
    while let Some(found) = walking.next().await {
        queues.extend(found?);
    }
    Ok(queues)
}

/// Reads the queues of every tenant that `walk` claims from `slices`.
///
/// Tenant scopes have no registry, so a scan from the first unclaimed tenant
/// ID finds the next tenant from its first row. A first row inside the
/// tenant's queue range starts it, and the same scan continues through it; a
/// first row before the range costs one more seek, and one past it means the
/// tenant holds no queue. So a tenant costs at most two seeks besides its
/// queue rows. A fresh scan per tenant, rather than seeking one iterator,
/// since another walk may take the rest of the slice in between.
async fn walk_tenants(
    read: &(impl DbReadOps + Sync),
    store: &QueueStore,
    slices: &Slices,
    walk: usize,
    queue_reads: &Semaphore,
) -> Result<Vec<DiscoveredQueue>> {
    let mut queues = Vec::new();
    while let Some(scan) = slices.unclaimed(walk) {
        let mut rows = read.scan(scan.keys()).await?;
        let first = rows.next().await?;
        let found = first
            .as_ref()
            .map(|first| {
                DataScope::strip_tenant_envelope(&first.key)
                    .map(|(tenant, _)| tenant)
                    .ok_or_else(|| {
                        HelixDbError::IndexCatalogCorruption(
                            "tenant discovery encountered an invalid envelope".to_string(),
                        )
                    })
            })
            .transpose()?;
        let claimed = slices.scanned(walk, scan, found);
        let (Some(first), Some(tenant)) = (first, claimed) else {
            continue;
        };
        let scope = DataScope::Tenant(tenant);
        let range = discovery_range(scope);
        if first.key >= range.end {
            continue;
        }
        let first = if first.key < range.start {
            rows = read.scan(range).await?;
            None
        } else {
            Some(first)
        };
        // Opening a scan reads its first blocks, and stepping it resolves a
        // queue. Most tenants hold none, so only the steps are limited.
        let _reading = queue_reads
            .acquire()
            .await
            .expect("the load never closes its semaphore");
        queues.extend(scope_queues(read, store, scope, first, rows).await?);
    }
    Ok(queues)
}

/// Reads `scope`'s queues from `first`, if given, and then `rows`, up to the
/// first row past its queue range, each validated against the canonical
/// record that still names its generation, if any. Holds one row's value at a
/// time.
async fn scope_queues(
    read: &(impl DbReadOps + Sync),
    store: &QueueStore,
    scope: DataScope,
    mut first: Option<KeyValue>,
    mut rows: DbIterator,
) -> Result<Vec<DiscoveredQueue>> {
    let range = discovery_range(scope);
    let mut discovery = store.discovery();
    let mut queues = Vec::new();
    loop {
        let row = match first.take() {
            Some(first) => Some(first),
            None => rows.next().await?,
        };
        let Some(row) = row.filter(|row| range.contains(&row.key)) else {
            break;
        };
        queues.extend(discovery.push(&row.key, &row.value)?);
    }
    queues.extend(discovery.finish());
    if queues.is_empty() {
        return Ok(queues);
    }
    let prefix =
        ManagedIndexKey::data_prefix(scope, ScopedKey::logical_prefix(RecordKind::IndexRecord));
    let mut rows = read.scan_prefix(&prefix, ..).await?;
    let mut records: HashMap<IndexId, IndexRecordV2> = HashMap::new();
    while let Some(row) = rows.next().await? {
        let record = decode_index_record(&row.value)?;
        records.insert(record.index_id(), record);
    }
    queues.iter().try_for_each(|queue| {
        records
            .get(&queue.target.index_id)
            .filter(|record| record.state().generation() == queue.target.generation)
            .map_or(Ok(()), |record| validate_owner(record, queue))
    })?;
    Ok(queues)
}

/// A finished load.
pub(crate) struct LoadedBacklog {
    pub(crate) summary: LoadedQueueSummary,
    /// Map-layout queues whose stored history the load resolved empty.
    drained: Vec<QueueTarget>,
    /// Drained queues to read at once: each read merges its history again.
    queue_reads: NonZeroUsize,
}

/// What [`LoadedBacklog::tombstone_drained`] did.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) enum DrainedTombstones {
    /// No queue the load resolved empty is still drained.
    NothingDrained,
    /// One transaction deleted this many drained queue keys.
    Committed { queues: u64 },
    /// A write to one of those keys committed after the transaction began,
    /// so nothing was deleted; a later open finds the keys again.
    Conflicted { queues: u64 },
}

/// The deletes [`LoadedBacklog::stage_tombstones`] staged, not yet committed.
pub(crate) struct StagedTombstones {
    transaction: DbTransaction,
    queues: u64,
}

impl LoadedBacklog {
    /// Deletes, in one transaction over `db`, every queue key the load
    /// resolved empty that is still drained once that transaction began
    /// ([`Self::stage_tombstones`]), so a later read stops at the tombstone
    /// instead of merging the history again.
    ///
    /// One transaction, so a crash deletes all of the keys or none, and any
    /// write to one of them that commits after it began aborts every delete.
    /// A deleted key reads absent with no history, so the next open finds
    /// nothing to delete: repeating it is harmless. A commit that fails
    /// otherwise than by a conflict fails with its storage error, as any
    /// write of a writer that cannot commit does.
    pub(crate) async fn tombstone_drained(
        self,
        db: &Db,
        backlog: &IndexOperationBacklog,
    ) -> Result<DrainedTombstones> {
        let Some(staged) = self.stage_tombstones(db, backlog).await? else {
            return Ok(DrainedTombstones::NothingDrained);
        };
        staged.commit().await
    }

    /// Begins a transaction over `db` and stages in it the delete of every
    /// queue key the load resolved empty that is still drained: `backlog`
    /// charges its target nothing and a point get in the transaction reads it
    /// absent. Returns `None` when no key is still drained, having begun no
    /// transaction when the load found none, as on every open after the
    /// first and always in the row layout.
    ///
    /// Each delete is the one "Delete on drain" on
    /// [`QueueStore::stage_acknowledge`] stages, under the same rules: the
    /// ledger is asked after the transaction began, so an enqueue that
    /// committed before then is charged (or read by the point get), and the
    /// key is marked read ([`stage_queue_delete`]), so one that commits
    /// after it began aborts the commit. Writers run it before accepting
    /// graph writes, so that guards against an enqueue only by construction.
    pub(crate) async fn stage_tombstones(
        self,
        db: &Db,
        backlog: &IndexOperationBacklog,
    ) -> Result<Option<StagedTombstones>> {
        if self.drained.is_empty() {
            return Ok(None);
        }
        let transaction = db.begin(IsolationLevel::Snapshot)?;
        let mut queues = 0_u64;
        for targets in self.drained.chunks(self.queue_reads.get()) {
            let stored = futures::future::try_join_all(
                targets.iter().map(|target| transaction.get(target.key())),
            )
            .await?;
            for (target, stored) in targets.iter().zip(stored) {
                if stored.is_some() || backlog.has_charges(*target) {
                    continue;
                }
                stage_queue_delete(&transaction, *target)?;
                queues += 1;
            }
        }
        Ok((queues > 0).then_some(StagedTombstones {
            transaction,
            queues,
        }))
    }
}

impl StagedTombstones {
    /// Commits every staged delete at once.
    pub(crate) async fn commit(self) -> Result<DrainedTombstones> {
        let queues = self.queues;
        match self.transaction.commit().await {
            Ok(_) => Ok(DrainedTombstones::Committed { queues }),
            Err(error) if error.kind() == slatedb::ErrorKind::Transaction => {
                Ok(DrainedTombstones::Conflicted { queues })
            }
            Err(error) => Err(HelixDbError::from_storage_commit(error)),
        }
    }
}

/// Fails closed when any scope holds queues written with a layout other than
/// `layout`.
///
/// Readers run this at open instead of loading the backlog: their search
/// overlays read `layout` alone, so a mismatch would silently drop every
/// pending operation from strong searches. It costs one seek per tenant scope,
/// so only builds that can select [`crate::config::QueueLayout::Rows`] compile
/// it; product handles all run the map layout. It sees the queues present at
/// open: a reader opened while no other-layout queue exists cannot notice one
/// written later.
#[cfg(any(test, feature = "async-index-benchmark"))]
pub(crate) async fn require_layout(
    reader: &(impl DbReadOps + Sync),
    layout: crate::config::QueueLayout,
) -> Result<()> {
    for scope in discover_scopes(reader).await? {
        super::storage::require_scope_layout(reader, layout, scope).await?;
    }
    Ok(())
}

/// Checks that a queue matches the family and element kind of the canonical
/// record that still names its generation.
fn validate_owner(record: &IndexRecordV2, queue: &DiscoveredQueue) -> Result<()> {
    let (family, element_kind) = match record.definition() {
        ValidatedDynamicIndexDefinition::Vector(definition) => {
            (QueueFamily::Vector, definition.element_kind())
        }
        ValidatedDynamicIndexDefinition::Text(definition) => {
            (QueueFamily::Text, definition.element_kind())
        }
        ValidatedDynamicIndexDefinition::Substring(definition) => {
            (QueueFamily::Substring, definition.element_kind())
        }
        ValidatedDynamicIndexDefinition::Secondary(_) => {
            return Err(HelixDbError::IndexCatalogCorruption(format!(
                "secondary index {} owns an operation queue",
                queue.target.index_id.get()
            )));
        }
    };
    if queue.family != family
        || queue
            .frames
            .iter()
            .any(|frame| frame.entity.kind != element_kind)
    {
        return Err(HelixDbError::IndexCatalogCorruption(format!(
            "operation queue for index {} does not match its canonical definition",
            queue.target.index_id.get()
        )));
    }
    Ok(())
}

/// Counts reported after startup reconstruction.
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq)]
pub(crate) struct LoadedQueueSummary {
    pub(crate) queues: u64,
    pub(crate) operations: u64,
}
