//! Resident snapshot of HNSW upper-layer and SimHash rows.
//!
//! This cache is scoped to a single vector index (`index_id`) and stores only
//! upper-layer traversal data:
//! - upper neighbors (`kind=0x11`)
//! - simhash (`kind=0x12`)
//! - upper vectors (`kind=0x13`)
//!
//! Layer-0 neighbor rows intentionally remain on the normal DB/foyer path.
//! Upper rows are grouped node-first so deleting one entity never scans
//! unrelated cached nodes. Hydration validates, measures, and admits one row
//! at a time. A bounded partial store remains correct because absent rows fall
//! back to the caller's stable storage view without mutating the snapshot.
//!
//! # Resident layout
//!
//! Upper-row bytes are copied into slab chunks ([`VectorMemorySlab`])
//! instead of retaining the zero-copy scan values, which would keep whole
//! SlateDB block buffers alive. Each node keeps one compact index entry
//! ([`UpperNodeRows`]) holding `(chunk, offset, len)` locations for its
//! vector and its usually single upper-neighbor layer. Lookups return
//! [`Bytes`] slices of the owning chunk, so callers see the same bytes and
//! type as before.
//!
//! # Accounting
//!
//! A load charges the bytes the finished store keeps: every row's exact
//! length, a handle per slab chunk, and an upper bound on hash-index memory
//! per entry ([`hash_index_entry_bytes`]). A bounded load admits the longest
//! scan prefix whose charge fits, as if each row cost exactly its charge. The
//! open chunk's spare capacity (at most [`VECTOR_MEMORY_SLAB_CHUNK_BYTES`])
//! is a transient of the running load: sealing copies a partly filled chunk
//! into an exact-size allocation, so the spare bytes are freed under every
//! allocator. Evicted rows stay charged until the store is replaced, because
//! their chunk bytes are only released when the whole store drops. Allocator
//! size-class rounding and headers, and fixed per-store overhead independent
//! of row count (the hash maps' shard arrays and their smallest tables), are
//! not charged.

use std::collections::HashMap;
use std::ops::Range;
use std::sync::atomic::{AtomicU64, AtomicUsize, Ordering};
use std::sync::{Arc, OnceLock};
use std::time::Instant;

use bytes::Bytes;
use dashmap::mapref::entry::Entry;
use dashmap::{DashMap, DashSet};
use slatedb::config::ScanOptions;
use tokio::sync::{watch, Mutex, MutexGuard};

use slatedb::DbReadOps;

#[cfg(test)]
use crate::encoding::error::EncodingError;
use crate::encoding::keys::{scope::DataScope, DataKey, DataKeyKind};
use crate::encoding::v2::keys::indexes::vector::{VectorKey, VectorMemoryPrefixKey};
#[cfg(test)]
use crate::encoding::v2::keys::indexes::vector::{
    VectorSimHashKey, VectorUpperNeighborsKey, VectorUpperVectorKey,
};
#[cfg(test)]
use crate::encoding::v2::values::indexes::vector::neighbors::encode_upper_neighbors;
use crate::encoding::v2::values::indexes::vector::simhash::decode_simhash;
#[cfg(test)]
use crate::encoding::v2::values::indexes::vector::simhash::encode_simhash;
use crate::encoding::NodeId;
use crate::error::HelixDbError;
use crate::search::vector::simhash::SimHash;
use crate::search::vector::storage::{SimHashRow, VectorRowKeyspace, VectorRows};

const VECTOR_MEMORY_LOAD_MAX_FETCH_TASKS: usize = 4;
/// Capacity of a slab chunk; a longer row gets a chunk of its own length.
///
/// Every lookup bumps its chunk's reference count, so chunks stay small
/// enough that concurrent searches spread over many counters; sealing trims
/// each chunk to its length, so the size costs no tail waste.
const VECTOR_MEMORY_SLAB_CHUNK_BYTES: usize = 16 * 1024;
/// Charged bytes for one chunk's handle: at most two table slots (buckets
/// double) and the `Bytes` shared header, rounded up to a 32-byte class.
const SLAB_CHUNK_HANDLE_BYTES: u64 = 2 * core::mem::size_of::<OnceLock<Bytes>>() as u64 + 32;
/// Charged index bytes for one SimHash entry.
const SIMHASH_INDEX_ENTRY_BYTES: u64 = hash_index_entry_bytes::<NodeId, SimHash>();
/// Charged index bytes for one node's upper-row entry.
const UPPER_NODE_INDEX_ENTRY_BYTES: u64 = hash_index_entry_bytes::<NodeId, UpperNodeRows>();
/// Heap bytes of one spilled upper-neighbor layer location.
const UPPER_LAYER_SLOT_BYTES: u64 = core::mem::size_of::<(u16, SlabRow)>() as u64;

/// Summary returned after hydrating a vector memory store.
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq)]
pub(crate) struct VectorMemoryStoreLoadSummary {
    /// Number of vector-hot rows loaded into the memory store.
    pub(crate) loaded_entries: usize,
    /// Approximate resident bytes admitted by the loaded rows.
    pub(crate) estimated_bytes: u64,
    /// Why hydration stopped after publishing the admitted rows.
    pub(crate) completion: VectorMemoryStoreLoadCompletion,
}

/// Terminal result of one bounded vector-memory hydration scan.
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq)]
pub(crate) enum VectorMemoryStoreLoadCompletion {
    /// The complete physical memory-row prefix was consumed.
    #[default]
    Complete,
    /// The next validated row would exceed the supplied admission budget.
    BudgetExhausted,
    /// Shutdown was observed before the complete prefix was consumed.
    Shutdown,
}

/// Maximum additional resident bytes one hydration may admit.
///
/// The bounded form intentionally accepts zero because fair-share planning can
/// assign no remaining capacity to an index without inventing a sentinel.
///
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) enum VectorMemoryAdmissionBudget {
    /// Admit every validated row in the physical prefix.
    Unbounded,
    /// Admit at most this many estimated resident bytes; zero is valid when a
    /// caller has already assigned the complete global budget elsewhere.
    Bounded(u64),
}

impl VectorMemoryAdmissionBudget {
    /// Returns the budget left after `charged` bytes were admitted.
    const fn remaining(self, charged: u64) -> Self {
        match self {
            Self::Unbounded => Self::Unbounded,
            Self::Bounded(bytes) => Self::Bounded(bytes.saturating_sub(charged)),
        }
    }

    /// Returns whether `bytes` more fit in this budget.
    const fn admits(self, bytes: u64) -> bool {
        match self {
            Self::Unbounded => true,
            Self::Bounded(remaining) => bytes <= remaining,
        }
    }
}

/// Resident snapshot of upper-layer and SimHash rows for one physical index.
pub(crate) struct VectorMemoryStore {
    scope: DataScope,
    index_id: u64,
    visible_seq: u64,
    simhashes: DashMap<NodeId, SimHash>,
    upper_nodes: DashMap<NodeId, UpperNodeRows>,
    slab: VectorMemorySlab,
    estimated_bytes: AtomicU64,
}

/// Transaction-local set of memory-store rows modified by vector writes.
#[derive(Debug, Default)]
pub(crate) struct VectorMemoryDirtyRows {
    dirty_nodes: DashSet<NodeId>,
    dirty_upper_neighbors: DashSet<(u16, NodeId)>,
}

/// Shared, ref-counted rows that are being committed and must bypass memory cache.
///
/// One fence exists per cache identity. `pending_commits` counts storage
/// commits between their pre-commit acquisition and their resolution, and
/// `generation` advances once per resolved or abandoned commit that may have
/// changed rows, so a store can be proven current against both.
pub(crate) struct VectorMemoryPendingDirtyRows {
    dirty_nodes: DashMap<NodeId, usize>,
    dirty_upper_neighbors: DashMap<(u16, NodeId), usize>,
    dirty_all: AtomicUsize,
    pending_commits: AtomicUsize,
    generation: AtomicU64,
    publish_lock: Mutex<()>,
}

pub(crate) struct VectorMemoryPendingDirtyGuard {
    pending: Arc<VectorMemoryPendingDirtyRows>,
    dirty_nodes: Vec<NodeId>,
    dirty_upper_neighbors: Vec<(u16, NodeId)>,
    dirty_all: bool,
}

/// Physical read accounting for resident-snapshot-aware SimHash lookup.
#[derive(Debug, Default, Clone, Copy)]
pub(in crate::search::vector) struct SimHashReadStats {
    /// Number of logical SimHash row reads.
    pub(in crate::search::vector) reads: usize,
    /// Number of physical batch calls used by those reads.
    pub(in crate::search::vector) multi_get_calls: usize,
    /// Time spent fetching SimHash rows from the stable read view.
    pub(in crate::search::vector) fetch_ns: u64,
}

/// Complete resident-memory capability attached to one vector-index handle.
///
/// Each variant encodes one valid ownership mode: a handle either reads
/// nothing shared, or combines a resident snapshot with its pending commit
/// fences. Writers are always uncached; a transaction's dirty rows are
/// recorded from its planned writes ([`super::commit::VectorCacheWriteSet`]).
pub(crate) enum VectorMemoryAccess {
    /// No shared resident store is attached.
    Uncached,
    /// A managed reader combines immutable lookup with commit-window fences.
    ReadSnapshot {
        /// Exact-index resident store retained by the managed cache read guard.
        store: Arc<VectorMemoryStore>,
        /// Rows currently committing in another retained write set.
        pending: Arc<VectorMemoryPendingDirtyRows>,
    },
}

impl VectorMemoryAccess {
    /// Constructs a handle with no shared cache capability.
    pub(crate) const fn uncached() -> Self {
        Self::Uncached
    }

    /// Grants immutable lookup with commit-window fences to a managed reader.
    pub(crate) fn read_snapshot(
        store: Arc<VectorMemoryStore>,
        pending: Arc<VectorMemoryPendingDirtyRows>,
    ) -> Self {
        Self::ReadSnapshot { store, pending }
    }

    /// Returns the resident store available to this handle, when one exists.
    pub(crate) const fn store(&self) -> Option<&Arc<VectorMemoryStore>> {
        match self {
            Self::ReadSnapshot { store, .. } => Some(store),
            Self::Uncached => None,
        }
    }

    /// Returns whether shared lookup is fenced for this node.
    pub(crate) fn is_node_dirty(&self, node_id: NodeId) -> bool {
        match self {
            Self::ReadSnapshot { pending, .. } => pending.is_node_dirty(node_id),
            Self::Uncached => false,
        }
    }

    /// Returns whether shared lookup is fenced for one upper-neighbor row.
    pub(crate) fn is_upper_neighbors_dirty(&self, layer: u16, node_id: NodeId) -> bool {
        match self {
            Self::ReadSnapshot { pending, .. } => pending.is_upper_neighbors_dirty(layer, node_id),
            Self::Uncached => false,
        }
    }

    /// Reads upper-vector rows through this handle's complete cache capability.
    ///
    /// Results preserve caller order. Dirty rows and cache misses come from the
    /// authoritative read view in one typed batch. Request handles never mutate
    /// the registry-owned resident store.
    pub(crate) async fn read_upper_vector_rows<R>(
        &self,
        read: &R,
        keyspace: &VectorRowKeyspace,
        node_ids: &[NodeId],
    ) -> Result<Vec<Option<Bytes>>, HelixDbError>
    where
        R: DbReadOps + Send + Sync + ?Sized,
    {
        let mut rows = vec![None; node_ids.len()];
        let mut fetch_positions = Vec::new();
        let mut fetch_ids = Vec::new();

        for (position, &node_id) in node_ids.iter().enumerate() {
            if !self.is_node_dirty(node_id)
                && let Some(store) = self.store()
                && let Some(value) = store.get_upper_vector(node_id)
            {
                rows[position] = Some(value);
                continue;
            }
            fetch_positions.push(position);
            fetch_ids.push(node_id);
        }

        if fetch_ids.is_empty() {
            return Ok(rows);
        }

        let fetched = VectorRows::new(read, keyspace)
            .upper_vector_rows(&fetch_ids)
            .await?;
        for (position, value) in fetch_positions.into_iter().zip(fetched) {
            rows[position] = value;
        }
        Ok(rows)
    }

    /// Reads one upper-vector row through the same batch hydration contract.
    pub(crate) async fn read_upper_vector_row<R>(
        &self,
        read: &R,
        keyspace: &VectorRowKeyspace,
        node_id: NodeId,
    ) -> Result<Option<Bytes>, HelixDbError>
    where
        R: DbReadOps + Send + Sync + ?Sized,
    {
        let mut rows = self
            .read_upper_vector_rows(read, keyspace, &[node_id])
            .await?;
        Ok(rows.pop().unwrap_or(None))
    }

    /// Reads one upper-neighbor row from the resident snapshot or stable storage.
    pub(crate) async fn read_upper_neighbors<R>(
        &self,
        read: &R,
        keyspace: &VectorRowKeyspace,
        layer: u16,
        node_id: NodeId,
    ) -> Result<Option<Vec<NodeId>>, HelixDbError>
    where
        R: DbReadOps + Send + Sync + ?Sized,
    {
        if !self.is_upper_neighbors_dirty(layer, node_id)
            && let Some(store) = self.store()
            && let Some(value) = store.get_upper_neighbors_bytes(layer, node_id)
        {
            return Ok(Some(
                crate::encoding::v2::values::indexes::vector::neighbors::decode_upper_neighbors(
                    &value,
                )?,
            ));
        }

        let value = VectorRows::new(read, keyspace)
            .upper_neighbors(layer, node_id)
            .await?;
        Ok(value)
    }

    /// Fills an operation-local SimHash map through dirty-aware shared caching.
    ///
    /// The method reports exact stable-view reads. Corrupt deployed rows fail
    /// closed with index and operation context before entering either cache.
    pub(in crate::search::vector) async fn fill_simhash_cache<const COLLECT_TIMING: bool, R>(
        &self,
        read: &R,
        keyspace: &VectorRowKeyspace,
        node_ids: &[NodeId],
        local_cache: &mut HashMap<NodeId, Option<SimHash>>,
        context: &'static str,
    ) -> Result<SimHashReadStats, HelixDbError>
    where
        R: DbReadOps + Send + Sync + ?Sized,
    {
        let mut stats = SimHashReadStats::default();
        let mut fetch_ids = Vec::new();
        for &node_id in node_ids {
            if local_cache.contains_key(&node_id) {
                continue;
            }
            if !self.is_node_dirty(node_id)
                && let Some(store) = self.store()
                && let Some(hash) = store.get_simhash(node_id)
            {
                local_cache.insert(node_id, Some(hash));
                continue;
            }
            fetch_ids.push(node_id);
        }

        if fetch_ids.is_empty() {
            return Ok(stats);
        }

        let fetch_start = COLLECT_TIMING.then(Instant::now);
        let fetched = VectorRows::new(read, keyspace)
            .simhash_rows(&fetch_ids)
            .await?;
        stats.multi_get_calls = 1;
        stats.reads = fetch_ids.len();

        for (node_id, row) in fetch_ids.into_iter().zip(fetched) {
            match row {
                SimHashRow::Present(hash) => {
                    local_cache.insert(node_id, Some(hash));
                }
                SimHashRow::Missing => {
                    local_cache.insert(node_id, None);
                }
                SimHashRow::Corrupt => {
                    return Err(HelixDbError::InvariantViolation(format!(
                        "invalid simhash row for node {node_id} in index {} while {context}",
                        keyspace.index_id()
                    )));
                }
            }
        }
        if let Some(fetch_start) = fetch_start {
            stats.fetch_ns = fetch_start.elapsed().as_nanos().min(u64::MAX as u128) as u64;
        }
        Ok(stats)
    }

    /// Reads caller-ordered SimHash rows without allocating an operation-local map.
    pub(in crate::search::vector) async fn read_simhash_rows_counted<
        const COLLECT_TIMING: bool,
        R,
    >(
        &self,
        read: &R,
        keyspace: &VectorRowKeyspace,
        node_ids: &[NodeId],
        context: &'static str,
    ) -> Result<(Vec<Option<SimHash>>, SimHashReadStats), HelixDbError>
    where
        R: DbReadOps + Send + Sync + ?Sized,
    {
        let mut stats = SimHashReadStats::default();
        let mut values = vec![None; node_ids.len()];
        let mut fetch_positions = Vec::new();
        let mut fetch_ids = Vec::new();
        for (position, &node_id) in node_ids.iter().enumerate() {
            if !self.is_node_dirty(node_id)
                && let Some(store) = self.store()
                && let Some(hash) = store.get_simhash(node_id)
            {
                values[position] = Some(hash);
                continue;
            }
            fetch_positions.push(position);
            fetch_ids.push(node_id);
        }
        if fetch_ids.is_empty() {
            return Ok((values, stats));
        }

        let fetch_start = COLLECT_TIMING.then(Instant::now);
        let fetched = VectorRows::new(read, keyspace)
            .simhash_rows(&fetch_ids)
            .await?;
        stats.multi_get_calls = 1;
        stats.reads = fetch_ids.len();
        for ((position, node_id), row) in fetch_positions.into_iter().zip(fetch_ids).zip(fetched) {
            values[position] = match row {
                SimHashRow::Present(hash) => Some(hash),
                SimHashRow::Missing => None,
                SimHashRow::Corrupt => {
                    return Err(HelixDbError::InvariantViolation(format!(
                        "invalid simhash row for node {node_id} in index {} while {context}",
                        keyspace.index_id()
                    )));
                }
            };
        }
        if let Some(fetch_start) = fetch_start {
            stats.fetch_ns = fetch_start.elapsed().as_nanos().min(u64::MAX as u128) as u64;
        }
        Ok((values, stats))
    }
}

impl VectorMemoryDirtyRows {
    pub(crate) fn mark_node_dirty(&self, node_id: NodeId) {
        self.dirty_nodes.insert(node_id);
    }

    pub(crate) fn mark_upper_neighbors_dirty(&self, layer: u16, node_id: NodeId) {
        self.dirty_upper_neighbors.insert((layer, node_id));
    }

    pub(crate) fn dirty_nodes(&self) -> Vec<NodeId> {
        self.dirty_nodes.iter().map(|entry| *entry).collect()
    }

    pub(crate) fn dirty_upper_neighbors(&self) -> Vec<(u16, NodeId)> {
        self.dirty_upper_neighbors
            .iter()
            .map(|entry| *entry)
            .collect()
    }

    pub(crate) fn is_empty(&self) -> bool {
        self.dirty_nodes.is_empty() && self.dirty_upper_neighbors.is_empty()
    }
}

impl VectorMemoryPendingDirtyRows {
    pub(crate) fn new() -> Self {
        Self {
            dirty_nodes: DashMap::new(),
            dirty_upper_neighbors: DashMap::new(),
            dirty_all: AtomicUsize::new(0),
            pending_commits: AtomicUsize::new(0),
            generation: AtomicU64::new(0),
            publish_lock: Mutex::new(()),
        }
    }

    /// Registers one storage commit and fences its rows until the guard drops.
    pub(crate) fn acquire(
        self: &Arc<Self>,
        dirty_rows: &VectorMemoryDirtyRows,
    ) -> VectorMemoryPendingDirtyGuard {
        self.pending_commits.fetch_add(1, Ordering::AcqRel);
        let dirty_nodes = dirty_rows.dirty_nodes();
        let dirty_upper_neighbors = dirty_rows.dirty_upper_neighbors();

        for &node_id in &dirty_nodes {
            Self::increment(&self.dirty_nodes, node_id);
        }
        for &row in &dirty_upper_neighbors {
            Self::increment(&self.dirty_upper_neighbors, row);
        }

        VectorMemoryPendingDirtyGuard {
            pending: Arc::clone(self),
            dirty_nodes,
            dirty_upper_neighbors,
            dirty_all: false,
        }
    }

    pub(crate) fn acquire_all(self: &Arc<Self>) -> VectorMemoryPendingDirtyGuard {
        self.dirty_all.fetch_add(1, Ordering::AcqRel);
        VectorMemoryPendingDirtyGuard {
            pending: Arc::clone(self),
            dirty_nodes: Vec::new(),
            dirty_upper_neighbors: Vec::new(),
            dirty_all: true,
        }
    }

    pub(crate) async fn lock_publish(&self) -> MutexGuard<'_, ()> {
        self.publish_lock.lock().await
    }

    pub(crate) fn generation(&self) -> u64 {
        self.generation.load(Ordering::Acquire)
    }

    /// Advances the commit generation and returns the generation it replaced.
    pub(crate) fn bump_generation(&self) -> u64 {
        self.generation.fetch_add(1, Ordering::AcqRel)
    }

    /// Returns whether a storage commit on this identity is still unresolved.
    pub(crate) fn has_pending_commits(&self) -> bool {
        self.pending_commits.load(Ordering::Acquire) > 0
    }

    pub(crate) fn is_all_dirty(&self) -> bool {
        self.dirty_all.load(Ordering::Acquire) > 0
    }

    pub(crate) fn is_node_dirty(&self, node_id: NodeId) -> bool {
        self.is_all_dirty() || self.dirty_nodes.contains_key(&node_id)
    }

    pub(crate) fn is_upper_neighbors_dirty(&self, layer: u16, node_id: NodeId) -> bool {
        self.is_all_dirty()
            || self.dirty_nodes.contains_key(&node_id)
            || self.dirty_upper_neighbors.contains_key(&(layer, node_id))
    }

    fn increment<K>(map: &DashMap<K, usize>, key: K)
    where
        K: Eq + std::hash::Hash,
    {
        match map.entry(key) {
            Entry::Occupied(mut entry) => {
                *entry.get_mut() += 1;
            }
            Entry::Vacant(entry) => {
                entry.insert(1);
            }
        }
    }

    fn decrement<K>(map: &DashMap<K, usize>, key: K)
    where
        K: Eq + std::hash::Hash,
    {
        if let Entry::Occupied(mut entry) = map.entry(key) {
            let count = entry.get_mut();
            if *count <= 1 {
                entry.remove();
            } else {
                *count -= 1;
            }
        }
    }
}

impl Default for VectorMemoryPendingDirtyRows {
    fn default() -> Self {
        Self::new()
    }
}

impl Drop for VectorMemoryPendingDirtyGuard {
    fn drop(&mut self) {
        for &node_id in &self.dirty_nodes {
            VectorMemoryPendingDirtyRows::decrement(&self.pending.dirty_nodes, node_id);
        }
        for &row in &self.dirty_upper_neighbors {
            VectorMemoryPendingDirtyRows::decrement(&self.pending.dirty_upper_neighbors, row);
        }
        let counter = if self.dirty_all {
            &self.pending.dirty_all
        } else {
            &self.pending.pending_commits
        };
        counter.fetch_sub(1, Ordering::AcqRel);
    }
}

impl VectorMemoryStore {
    /// Create an empty memory store for `index_id`.
    pub fn new(scope: DataScope, index_id: u64, visible_seq: u64) -> Self {
        Self {
            scope,
            index_id,
            visible_seq,
            simhashes: DashMap::new(),
            // A node's vector and neighbor lookups take the same shard's read
            // lock, so this map gets twice dashmap's default shard count
            // (eight per core); the default made contended lookups slower
            // than two separate maps.
            upper_nodes: DashMap::with_shard_amount(
                (std::thread::available_parallelism().map_or(1, usize::from) * 8)
                    .next_power_of_two(),
            ),
            slab: VectorMemorySlab::default(),
            estimated_bytes: AtomicU64::new(0),
        }
    }

    /// Return the index id for this store.
    pub fn index_id(&self) -> u64 {
        self.index_id
    }

    /// Data namespace this cache is isolated to.
    pub fn scope(&self) -> DataScope {
        self.scope
    }

    /// Highest DB sequence this store may contain rows from.
    pub fn visible_seq(&self) -> u64 {
        self.visible_seq
    }

    /// Return whether this store is safe for a transaction snapshot.
    pub fn is_visible_to_snapshot(&self, snapshot_seq: u64) -> bool {
        self.visible_seq == snapshot_seq
    }

    /// Return whether this store is old enough for a commit-fenced snapshot.
    ///
    /// This is only the sequence half of writer visibility; the registry must
    /// also prove through the commit fence that no newer write is missing.
    pub fn is_usable_for_writer_snapshot(&self, snapshot_seq: u64) -> bool {
        self.visible_seq <= snapshot_seq
    }

    /// Return the resident bytes charged by the last load.
    ///
    /// The charge is exact for row bytes and chunk handles and an upper bound
    /// for index memory (see the module's accounting notes). Rows evicted
    /// afterwards stay charged until the store is replaced, and rows inserted
    /// directly through the `insert_*` methods are not charged.
    pub fn estimated_bytes(&self) -> u64 {
        self.estimated_bytes.load(Ordering::Relaxed)
    }

    /// SimHash lookup.
    pub fn get_simhash(&self, node_id: NodeId) -> Option<SimHash> {
        self.simhashes.get(&node_id).map(|entry| *entry)
    }

    /// SimHash upsert for fixtures; production rows enter through hydration.
    #[cfg(test)]
    pub fn insert_simhash(&self, node_id: NodeId, hash: SimHash) {
        self.simhashes.insert(node_id, hash);
    }

    /// Remove SimHash entry.
    pub fn remove_simhash(&self, node_id: NodeId) {
        self.simhashes.remove(&node_id);
    }

    /// Upper-neighbor raw-bytes lookup.
    pub fn get_upper_neighbors_bytes(&self, layer: u16, node_id: NodeId) -> Option<Bytes> {
        let row = self.upper_nodes.get(&node_id)?.neighbors.get(layer)?;
        self.slab.read(row)
    }

    /// Upper-neighbor raw-bytes upsert for fixtures, copying `bytes` into
    /// the slab without charging it; production rows enter through hydration.
    #[cfg(test)]
    pub fn insert_upper_neighbors_bytes(&self, layer: u16, node_id: NodeId, bytes: Bytes) {
        self.insert_upper_row(node_id, UpperRowKind::Neighbors(layer), &bytes);
    }

    /// Encodes and inserts one validated upper-neighbor list for contract tests.
    ///
    /// Production hydration retains the raw-byte insertion boundary because it
    /// validates row framing before admission. This decoded boundary exists only
    /// for unit tests.
    #[cfg(test)]
    pub fn insert_upper_neighbors(
        &self,
        layer: u16,
        node_id: NodeId,
        neighbors: &[NodeId],
    ) -> Result<(), EncodingError> {
        self.insert_upper_neighbors_bytes(layer, node_id, encode_upper_neighbors(neighbors)?);
        Ok(())
    }

    /// Remove one upper-neighbor row.
    pub fn remove_upper_neighbors(&self, layer: u16, node_id: NodeId) {
        self.update_upper_node(node_id, |rows| rows.neighbors.remove(layer));
    }

    /// Upper-vector raw-bytes lookup.
    pub fn get_upper_vector(&self, node_id: NodeId) -> Option<Bytes> {
        let row = self.upper_nodes.get(&node_id)?.vector?;
        self.slab.read(row)
    }

    /// Upper-vector raw-bytes upsert for fixtures, copying `bytes` into the
    /// slab without charging it; production rows enter through hydration.
    #[cfg(test)]
    pub fn insert_upper_vector(&self, node_id: NodeId, bytes: Bytes) {
        self.insert_upper_row(node_id, UpperRowKind::Vector, &bytes);
    }

    /// Remove upper-vector row.
    #[cfg(test)]
    pub fn remove_upper_vector(&self, node_id: NodeId) {
        self.update_upper_node(node_id, |rows| rows.vector = None);
    }

    /// Remove all cache rows for one node.
    pub fn remove_node(&self, node_id: NodeId) {
        self.remove_simhash(node_id);
        self.upper_nodes.remove(&node_id);
    }

    /// Remove every row from this store and release its open slab chunk.
    ///
    /// Contract: sealed chunks, which hold the bulk of the row bytes, are
    /// freed only when the last reference to the store drops, so a caller that
    /// keeps a cleared store alive keeps that memory resident while
    /// [`Self::estimated_bytes`] reports zero. Every registry clear discards
    /// an unpublished store, or a retired one with no active readers, and
    /// then drops it. Releasing sealed chunks here would need a lock or an
    /// atomic swap on every lookup. Bytes already returned by lookups stay
    /// valid; they own their chunk.
    pub fn clear(&self) {
        self.simhashes.clear();
        self.simhashes.shrink_to_fit();
        self.upper_nodes.clear();
        self.upper_nodes.shrink_to_fit();
        self.slab.clear();
        self.estimated_bytes.store(0, Ordering::Relaxed);
    }

    /// Copies one uncharged row into the slab and indexes it.
    #[cfg(test)]
    fn insert_upper_row(&self, node_id: NodeId, kind: UpperRowKind, bytes: &[u8]) {
        let appended = self
            .slab
            .append(bytes, VectorMemoryAdmissionBudget::Unbounded)
            .expect("an unbounded slab append always admits its row");
        self.upsert_upper_row(node_id, kind, appended.row);
    }

    /// Points `node_id`'s `kind` row at `row`, replacing any previous location.
    fn upsert_upper_row(&self, node_id: NodeId, kind: UpperRowKind, row: SlabRow) {
        match self.upper_nodes.entry(node_id) {
            Entry::Occupied(mut entry) => entry.get_mut().upsert(kind, row),
            Entry::Vacant(entry) => {
                let mut rows = UpperNodeRows {
                    vector: None,
                    neighbors: UpperNeighborRows::Empty,
                };
                rows.upsert(kind, row);
                entry.insert(rows);
            }
        }
    }

    /// Applies `update` to one node's rows and drops the entry once it is empty.
    fn update_upper_node(&self, node_id: NodeId, update: impl FnOnce(&mut UpperNodeRows)) {
        let Entry::Occupied(mut entry) = self.upper_nodes.entry(node_id) else {
            return;
        };
        update(entry.get_mut());
        if entry.get().is_empty() {
            entry.remove();
        }
    }

    /// Admits one validated row when its charge fits `budget`.
    ///
    /// Returns the charged bytes, or `None` without changing the store when
    /// the row does not fit. Upper-row bytes are copied, so the scan's block
    /// buffer is released as soon as the caller drops the row.
    fn admit(
        &self,
        row: VectorMemoryHydrationRow,
        budget: VectorMemoryAdmissionBudget,
    ) -> Option<u64> {
        let (node_id, kind, value) = match row {
            VectorMemoryHydrationRow::SimHash { node_id, value } => {
                return match self.simhashes.entry(node_id) {
                    Entry::Occupied(mut entry) => {
                        entry.insert(value);
                        Some(0)
                    }
                    Entry::Vacant(entry) => budget.admits(SIMHASH_INDEX_ENTRY_BYTES).then(|| {
                        entry.insert(value);
                        SIMHASH_INDEX_ENTRY_BYTES
                    }),
                };
            }
            VectorMemoryHydrationRow::Neighbors {
                layer,
                node_id,
                value,
            } => (node_id, UpperRowKind::Neighbors(layer), value),
            VectorMemoryHydrationRow::Vector { node_id, value } => {
                (node_id, UpperRowKind::Vector, value)
            }
        };
        let index_bytes = self
            .upper_nodes
            .get(&node_id)
            .map_or(UPPER_NODE_INDEX_ENTRY_BYTES, |rows| {
                rows.index_growth_bytes(kind)
            });
        if !budget.admits(index_bytes) {
            return None;
        }
        let appended = self.slab.append(&value, budget.remaining(index_bytes))?;
        self.upsert_upper_row(node_id, kind, appended.row);
        Some(index_bytes + appended.charged)
    }

    /// Hydrates a descriptor-bound unpublished store with fail-closed parsing.
    ///
    /// Malformed keys or SimHash values abort publication. The caller owns an
    /// off-registry store and must discard it on error or shutdown;
    /// successfully budget-limited rows remain a safe lookup store.
    pub(crate) async fn load_descriptor_bound_with_budget<R>(
        &self,
        read: &R,
        budget: VectorMemoryAdmissionBudget,
        shutdown: Option<&mut watch::Receiver<bool>>,
    ) -> Result<VectorMemoryStoreLoadSummary, HelixDbError>
    where
        R: DbReadOps + Send + Sync,
    {
        self.load_from_read_inner(read, budget, shutdown).await
    }

    async fn load_from_read_inner<R>(
        &self,
        read: &R,
        budget: VectorMemoryAdmissionBudget,
        mut shutdown: Option<&mut watch::Receiver<bool>>,
    ) -> Result<VectorMemoryStoreLoadSummary, HelixDbError>
    where
        R: DbReadOps + Send + Sync,
    {
        let prefix = DataKey::Data {
            scope: self.scope,
            kind: DataKeyKind::Vector(VectorKey::MemoryPrefix(VectorMemoryPrefixKey::new(
                self.index_id,
            ))),
        }
        .to_bytes();
        let options = ScanOptions::default()
            .with_cache_blocks(false)
            .with_max_fetch_tasks(VECTOR_MEMORY_LOAD_MAX_FETCH_TASKS.max(1));
        let mut iter = read.scan_prefix_with_options(prefix, .., &options).await?;
        let mut loaded = 0usize;
        let mut estimated_bytes = 0u64;
        let mut completion = VectorMemoryStoreLoadCompletion::Complete;
        // Rows this load admits must never share an uncharged chunk.
        self.slab.seal();

        loop {
            let shutdown_requested = shutdown.as_ref().is_some_and(|rx| *rx.borrow());
            if shutdown_requested {
                completion = VectorMemoryStoreLoadCompletion::Shutdown;
                break;
            }

            let maybe_kv = if let Some(shutdown_rx) = shutdown.as_deref_mut() {
                tokio::select! {
                    biased;
                    changed = shutdown_rx.changed() => {
                        match changed {
                            Ok(()) => continue,
                            Err(_) => {
                                completion = VectorMemoryStoreLoadCompletion::Shutdown;
                                break;
                            }
                        }
                    }
                    next = iter.next() => next?,
                }
            } else {
                iter.next().await?
            };

            let Some(kv) = maybe_kv else {
                break;
            };

            let Some(logical_key) = self.scope.strip_key(&kv.key) else {
                return Err(HelixDbError::InvariantViolation(
                    "vector memory scan returned key outside data scope".to_string(),
                ));
            };

            let parsed = match VectorKey::parse_from_slice(logical_key) {
                Ok(parsed) => parsed,
                Err(error) => {
                    return Err(HelixDbError::InvariantViolation(format!(
                        "descriptor-bound vector cache hydration found malformed key: {error}"
                    )));
                }
            };
            let row = match parsed {
                VectorKey::UpperNeighbors(key) => Some(VectorMemoryHydrationRow::Neighbors {
                    layer: key.layer(),
                    node_id: key.node_id(),
                    value: kv.value,
                }),
                VectorKey::SimHash(key) => match decode_simhash(&kv.value) {
                    Ok(bits) => Some(VectorMemoryHydrationRow::SimHash {
                        node_id: key.node_id(),
                        value: SimHash::from_bits(bits),
                    }),
                    Err(error) => {
                        return Err(HelixDbError::InvariantViolation(format!(
                            "descriptor-bound vector cache hydration found malformed SimHash: {error}"
                        )));
                    }
                },
                VectorKey::UpperVector(key) => Some(VectorMemoryHydrationRow::Vector {
                    node_id: key.node_id(),
                    value: kv.value,
                }),
                VectorKey::IndexMetadata(_)
                | VectorKey::IndexPrefix(_)
                | VectorKey::TxnGuard(_)
                | VectorKey::Layer0Neighbors(_)
                | VectorKey::VectorPrefix(_)
                | VectorKey::Vector(_)
                | VectorKey::EntryCandidatePrefix(_)
                | VectorKey::EntryCandidateSorted(_)
                | VectorKey::EntryCandidateNode(_)
                | VectorKey::SimHashDirectoryPrefix(_)
                | VectorKey::SimHashDirectory(_)
                | VectorKey::MemoryPrefix(_)
                | VectorKey::L0Prefix(_)
                | VectorKey::ReverseEdgePrefix(_)
                | VectorKey::ReverseEdge(_) => None,
            };
            let Some(row) = row else {
                continue;
            };
            let Some(row_bytes) = self.admit(row, budget.remaining(estimated_bytes)) else {
                completion = VectorMemoryStoreLoadCompletion::BudgetExhausted;
                break;
            };
            let Some(candidate_total) = estimated_bytes.checked_add(row_bytes) else {
                return Err(HelixDbError::InvariantViolation(
                    "vector memory admission byte count overflowed".to_string(),
                ));
            };
            let Some(next_loaded) = loaded.checked_add(1) else {
                return Err(HelixDbError::InvariantViolation(
                    "vector memory admitted entry count overflowed".to_string(),
                ));
            };
            loaded = next_loaded;
            estimated_bytes = candidate_total;
        }

        self.slab.seal();
        self.estimated_bytes
            .store(estimated_bytes, Ordering::Relaxed);
        Ok(VectorMemoryStoreLoadSummary {
            loaded_entries: loaded,
            estimated_bytes,
            completion,
        })
    }
}

/// Upper bound on hash-index bytes per live entry of a map from `K` to `V`.
///
/// `hashbrown` stores a one-byte control word beside each `(K, V)` bucket,
/// fills at most 7/8 of its buckets, and doubles when full, so a table that has
/// just grown is 7/16 full. Charging 16/7 buckets per entry therefore covers
/// every table once it has outgrown its smallest sizes.
const fn hash_index_entry_bytes<K, V>() -> u64 {
    let bucket = core::mem::size_of::<(K, V)>() as u64 + 1;
    (bucket * 16).div_ceil(7)
}

/// Charge for one upper row of `value_len` bytes admitted into an empty
/// store: its index entry, its bytes, and the handle of the chunk it opens.
#[cfg(test)]
pub(crate) const fn isolated_upper_row_admission_bytes(value_len: u64) -> u64 {
    UPPER_NODE_INDEX_ENTRY_BYTES + SLAB_CHUNK_HANDLE_BYTES + value_len
}

/// One fully validated cache row held only until its admission decision.
enum VectorMemoryHydrationRow {
    Neighbors {
        layer: u16,
        node_id: NodeId,
        value: Bytes,
    },
    SimHash {
        node_id: NodeId,
        value: SimHash,
    },
    Vector {
        node_id: NodeId,
        value: Bytes,
    },
}

/// Which upper row of a node an operation addresses.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum UpperRowKind {
    /// The node's upper-layer vector row.
    Vector,
    /// The node's upper-neighbor row on this layer.
    Neighbors(u16),
}

/// Location of one row's bytes inside a [`VectorMemorySlab`].
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
struct SlabRow {
    chunk: u32,
    offset: u32,
    len: u32,
}

impl SlabRow {
    /// Location of a zero-length row, which never occupies a chunk.
    const EMPTY: Self = Self {
        chunk: 0,
        offset: 0,
        len: 0,
    };

    /// Byte range of this row inside its chunk.
    fn range(self) -> Range<usize> {
        // u32 -> usize is lossless on every supported target.
        let start = self.offset as usize;
        start..start + self.len as usize
    }
}

/// Upper rows resident for one node; an empty value is never stored.
#[derive(Debug)]
struct UpperNodeRows {
    vector: Option<SlabRow>,
    neighbors: UpperNeighborRows,
}

impl UpperNodeRows {
    fn is_empty(&self) -> bool {
        self.vector.is_none() && self.neighbors.is_empty()
    }

    /// Heap bytes inserting a `kind` row would add beyond this entry.
    fn index_growth_bytes(&self, kind: UpperRowKind) -> u64 {
        match kind {
            UpperRowKind::Vector => 0,
            UpperRowKind::Neighbors(layer) => self.neighbors.growth_bytes(layer),
        }
    }

    fn upsert(&mut self, kind: UpperRowKind, row: SlabRow) {
        match kind {
            UpperRowKind::Vector => self.vector = Some(row),
            UpperRowKind::Neighbors(layer) => self.neighbors.upsert(layer, row),
        }
    }
}

/// Upper-neighbor row locations of one node, inline for the common case of a
/// single upper layer.
#[derive(Debug)]
enum UpperNeighborRows {
    Empty,
    One(u16, SlabRow),
    /// Two or more rows, strictly ascending by layer.
    Many(Box<[(u16, SlabRow)]>),
}

impl UpperNeighborRows {
    fn is_empty(&self) -> bool {
        matches!(self, Self::Empty)
    }

    fn get(&self, layer: u16) -> Option<SlabRow> {
        match self {
            Self::Empty => None,
            Self::One(row_layer, row) => (*row_layer == layer).then_some(*row),
            Self::Many(rows) => rows
                .binary_search_by_key(&layer, |(row_layer, _)| *row_layer)
                .ok()
                .map(|position| rows[position].1),
        }
    }

    /// Heap bytes [`Self::upsert`] of `layer` would add.
    fn growth_bytes(&self, layer: u16) -> u64 {
        match self {
            Self::Empty => 0,
            Self::One(row_layer, _) if *row_layer == layer => 0,
            Self::One(..) => 2 * UPPER_LAYER_SLOT_BYTES,
            Self::Many(rows) => {
                match rows.binary_search_by_key(&layer, |(row_layer, _)| *row_layer) {
                    Ok(_) => 0,
                    Err(_) => UPPER_LAYER_SLOT_BYTES,
                }
            }
        }
    }

    fn upsert(&mut self, layer: u16, row: SlabRow) {
        *self = match core::mem::replace(self, Self::Empty) {
            Self::Empty => Self::One(layer, row),
            Self::One(row_layer, _) if row_layer == layer => Self::One(layer, row),
            Self::One(row_layer, existing) => {
                let mut rows = [(row_layer, existing), (layer, row)];
                rows.sort_unstable_by_key(|(row_layer, _)| *row_layer);
                Self::Many(Box::new(rows))
            }
            Self::Many(mut rows) => {
                match rows.binary_search_by_key(&layer, |(row_layer, _)| *row_layer) {
                    Ok(position) => {
                        rows[position].1 = row;
                        Self::Many(rows)
                    }
                    Err(position) => Self::Many(
                        rows[..position]
                            .iter()
                            .copied()
                            .chain([(layer, row)])
                            .chain(rows[position..].iter().copied())
                            .collect(),
                    ),
                }
            }
        };
    }

    fn remove(&mut self, layer: u16) {
        *self = match core::mem::replace(self, Self::Empty) {
            Self::One(row_layer, row) if row_layer != layer => Self::One(row_layer, row),
            Self::Empty | Self::One(..) => Self::Empty,
            Self::Many(rows) => {
                let kept: Vec<(u16, SlabRow)> = rows
                    .iter()
                    .copied()
                    .filter(|(row_layer, _)| *row_layer != layer)
                    .collect();
                match kept.as_slice() {
                    [(row_layer, row)] => Self::One(*row_layer, *row),
                    _ => Self::Many(kept.into_boxed_slice()),
                }
            }
        };
    }
}

/// Result of copying one row into the slab.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
struct SlabAppend {
    row: SlabRow,
    /// The row's length, plus [`SLAB_CHUNK_HANDLE_BYTES`] when it opened a
    /// chunk.
    charged: u64,
}

/// Append-only byte arena that owns the store's upper-row bytes.
///
/// Rows are copied into one open chunk. When the next row does not fit, the
/// open chunk is trimmed to its length, frozen into an immutable [`Bytes`],
/// and published once in [`SealedChunks`], which lookups read with plain
/// atomic loads. Rows still in the open chunk (only during an unpublished
/// load, or after fixture inserts) are copied out under its lock. Chunks
/// stay alive until the slab and every returned slice of them drop.
struct VectorMemorySlab {
    sealed: SealedChunks,
    open: parking_lot::Mutex<OpenChunk>,
}

impl Default for VectorMemorySlab {
    fn default() -> Self {
        Self {
            sealed: SealedChunks {
                buckets: std::array::from_fn(|_| OnceLock::new()),
            },
            open: parking_lot::Mutex::new(OpenChunk { id: 0, bytes: None }),
        }
    }
}

/// The chunk rows are appended to, and the id it takes when sealed.
struct OpenChunk {
    /// Id of the open chunk; ids below it are sealed or were skipped by a
    /// clear, so a released open chunk's id is never reused.
    id: u32,
    /// Open chunk bytes, never empty while present.
    bytes: Option<Vec<u8>>,
}

/// Lock-free, append-only table of sealed chunks.
///
/// Bucket `b` holds the `2^b` ids `2^b - 1 ..= 2^(b + 1) - 2`, so 33 buckets
/// cover every `u32` id. A bucket is allocated when its first chunk seals, so
/// slots never move and each is set once.
struct SealedChunks {
    buckets: [OnceLock<Box<[OnceLock<Bytes>]>>; u32::BITS as usize + 1],
}

impl SealedChunks {
    /// Bucket and slot of chunk `id`.
    fn position(id: u32) -> (usize, usize) {
        let ordinal = u64::from(id) + 1;
        let bucket = 63 - ordinal.leading_zeros();
        // Both values are below 2^32, so they fit usize on supported targets.
        (bucket as usize, (ordinal - (1 << bucket)) as usize)
    }

    fn get(&self, id: u32) -> Option<&Bytes> {
        let (bucket, slot) = Self::position(id);
        self.buckets[bucket].get()?[slot].get()
    }

    /// Publishes `chunk` under `id`; each id is published at most once.
    fn publish(&self, id: u32, chunk: Bytes) {
        let (bucket, slot) = Self::position(id);
        let slots = self.buckets[bucket]
            .get_or_init(|| (0..1usize << bucket).map(|_| OnceLock::new()).collect());
        assert!(
            slots[slot].set(chunk).is_ok(),
            "vector memory slab chunk {id} was sealed twice"
        );
    }
}

impl VectorMemorySlab {
    /// Returns the bytes at `row`, or `None` when its open chunk was released.
    fn read(&self, row: SlabRow) -> Option<Bytes> {
        if row.len == 0 {
            return Some(Bytes::new());
        }
        let Some(chunk) = self.sealed.get(row.chunk) else {
            // Sealing publishes and advances the open id under this lock, so
            // a row not in the open chunk now is sealed or was released.
            let open = self.open.lock();
            return match &open.bytes {
                Some(bytes) if open.id == row.chunk => {
                    Some(Bytes::copy_from_slice(&bytes[row.range()]))
                }
                _ => self
                    .sealed
                    .get(row.chunk)
                    .map(|chunk| chunk.slice(row.range())),
            };
        };
        Some(chunk.slice(row.range()))
    }

    /// Copies `bytes` into the open chunk, first sealing it and opening a new
    /// chunk of [`VECTOR_MEMORY_SLAB_CHUNK_BYTES`] (or the row's length, when
    /// longer) when it lacks room.
    ///
    /// Charges the row's length, plus [`SLAB_CHUNK_HANDLE_BYTES`] when it
    /// opens a chunk, and returns `None`, leaving the slab unchanged, when
    /// that charge exceeds `budget`. The open chunk's spare capacity is not
    /// charged: sealing frees it. Rows must fit `u32` lengths, which SlateDB
    /// enforces for every value.
    fn append(&self, bytes: &[u8], budget: VectorMemoryAdmissionBudget) -> Option<SlabAppend> {
        let len = u32::try_from(bytes.len()).expect("SlateDB values fit u32 lengths");
        if len == 0 {
            return Some(SlabAppend {
                row: SlabRow::EMPTY,
                charged: 0,
            });
        }
        let mut open = self.open.lock();
        let fits = open
            .bytes
            .as_ref()
            .is_some_and(|chunk| chunk.capacity() - chunk.len() >= bytes.len());
        let handle = if fits { 0 } else { SLAB_CHUNK_HANDLE_BYTES };
        let charged = u64::from(len) + handle;
        if !budget.admits(charged) {
            return None;
        }
        if !fits {
            self.seal_locked(&mut open);
        }
        let id = open.id;
        // A chunk holds one u32-length row or at most the chunk size, so
        // offsets fit u32.
        let chunk = open.bytes.get_or_insert_with(|| {
            Vec::with_capacity(VECTOR_MEMORY_SLAB_CHUNK_BYTES.max(bytes.len()))
        });
        let offset = u32::try_from(chunk.len()).expect("slab chunk offsets fit u32");
        chunk.extend_from_slice(bytes);
        Some(SlabAppend {
            row: SlabRow {
                chunk: id,
                offset,
                len,
            },
            charged,
        })
    }

    /// Seals the open chunk, if any.
    fn seal(&self) {
        self.seal_locked(&mut self.open.lock());
    }

    /// Publishes the open chunk under its id, trimmed to its length.
    ///
    /// A chunk with spare capacity is copied into an exact-size allocation
    /// and dropped, because shrinking in place may leave the spare bytes
    /// resident (mimalloc keeps a block that shrinks by less than half).
    fn seal_locked(&self, open: &mut OpenChunk) {
        let Some(chunk) = open.bytes.take() else {
            return;
        };
        let sealed = if chunk.len() == chunk.capacity() {
            Bytes::from(chunk)
        } else {
            Bytes::copy_from_slice(&chunk)
        };
        self.sealed.publish(open.id, sealed);
        open.id = open
            .id
            .checked_add(1)
            .expect("vector memory slab chunk ids fit u32");
    }

    /// Releases the open chunk and skips its id. Sealed chunks are released
    /// when the slab drops, which follows every production clear.
    fn clear(&self) {
        let mut open = self.open.lock();
        if open.bytes.take().is_some() {
            open.id = open
                .id
                .checked_add(1)
                .expect("vector memory slab chunk ids fit u32");
        }
    }
}

#[cfg(test)]
#[path = "../../../../tests/unit/vector/memory_store.rs"]
mod contract_tests;

#[cfg(test)]
#[path = "store_tests.rs"]
mod oracle_tests;

#[cfg(test)]
mod tests;
