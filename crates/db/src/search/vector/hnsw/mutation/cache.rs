//! The operation cache one graph mutation reads and stages through: decoded
//! items, SimHashes, neighbor rows, and the traversal buffers it lends out.

use std::cmp::Reverse;
use std::collections::{BTreeSet, BinaryHeap};
use std::sync::Arc;

use crate::encoding::v2::values::indexes::vector::encoded_layer0_neighbors_len;
use crate::encoding::v2::values::indexes::vector::neighbors::encoded_upper_neighbors_len;
use crate::encoding::NodeId;
use crate::error::HelixDbError;
use crate::search::vector::distance::Distance;
use crate::search::vector::hnsw::model::Candidate;
use crate::search::vector::hnsw::neighbor_set::{NeighborDegreeLimit, NeighborDegreeLimits};
use crate::search::vector::item::Item;
use crate::search::vector::result::VectorEntityId;

use super::neighbor_row::{CachedNeighbor, HnswLayer, NeighborRowId, NeighborRowValue};
use super::presearch::{BeamDistances, SharedGraph, SharedGraphAccess, SharedRow};
use super::recency::{CacheSequence, RecencyMap, Touched};
use super::session::{
    VectorBuildSessionStats, VECTOR_BUILD_SESSION_ITEM_OVERHEAD_BYTES,
    VECTOR_BUILD_SESSION_NEIGHBOR_OVERHEAD_BYTES,
};
use super::MutationDegreeLimits;

/// Entries any one scratch buffer may hold capacity for between mutations.
///
/// [`MutationScratch`] is not charged to a session's byte budget: a session
/// keeps one, empties it after every mutation, and drops any buffer a
/// mutation grew past this bound.
pub(super) const MUTATION_SCRATCH_RETAINED_CAPACITY: usize = 1 << 14;

/// Items one batched lookup found, reused across lookups.
///
/// [`VectorIndex::get_items_for_layer_cached_batch`] clears and refills it,
/// so `found` holds one entry per requested node, in request order: its item,
/// or none when it has no item at the layer. A caller pairs a node with its
/// item by position. That is deliberate: the lookup runs per scored node, and
/// a map keyed by node would be filled, probed, and cleared for every one.
///
/// [`VectorIndex::get_items_for_layer_cached_batch`]: crate::search::vector::hnsw::index::VectorIndex::get_items_for_layer_cached_batch
#[derive(Debug)]
pub(in crate::search::vector) struct ItemBatch<D: Distance> {
    pub(in crate::search::vector::hnsw) found: Vec<Option<Arc<Item<'static, D>>>>,
    /// Unique cache misses of the current lookup, in request order.
    pub(in crate::search::vector::hnsw) missing: Vec<NodeId>,
    pub(in crate::search::vector::hnsw) seen_missing: foldhash::HashSet<NodeId>,
    /// Items the current lookup read for its cache misses.
    pub(in crate::search::vector::hnsw) loaded: foldhash::HashMap<NodeId, Arc<Item<'static, D>>>,
}

impl<D: Distance> Default for ItemBatch<D> {
    fn default() -> Self {
        Self {
            found: Vec::new(),
            missing: Vec::new(),
            seen_missing: foldhash::HashSet::default(),
            loaded: foldhash::HashMap::default(),
        }
    }
}

impl<D: Distance> ItemBatch<D> {
    /// Empties the batch, keeping its capacity.
    pub(in crate::search::vector::hnsw) fn clear(&mut self) {
        self.found.clear();
        self.missing.clear();
        self.seen_missing.clear();
        self.loaded.clear();
    }

    /// Returns whether no requested node has an item.
    pub(in crate::search::vector) fn is_empty(&self) -> bool {
        self.found.iter().all(Option::is_none)
    }
}

/// Buffers one graph mutation reuses across its layers, expansions, and
/// links instead of allocating them per step.
///
/// Contents are meaningless between uses: every user clears a buffer before
/// filling it, and two users never hold the same buffer at once. Searches,
/// selection, and linking borrow it from [`VectorIndex::insert_hnsw`] or
/// [`VectorIndex::stage_delete_with_metadata`], which take it from the
/// mutation cache. Mutation futures await storage while holding it, so it
/// is plain owned state rather than an arena.
///
/// [`VectorIndex::insert_hnsw`]: crate::search::vector::hnsw::index::VectorIndex::insert_hnsw
/// [`VectorIndex::stage_delete_with_metadata`]: crate::search::vector::hnsw::index::VectorIndex::stage_delete_with_metadata
#[derive(Debug)]
pub(in crate::search::vector) struct MutationScratch<D: Distance> {
    /// Nodes one traversal visited.
    pub(super) visited: foldhash::HashSet<NodeId>,
    /// Beam candidates still to expand, nearest first.
    pub(super) beam: BinaryHeap<Reverse<Candidate>>,
    /// The beam's best candidates, farthest first.
    pub(super) nearest: BinaryHeap<Candidate>,
    /// Unvisited neighbors of one expansion, or the nodes one link hydrates,
    /// or one relink's new copies and then its reverse neighbors.
    pub(super) frontier: Vec<NodeId>,
    /// Neighbors one expansion admitted, with their distances.
    pub(super) admitted: Vec<(NodeId, f32)>,
    /// Admitted neighbors ranked for layer-0 prefetch.
    pub(super) prefetch_ranked: Vec<(NodeId, f32)>,
    /// Layer-0 rows one expansion prefetches.
    pub(super) prefetch: Vec<NodeId>,
    /// Items one lookup found.
    pub(super) items: ItemBatch<D>,
    /// The neighbor row one link or relink edits.
    pub(super) neighbors: Vec<NodeId>,
    /// Selection candidates, or one relink's current neighbors.
    pub(super) node_ids: Vec<NodeId>,
    /// Distance-ranked candidates of one selection.
    pub(super) ranked: Vec<Candidate>,
    /// Distance-ranked candidates of one link's pruning, each with its
    /// position among the row's neighbors.
    pub(super) link_ranked: Vec<(Candidate, usize)>,
    /// Neighbors one link's pruning unlinks.
    pub(super) rejected: Vec<NodeId>,
    /// Items one relink selection scores.
    pub(super) scored: foldhash::HashMap<NodeId, Arc<Item<'static, D>>>,
    /// Frontier nodes one expansion must score itself.
    pub(super) unscored: Vec<NodeId>,
    /// What this mutation's beams do with their distances.
    pub(super) beam_distances: BeamDistances,
}

impl<D: Distance> Default for MutationScratch<D> {
    fn default() -> Self {
        Self {
            visited: foldhash::HashSet::default(),
            beam: BinaryHeap::new(),
            nearest: BinaryHeap::new(),
            frontier: Vec::new(),
            admitted: Vec::new(),
            prefetch_ranked: Vec::new(),
            prefetch: Vec::new(),
            items: ItemBatch::default(),
            neighbors: Vec::new(),
            node_ids: Vec::new(),
            ranked: Vec::new(),
            link_ranked: Vec::new(),
            rejected: Vec::new(),
            scored: foldhash::HashMap::default(),
            unscored: Vec::new(),
            beam_distances: BeamDistances::Compute,
        }
    }
}

impl<D: Distance> MutationScratch<D> {
    /// Empties every buffer, so no item outlives the mutation that loaded it,
    /// and releases each buffer that holds capacity for more than
    /// [`MUTATION_SCRATCH_RETAINED_CAPACITY`] entries, so one unusually wide
    /// traversal cannot pin its memory for a session's lifetime.
    ///
    /// Buffers within the bound keep their capacity for the next mutation.
    pub(super) fn settle(&mut self) {
        macro_rules! settle {
            ($($buffer:expr),+ $(,)?) => {$(
                if $buffer.capacity() > MUTATION_SCRATCH_RETAINED_CAPACITY {
                    *$buffer = Default::default();
                } else {
                    $buffer.clear();
                }
            )+};
        }
        // Exhaustive, so a buffer added later cannot be left holding items.
        let Self {
            visited,
            beam,
            nearest,
            frontier,
            admitted,
            prefetch_ranked,
            prefetch,
            items:
                ItemBatch {
                    found,
                    missing,
                    seen_missing,
                    loaded,
                },
            neighbors,
            node_ids,
            ranked,
            link_ranked,
            rejected,
            scored,
            unscored,
            beam_distances,
        } = self;
        *beam_distances = BeamDistances::Compute;
        settle!(
            visited,
            beam,
            nearest,
            frontier,
            admitted,
            prefetch_ranked,
            prefetch,
            found,
            missing,
            seen_missing,
            loaded,
            neighbors,
            node_ids,
            ranked,
            link_ranked,
            rejected,
            scored,
            unscored,
        );
    }
}

/// One decoded item or negative lookup retained with global session recency.
#[derive(Debug, Clone)]
pub(super) struct CachedItem<D: Distance> {
    pub(super) value: Option<Arc<Item<'static, D>>>,
    pub(super) payload_bytes: usize,
    pub(super) last_touch: CacheSequence,
}

/// One SimHash or negative lookup retained with global session recency.
#[derive(Debug, Clone, Copy)]
pub(super) struct CachedSimHash {
    pub(super) value: Option<crate::search::vector::simhash::SimHash>,
    pub(super) last_touch: CacheSequence,
}

/// Proof that one row was allocated fresh in the current mutation session.
///
/// The field and constructor remain private to this module, so ordinary staging
/// cannot manufacture an absent original value for an unloaded existing row.
pub(in crate::search::vector) struct NewNeighborRowProof {
    row: NeighborRowId,
}

impl<D: Distance> Touched for CachedItem<D> {
    fn last_touch(&self) -> CacheSequence {
        self.last_touch
    }

    fn set_last_touch(&mut self, touch: CacheSequence) {
        self.last_touch = touch;
    }
}

impl Touched for CachedSimHash {
    fn last_touch(&self) -> CacheSequence {
        self.last_touch
    }

    fn set_last_touch(&mut self, touch: CacheSequence) {
        self.last_touch = touch;
    }
}

/// Operation-local canonical neighbor and item state for one HNSW mutation.
///
/// The cache validates layer limits once, retains the first pre-mutation
/// snapshot for linear reverse-edge differences, and never changes persisted
/// row codecs. Dirty entries are encoded only at the existing flush boundary.
#[derive(Debug)]
pub(in crate::search::vector) struct MutationOpCache<D: Distance> {
    pub(super) neighbor_rows: RecencyMap<NeighborRowId, CachedNeighbor>,
    /// Dirty rows by recency. Flushing a row changes its state but keeps its
    /// recency, so this stays an ordered set rather than an append order.
    pub(super) dirty_neighbor_recency: BTreeSet<(CacheSequence, NeighborRowId)>,
    pub(super) items: RecencyMap<(u16, NodeId), CachedItem<D>>,
    pub(super) simhashes: RecencyMap<NodeId, CachedSimHash>,
    pub(super) retained_payload_bytes: usize,
    pub(super) degree_limits: NeighborDegreeLimits,
    pub(super) next_touch: CacheSequence,
    pub(super) stats: VectorBuildSessionStats,
    /// Rows whose logical value changed during the current entity.
    entity_changed_neighbors: BTreeSet<NeighborRowId>,
    /// Highest layer ever installed in `items`; bounds targeted invalidation.
    pub(super) max_item_layer: u16,
    /// Highest layer ever installed in `neighbor_rows`; bounds targeted invalidation.
    pub(super) max_neighbor_layer: u16,
    /// Traversal buffers lent to one mutation at a time. A session moves its
    /// one scratch set into the cache it lends out, so caches at rest in a
    /// session hold none.
    pub(super) scratch: MutationScratch<D>,
    /// Graph state beyond this cache while an attempt pre-searches.
    pub(super) shared: SharedGraphAccess<D>,
}

impl<D: Distance> Default for MutationOpCache<D> {
    fn default() -> Self {
        Self::with_degree_limits(usize::MAX, usize::MAX)
            .expect("maximum test compatibility degree limits are non-zero")
    }
}

impl<D: Distance> MutationOpCache<D> {
    /// Creates an operation-local cache with validated final layer degrees.
    pub(in crate::search::vector) fn with_degree_limits(
        layer0: usize,
        upper: usize,
    ) -> Result<Self, HelixDbError> {
        Ok(Self {
            neighbor_rows: RecencyMap::default(),
            dirty_neighbor_recency: BTreeSet::new(),
            items: RecencyMap::default(),
            simhashes: RecencyMap::default(),
            retained_payload_bytes: 0,
            degree_limits: NeighborDegreeLimits::try_new(layer0, upper)
                .map_err(|error| HelixDbError::InvariantViolation(error.to_string()))?,
            next_touch: CacheSequence::initial(),
            stats: VectorBuildSessionStats::default(),
            entity_changed_neighbors: BTreeSet::new(),
            max_item_layer: 0,
            max_neighbor_layer: 0,
            scratch: MutationScratch::default(),
            shared: SharedGraphAccess::None,
        })
    }

    /// Starts one entity boundary for explicit Serializable Snapshot read intent.
    pub(in crate::search::vector) fn begin_entity(&mut self) {
        self.entity_changed_neighbors.clear();
    }

    /// Records that one canonical row changed logically during this entity.
    pub(in crate::search::vector) fn record_neighbor_change(&mut self, row: NeighborRowId) {
        self.entity_changed_neighbors.insert(row);
    }

    /// Finishes one entity and returns every canonical row that changed.
    pub(in crate::search::vector) fn finish_entity_changes(&mut self) -> BTreeSet<NeighborRowId> {
        core::mem::take(&mut self.entity_changed_neighbors)
    }

    fn replace_retained_payload(
        &mut self,
        previous: usize,
        next: usize,
    ) -> Result<(), HelixDbError> {
        let Some(retained_payload_bytes) = self
            .retained_payload_bytes
            .checked_sub(previous)
            .and_then(|remaining| remaining.checked_add(next))
        else {
            return Err(HelixDbError::InvariantViolation(
                "vector mutation cache payload accounting overflowed".to_string(),
            ));
        };
        self.retained_payload_bytes = retained_payload_bytes;
        self.stats.max_retained_payload_bytes = self
            .stats
            .max_retained_payload_bytes
            .max(u64::try_from(retained_payload_bytes).unwrap_or(u64::MAX));
        #[cfg(feature = "bench-internals")]
        crate::bench_internals::vector::telemetry::observe_retained_payload(
            u64::try_from(retained_payload_bytes).unwrap_or(u64::MAX),
        );
        Ok(())
    }

    pub(in crate::search::vector) fn degree_limit(&self, layer: u16) -> NeighborDegreeLimit {
        self.degree_limits.for_layer(layer)
    }

    /// Returns the node-row identity used by the current node-only HNSW core.
    pub(in crate::search::vector) const fn node_row_id(
        layer: u16,
        node_id: NodeId,
    ) -> NeighborRowId {
        NeighborRowId::new(
            HnswLayer::from_deployed(layer),
            VectorEntityId::Node(node_id),
        )
    }

    /// Returns the current state for a previously loaded row.
    pub(in crate::search::vector) fn neighbor(
        &self,
        row: NeighborRowId,
    ) -> Option<&CachedNeighbor> {
        self.neighbor_rows.get(&row)
    }

    /// Returns and touches one authoritative neighbor row.
    pub(in crate::search::vector) fn touched_neighbor(
        &mut self,
        row: NeighborRowId,
    ) -> Option<&CachedNeighbor> {
        let Some((last_touch, dirty)) = self
            .neighbor_rows
            .get(&row)
            .map(|cached| (cached.last_touch(), cached.is_dirty()))
        else {
            self.stats.neighbor_misses = self.stats.neighbor_misses.saturating_add(1);
            return None;
        };
        self.stats.neighbor_hits = self.stats.neighbor_hits.saturating_add(1);
        let touch = self.take_touch();
        if dirty {
            assert!(
                self.dirty_neighbor_recency.remove(&(last_touch, row)),
                "dirty vector neighbor retains one recency entry"
            );
            assert!(
                self.dirty_neighbor_recency.insert((touch, row)),
                "vector neighbor recency is unique"
            );
        }
        self.neighbor_rows.touch(row, touch)
    }

    /// Returns whether a row is loaded, independently of whether it exists.
    pub(in crate::search::vector) fn contains_neighbor(&self, row: NeighborRowId) -> bool {
        self.neighbor_rows.contains_key(&row)
    }

    /// Returns whether a read of `row` needs no storage: it is loaded, or the
    /// shared graph serves it.
    pub(in crate::search::vector) fn serves_neighbor(&self, row: NeighborRowId) -> bool {
        self.contains_neighbor(row)
            || match &self.shared {
                SharedGraphAccess::None => false,
                SharedGraphAccess::Worker(graph) => graph.holds_neighbors(row),
                SharedGraphAccess::Planner {
                    graph,
                    changed_rows,
                } => !changed_rows.contains(&row) && graph.holds_neighbors(row),
            }
    }

    /// Returns where the shared graph serves an unloaded `row`.
    pub(super) fn shared_row(&self, row: NeighborRowId) -> SharedRow<'_> {
        match &self.shared {
            SharedGraphAccess::None => SharedRow::Absent,
            SharedGraphAccess::Worker(graph) => graph
                .neighbors(row)
                .map_or(SharedRow::Absent, SharedRow::Borrowed),
            SharedGraphAccess::Planner {
                graph,
                changed_rows,
            } => match graph.neighbors(row) {
                Some(value) if !changed_rows.contains(&row) => SharedRow::Loaded(value.clone()),
                Some(_) | None => SharedRow::Absent,
            },
        }
    }

    /// Creates a worker's private overlay of `graph`.
    pub(super) fn shared_overlay(limits: MutationDegreeLimits, graph: Arc<SharedGraph<D>>) -> Self {
        let mut overlay = Self::with_degree_limits(limits.layer0.get(), limits.upper.get())
            .expect("validated degree limits build a cache");
        overlay.shared = SharedGraphAccess::Worker(graph);
        overlay
    }

    /// Lets go of the shared graph, so its session can settle it.
    pub(super) fn release_shared_graph(&mut self) {
        self.shared = SharedGraphAccess::None;
    }

    /// Evicts until payload and per-entry bookkeeping fit in `max_bytes`, as
    /// the session charges them, so entries without payload count too.
    ///
    /// Only for an overlay, which holds no dirty row and no SimHash.
    pub(super) fn bound_retained(&mut self, max_bytes: usize) {
        while self.retained_payload_bytes
            + self.item_count() * VECTOR_BUILD_SESSION_ITEM_OVERHEAD_BYTES
            + self.neighbor_count() * VECTOR_BUILD_SESSION_NEIGHBOR_OVERHEAD_BYTES
            > max_bytes
        {
            if self.evict_oldest_item() {
                continue;
            }
            let Some((_, row)) = self.neighbor_rows.oldest() else {
                return;
            };
            self.remove_neighbor(row);
        }
    }

    /// Returns the current neighbors of a loaded row, none when it is absent.
    ///
    /// # Panics
    ///
    /// When `row` is not loaded: callers read only a row they just loaded.
    pub(super) fn current_neighbors(&self, row: NeighborRowId) -> &[NodeId] {
        match self
            .neighbor_rows
            .get(&row)
            .expect("a loaded vector neighbor row stays cached until the cache next changes")
            .current()
        {
            NeighborRowValue::KnownAbsent => &[],
            NeighborRowValue::Present(neighbors) => neighbors.as_slice(),
        }
    }

    /// Returns whether the loaded row's baseline links `target`: the value
    /// the transaction holds for it until its next flush, whose locators the
    /// transaction therefore holds too.
    ///
    /// The locator of such a link belongs to the row's pending transition.
    /// An unloaded row reports `false`.
    pub(in crate::search::vector) fn baseline_links(
        &self,
        row: NeighborRowId,
        target: NodeId,
    ) -> bool {
        self.neighbor_rows.get(&row).is_some_and(|cached| {
            matches!(
                cached.original().unwrap_or(cached.current()),
                NeighborRowValue::Present(neighbors) if neighbors.contains(target)
            )
        })
    }

    /// Installs one storage-proven row unless staging already owns it.
    pub(in crate::search::vector) fn install_loaded_neighbor(
        &mut self,
        row: NeighborRowId,
        value: NeighborRowValue,
    ) -> bool {
        if self.neighbor_rows.contains_key(&row) {
            return false;
        }
        let touch = self.take_touch();
        let cached = CachedNeighbor::clean(value, touch);
        let payload_bytes =
            retained_neighbor_payload_bytes(row.layer.number(), cached.current(), None)
                .expect("validated vector neighbor cache state has measurable payload");
        self.replace_retained_payload(0, payload_bytes)
            .expect("bounded vector neighbor cache payload cannot overflow");
        assert!(self.neighbor_rows.insert(row, cached).is_none());
        self.max_neighbor_layer = self.max_neighbor_layer.max(row.layer.number());
        true
    }

    /// Stages a row that must already have storage-proven cache state.
    pub(in crate::search::vector) fn stage_loaded_neighbor(
        &mut self,
        row: NeighborRowId,
        value: NeighborRowValue,
    ) -> Result<(), HelixDbError> {
        let touch = self.take_touch();
        let Some(previous) = self.neighbor_rows.get(&row) else {
            return Err(HelixDbError::InvariantViolation(
                "cannot stage an unloaded vector neighbor row without new-row proof".to_string(),
            ));
        };
        let (last_touch, dirty) = (previous.last_touch(), previous.is_dirty());
        let layer = row.layer.number();
        let previous_payload =
            retained_neighbor_payload_bytes(layer, previous.current(), previous.original())?;
        // Staging keeps a dirty row's original and makes a clean row's
        // current value its original.
        let staged_original = previous.original().unwrap_or(previous.current());
        let staged_payload = retained_neighbor_payload_bytes(layer, &value, Some(staged_original))?;
        if previous.current() != &value {
            self.entity_changed_neighbors.insert(row);
        }
        self.replace_retained_payload(previous_payload, staged_payload)?;
        if dirty {
            assert!(
                self.dirty_neighbor_recency.remove(&(last_touch, row)),
                "dirty vector neighbor retains one recency entry"
            );
        }
        assert!(
            self.dirty_neighbor_recency.insert((touch, row)),
            "vector neighbor recency is unique"
        );
        self.neighbor_rows
            .modify(&row, |cached| cached.stage(value, touch));
        Ok(())
    }

    /// Removes `target` from a loaded row, staging the row only when it links
    /// `target`, and returns whether it did.
    ///
    /// Removing a member keeps the row canonical, so the reduced set is staged
    /// without the copy and validation
    /// [`VectorIndex::stage_neighbors_for_mutation`] applies to algorithm
    /// output.
    ///
    /// # Panics
    ///
    /// When `row` is not loaded, as [`Self::current_neighbors`] does.
    ///
    /// [`VectorIndex::stage_neighbors_for_mutation`]: crate::search::vector::hnsw::index::VectorIndex::stage_neighbors_for_mutation
    pub(super) fn unlink_loaded_neighbor(
        &mut self,
        row: NeighborRowId,
        target: NodeId,
    ) -> Result<bool, HelixDbError> {
        let NeighborRowValue::Present(neighbors) = self
            .neighbor(row)
            .expect("a vector neighbor row is loaded before a link leaves it")
            .current()
        else {
            return Ok(false);
        };
        let Some(remaining) = neighbors.without(target) else {
            return Ok(false);
        };
        self.stage_loaded_neighbor(row, NeighborRowValue::Present(remaining))?;
        Ok(true)
    }

    /// Issues the unforgeable token used only after allocating a fresh row.
    pub(in crate::search::vector) fn prove_new_neighbor_row(
        &self,
        row: NeighborRowId,
    ) -> Result<NewNeighborRowProof, HelixDbError> {
        if self.neighbor_rows.contains_key(&row) {
            return Err(HelixDbError::InvariantViolation(
                "cannot prove an already loaded vector neighbor row is new".to_string(),
            ));
        }
        Ok(NewNeighborRowProof { row })
    }

    /// Stages a freshly allocated row with a proven absent original value.
    pub(in crate::search::vector) fn stage_new_neighbor(
        &mut self,
        proof: NewNeighborRowProof,
        value: NeighborRowValue,
    ) {
        self.record_neighbor_change(proof.row);
        let touch = self.take_touch();
        let mut cached = CachedNeighbor::clean(NeighborRowValue::KnownAbsent, touch);
        cached.stage(value, touch);
        let payload_bytes = retained_neighbor_payload_bytes(
            proof.row.layer.number(),
            cached.current(),
            cached.original(),
        )
        .expect("validated new vector neighbor cache state has measurable payload");
        self.replace_retained_payload(0, payload_bytes)
            .expect("bounded vector neighbor cache payload cannot overflow");
        assert!(self.neighbor_rows.insert(proof.row, cached).is_none());
        self.max_neighbor_layer = self.max_neighbor_layer.max(proof.row.layer.number());
        assert!(
            self.dirty_neighbor_recency.insert((touch, proof.row)),
            "vector neighbor recency is unique"
        );
    }

    /// Removes one row after clean eviction or a successful evicting flush.
    pub(in crate::search::vector) fn remove_neighbor(
        &mut self,
        row: NeighborRowId,
    ) -> Option<CachedNeighbor> {
        let removed = self.neighbor_rows.remove(&row)?;
        let payload_bytes = retained_neighbor_payload_bytes(
            row.layer.number(),
            removed.current(),
            removed.original(),
        )
        .expect("validated vector neighbor cache state has measurable payload");
        self.replace_retained_payload(payload_bytes, 0)
            .expect("retained vector neighbor payload covers every cached row");
        if removed.is_dirty() {
            assert!(
                self.dirty_neighbor_recency
                    .remove(&(removed.last_touch(), row)),
                "dirty vector neighbor retains one recency entry"
            );
        }
        Some(removed)
    }

    /// Marks one successfully flushed row clean while preserving global recency.
    pub(in crate::search::vector) fn mark_neighbor_flushed(&mut self, row: NeighborRowId) {
        let Some(previous) = self
            .neighbor_rows
            .get(&row)
            .filter(|cached| cached.is_dirty())
        else {
            return;
        };
        let last_touch = previous.last_touch();
        let layer = row.layer.number();
        let previous_payload =
            retained_neighbor_payload_bytes(layer, previous.current(), previous.original())
                .expect("validated dirty vector neighbor has measurable payload");
        // A flushed row retains only its current value.
        let flushed_payload = retained_neighbor_payload_bytes(layer, previous.current(), None)
            .expect("validated flushed vector neighbor has measurable payload");
        self.replace_retained_payload(previous_payload, flushed_payload)
            .expect("flushing a vector neighbor cannot overflow cache payload");
        assert!(
            self.dirty_neighbor_recency.remove(&(last_touch, row)),
            "dirty vector neighbor retains one recency entry"
        );
        self.neighbor_rows
            .modify(&row, CachedNeighbor::mark_flushed);
    }

    /// Removes every layer-specific neighbor state for one entity.
    ///
    /// Rows are addressed directly for every layer up to the highest one ever
    /// installed, so the cost is independent of the cache size. Both entity
    /// identities sharing the local ID are removed, matching the storage-ID
    /// equality this method has always used.
    pub(in crate::search::vector) fn invalidate_neighbors(&mut self, node_id: NodeId) {
        for layer in 0..=self.max_neighbor_layer {
            for entity in [VectorEntityId::Node(node_id), VectorEntityId::Edge(node_id)] {
                let row = NeighborRowId::new(HnswLayer::from_deployed(layer), entity);
                if self.neighbor_rows.contains_key(&row) {
                    self.entity_changed_neighbors.remove(&row);
                    self.remove_neighbor(row);
                }
            }
        }
    }

    pub(in crate::search::vector) fn neighbor_count(&self) -> usize {
        self.neighbor_rows.len()
    }

    /// Returns and touches one decoded item or negative lookup.
    pub(in crate::search::vector) fn item(
        &mut self,
        layer: u16,
        node_id: NodeId,
    ) -> Option<Option<Arc<Item<'static, D>>>> {
        let key = (layer, node_id);
        if !self.items.contains_key(&key) {
            if let Some(shared) = self.shared_item(layer, node_id) {
                return Some(Some(shared));
            }
            self.stats.item_misses = self.stats.item_misses.saturating_add(1);
            return None;
        }
        self.stats.item_hits = self.stats.item_hits.saturating_add(1);
        let touch = self.take_touch();
        self.items
            .touch(key, touch)
            .map(|cached| cached.value.clone())
    }

    fn shared_item(&self, layer: u16, node_id: NodeId) -> Option<Arc<Item<'static, D>>> {
        let graph = match &self.shared {
            SharedGraphAccess::None => return None,
            SharedGraphAccess::Planner { graph, .. } | SharedGraphAccess::Worker(graph) => graph,
        };
        graph
            .item(layer, node_id)
            .map(|item| Arc::clone(&item.value))
    }

    pub(in crate::search::vector) fn put_item(
        &mut self,
        layer: u16,
        node_id: NodeId,
        value: Option<Arc<Item<'static, D>>>,
        payload_bytes: usize,
    ) {
        let previous_payload = self
            .items
            .get(&(layer, node_id))
            .map_or(0, |cached| cached.payload_bytes);
        self.replace_retained_payload(previous_payload, payload_bytes)
            .expect("bounded vector item cache payload cannot overflow");
        let touch = self.take_touch();
        self.max_item_layer = self.max_item_layer.max(layer);
        self.items.insert(
            (layer, node_id),
            CachedItem {
                value,
                payload_bytes,
                last_touch: touch,
            },
        );
    }

    /// Removes every layer-specific item state for one entity.
    ///
    /// Items are addressed directly for every layer up to the highest one ever
    /// installed, so the cost is independent of the cache size.
    pub(in crate::search::vector) fn invalidate_items(&mut self, node_id: NodeId) {
        for layer in 0..=self.max_item_layer {
            self.remove_item(layer, node_id);
        }
    }

    pub(in crate::search::vector) fn remove_item(&mut self, layer: u16, node_id: NodeId) {
        let Some(removed) = self.items.remove(&(layer, node_id)) else {
            return;
        };
        self.replace_retained_payload(removed.payload_bytes, 0)
            .expect("retained vector item payload covers every cached item");
    }

    pub(in crate::search::vector) fn item_count(&self) -> usize {
        self.items.len()
    }

    /// Reports a retained negative lookup without changing its recency.
    #[cfg(test)]
    pub(in crate::search::vector) fn item_is_known_absent(
        &self,
        layer: u16,
        node_id: NodeId,
    ) -> bool {
        self.items
            .get(&(layer, node_id))
            .is_some_and(|cached| cached.value.is_none())
    }

    /// Evicts the deterministic least-recently-used item in this namespace.
    pub(in crate::search::vector) fn evict_oldest_item(&mut self) -> bool {
        let Some((_, (layer, node_id))) = self.items.oldest() else {
            return false;
        };
        self.remove_item(layer, node_id);
        self.stats.item_evictions = self.stats.item_evictions.saturating_add(1);
        true
    }

    /// Returns and touches one SimHash or negative lookup.
    pub(in crate::search::vector) fn simhash(
        &mut self,
        node_id: NodeId,
    ) -> Option<Option<crate::search::vector::simhash::SimHash>> {
        if !self.simhashes.contains_key(&node_id) {
            self.stats.simhash_misses = self.stats.simhash_misses.saturating_add(1);
            return None;
        }
        self.stats.simhash_hits = self.stats.simhash_hits.saturating_add(1);
        let touch = self.take_touch();
        self.simhashes
            .touch(node_id, touch)
            .map(|cached| cached.value)
    }

    pub(in crate::search::vector) fn put_simhash(
        &mut self,
        node_id: NodeId,
        value: Option<crate::search::vector::simhash::SimHash>,
    ) {
        let previous_payload = self
            .simhashes
            .get(&node_id)
            .map_or(0, |cached| simhash_payload_bytes(cached.value));
        let payload_bytes = simhash_payload_bytes(value);
        self.replace_retained_payload(previous_payload, payload_bytes)
            .expect("bounded vector SimHash cache payload cannot overflow");
        let touch = self.take_touch();
        self.simhashes.insert(
            node_id,
            CachedSimHash {
                value,
                last_touch: touch,
            },
        );
    }

    /// Invalidates one SimHash or negative lookup after mutation.
    pub(in crate::search::vector) fn invalidate_simhash(&mut self, node_id: NodeId) {
        let Some(removed) = self.simhashes.remove(&node_id) else {
            return;
        };
        self.replace_retained_payload(simhash_payload_bytes(removed.value), 0)
            .expect("retained vector SimHash payload covers every cached value");
    }

    pub(in crate::search::vector) fn simhash_count(&self) -> usize {
        self.simhashes.len()
    }

    /// Returns retained decoded payload bytes for this namespace.
    #[cfg(test)]
    fn retained_payload_bytes(&self) -> Result<usize, HelixDbError> {
        Ok(self.retained_payload_bytes)
    }

    pub(in crate::search::vector) fn oldest_dirty_neighbor(&self) -> Option<NeighborRowId> {
        self.dirty_neighbor_recency.first().map(|(_, row)| *row)
    }

    /// Allocates the next recency value.
    ///
    /// # Panics
    ///
    /// When the sequence is exhausted, which takes 2^64 touches in one
    /// session.
    fn take_touch(&mut self) -> CacheSequence {
        let current = self.next_touch;
        self.next_touch = CacheSequence(
            current
                .0
                .checked_add(1)
                .expect("a vector build session takes fewer than 2^64 cache touches"),
        );
        current
    }
}

/// Returns the encoded length of a row value, computed from its canonical
/// neighbor count rather than by encoding it.
fn neighbor_payload_bytes(layer: u16, value: &NeighborRowValue) -> Result<usize, HelixDbError> {
    let NeighborRowValue::Present(neighbors) = value else {
        return Ok(0);
    };
    let count = neighbors.as_slice().len();
    if layer == 0 {
        return Ok(encoded_layer0_neighbors_len(count));
    }
    encoded_upper_neighbors_len(count).map_err(HelixDbError::from)
}

/// Returns the payload one cached row of `layer` retains: its current value,
/// plus its original while a write is pending.
fn retained_neighbor_payload_bytes(
    layer: u16,
    current: &NeighborRowValue,
    original: Option<&NeighborRowValue>,
) -> Result<usize, HelixDbError> {
    let current = neighbor_payload_bytes(layer, current)?;
    let original = original
        .map(|value| neighbor_payload_bytes(layer, value))
        .transpose()?
        .unwrap_or(0);
    let Some(payload_bytes) = current.checked_add(original) else {
        return Err(HelixDbError::InvariantViolation(
            "vector build neighbor-cache payload accounting overflowed".to_string(),
        ));
    };
    Ok(payload_bytes)
}

const fn simhash_payload_bytes(value: Option<crate::search::vector::simhash::SimHash>) -> usize {
    if value.is_some() {
        core::mem::size_of::<u64>()
    } else {
        0
    }
}

#[cfg(test)]
#[path = "cache_tests.rs"]
mod tests;
