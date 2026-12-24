//! The build session a lifecycle driver plans entities through: per-namespace
//! operation caches under one byte budget, global eviction, and the journal
//! that admits or discards each planned entity.

use std::collections::{BTreeMap, BTreeSet, HashMap};
use std::num::NonZeroU64;
use std::sync::Arc;

use crate::encoding::NodeId;
use crate::error::HelixDbError;
use crate::search::vector::distance::Distance;
use crate::search::vector::hnsw::index::VectorIndex;
use crate::search::vector::hnsw::neighbor_set::NeighborDegreeLimits;
use crate::search::vector::seam;
use crate::search::vector::storage::{VectorRowKeyspace, VectorWriteRows};
#[cfg(test)]
use crate::search::vector::VectorDimension;
use crate::search::vector::{MeasuredVectorTransaction, VectorGenerationIdentity};

use super::cache::{MutationOpCache, MutationScratch};
use super::neighbor_row::{CachedNeighbor, NeighborRowId};
use super::presearch::{
    overlay_budget, shared_graph_budget, shared_graph_limit, DistanceMemo, SharedGraph,
    SharedGraphAccess,
};
use super::recency::CacheSequence;
use super::FreshVectorBuildProof;
#[cfg(test)]
use super::VectorInsertContract;

/// Bookkeeping charged against a build session budget per retained item.
///
/// Each per-entry charge covers the entry's hash-map slot, the four
/// recency-order entries its value may allocate, a dirty row's dirty-set key,
/// and the headers of its heap allocations (an item's shared decoded value and
/// vector buffer, a neighbor row's one or two neighbor lists), so a session's
/// resident memory stays near its byte budget even for tiny payloads such as
/// 8-byte SimHashes. A unit test pins every charge above the structural size
/// of the types it covers.
pub(super) const VECTOR_BUILD_SESSION_ITEM_OVERHEAD_BYTES: usize = 224;
/// Bookkeeping charged against a build session budget per retained neighbor row.
pub(super) const VECTOR_BUILD_SESSION_NEIGHBOR_OVERHEAD_BYTES: usize = 320;
/// Bookkeeping charged against a build session budget per retained SimHash.
const VECTOR_BUILD_SESSION_SIMHASH_OVERHEAD_BYTES: usize = 104;
/// Budget bytes that admit one retained entry of each class.
///
/// Byte charges already bound realistic entries. Capping every class at one
/// entry per KiB of budget also bounds how many tiny-payload entries, whose
/// resident bookkeeping the fixed charges only estimate, a session can hold.
const VECTOR_BUILD_SESSION_BUDGET_BYTES_PER_ENTRY: usize = 1024;
/// Charged size from which a dropped build session frees off the dropping thread.
pub(super) const VECTOR_BUILD_SESSION_BACKGROUND_DROP_BYTES: usize = 16 * 1024 * 1024;
/// Conservative per-namespace bookkeeping charged against a build session budget.
///
/// Covers one generation namespace's cache struct and hash-map slot, its
/// identity key and physical-name allocation, its eviction-index and dirty-set
/// entries, and the smallest allocations of its per-kind maps, recency orders,
/// and dirty-row set, so a build touching many small tenant partitions stays
/// near its budget.
const VECTOR_BUILD_SESSION_NAMESPACE_OVERHEAD_BYTES: usize = 4_096;

/// Aggregate observable behavior of one reusable vector build session.
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq)]
pub(crate) struct VectorBuildSessionStats {
    pub(super) item_hits: u64,
    pub(super) item_misses: u64,
    pub(super) neighbor_hits: u64,
    pub(super) neighbor_misses: u64,
    pub(super) simhash_hits: u64,
    pub(super) simhash_misses: u64,
    pub(super) item_evictions: u64,
    neighbor_evictions: u64,
    simhash_evictions: u64,
    dirty_neighbor_flushes: u64,
    pub(super) max_retained_payload_bytes: u64,
}

impl VectorBuildSessionStats {
    pub(crate) const fn item_hits(self) -> u64 {
        self.item_hits
    }

    pub(crate) const fn item_misses(self) -> u64 {
        self.item_misses
    }

    pub(crate) const fn neighbor_hits(self) -> u64 {
        self.neighbor_hits
    }

    pub(crate) const fn neighbor_misses(self) -> u64 {
        self.neighbor_misses
    }

    pub(crate) const fn simhash_hits(self) -> u64 {
        self.simhash_hits
    }

    pub(crate) const fn simhash_misses(self) -> u64 {
        self.simhash_misses
    }

    pub(crate) const fn item_evictions(self) -> u64 {
        self.item_evictions
    }

    pub(crate) const fn neighbor_evictions(self) -> u64 {
        self.neighbor_evictions
    }

    pub(crate) const fn simhash_evictions(self) -> u64 {
        self.simhash_evictions
    }

    pub(crate) const fn dirty_neighbor_flushes(self) -> u64 {
        self.dirty_neighbor_flushes
    }

    pub(crate) const fn max_retained_payload_bytes(self) -> u64 {
        self.max_retained_payload_bytes
    }

    fn merge(&mut self, other: Self) {
        self.item_hits = self.item_hits.saturating_add(other.item_hits);
        self.item_misses = self.item_misses.saturating_add(other.item_misses);
        self.neighbor_hits = self.neighbor_hits.saturating_add(other.neighbor_hits);
        self.neighbor_misses = self.neighbor_misses.saturating_add(other.neighbor_misses);
        self.simhash_hits = self.simhash_hits.saturating_add(other.simhash_hits);
        self.simhash_misses = self.simhash_misses.saturating_add(other.simhash_misses);
        self.item_evictions = self.item_evictions.saturating_add(other.item_evictions);
        self.neighbor_evictions = self
            .neighbor_evictions
            .saturating_add(other.neighbor_evictions);
        self.simhash_evictions = self
            .simhash_evictions
            .saturating_add(other.simhash_evictions);
        self.dirty_neighbor_flushes = self
            .dirty_neighbor_flushes
            .saturating_add(other.dirty_neighbor_flushes);
        self.max_retained_payload_bytes = self
            .max_retained_payload_bytes
            .max(other.max_retained_payload_bytes);
    }
}

/// One bounded cache session shared by vector Scan and CatchUp planning.
///
/// Entries are nested under the complete generation identity, so equal physical
/// node/layer numbers from another scope, logical generation, record revision,
/// or physical partition cannot alias. The session owns no database or resident
/// vector-memory handle. A lifecycle driver may retain it across committed
/// steps of one builder-exclusive generation; the entity journal lets the
/// driver discard exactly the state of an entity it planned but did not admit.
///
/// Session-level bookkeeping never scans namespaces, because a retained build
/// over a tenant-partitioned index can touch one namespace per tenant. Every
/// attached namespace is summarized by running entry and payload totals, by its
/// least recently used entry of each kind in a global recency index, and by its
/// membership in the dirty set; detaching and attaching a namespace keeps all
/// three current. A namespace is dropped as soon as it retains no entry, and
/// every attached namespace is charged to the byte budget.
#[derive(Debug)]
pub(crate) struct VectorBuildSession<D: Distance> {
    pub(super) caches: HashMap<VectorGenerationIdentity, MutationOpCache<D>>,
    next_touch: CacheSequence,
    /// Budget for retained payload plus per-entry and per-namespace bookkeeping.
    max_payload_bytes: usize,
    max_items: usize,
    max_neighbors: usize,
    max_simhashes: usize,
    /// Telemetry since the last reset; attached namespaces fold theirs in.
    session_stats: VectorBuildSessionStats,
    /// Cache state changed by the entity currently being planned.
    entity_changes: BTreeMap<VectorGenerationIdentity, EntityCacheChanges>,
    /// Entry counts and payload summed over every attached namespace.
    footprint: SessionFootprint,
    /// Least recently used entry of every attached namespace, per kind.
    victims: SessionVictims,
    /// Attached namespaces holding at least one dirty neighbor row.
    dirty: BTreeSet<VectorGenerationIdentity>,
    /// Traversal buffers lent to whichever namespace cache is taken.
    pub(super) scratch: MutationScratch<D>,
    /// Graph state retained for pre-search workers.
    pub(super) graph: SessionGraph<D>,
    /// A worker's distances for the entity planned next.
    pub(super) next_memo: Option<DistanceMemo>,
    /// What tests change or watch in this session's planning.
    pub(super) seam: seam::VectorSeam,
}

/// Graph state a session retains for pre-search workers, in one namespace.
#[derive(Debug, Default)]
pub(super) enum SessionGraph<D: Distance> {
    /// Nothing retained: no attempt pre-searched, or one left the graph behind.
    #[default]
    None,
    /// Between attempts, equal to the state at the session's checkpoint.
    ///
    /// Nothing may be planned against it: a change made now would never be
    /// forgotten, so any change drops it.
    Resting {
        identity: VectorGenerationIdentity,
        graph: SharedGraph<D>,
    },
    /// Shared with an attempt's workers and planner.
    Attempting {
        identity: VectorGenerationIdentity,
        graph: Arc<SharedGraph<D>>,
        /// Neighbor rows the attempt changed, forgotten as it settles. Lent
        /// to the planner's cache while it plans an entity.
        rows: BTreeSet<NeighborRowId>,
    },
}

impl<D: Distance> SessionGraph<D> {
    fn charged_bytes(&self) -> usize {
        match self {
            Self::None => 0,
            Self::Resting { graph, .. } => graph.charged_bytes(),
            Self::Attempting { graph, .. } => graph.charged_bytes(),
        }
    }
}

/// Frees `state` off the calling thread when `bytes` make that worthwhile.
pub(super) fn free_in_background(state: impl Send + 'static, bytes: usize) {
    if bytes < VECTOR_BUILD_SESSION_BACKGROUND_DROP_BYTES {
        return;
    }
    // A failed spawn drops the closure, and the state with it, right here.
    let _ = std::thread::Builder::new()
        .name("vector-build-session-drop".to_string())
        .spawn(move || drop(state));
}

/// Runs `shrink` on `session` on the blocking pool.
///
/// Returns `None` when the session could not shrink or runtime shutdown
/// cancelled the shrink; the session was then dropped on the blocking pool.
pub(crate) async fn shrink_off_executor<S: Send + 'static>(
    mut session: S,
    shrink: impl FnOnce(&mut S) -> Result<(), HelixDbError> + Send + 'static,
) -> Option<S> {
    let shrunk = tokio::task::spawn_blocking(move || shrink(&mut session).map(|()| session)).await;
    match shrunk {
        Ok(shrunk) => shrunk.ok(),
        Err(error) => match error.try_into_panic() {
            Ok(panic) => std::panic::resume_unwind(panic),
            Err(_) => None,
        },
    }
}

/// Cache state one planned entity changed inside one generation namespace.
#[derive(Debug, Default)]
struct EntityCacheChanges {
    /// Planning this entity created the namespace, so none of it predates it.
    created_namespace: bool,
    /// Mutated graph nodes whose items, SimHash, and neighbor rows changed.
    nodes: BTreeSet<NodeId>,
    /// Other neighbor rows whose logical value changed.
    rows: BTreeSet<NeighborRowId>,
}

/// Entry counts and payload summed over a session's attached namespaces.
#[derive(Debug, Default, Clone, Copy, PartialEq, Eq)]
struct SessionFootprint {
    items: usize,
    neighbors: usize,
    simhashes: usize,
    /// Exact sum of namespace payloads. A sum of `usize` values cannot overflow
    /// `u128`, so an impossible total is reported when read, never lost here.
    payload_bytes: u128,
}

/// Least recently used entry of every attached namespace, one set per kind.
///
/// Each namespace contributes at most one entry per kind, so the session-wide
/// least recently used entry of a kind is the first element of its set.
#[derive(Debug, Default)]
struct SessionVictims {
    items: BTreeSet<SessionEvictionOrder>,
    neighbors: BTreeSet<SessionEvictionOrder>,
    simhashes: BTreeSet<SessionEvictionOrder>,
}

impl SessionVictims {
    /// Returns the eviction index for one cache kind.
    fn of_kind(&mut self, kind: SessionCacheKind) -> &mut BTreeSet<SessionEvictionOrder> {
        match kind {
            SessionCacheKind::Item => &mut self.items,
            SessionCacheKind::Neighbor => &mut self.neighbors,
            SessionCacheKind::SimHash => &mut self.simhashes,
        }
    }
}

impl<D: Distance> VectorBuildSession<D> {
    /// Creates one empty session, unobserved by any test, bounded by its
    /// retained byte budget.
    #[cfg(any(test, feature = "bench-internals"))]
    pub(crate) fn new(max_retained_bytes: NonZeroU64) -> Self {
        Self::with_seam(max_retained_bytes, seam::VectorSeam::default())
    }

    /// Creates one empty session bounded by its retained byte budget, whose
    /// planning reads `seam`.
    ///
    /// [`Self::set_max_retained_bytes`] describes how the budget is charged.
    pub(crate) fn with_seam(max_retained_bytes: NonZeroU64, seam: seam::VectorSeam) -> Self {
        let mut session = Self {
            caches: HashMap::new(),
            next_touch: CacheSequence::initial(),
            max_payload_bytes: 0,
            max_items: 0,
            max_neighbors: 0,
            max_simhashes: 0,
            session_stats: VectorBuildSessionStats::default(),
            entity_changes: BTreeMap::new(),
            footprint: SessionFootprint::default(),
            victims: SessionVictims::default(),
            dirty: BTreeSet::new(),
            scratch: MutationScratch::default(),
            graph: SessionGraph::None,
            next_memo: None,
            seam,
        };
        session.set_max_retained_bytes(max_retained_bytes);
        session
    }

    /// Hands this session's planning to `seam`, for tests that change or
    /// watch it.
    #[cfg(test)]
    pub(crate) fn observed_by(mut self, seam: seam::VectorSeam) -> Self {
        self.seam = seam;
        self
    }

    /// Rebinds the retained byte budget and the class caps that scale with it.
    ///
    /// The budget charges every entry its encoded payload plus its kind's
    /// per-entry bookkeeping ([`VECTOR_BUILD_SESSION_ITEM_OVERHEAD_BYTES`],
    /// [`VECTOR_BUILD_SESSION_NEIGHBOR_OVERHEAD_BYTES`], or
    /// [`VECTOR_BUILD_SESSION_SIMHASH_OVERHEAD_BYTES`]), and every attached
    /// namespace [`VECTOR_BUILD_SESSION_NAMESPACE_OVERHEAD_BYTES`]. Each entry
    /// class is also capped at one entry per
    /// [`VECTOR_BUILD_SESSION_BUDGET_BYTES_PER_ENTRY`] budget bytes, so the caps
    /// scale with the budget: 8-byte SimHashes stay resident far beyond the old
    /// per-step class caps while a large budget is available, yet tiny payloads
    /// cannot multiply the estimated bookkeeping without bound. Eviction remains
    /// deterministic global LRU.
    ///
    /// A lifecycle driver rebinds a retained session to its fair share of the
    /// budget it splits across builds. Nothing is evicted here: a smaller
    /// budget also lowers every class cap, so a session within its old byte
    /// budget can still hold more entries of a class than the new cap allows.
    /// [`Self::exceeds_limits`] reports that excess, and it goes at the next
    /// [`Self::enforce_limits`] or [`Self::shrink_to`].
    pub(crate) fn set_max_retained_bytes(&mut self, max_retained_bytes: NonZeroU64) {
        let max_payload_bytes = usize::try_from(max_retained_bytes.get()).unwrap_or(usize::MAX);
        let max_entries = (max_payload_bytes / VECTOR_BUILD_SESSION_BUDGET_BYTES_PER_ENTRY).max(1);
        self.max_payload_bytes = max_payload_bytes;
        self.max_items = max_entries;
        self.max_neighbors = max_entries;
        self.max_simhashes = max_entries;
    }

    /// Creates a small-limit session for deterministic cache contract tests.
    #[cfg(any(test, feature = "bench-internals"))]
    pub(crate) fn with_test_limits(
        max_input_bytes: NonZeroU64,
        max_items: usize,
        max_neighbors: usize,
        max_simhashes: usize,
    ) -> Self {
        assert!(max_items > 0);
        assert!(max_neighbors > 0);
        assert!(max_simhashes > 0);
        let mut session = Self::new(max_input_bytes);
        session.max_items = max_items;
        session.max_neighbors = max_neighbors;
        session.max_simhashes = max_simhashes;
        session
    }

    /// Creates a clean session retaining `simhashes` SimHashes in one namespace.
    ///
    /// Lifecycle driver contracts use it to retain sessions of an exact
    /// charged size: one namespace plus one SimHash charge per entry.
    #[cfg(test)]
    pub(crate) fn with_test_simhashes(max_retained_bytes: NonZeroU64, simhashes: u64) -> Self {
        let identity = VectorGenerationIdentity::try_new(
            crate::encoding::v2::keys::scope::DataScope::LegacyUnscoped,
            1,
            "vector-build-session-fixture".to_string(),
            1,
            NonZeroU64::MIN,
            1,
            crate::index_lifecycle::IndexElementKind::Node,
            VectorDimension::try_new(2).expect("fixture dimension is valid"),
        )
        .expect("fixture generation identity is valid");
        let mut session = Self::new(max_retained_bytes);
        let mut cache = session
            .take_cache(&identity, 8, 4)
            .expect("fixture degree limits are valid");
        for node_id in 0..simhashes {
            cache.put_simhash(
                node_id,
                Some(crate::search::vector::simhash::SimHash::from_bits(node_id)),
            );
        }
        session.restore_cache(identity, cache);
        session.admit_entity();
        session
    }

    /// Returns the eviction order of each kind's least recently used entry.
    fn namespace_victims(
        identity: &VectorGenerationIdentity,
        cache: &MutationOpCache<D>,
    ) -> impl Iterator<Item = SessionEvictionOrder> {
        let item = cache
            .items
            .oldest()
            .map(|(touch, _)| (touch, SessionCacheKind::Item));
        let neighbor = cache
            .neighbor_rows
            .oldest()
            .map(|(touch, _)| (touch, SessionCacheKind::Neighbor));
        let simhash = cache
            .simhashes
            .oldest()
            .map(|(touch, _)| (touch, SessionCacheKind::SimHash));
        [item, neighbor, simhash]
            .into_iter()
            .flatten()
            .map(|(touch, kind)| SessionEvictionOrder {
                touch,
                kind,
                identity: identity.clone(),
            })
    }

    /// Detaches one namespace from the map and every session-level index.
    fn detach(&mut self, identity: &VectorGenerationIdentity) -> Option<MutationOpCache<D>> {
        let cache = self.caches.remove(identity)?;
        for victim in Self::namespace_victims(identity, &cache) {
            assert!(
                self.victims.of_kind(victim.kind).remove(&victim),
                "attached vector build namespace indexes its eviction victims"
            );
        }
        self.dirty.remove(identity);
        let footprint = &mut self.footprint;
        footprint.items = footprint
            .items
            .checked_sub(cache.item_count())
            .expect("attached vector build items are counted");
        footprint.neighbors = footprint
            .neighbors
            .checked_sub(cache.neighbor_count())
            .expect("attached vector build neighbor rows are counted");
        footprint.simhashes = footprint
            .simhashes
            .checked_sub(cache.simhash_count())
            .expect("attached vector build SimHashes are counted");
        footprint.payload_bytes = footprint
            .payload_bytes
            .checked_sub(cache.retained_payload_bytes as u128)
            .expect("attached vector build payload is counted");
        Some(cache)
    }

    /// Attaches one namespace to the map and every index, or drops it if empty.
    ///
    /// The namespace's telemetry moves into the session totals first, so an
    /// attached namespace never holds uncounted telemetry and a dropped one
    /// loses none. Only the session records its retained-payload maximum.
    fn attach(&mut self, identity: VectorGenerationIdentity, mut cache: MutationOpCache<D>) {
        let max_retained_payload_bytes = self.session_stats.max_retained_payload_bytes;
        self.session_stats.merge(core::mem::take(&mut cache.stats));
        self.session_stats.max_retained_payload_bytes = max_retained_payload_bytes;
        if cache.item_count() == 0 && cache.neighbor_count() == 0 && cache.simhash_count() == 0 {
            return;
        }
        let footprint = &mut self.footprint;
        footprint.items = footprint.items.saturating_add(cache.item_count());
        footprint.neighbors = footprint.neighbors.saturating_add(cache.neighbor_count());
        footprint.simhashes = footprint.simhashes.saturating_add(cache.simhash_count());
        footprint.payload_bytes = footprint
            .payload_bytes
            .saturating_add(cache.retained_payload_bytes as u128);
        for victim in Self::namespace_victims(&identity, &cache) {
            assert!(
                self.victims.of_kind(victim.kind).insert(victim),
                "one vector build namespace indexes one victim per kind"
            );
        }
        if cache.oldest_dirty_neighbor().is_some() {
            self.dirty.insert(identity.clone());
        }
        assert!(
            self.caches.insert(identity, cache).is_none(),
            "a vector build session cannot attach one identity twice"
        );
    }

    /// Temporarily detaches one identity cache for an async mutation operation.
    pub(in crate::search::vector) fn take_cache(
        &mut self,
        identity: &VectorGenerationIdentity,
        layer0_degree: usize,
        upper_degree: usize,
    ) -> Result<MutationOpCache<D>, HelixDbError> {
        let expected = match NeighborDegreeLimits::try_new(layer0_degree, upper_degree) {
            Ok(expected) => expected,
            Err(error) => return Err(HelixDbError::InvariantViolation(error.to_string())),
        };
        let mut cache = match self.detach(identity) {
            Some(cache) => {
                if cache.degree_limits != expected {
                    return Err(HelixDbError::InvariantViolation(
                        "vector build session generation changed neighbor degree limits"
                            .to_string(),
                    ));
                }
                cache
            }
            None => {
                let cache = MutationOpCache::with_degree_limits(layer0_degree, upper_degree)?;
                self.entity_changes
                    .entry(identity.clone())
                    .or_default()
                    .created_namespace = true;
                cache
            }
        };
        cache.next_touch = self.next_touch;
        cache.scratch = core::mem::take(&mut self.scratch);
        if let SessionGraph::Attempting {
            identity: shared,
            graph,
            rows,
        } = &mut self.graph
            && shared == identity
        {
            cache.shared = SharedGraphAccess::Planner {
                graph: Arc::clone(graph),
                changed_rows: core::mem::take(rows),
            };
        }
        Ok(cache)
    }

    /// Restores one detached identity cache even when mutation planning failed.
    ///
    /// A namespace left without entries is dropped rather than restored. The
    /// session takes back and empties the cache's scratch buffers, so a
    /// namespace at rest holds none and no item a mutation loaded outlives
    /// the cache bounds that evict it.
    pub(in crate::search::vector) fn restore_cache(
        &mut self,
        identity: VectorGenerationIdentity,
        mut cache: MutationOpCache<D>,
    ) {
        self.next_touch = cache.next_touch;
        self.scratch = core::mem::take(&mut cache.scratch);
        self.seam
            .replayed(self.scratch.beam_distances.replayed_lookups());
        self.scratch.settle();
        if let SharedGraphAccess::Planner { changed_rows, .. } = core::mem::take(&mut cache.shared)
            && let SessionGraph::Attempting { rows, .. } = &mut self.graph
        {
            *rows = changed_rows;
        }
        assert!(
            !self.caches.contains_key(&identity),
            "a vector build session cannot restore one identity twice"
        );
        self.attach(identity, cache);
    }

    /// Journals the cache state one entity mutation changed in `identity`.
    pub(in crate::search::vector) fn record_entity_changes(
        &mut self,
        identity: &VectorGenerationIdentity,
        node_id: NodeId,
        rows: impl IntoIterator<Item = NeighborRowId>,
    ) {
        let rows = rows.into_iter().collect::<BTreeSet<_>>();
        match &mut self.graph {
            SessionGraph::None => {}
            SessionGraph::Resting { .. } => self.retire_graph(),
            SessionGraph::Attempting { rows: attempt, .. } => {
                attempt.extend(rows.iter().copied());
            }
        }
        let changes = self.entity_changes.entry(identity.clone()).or_default();
        changes.nodes.insert(node_id);
        changes.rows.extend(rows);
    }

    /// Begins planning one entity, whose insert replays `memo` when a worker
    /// pre-searched it.
    ///
    /// The returned [`EntityStaging`] stages the entity's changes, and each
    /// later step of its plan consumes the one before, so they run in order.
    pub(crate) fn begin_entity(&mut self, memo: Option<DistanceMemo>) -> EntityStaging<'_, D> {
        self.next_memo = memo;
        EntityStaging { session: self }
    }

    /// Drops the retained graph, off the executor if it is large.
    fn retire_graph(&mut self) {
        let bytes = self.graph.charged_bytes();
        free_in_background(core::mem::take(&mut self.graph), bytes);
    }

    /// Readies the graph of `identity` for workers, forgetting every node of
    /// `changed`, and returns it with the bytes their overlays may hold.
    pub(super) fn begin_presearch(
        &mut self,
        identity: VectorGenerationIdentity,
        changed: &foldhash::HashSet<NodeId>,
    ) -> (Arc<SharedGraph<D>>, usize) {
        let mut graph = match core::mem::take(&mut self.graph) {
            SessionGraph::Resting {
                identity: resting,
                graph,
            } if resting == identity => graph,
            other @ (SessionGraph::None
            | SessionGraph::Resting { .. }
            | SessionGraph::Attempting { .. }) => {
                let bytes = other.charged_bytes();
                free_in_background(other, bytes);
                SharedGraph::default()
            }
        };
        graph.forget(changed, &BTreeSet::new());
        let graph = Arc::new(graph);
        self.graph = SessionGraph::Attempting {
            identity,
            graph: Arc::clone(&graph),
            rows: BTreeSet::new(),
        };
        (graph, overlay_budget(self.max_payload_bytes))
    }

    /// Forgets what the attempt changed and folds in what its workers read,
    /// or drops the graph unless `intact`.
    pub(super) fn settle_presearch(
        &mut self,
        overlays: &[MutationOpCache<D>],
        changed: &foldhash::HashSet<NodeId>,
        intact: bool,
    ) {
        let SessionGraph::Attempting {
            identity,
            graph,
            rows,
        } = core::mem::take(&mut self.graph)
        else {
            return;
        };
        let bytes = graph.charged_bytes();
        if !intact {
            free_in_background(graph, bytes);
            return;
        }
        let mut graph = match Arc::try_unwrap(graph) {
            Ok(graph) => graph,
            Err(shared) => {
                free_in_background(shared, bytes);
                return;
            }
        };
        graph.forget(changed, &rows);
        for overlay in overlays {
            graph.absorb(overlay, changed, &rows);
        }
        if let Some(planned) = self.caches.get(&identity) {
            graph.refresh(planned, changed, &rows);
        }
        let budget = shared_graph_budget(self.max_payload_bytes);
        if let Some(retired) = graph.make_room(budget) {
            free_in_background(retired, budget / 8);
        }
        self.graph = SessionGraph::Resting { identity, graph };
    }

    /// Accepts every change journaled since the previous entity boundary.
    ///
    /// Call after the entity's planned writes were staged in the transaction
    /// that commits them.
    pub(super) fn admit_entity(&mut self) {
        self.entity_changes.clear();
    }

    /// Removes all cache state changed by the planned but unadmitted entity.
    ///
    /// Namespaces the entity created are dropped whole; otherwise its mutated
    /// nodes lose every item, SimHash, and neighbor row, and each other changed
    /// row is removed. Remaining entries were loaded from storage the entity did
    /// not write, so they still equal the state before the entity. Call only
    /// after [`Self::flush_all`], because a dirty row of an earlier admitted
    /// entity cannot be told apart from this entity's change: a
    /// [`SettledEntity`] is discarded only once flushed.
    pub(super) fn discard_entity(&mut self) {
        self.seam.discarded();
        for (identity, changes) in core::mem::take(&mut self.entity_changes) {
            let Some(mut cache) = self.detach(&identity) else {
                continue;
            };
            if changes.created_namespace {
                continue;
            }
            for node_id in changes.nodes {
                cache.invalidate_items(node_id);
                cache.invalidate_simhash(node_id);
                cache.invalidate_neighbors(node_id);
            }
            for row in changes.rows {
                cache.remove_neighbor(row);
            }
            self.attach(identity, cache);
        }
    }

    /// Returns whether any neighbor row still awaits a flush.
    pub(crate) fn has_dirty_neighbors(&self) -> bool {
        !self.dirty.is_empty()
    }

    /// Starts per-step telemetry without dropping any cached state.
    pub(crate) fn reset_stats(&mut self) {
        self.session_stats = VectorBuildSessionStats::default();
    }

    /// Flushes every dirty neighbor in deterministic identity/recency order.
    ///
    /// Only namespaces in the dirty set are visited. A failed typed write
    /// leaves the selected cache row dirty. The caller must abort planning and
    /// discard the complete session and transaction.
    pub(super) fn flush_all(
        &mut self,
        txn: &MeasuredVectorTransaction<'_>,
    ) -> Result<(), HelixDbError> {
        while let Some(identity) = self.dirty.first().cloned() {
            let mut cache = self
                .detach(&identity)
                .expect("dirty vector build namespace is attached");
            let keyspace = session_keyspace(&identity);
            let flushed = loop {
                let Some(row) = cache.oldest_dirty_neighbor() else {
                    break Ok(());
                };
                match flush_build_session_neighbor(txn, &keyspace, &mut cache, row) {
                    Ok(()) => {
                        self.session_stats.dirty_neighbor_flushes =
                            self.session_stats.dirty_neighbor_flushes.saturating_add(1);
                    }
                    Err(error) => break Err(error),
                }
            };
            self.attach(identity, cache);
            flushed?;
        }
        Ok(())
    }

    /// Enforces class counts and the global retained-byte ceiling.
    ///
    /// Selection is deterministic global LRU through the per-kind victim index,
    /// so each eviction costs `O(log namespaces)` rather than a namespace scan.
    /// Equal recency resolves by cache kind and complete generation identity. A
    /// dirty neighbor is flushed through the typed recorder before it is removed.
    pub(super) fn enforce_limits(
        &mut self,
        txn: &MeasuredVectorTransaction<'_>,
    ) -> Result<(), HelixDbError> {
        self.evict_until(self.max_payload_bytes, Some(txn))
    }

    /// Evicts least-recently-used entries until at most `max_bytes` are charged.
    ///
    /// A lifecycle driver shrinks retained sessions so the builds it retains
    /// share one budget. A retained session holds no dirty neighbor row, so no
    /// flush is needed; selecting one is an invariant violation. The session's
    /// own budget and class caps keep applying.
    pub(crate) fn shrink_to(&mut self, max_bytes: usize) -> Result<(), HelixDbError> {
        self.seam.shrinking();
        self.evict_until(max_bytes.min(self.max_payload_bytes), None)
    }

    /// Binds the session, bound to `bound`, to its latest budget `share`.
    ///
    /// Call between entities, with every dirty row flushed; within an entity,
    /// [`FlushedEntity::rebind`] is the only way. When the share fell below
    /// what the session holds, the session shrinks on the blocking pool. One
    /// that cannot shrink is replaced by a fresh session, which plans alike
    /// because the planning transaction holds every flushed row.
    pub(crate) async fn rebind(&mut self, bound: &mut NonZeroU64, share: NonZeroU64) {
        if share == *bound {
            return;
        }
        let fell = share < *bound;
        *bound = share;
        self.set_max_retained_bytes(share);
        if !fell || !self.exceeds_limits() {
            return;
        }
        let seam = self.seam.clone();
        let retained = core::mem::replace(self, Self::with_seam(share, seam.clone()));
        *self = shrink_off_executor(retained, |session| session.shrink_to(usize::MAX))
            .await
            .unwrap_or_else(|| Self::with_seam(share, seam));
    }

    /// Returns whether the byte budget or any class cap is exceeded.
    ///
    /// Exactly then does the next [`Self::enforce_limits`] or
    /// [`Self::shrink_to`] evict. An unmeasurable session exceeds its limits.
    /// Costs `O(1)`, so a lifecycle driver can check a rebound session and run
    /// the eviction it needs off the async executor.
    pub(crate) fn exceeds_limits(&self) -> bool {
        self.pressure(self.max_payload_bytes)
            .map_or(true, |pressure| pressure.contains(&true))
    }

    /// Returns, for items, neighbor rows, and SimHashes in that order, whether
    /// the class must evict to meet its cap and `max_bytes`.
    fn pressure(&self, max_bytes: usize) -> Result<[bool; 3], HelixDbError> {
        let bytes_over = self.retained_bytes()? > max_bytes;
        Ok([
            bytes_over || self.footprint.items > self.max_items,
            bytes_over || self.footprint.neighbors > self.max_neighbors,
            bytes_over || self.footprint.simhashes > self.max_simhashes,
        ])
    }

    /// Evicts in global LRU order until every class cap and `max_bytes` hold.
    ///
    /// A dirty neighbor victim is flushed through `txn` first, and is an
    /// invariant violation without one.
    fn evict_until(
        &mut self,
        max_bytes: usize,
        txn: Option<&MeasuredVectorTransaction<'_>>,
    ) -> Result<(), HelixDbError> {
        if self.graph.charged_bytes() > shared_graph_limit(max_bytes) {
            self.retire_graph();
        }
        loop {
            let pressure = self.pressure(max_bytes)?;
            if !pressure.contains(&true) {
                self.session_stats.max_retained_payload_bytes = self
                    .session_stats
                    .max_retained_payload_bytes
                    .max(u64::try_from(self.footprint.payload_bytes).unwrap_or(u64::MAX));
                return Ok(());
            }
            let Some(victim) = pressure
                .into_iter()
                .zip([
                    &self.victims.items,
                    &self.victims.neighbors,
                    &self.victims.simhashes,
                ])
                .filter_map(|(pressure, victims)| victims.first().filter(|_| pressure))
                .min()
                .cloned()
            else {
                return Err(HelixDbError::InvariantViolation(
                    "vector build session exceeded a limit without an evictable entry".to_string(),
                ));
            };
            let mut cache = self
                .detach(&victim.identity)
                .expect("indexed vector build eviction victim is attached");
            let evicted = match victim.kind {
                SessionCacheKind::Item => {
                    let (_, (layer, node_id)) = cache
                        .items
                        .oldest()
                        .expect("indexed vector item victim remains cached");
                    cache.remove_item(layer, node_id);
                    self.session_stats.item_evictions =
                        self.session_stats.item_evictions.saturating_add(1);
                    Ok(())
                }
                SessionCacheKind::Neighbor => {
                    let (_, row) = cache
                        .neighbor_rows
                        .oldest()
                        .expect("indexed vector neighbor victim remains cached");
                    let dirty = cache.neighbor(row).is_some_and(CachedNeighbor::is_dirty);
                    let flushed = match (dirty, txn) {
                        (false, _) => Ok(()),
                        (true, Some(txn)) => flush_build_session_neighbor(
                            txn,
                            &session_keyspace(&victim.identity),
                            &mut cache,
                            row,
                        ),
                        (true, None) => Err(HelixDbError::InvariantViolation(
                            "vector build session eviction met a dirty neighbor row without a \
                             transaction to flush it"
                                .to_string(),
                        )),
                    };
                    flushed.map(|()| {
                        self.session_stats.dirty_neighbor_flushes = self
                            .session_stats
                            .dirty_neighbor_flushes
                            .saturating_add(u64::from(dirty));
                        cache.remove_neighbor(row);
                        self.session_stats.neighbor_evictions =
                            self.session_stats.neighbor_evictions.saturating_add(1);
                    })
                }
                SessionCacheKind::SimHash => {
                    let (_, node_id) = cache
                        .simhashes
                        .oldest()
                        .expect("indexed vector SimHash victim remains cached");
                    cache.invalidate_simhash(node_id);
                    self.session_stats.simhash_evictions =
                        self.session_stats.simhash_evictions.saturating_add(1);
                    Ok(())
                }
            };
            self.attach(victim.identity, cache);
            evicted?;
        }
    }

    /// Returns aggregate cache behavior for lifecycle-testing metrics.
    ///
    /// Planning reports the maximum retained payload after enforcing the
    /// session's global ceiling. Cache-local telemetry also observes transient
    /// peaks within one entity, before that ceiling is enforced, so
    /// [`Self::attach`] folds every other counter only.
    pub(crate) fn stats(&self) -> VectorBuildSessionStats {
        self.session_stats
    }

    /// Returns retained decoded-item and negative-lookup entries.
    #[cfg(test)]
    pub(crate) fn item_count(&self) -> usize {
        self.footprint.items
    }

    /// Returns retained upper/layer-zero neighbor rows.
    #[cfg(test)]
    pub(crate) fn neighbor_count(&self) -> usize {
        self.footprint.neighbors
    }

    /// Returns retained SimHash and negative-lookup entries.
    #[cfg(test)]
    pub(crate) fn simhash_count(&self) -> usize {
        self.footprint.simhashes
    }

    /// Returns payload plus per-entry and per-namespace bookkeeping charged to the budget.
    pub(crate) fn retained_bytes(&self) -> Result<usize, HelixDbError> {
        [
            (
                self.footprint.items,
                VECTOR_BUILD_SESSION_ITEM_OVERHEAD_BYTES,
            ),
            (
                self.footprint.neighbors,
                VECTOR_BUILD_SESSION_NEIGHBOR_OVERHEAD_BYTES,
            ),
            (
                self.footprint.simhashes,
                VECTOR_BUILD_SESSION_SIMHASH_OVERHEAD_BYTES,
            ),
            (
                self.caches.len(),
                VECTOR_BUILD_SESSION_NAMESPACE_OVERHEAD_BYTES,
            ),
            (1, self.graph.charged_bytes()),
        ]
        .into_iter()
        .try_fold(self.retained_payload_bytes()?, |total, (count, charge)| {
            count
                .checked_mul(charge)
                .and_then(|charged| total.checked_add(charged))
        })
        .ok_or_else(|| {
            HelixDbError::InvariantViolation(
                "vector build session byte accounting overflowed".to_string(),
            )
        })
    }

    /// Returns retained decoded payload bytes across every namespace.
    pub(crate) fn retained_payload_bytes(&self) -> Result<usize, HelixDbError> {
        usize::try_from(self.footprint.payload_bytes).map_err(|_| {
            HelixDbError::InvariantViolation(
                "vector build session payload accounting overflowed".to_string(),
            )
        })
    }

    #[cfg(test)]
    pub(crate) const fn max_payload_bytes(&self) -> usize {
        self.max_payload_bytes
    }

    /// Hands a large session's state to a new thread that frees it.
    ///
    /// Everything whose size grows with the entries or attached namespaces
    /// moves together: the caches, their eviction index, the dirty set, and
    /// the entity journal. The session is left empty, holding only fixed-size
    /// state. Each attached namespace is charged only
    /// [`VECTOR_BUILD_SESSION_NAMESPACE_OVERHEAD_BYTES`], so a large session can
    /// attach hundreds of thousands of namespaces, each owning up to three
    /// eviction-index entries with a cloned identity.
    ///
    /// Returns the freeing thread, or `None` when the session charges less
    /// than [`VECTOR_BUILD_SESSION_BACKGROUND_DROP_BYTES`] and keeps its state,
    /// or when no thread could be spawned and the state was freed here.
    pub(super) fn free_state_in_background(&mut self) -> Option<std::thread::JoinHandle<()>> {
        if self
            .retained_bytes()
            .is_ok_and(|bytes| bytes < VECTOR_BUILD_SESSION_BACKGROUND_DROP_BYTES)
        {
            return None;
        }
        let state = (
            core::mem::take(&mut self.caches),
            core::mem::take(&mut self.victims),
            core::mem::take(&mut self.dirty),
            core::mem::take(&mut self.entity_changes),
            core::mem::take(&mut self.graph),
        );
        self.footprint = SessionFootprint::default();
        // A failed spawn drops the closure, and the state with it, right here.
        std::thread::Builder::new()
            .name("vector-build-session-drop".to_string())
            .spawn(move || drop(state))
            .ok()
    }
}

/// One entity a [`VectorBuildSession`] plans, from
/// [`VectorBuildSession::begin_entity`] until its changes are flushed.
///
/// An entity is staged, then [`Self::flush`]ed, then bounded by
/// [`FlushedEntity::enforce_limits`], then [`SettledEntity::admit`]ted or
/// [`SettledEntity::discard`]ed. Each step consumes the one before, so no
/// other order compiles. A step whose plan failed is dropped: the session
/// then holds changes of an entity it neither admitted nor discarded, and the
/// caller discards the session with its transaction.
#[must_use = "a planned entity is flushed, bounded, then admitted or discarded"]
pub(crate) struct EntityStaging<'s, D: Distance> {
    pub(super) session: &'s mut VectorBuildSession<D>,
}

impl<'s, D: Distance> EntityStaging<'s, D> {
    /// Stages one insert of `node_id` under `contract`, at `selected_layer`
    /// or at a layer the index draws.
    #[cfg(test)]
    pub(in crate::search::vector) async fn insert(
        &mut self,
        index: &VectorIndex<D>,
        txn: &MeasuredVectorTransaction<'_>,
        node_id: NodeId,
        vector: &[f32],
        contract: VectorInsertContract,
        selected_layer: Option<u16>,
    ) -> Result<(), HelixDbError> {
        index
            .insert_with_build_session(txn, node_id, vector, contract, selected_layer, self.session)
            .await
    }

    /// Stages one builder-exclusive insertion of `node_id` at `node_layer`.
    pub(crate) async fn insert_known_fresh_at_layer(
        &mut self,
        index: &VectorIndex<D>,
        txn: &MeasuredVectorTransaction<'_>,
        node_id: NodeId,
        vector: &[f32],
        node_layer: u16,
        proof: FreshVectorBuildProof,
    ) -> Result<(), HelixDbError> {
        index
            .stage_known_fresh_at_layer_with_session(
                txn,
                node_id,
                vector,
                node_layer,
                proof,
                self.session,
            )
            .await
    }

    /// Stages one replacement of `node_id` at `node_layer`.
    ///
    /// A node that already holds `vector` at `node_layer` stages nothing and
    /// keeps its links, as a queued replay of an indexed value needs.
    pub(crate) async fn upsert_at_layer(
        &mut self,
        index: &VectorIndex<D>,
        txn: &MeasuredVectorTransaction<'_>,
        node_id: NodeId,
        vector: &[f32],
        node_layer: u16,
    ) -> Result<(), HelixDbError> {
        index
            .stage_upsert_at_layer_with_session(txn, node_id, vector, node_layer, self.session)
            .await
    }

    /// Stages the deletion of `node_id` from `index`.
    pub(crate) async fn delete(
        &mut self,
        index: &VectorIndex<D>,
        txn: &MeasuredVectorTransaction<'_>,
        node_id: NodeId,
    ) -> Result<(), HelixDbError> {
        index
            .stage_delete_with_build_session(txn, node_id, self.session)
            .await
    }

    /// Flushes every dirty neighbor row the session holds into `txn`.
    ///
    /// A distance memo the entity never replayed is dropped with it.
    pub(crate) fn flush(
        self,
        txn: &MeasuredVectorTransaction<'_>,
    ) -> Result<FlushedEntity<'s, D>, HelixDbError> {
        self.session.next_memo = None;
        self.session.flush_all(txn)?;
        Ok(FlushedEntity {
            session: self.session,
        })
    }
}

/// A planned entity whose changes are all flushed, so no neighbor row of the
/// session is dirty.
#[must_use = "a flushed entity is bounded, then admitted or discarded"]
pub(crate) struct FlushedEntity<'s, D: Distance> {
    session: &'s mut VectorBuildSession<D>,
}

impl<'s, D: Distance> FlushedEntity<'s, D> {
    /// Binds the flushed session, bound to `bound`, to its latest budget
    /// `share` before the limits are enforced
    /// ([`VectorBuildSession::rebind`]).
    ///
    /// The session is never handed out, so no other entity can begin while
    /// this one is unsettled.
    pub(crate) async fn rebind(&mut self, bound: &mut NonZeroU64, share: NonZeroU64) {
        self.session.rebind(bound, share).await;
    }

    /// Enforces the session's class counts and retained-byte ceiling
    /// ([`VectorBuildSession::enforce_limits`]).
    pub(crate) fn enforce_limits(
        self,
        txn: &MeasuredVectorTransaction<'_>,
    ) -> Result<SettledEntity<'s, D>, HelixDbError> {
        self.session.enforce_limits(txn)?;
        Ok(SettledEntity {
            session: self.session,
        })
    }
}

/// A planned entity within the session's limits, to admit or discard.
#[must_use = "a settled entity is admitted or discarded"]
pub(crate) struct SettledEntity<'s, D: Distance> {
    session: &'s mut VectorBuildSession<D>,
}

impl<D: Distance> SettledEntity<'_, D> {
    /// Accepts the entity's changes, once its planned writes were staged in
    /// the transaction that commits them.
    pub(crate) fn admit(self) {
        self.session.admit_entity();
    }

    /// Removes every cache change of the entity, which is not committed
    /// ([`VectorBuildSession::discard_entity`]).
    pub(crate) fn discard(self) {
        self.session.discard_entity();
    }
}

impl<D: Distance> Drop for VectorBuildSession<D> {
    /// Frees a large session's state on a background thread.
    ///
    /// A retained session can hold millions of allocations. Freeing them on
    /// the async executor thread that drops the session would stall it, and
    /// every task queued behind it, for the whole teardown. A session below
    /// [`VECTOR_BUILD_SESSION_BACKGROUND_DROP_BYTES`] frees inline, where a
    /// thread spawn would cost more than the teardown.
    fn drop(&mut self) {
        // The freeing thread runs detached.
        let _ = self.free_state_in_background();
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord)]
enum SessionCacheKind {
    Item,
    Neighbor,
    SimHash,
}

/// Global LRU position of one namespace's oldest entry of one kind.
#[derive(Debug, Clone, PartialEq, Eq, PartialOrd, Ord)]
struct SessionEvictionOrder {
    touch: CacheSequence,
    kind: SessionCacheKind,
    identity: VectorGenerationIdentity,
}

/// Returns the row keyspace of one build-session namespace.
pub(super) fn session_keyspace(identity: &VectorGenerationIdentity) -> VectorRowKeyspace {
    VectorRowKeyspace::from_allocated(
        identity.physical_name().to_string(),
        identity.physical_index_id(),
        identity.scope(),
    )
}

/// Flushes one dirty row of a build-session namespace through
/// [`VectorIndex::stage_neighbor_row_transition`], leaving it clean only once
/// every write succeeded.
pub(super) fn flush_build_session_neighbor<D: Distance>(
    txn: &MeasuredVectorTransaction<'_>,
    keyspace: &VectorRowKeyspace,
    cache: &mut MutationOpCache<D>,
    row: NeighborRowId,
) -> Result<(), HelixDbError> {
    let Some(cached) = cache.neighbor(row).filter(|cached| cached.is_dirty()) else {
        return Ok(());
    };
    VectorIndex::<D>::stage_neighbor_row_transition(
        &VectorWriteRows::new(txn, keyspace),
        row,
        cached,
        cache.degree_limit(row.layer.number()),
    )?;
    cache.mark_neighbor_flushed(row);
    Ok(())
}

#[cfg(test)]
#[path = "session_tests.rs"]
mod tests;
