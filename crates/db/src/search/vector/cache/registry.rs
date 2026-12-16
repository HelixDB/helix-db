//! Descriptor-bound lifecycle registry for vector memory-cache generations.
//!
//! [`VectorCacheRegistry`] is the only owner of cache entries whose identity is
//! derived from a [`ValidatedVectorGenerationHandle`]. An entry is open (with
//! or without a published store), retiring, or closed. Everything in flight is
//! an owned guard instead of entry state:
//!
//! - a [`VectorCacheReservation`] holds the entry's single hydration slot, so a
//!   hydration is in flight exactly while its reservation is alive;
//! - a [`VectorCacheReadGuard`] holds a shared reader lease on the entry.
//!
//! Retirement changes the entry to retiring, which refuses new reservations and
//! guards, then takes the hydration slot and the reader lease exclusively, so it
//! waits until every reservation and guard has been dropped. It then acquires
//! the independent all-dirty publication guard and closes the entry, dropping
//! the registry's reference to its store. Dropping a reservation or a guard
//! touches no entry state.
//! The observable lifecycle is `Vacant <-> Hydrating -> Ready -> Retiring ->
//! Closed` ([`VectorCacheLifecycle`]).
//!
//! Every identity has one commit fence owned by the registry rather than by
//! its entry, so a storage commit is fenced even before the first hydration
//! creates the entry and even if the entry is replaced while the commit is in
//! flight. The registry's [`VectorCacheRole`] decides how a published store's
//! hydration sequence and that fence authorize a request snapshot.
//!
//! Closed entries deliberately remain registered until physical cleanup calls
//! [`VectorCacheRegistry::forget_closed`]. That tombstone prevents a concurrent
//! or stale background hydration from reopening a generation after retirement
//! but before its current-format rows have been deleted. The registry is
//! process-local disposable state and writes no database key or value.
//!
//! Lock order: hydration slot, reader lease, commit-fence publication lock,
//! registry state, entry state. Taking a slot or a lease without waiting may
//! happen under the entry state, and no `parking_lot` guard is held across an
//! await. A fence is released once only the registry map references it
//! (`Arc::strong_count == 1`): an unresolved commit, an entry, or a guard
//! holding a clone keeps it.

use std::collections::{hash_map, HashMap, HashSet};
use std::sync::Arc;

#[cfg(test)]
use bytes::Bytes;
use parking_lot::{Mutex, RwLock};
use tokio::sync::{OwnedRwLockReadGuard, OwnedSemaphorePermit, Semaphore};

use super::store;
#[cfg(test)]
use super::store::VectorMemoryStoreBuilder;
use super::store::{
    VectorMemoryDirtyRows, VectorMemoryPendingDirtyGuard, VectorMemoryPendingDirtyRows,
    VectorMemoryStore,
};
use crate::encoding::keys::scope::DataScope;
use crate::search::vector::{ValidatedVectorCleanupAuthority, ValidatedVectorGenerationHandle};

/// Complete canonical-record identity for one vector cache generation.
///
/// Construction is intentionally private to [`ValidatedVectorGenerationHandle`]
/// projection, so callers cannot combine an index ID, generation, scope, or
/// semantic field from different sources.
#[derive(Debug, Clone, PartialEq, Eq, Hash)]
pub(crate) struct VectorCacheIdentity {
    scope: DataScope,
    index_id: crate::index_lifecycle::IndexId,
    generation: crate::index_lifecycle::IndexGenerationId,
    physical_index_id: crate::index_lifecycle::VectorPhysicalIndexId,
    record_revision: crate::index_lifecycle::IndexRevision,
}

impl VectorCacheIdentity {
    /// Projects the complete generation identity into an opaque cache-map key.
    pub(crate) fn from_validated(handle: &ValidatedVectorGenerationHandle) -> Self {
        let identity = handle.identity();
        Self {
            scope: identity.scope(),
            index_id: identity.index_id(),
            generation: identity.generation(),
            physical_index_id: identity.physical_index_id(),
            record_revision: identity.record_revision(),
        }
    }

    /// Returns the exact data scope bound by the validated generation.
    pub(crate) const fn scope(&self) -> DataScope {
        self.scope
    }

    /// Returns the current-format `u64` namespace derived from the full name.
    pub(crate) const fn physical_index_id(&self) -> u64 {
        self.physical_index_id.get()
    }

    /// Returns the non-zero lifecycle generation in this complete identity.
    #[cfg(test)]
    pub(crate) const fn generation(&self) -> crate::index_lifecycle::IndexGenerationId {
        self.generation
    }

    /// Returns the stable logical index owning this cache entry.
    #[cfg(test)]
    pub(crate) const fn index_id(&self) -> crate::index_lifecycle::IndexId {
        self.index_id
    }

    /// Returns the exact canonical revision that authorized admission.
    #[cfg(test)]
    pub(crate) const fn record_revision(&self) -> crate::index_lifecycle::IndexRevision {
        self.record_revision
    }
}

/// Generation-wide fence installed before any partition namespace is removed.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
struct VectorCacheGenerationFence {
    scope: DataScope,
    index_id: crate::index_lifecycle::IndexId,
    generation: crate::index_lifecycle::IndexGenerationId,
}

impl VectorCacheGenerationFence {
    fn from_identity(identity: &VectorCacheIdentity) -> Self {
        Self {
            scope: identity.scope,
            index_id: identity.index_id,
            generation: identity.generation,
        }
    }

    fn from_cleanup(authority: &ValidatedVectorCleanupAuthority) -> Self {
        Self {
            scope: authority.scope(),
            index_id: authority.index_id(),
            generation: authority.generation(),
        }
    }

    fn matches(self, identity: &VectorCacheIdentity) -> bool {
        self == Self::from_identity(identity)
    }
}

/// The node a vector cache serves.
///
/// Every writer-or-reader rule of the cache follows from this one value: how a
/// read guard proves a store current, when a refresh may keep its store, and
/// what a hydration pass sweeps.
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq)]
pub(crate) enum VectorCacheRole {
    /// Writer node: every commit that changes this registry's vector rows
    /// passes [`VectorCacheRegistry::prepare_commit`] and is resolved with its
    /// storage outcome. A store hydrated at or before the request sequence is
    /// current while its identity has no unresolved commit and every resolved
    /// commit was evicted from it. Retirement owns every entry, so sweeps
    /// release only fences guarding no entry and no unresolved commit.
    Writer,
    /// Reader node: writer commits arrive without passing any fence, so only a
    /// store hydrated at exactly the request sequence is current. Nothing
    /// retires entries, so sweeps release the swept scope's entries outside
    /// the Active inventory before orphaned fences.
    #[default]
    Reader,
}

impl VectorCacheRole {
    /// Whether `store`'s hydration sequence may serve `snapshot_seq`.
    fn serves(self, store: &VectorMemoryStore, snapshot_seq: u64) -> bool {
        match self {
            Self::Writer => store.is_usable_for_writer_snapshot(snapshot_seq),
            Self::Reader => store.is_visible_to_snapshot(snapshot_seq),
        }
    }
}

/// Why a ready store is not current for one request snapshot.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) enum VectorCacheStaleness {
    /// The store's hydration sequence cannot serve the request sequence.
    SnapshotSequence,
    /// A commit on this identity is unresolved, so its rows may be missing.
    CommitInFlight,
    /// A commit's rows may have changed without being evicted from this store.
    UnevictedCommit,
}

/// Observable lifecycle of one complete vector cache identity.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) enum VectorCacheLifecycle {
    /// No store is published and no reservation is alive; the next pass may
    /// reserve initial hydration.
    Vacant,
    /// A reservation is populating the first store, which readers cannot see.
    Hydrating,
    /// A published store may issue cache read guards.
    Ready,
    /// New reservations and guards are refused while existing ones drain.
    Retiring,
    /// The store is released and may no longer issue guards or be hydrated.
    Closed,
}

/// Published store of one entry and the fence generations it was proven against.
struct ResidentVectorCache {
    store: Arc<VectorMemoryStore>,
    admission: store::VectorMemoryAdmissionBudget,
    /// Fence generation observed before the store's snapshot. A newer fence
    /// generation means a commit may have added rows the store never loaded,
    /// so the next refresh rescans instead of retaining it.
    hydrated_dirty_generation: u64,
    /// Fence generation through which every commit's rows were evicted from
    /// this store; writer-role guards require it to equal the fence.
    evicted_dirty_generation: u64,
}

/// What one entry still admits. A hydration in flight and active readers are
/// not states: they are the entry's live reservation and read guards.
enum VectorCacheEntryState {
    /// Admits one reservation at a time; issues guards once a store is published.
    Open(Option<ResidentVectorCache>),
    /// Refuses reservations and guards while they drain. A published store is
    /// kept so commits resolving meanwhile still evict from it.
    Retiring(Option<ResidentVectorCache>),
    /// Store released; admits nothing until physical cleanup forgets the
    /// tombstone.
    Closed,
}

/// One complete-identity cache entry with reader and publication coordination.
pub(crate) struct VectorMemoryCacheEntry {
    identity: VectorCacheIdentity,
    /// The identity's registry-owned commit fence, shared with any successor entry.
    pending_dirty: Arc<VectorMemoryPendingDirtyRows>,
    state: Mutex<VectorCacheEntryState>,
    /// One permit. A reservation holds it; retirement takes it to wait for that
    /// reservation. Never closed.
    hydration: Arc<Semaphore>,
    /// Read guards share it; retirement takes it exclusively to wait for every
    /// guard.
    readers: Arc<tokio::sync::RwLock<()>>,
}

impl VectorMemoryCacheEntry {
    /// Creates an entry bound to its identity's registry-owned commit fence.
    fn new(
        identity: VectorCacheIdentity,
        pending_dirty: Arc<VectorMemoryPendingDirtyRows>,
        state: VectorCacheEntryState,
    ) -> Self {
        Self {
            identity,
            pending_dirty,
            state: Mutex::new(state),
            hydration: Arc::new(Semaphore::new(1)),
            readers: Arc::default(),
        }
    }

    /// Returns the complete identity that every read guard retains.
    #[cfg(test)]
    pub(crate) const fn identity(&self) -> &VectorCacheIdentity {
        &self.identity
    }

    /// Returns the current lifecycle without exposing resident payloads.
    pub(crate) fn lifecycle(&self) -> VectorCacheLifecycle {
        self.lifecycle_of(&self.state.lock())
    }

    /// Projects `state` and the hydration slot onto the observable lifecycle.
    fn lifecycle_of(&self, state: &VectorCacheEntryState) -> VectorCacheLifecycle {
        match state {
            VectorCacheEntryState::Open(None) if self.hydration.available_permits() == 0 => {
                VectorCacheLifecycle::Hydrating
            }
            VectorCacheEntryState::Open(None) => VectorCacheLifecycle::Vacant,
            VectorCacheEntryState::Open(Some(_)) => VectorCacheLifecycle::Ready,
            VectorCacheEntryState::Retiring(_) => VectorCacheLifecycle::Retiring,
            VectorCacheEntryState::Closed => VectorCacheLifecycle::Closed,
        }
    }

    fn estimated_bytes(&self) -> u64 {
        let VectorCacheEntryState::Open(Some(resident)) = &*self.state.lock() else {
            return 0;
        };
        resident.store.estimated_bytes()
    }

    /// Claims the entry's single hydration slot.
    ///
    /// An open entry grants it to one caller at a time, whether or not a store
    /// is published; the reservation observes the fence generation before the
    /// caller's snapshot. A refusal reports the lifecycle that refused it.
    fn reserve(
        self: &Arc<Self>,
        role: VectorCacheRole,
        admission: store::VectorMemoryAdmissionBudget,
    ) -> Result<VectorCacheReservation, VectorCacheLifecycle> {
        let state = self.state.lock();
        let VectorCacheEntryState::Open(_) = &*state else {
            return Err(self.lifecycle_of(&state));
        };
        let Ok(slot) = Arc::clone(&self.hydration).try_acquire_owned() else {
            return Err(self.lifecycle_of(&state));
        };
        Ok(VectorCacheReservation {
            entry: Arc::clone(self),
            role,
            observed_dirty_generation: self.pending_dirty.generation(),
            admission,
            _slot: slot,
        })
    }

    /// Acquires a reader lease on a store `role` proves current for one snapshot.
    ///
    /// Only a published store of an open entry is readable, and a store `role`
    /// cannot prove current is rejected with its [`VectorCacheStaleness`];
    /// callers fall back to storage rather than guessing cache compatibility.
    /// The checks run under the entry lock that commit eviction also holds, so
    /// a guard is never granted between a commit's row eviction and its
    /// generation advance.
    fn acquire_read_guard(
        self: &Arc<Self>,
        role: VectorCacheRole,
        snapshot_seq: u64,
    ) -> Result<VectorCacheReadGuard, VectorCacheReadGuardError> {
        self.grant_read_guard(|resident| {
            if !role.serves(&resident.store, snapshot_seq) {
                return Err(VectorCacheStaleness::SnapshotSequence);
            }
            match role {
                VectorCacheRole::Writer if self.pending_dirty.has_pending_commits() => {
                    Err(VectorCacheStaleness::CommitInFlight)
                }
                VectorCacheRole::Writer
                    if self.pending_dirty.generation() != resident.evicted_dirty_generation =>
                {
                    Err(VectorCacheStaleness::UnevictedCommit)
                }
                VectorCacheRole::Writer | VectorCacheRole::Reader => Ok(()),
            }
        })
    }

    /// Grants a guard on the published store once `current` accepts it.
    fn grant_read_guard(
        self: &Arc<Self>,
        current: impl FnOnce(&ResidentVectorCache) -> Result<(), VectorCacheStaleness>,
    ) -> Result<VectorCacheReadGuard, VectorCacheReadGuardError> {
        let state = self.state.lock();
        let VectorCacheEntryState::Open(Some(resident)) = &*state else {
            return Err(VectorCacheReadGuardError::Unavailable(
                self.lifecycle_of(&state),
            ));
        };
        current(resident).map_err(VectorCacheReadGuardError::NotCurrent)?;
        let Ok(reader) = Arc::clone(&self.readers).try_read_owned() else {
            return Err(VectorCacheReadGuardError::ReaderLimit);
        };
        Ok(VectorCacheReadGuard {
            entry: Arc::clone(self),
            store: Arc::clone(&resident.store),
            _reader: reader,
        })
    }

    /// Retires, drains, and closes this exact generation entry.
    ///
    /// The first call atomically refuses new reservations and guards. It then
    /// waits for the live reservation and every guard, independently acquires
    /// the all-dirty guard plus publication lock, and closes the entry. No
    /// guard is left, so the store is freed with the registry's reference.
    /// Cancellation leaves it retiring, so a retry resumes safely.
    async fn retire(&self) {
        {
            let mut state = self.state.lock();
            *state = match std::mem::replace(&mut *state, VectorCacheEntryState::Closed) {
                VectorCacheEntryState::Open(resident)
                | VectorCacheEntryState::Retiring(resident) => {
                    VectorCacheEntryState::Retiring(resident)
                }
                VectorCacheEntryState::Closed => return,
            };
        }

        // The hydration semaphore is never closed, so this waits for the live
        // reservation and then holds the slot until the entry is closed.
        let _hydration = self.hydration.acquire().await;
        let _readers = self.readers.write().await;
        let _all_dirty = self.pending_dirty.acquire_all();
        let _publication = self.pending_dirty.lock_publish().await;
        // Bound so the store is freed after the entry lock is released.
        let _retired = std::mem::replace(&mut *self.state.lock(), VectorCacheEntryState::Closed);
    }
}

/// The single hydration slot of one entry, held from reservation until its
/// store is kept, published, or dropped.
///
/// Dropping it, finished or not, releases the slot: an entry whose load never
/// published stays vacant or keeps its published store, and a waiting
/// retirement proceeds.
pub(crate) struct VectorCacheReservation {
    entry: Arc<VectorMemoryCacheEntry>,
    role: VectorCacheRole,
    observed_dirty_generation: u64,
    admission: store::VectorMemoryAdmissionBudget,
    _slot: OwnedSemaphorePermit,
}

impl VectorCacheReservation {
    /// Keeps the published store without a scan when it still serves the fresh
    /// snapshot, matches the assigned budget, and no commit advanced the fence
    /// since it was hydrated.
    ///
    /// Returns the kept store's resident bytes for the caller's admission
    /// accounting and releases the slot, or hands the reservation back for a
    /// load. Under [`VectorCacheRole::Writer`] a newer snapshot alone never
    /// forces a rescan, so writes that touch no fenced vector row keep the
    /// store. The caller must acquire its snapshot after reserving.
    pub(crate) async fn retain_if_current(self, snapshot_seq: u64) -> Result<u64, Self> {
        let retained = {
            let _publication = self.entry.pending_dirty.lock_publish().await;
            let state = self.entry.state.lock();
            match &*state {
                VectorCacheEntryState::Open(Some(resident))
                    if self.role.serves(&resident.store, snapshot_seq)
                        && resident.admission == self.admission
                        && resident.hydrated_dirty_generation == self.observed_dirty_generation
                        && self.entry.pending_dirty.generation()
                            == self.observed_dirty_generation =>
                {
                    Some(resident.store.estimated_bytes())
                }
                VectorCacheEntryState::Open(_)
                | VectorCacheEntryState::Retiring(_)
                | VectorCacheEntryState::Closed => None,
            }
        };
        retained.ok_or(self)
    }

    /// Atomically publishes a built store under the commit lock.
    ///
    /// Existing guards keep their previous `Arc`. A store of equal visibility
    /// replaces the published one, so a smaller admission share takes effect;
    /// an older one is discarded. A commit that advanced the fence since the
    /// reservation, or retirement, always wins. A store that is not published
    /// is dropped, and the registry is its only owner, so it is freed.
    pub(crate) async fn finish(self, store: VectorMemoryStore) {
        assert_eq!(
            store.scope(),
            self.entry.identity.scope(),
            "a reservation publishes only a store of its own scope"
        );
        assert_eq!(
            store.index_id(),
            self.entry.identity.physical_index_id(),
            "a reservation publishes only a store of its own physical index"
        );
        let visible_seq = store.visible_seq();
        let resident = ResidentVectorCache {
            store: Arc::new(store),
            admission: self.admission,
            hydrated_dirty_generation: self.observed_dirty_generation,
            evicted_dirty_generation: self.observed_dirty_generation,
        };
        let rejected = {
            let _publication = self.entry.pending_dirty.lock_publish().await;
            let current = self.entry.pending_dirty.generation() == self.observed_dirty_generation;
            let mut state = self.entry.state.lock();
            match &mut *state {
                VectorCacheEntryState::Open(published)
                    if current
                        && published
                            .as_ref()
                            .is_none_or(|old| visible_seq >= old.store.visible_seq()) =>
                {
                    *published = Some(resident);
                    None
                }
                VectorCacheEntryState::Open(_)
                | VectorCacheEntryState::Retiring(_)
                | VectorCacheEntryState::Closed => Some(resident),
            }
        };
        // Freed here, after both locks are released.
        drop(rejected);
    }
}

#[cfg(test)]
impl VectorCacheReservation {
    /// Finishes with `store` and reports whether the entry now serves it.
    pub(crate) async fn finish_published(self, store: VectorMemoryStore) -> bool {
        let entry = Arc::clone(&self.entry);
        let published = || match &*entry.state.lock() {
            VectorCacheEntryState::Open(Some(resident))
            | VectorCacheEntryState::Retiring(Some(resident)) => Some(Arc::as_ptr(&resident.store)),
            VectorCacheEntryState::Open(None)
            | VectorCacheEntryState::Retiring(None)
            | VectorCacheEntryState::Closed => None,
        };
        // A newly published store is allocated while its predecessor is
        // still published, so the two never share an address.
        let before = published();
        self.finish(store).await;
        published().is_some_and(|after| Some(after) != before)
    }
}

/// Shared reader lease on one exact generation's published store.
///
/// Retirement waits until every guard is dropped; dropping one touches no
/// entry state.
pub(crate) struct VectorCacheReadGuard {
    entry: Arc<VectorMemoryCacheEntry>,
    store: Arc<VectorMemoryStore>,
    _reader: OwnedRwLockReadGuard<()>,
}

impl VectorCacheReadGuard {
    /// Returns the exact identity whose reader lease this guard holds.
    #[cfg(test)]
    pub(crate) fn identity(&self) -> &VectorCacheIdentity {
        self.entry.identity()
    }

    /// Returns the resident store while retaining active-reader ownership.
    pub(crate) fn store(&self) -> &Arc<VectorMemoryStore> {
        &self.store
    }

    /// Returns shared commit-window dirty tracking for cache bypass checks.
    pub(crate) fn pending_dirty(&self) -> &Arc<VectorMemoryPendingDirtyRows> {
        &self.entry.pending_dirty
    }
}

/// Storage outcome that resolves one pending commit fence.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) enum VectorCacheCommitOutcome {
    /// Storage rejected the batch before applying it, so no cached row changed.
    Rejected,
    /// Storage applied the batch, or failed after it may have been applied.
    MaybeApplied,
}

/// Pre-commit fence for one exact generation's transaction-local dirty rows.
///
/// It holds the identity's registry-owned fence from before the storage commit
/// until [`Self::resolve`] observes the storage outcome, so commit-fenced reads
/// never attach a store while this commit's rows may be visible but not yet
/// evicted.
pub(crate) struct VectorCachePendingCommit {
    /// Entry registered when the commit was prepared, if one existed.
    entry: Option<Arc<VectorMemoryCacheEntry>>,
    fence: Arc<VectorMemoryPendingDirtyRows>,
    dirty_rows: Arc<VectorMemoryDirtyRows>,
    _pending_guard: VectorMemoryPendingDirtyGuard,
    resolved: bool,
}

impl VectorCachePendingCommit {
    /// Releases the fence once the storage outcome is known.
    ///
    /// A rejected batch releases it unchanged. Any other outcome evicts the
    /// dirty rows from the published store under the publication lock and
    /// advances the fence generation; the store stays attachable only if every
    /// earlier commit was evicted from it too. Nothing is republished here: a
    /// later snapshot either uses the evicted store, whose absent rows fall
    /// back to storage, or an independently hydrated store.
    ///
    /// The commit counts as resolved only once its outcome has been applied,
    /// so a future dropped while it waits for the publication lock falls back
    /// to the conservative invalidation in `Drop`.
    pub(crate) async fn resolve(mut self, outcome: VectorCacheCommitOutcome) {
        match outcome {
            VectorCacheCommitOutcome::Rejected => {}
            VectorCacheCommitOutcome::MaybeApplied => {
                let _publication = self.fence.lock_publish().await;
                'evict: {
                    let Some(entry) = &self.entry else {
                        // A store first published after preparation recorded
                        // the pre-advance generation, so it stays unattachable
                        // until a refresh observes this commit.
                        self.fence.bump_generation();
                        break 'evict;
                    };
                    let mut state = entry.state.lock();
                    let (VectorCacheEntryState::Open(Some(resident))
                    | VectorCacheEntryState::Retiring(Some(resident))) = &mut *state
                    else {
                        self.fence.bump_generation();
                        break 'evict;
                    };
                    for node_id in self.dirty_rows.dirty_nodes() {
                        resident.store.remove_node(node_id);
                    }
                    for (layer, node_id) in self.dirty_rows.dirty_upper_neighbors() {
                        resident.store.remove_upper_neighbors(layer, node_id);
                    }
                    let replaced = self.fence.bump_generation();
                    if resident.evicted_dirty_generation == replaced {
                        // Mirrors the wrapping `fetch_add` that advanced the fence.
                        resident.evicted_dirty_generation = replaced.wrapping_add(1);
                    }
                }
            }
        }
        self.resolved = true;
    }
}

impl Drop for VectorCachePendingCommit {
    /// Invalidates conservatively when the storage outcome was never applied.
    ///
    /// Advancing the fence without advancing any store's evicted generation
    /// leaves every published store unattachable to commit-fenced reads until
    /// a refresh that observes the advance rehydrates it; guards held already
    /// were granted before this commit was prepared, so their snapshots precede
    /// it. This covers a commit dropped before [`Self::resolve`] and a resolve
    /// cancelled while it waits for the publication lock. Production commits
    /// resolve through `commit_fenced`, whose detached task the caller cannot
    /// cancel, so this path follows only a panic or runtime shutdown.
    fn drop(&mut self) {
        if !self.resolved {
            self.fence.bump_generation();
        }
    }
}

/// Reason an exact vector cache entry cannot issue a read guard.
#[derive(Debug, Clone, Copy, PartialEq, Eq, thiserror::Error)]
pub(crate) enum VectorCacheReadGuardError {
    /// No cache entry has been admitted for this exact descriptor identity.
    #[error("vector cache generation is absent")]
    Absent,
    /// Only `Ready` entries may be read; callers should use durable storage.
    #[error("vector cache generation is not readable while {0:?}")]
    Unavailable(VectorCacheLifecycle),
    /// The published store is not proven current for the request snapshot.
    #[error("vector cache store is not current for the request snapshot: {0:?}")]
    NotCurrent(VectorCacheStaleness),
    /// The entry already leases its store to the most readers a lease counts.
    #[error("vector cache generation has no reader lease left")]
    ReaderLimit,
}

/// Outcome of closing an exact generation in the process-local registry.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) enum VectorCacheRetirement {
    /// Drop installed a closed tombstone before any cache admission occurred.
    ClosedEmpty,
    /// An existing matching entry was drained and closed.
    ClosedResident,
}

/// Entries and commit fences of the identities in one data scope.
#[derive(Default)]
struct VectorCacheScopeState {
    entries: HashMap<VectorCacheIdentity, Arc<VectorMemoryCacheEntry>>,
    /// One commit fence per identity, outliving entries so a commit prepared
    /// before an entry exists, or while one is replaced, still fences it.
    fences: HashMap<VectorCacheIdentity, Arc<VectorMemoryPendingDirtyRows>>,
}

/// Registry keyed by the complete validated vector generation descriptor.
///
/// Identities are grouped by their data scope so the per-scope sweep that
/// every hydration pass runs visits only that scope's entries and fences,
/// keeping one pass linear in the registry size however many scopes exist. A
/// scope's state is dropped once it holds neither entries nor fences.
#[derive(Default)]
struct VectorCacheRegistryState {
    scopes: HashMap<DataScope, VectorCacheScopeState>,
    retired_generations: HashSet<VectorCacheGenerationFence>,
}

/// Atomic owner of exact cache entries, commit fences, and retirement fences.
#[derive(Default)]
pub(crate) struct VectorCacheRegistry {
    state: RwLock<VectorCacheRegistryState>,
    role: VectorCacheRole,
}

impl VectorCacheRegistry {
    /// Creates an empty registry for the node `role` describes.
    pub(crate) fn new(role: VectorCacheRole) -> Self {
        Self {
            state: RwLock::default(),
            role,
        }
    }

    /// Sum the approximate bytes in currently published resident stores.
    pub(crate) fn estimated_bytes(&self) -> u64 {
        self.state
            .read()
            .scopes
            .values()
            .flat_map(|scope| scope.entries.values())
            .fold(0_u64, |total, entry| {
                total.saturating_add(entry.estimated_bytes())
            })
    }

    /// Claims the single hydration slot of an exact descriptor.
    ///
    /// This is the background loader's only entry point. An absent identity
    /// gets a new open entry, or a closed one when cleanup fenced its
    /// generation; existing entries in any lifecycle, including closed
    /// tombstones, are reserved rather than replaced, so recreation must carry
    /// a distinct lifecycle generation. A refusal reports the lifecycle that
    /// refused it.
    pub(crate) fn prepare_hydration(
        &self,
        handle: &ValidatedVectorGenerationHandle,
        admission: store::VectorMemoryAdmissionBudget,
    ) -> Result<VectorCacheReservation, VectorCacheLifecycle> {
        let identity = VectorCacheIdentity::from_validated(handle);
        let mut state = self.state.write();
        let VectorCacheRegistryState {
            scopes,
            retired_generations,
        } = &mut *state;
        let retired =
            retired_generations.contains(&VectorCacheGenerationFence::from_identity(&identity));
        let VectorCacheScopeState { entries, fences } = scopes.entry(identity.scope()).or_default();
        entries
            .entry(identity)
            .or_insert_with_key(|identity| {
                Arc::new(VectorMemoryCacheEntry::new(
                    identity.clone(),
                    Arc::clone(fences.entry(identity.clone()).or_default()),
                    if retired {
                        VectorCacheEntryState::Closed
                    } else {
                        VectorCacheEntryState::Open(None)
                    },
                ))
            })
            .reserve(self.role, admission)
    }

    /// Acquires the identity's commit fence before one storage commit.
    ///
    /// The fence is created when absent, so a commit is fenced even before the
    /// first hydration creates the cache entry; an entry created later shares
    /// the fence, and its hydration observes this commit's generation advance.
    /// Empty write sets return `None`. The returned value must live across
    /// `DbTransaction::commit` and be resolved with the storage outcome.
    pub(crate) fn prepare_commit(
        &self,
        write: &super::commit::VectorCacheWriteEntry,
    ) -> Option<VectorCachePendingCommit> {
        let dirty_rows = write.dirty_rows()?;
        if dirty_rows.is_empty() {
            return None;
        }
        let identity = VectorCacheIdentity::from_validated(write.handle());
        let (entry, fence) = {
            let mut state = self.state.write();
            let scope = state.scopes.entry(identity.scope()).or_default();
            let fence = Arc::clone(scope.fences.entry(identity.clone()).or_default());
            (scope.entries.get(&identity).cloned(), fence)
        };
        let pending_guard = fence.acquire(dirty_rows);
        Some(VectorCachePendingCommit {
            entry,
            fence,
            dirty_rows: Arc::clone(dirty_rows),
            _pending_guard: pending_guard,
            resolved: false,
        })
    }

    /// Acquires a guard on a store proven current for `snapshot_seq`.
    ///
    /// Read factories use this non-creating lookup so a cache miss cannot
    /// accidentally claim hydration ownership. Absent, unreadable, and
    /// not-current entries are explicit storage-fallback results.
    pub(crate) fn read_guard_for(
        &self,
        handle: &ValidatedVectorGenerationHandle,
        snapshot_seq: u64,
    ) -> Result<VectorCacheReadGuard, VectorCacheReadGuardError> {
        let identity = VectorCacheIdentity::from_validated(handle);
        let Some(entry) = self
            .state
            .read()
            .scopes
            .get(&identity.scope())
            .and_then(|scope| scope.entries.get(&identity))
            .cloned()
        else {
            return Err(VectorCacheReadGuardError::Absent);
        };
        entry.acquire_read_guard(self.role, snapshot_seq)
    }

    /// Acquires the published store without a currency proof, for inspection only.
    #[cfg(test)]
    pub(crate) fn resident_guard_for(
        &self,
        handle: &ValidatedVectorGenerationHandle,
    ) -> Result<VectorCacheReadGuard, VectorCacheReadGuardError> {
        let identity = VectorCacheIdentity::from_validated(handle);
        let Some(entry) = self
            .state
            .read()
            .scopes
            .get(&identity.scope())
            .and_then(|scope| scope.entries.get(&identity))
            .cloned()
        else {
            return Err(VectorCacheReadGuardError::Absent);
        };
        entry.grant_read_guard(|_| Ok(()))
    }

    /// Publishes `store` through a fresh unbounded reservation, as a hydration
    /// pass would; `false` when the identity refused the reservation or the
    /// store.
    #[cfg(test)]
    pub(crate) async fn publish_hydrated(
        &self,
        handle: &ValidatedVectorGenerationHandle,
        store: VectorMemoryStore,
    ) -> bool {
        let Ok(reservation) =
            self.prepare_hydration(handle, store::VectorMemoryAdmissionBudget::Unbounded)
        else {
            return false;
        };
        reservation.finish_published(store).await
    }

    /// Returns the registered entry for `handle` without creating one.
    #[cfg(test)]
    pub(crate) fn entry(
        &self,
        handle: &ValidatedVectorGenerationHandle,
    ) -> Option<Arc<VectorMemoryCacheEntry>> {
        let identity = VectorCacheIdentity::from_validated(handle);
        self.state
            .read()
            .scopes
            .get(&identity.scope())
            .and_then(|scope| scope.entries.get(&identity))
            .cloned()
    }

    /// Closes the exact descriptor identity and retains a closed tombstone.
    ///
    /// Drop calls this before the first physical delete. Existing cache read
    /// guards keep their immutable `Arc` alive while new guards are rejected.
    /// If no cache was admitted, a closed tombstone still prevents hydration
    /// from racing later physical cleanup.
    pub(crate) async fn retire(
        &self,
        handle: &ValidatedVectorGenerationHandle,
    ) -> VectorCacheRetirement {
        let identity = VectorCacheIdentity::from_validated(handle);
        let entry = {
            let mut state = self.state.write();
            let VectorCacheScopeState { entries, fences } =
                state.scopes.entry(identity.scope()).or_default();
            match entries.entry(identity) {
                hash_map::Entry::Occupied(entry) => Some(Arc::clone(entry.get())),
                hash_map::Entry::Vacant(entry) => {
                    let cache_entry = Arc::new(VectorMemoryCacheEntry::new(
                        entry.key().clone(),
                        Arc::clone(fences.entry(entry.key().clone()).or_default()),
                        VectorCacheEntryState::Closed,
                    ));
                    entry.insert(cache_entry);
                    None
                }
            }
        };
        let Some(entry) = entry else {
            return VectorCacheRetirement::ClosedEmpty;
        };
        entry.retire().await;
        VectorCacheRetirement::ClosedResident
    }

    /// Atomically fences and drains every cache revision/partition in a generation.
    ///
    /// Installing the generation fence and collecting existing entries happen
    /// under one lock. A concurrent stale hydration therefore either appears in
    /// the collected set or observes the fence and receives a closed entry.
    pub(crate) async fn retire_cleanup_generation(
        &self,
        authority: &ValidatedVectorCleanupAuthority,
    ) -> usize {
        let fence = VectorCacheGenerationFence::from_cleanup(authority);
        let entries = {
            let mut state = self.state.write();
            state.retired_generations.insert(fence);
            state
                .scopes
                .get(&fence.scope)
                .into_iter()
                .flat_map(|scope| scope.entries.iter())
                .filter(|(identity, _)| fence.matches(identity))
                .map(|(_, entry)| Arc::clone(entry))
                .collect::<Vec<_>>()
        };
        let count = entries.len();
        for entry in entries {
            entry.retire().await;
        }
        count
    }

    /// Releases process-local state of `scope` that no Active generation or
    /// commit needs.
    ///
    /// On a [`VectorCacheRole::Reader`] registry (reader nodes never run drop
    /// or partition retirement) entries outside `active` are removed first;
    /// `Retiring` and `Closed` entries are retirement tombstones owned by
    /// physical cleanup and are always kept. Removing any other entry only
    /// causes storage fallback: a retained read guard keeps its own entry and
    /// store alive until it is dropped. Every sweep then drops fences that
    /// only this map references: they guard no entry and no unresolved
    /// commit, and the next commit or entry for that identity creates a fresh
    /// one. Only `scope`'s identities are visited, so each loaded scope pays
    /// for its own state once per pass.
    pub(crate) fn sweep(&self, scope: DataScope, active: &HashSet<VectorCacheIdentity>) {
        let mut state = self.state.write();
        let hash_map::Entry::Occupied(mut scoped) = state.scopes.entry(scope) else {
            return;
        };
        let VectorCacheScopeState { entries, fences } = scoped.get_mut();
        match self.role {
            VectorCacheRole::Writer => {}
            VectorCacheRole::Reader => entries.retain(|identity, entry| {
                active.contains(identity)
                    || matches!(
                        entry.lifecycle(),
                        VectorCacheLifecycle::Retiring | VectorCacheLifecycle::Closed
                    )
            }),
        }
        fences.retain(|identity, fence| {
            entries.contains_key(identity) || Arc::strong_count(fence) > 1
        });
        if entries.is_empty() && fences.is_empty() {
            scoped.remove();
        }
    }

    /// Removes a generation fence after its terminal durable cleanup commit.
    ///
    /// The caller invokes this only from the outbox post-commit hook. Every
    /// matching entry must already be closed; otherwise the fence is retained.
    pub(crate) fn forget_cleanup_generation(
        &self,
        authority: &ValidatedVectorCleanupAuthority,
    ) -> bool {
        let generation = VectorCacheGenerationFence::from_cleanup(authority);
        let mut state = self.state.write();
        let VectorCacheRegistryState {
            scopes,
            retired_generations,
        } = &mut *state;
        let hash_map::Entry::Occupied(mut scoped) = scopes.entry(generation.scope) else {
            return retired_generations.remove(&generation);
        };
        let VectorCacheScopeState { entries, fences } = scoped.get_mut();
        if entries.iter().any(|(identity, entry)| {
            generation.matches(identity) && entry.lifecycle() != VectorCacheLifecycle::Closed
        }) {
            return false;
        }
        entries.retain(|identity, _| !generation.matches(identity));
        fences.retain(|identity, fence| {
            !generation.matches(identity) || Arc::strong_count(fence) > 1
        });
        if entries.is_empty() && fences.is_empty() {
            scoped.remove();
        }
        retired_generations.remove(&generation)
    }

    /// Removes a closed tombstone only after exact physical absence is durable.
    ///
    /// Returning `false` means the identity was absent or not yet closed. This
    /// prevents cleanup from accidentally making a `Vacant`, `Hydrating`,
    /// `Ready`, or `Retiring` identity insertable again. The identity's fence
    /// is released too unless an unresolved commit or retained guard holds it.
    pub(crate) fn forget_closed(&self, identity: &VectorCacheIdentity) -> bool {
        let mut state = self.state.write();
        let hash_map::Entry::Occupied(mut scoped) = state.scopes.entry(identity.scope()) else {
            return false;
        };
        let VectorCacheScopeState { entries, fences } = scoped.get_mut();
        let Some(entry) = entries.get(identity) else {
            return false;
        };
        if entry.lifecycle() != VectorCacheLifecycle::Closed {
            return false;
        }
        entries.remove(identity);
        if fences
            .get(identity)
            .is_some_and(|fence| Arc::strong_count(fence) == 1)
        {
            fences.remove(identity);
        }
        if entries.is_empty() && fences.is_empty() {
            scoped.remove();
        }
        true
    }

    /// Forgets a tombstone by the same validated handle used for retirement.
    ///
    /// Physical cleanup uses this after its transaction has deleted the exact
    /// descriptor and ownership record. Keeping projection here prevents the
    /// cleaner from reconstructing a partial cache identity independently.
    pub(crate) fn forget_validated_closed(&self, handle: &ValidatedVectorGenerationHandle) -> bool {
        self.forget_closed(&VectorCacheIdentity::from_validated(handle))
    }
}

#[cfg(test)]
#[path = "../../../../tests/unit/vector/memory_registry.rs"]
mod contract_tests;

#[cfg(test)]
#[path = "../../../../tests/unit/vector/cache_entry_pins.rs"]
mod entry_pins;

#[cfg(test)]
mod tests {

    use std::num::NonZeroU64;

    use super::*;
    use crate::search::vector::distance::Cosine;
    use crate::search::vector::{VectorDimension, VectorGenerationIdentity};

    fn validated_exact(
        scope: DataScope,
        index_id: u64,
        generation: u64,
        physical_index_id: u64,
        record_revision: u64,
    ) -> ValidatedVectorGenerationHandle {
        let identity = VectorGenerationIdentity::try_new(
            scope,
            index_id,
            format!("vector-cache-generation-{generation}"),
            physical_index_id,
            NonZeroU64::new(generation).unwrap(),
            record_revision,
            crate::index_lifecycle::IndexElementKind::Node,
            VectorDimension::try_new(3).unwrap(),
        )
        .unwrap();
        ValidatedVectorGenerationHandle::create_current::<Cosine>(identity).unwrap()
    }

    fn validated(generation: u64) -> ValidatedVectorGenerationHandle {
        validated_exact(DataScope::LegacyUnscoped, 7, generation, 70, 1)
    }

    fn cleaning_authority() -> (
        ValidatedVectorCleanupAuthority,
        ValidatedVectorGenerationHandle,
    ) {
        let definition = crate::config::VectorIndexDefinition::new_node(
            "Document",
            "embedding",
            3,
            crate::search::vector::VectorDistanceMetric::Cosine,
        )
        .unwrap();
        let definition =
            crate::index_lifecycle::ValidatedVectorIndexDefinition::try_from_runtime(&definition)
                .unwrap();
        let build_operation = crate::index_lifecycle::IndexOperationId::new_v4();
        let active = crate::index_lifecycle::IndexRecordV2::building(
            crate::index_lifecycle::IndexId::new(7).unwrap(),
            crate::index_lifecycle::ValidatedDynamicIndexDefinition::Vector(definition.clone()),
            crate::index_lifecycle::IndexRevision::initial(),
            crate::index_lifecycle::PhysicalGeneration::Vector {
                generation: crate::index_lifecycle::IndexGenerationId::initial(),
                layout: crate::index_lifecycle::VectorPhysicalLayout::Unpartitioned {
                    physical_index_id: crate::index_lifecycle::VectorPhysicalIndexId::new(70)
                        .unwrap(),
                },
                descriptor: crate::index_lifecycle::VectorGenerationDescriptor::for_definition(
                    &definition,
                ),
            },
            build_operation,
        )
        .unwrap()
        .transition(crate::index_lifecycle::IndexStateTransition::Activate)
        .unwrap();
        let active_handle = crate::index_lifecycle::ActiveIndexHandle::try_from_record(
            DataScope::LegacyUnscoped,
            &active,
        )
        .unwrap();
        let generation = ValidatedVectorGenerationHandle::try_from_active::<Cosine>(
            &active_handle,
            crate::index_lifecycle::VectorPhysicalIndexId::new(70).unwrap(),
        )
        .unwrap();
        let drop_operation = crate::index_lifecycle::IndexOperationId::new_v4();
        let dropping = active
            .transition(crate::index_lifecycle::IndexStateTransition::BeginDrop {
                drop_operation_id: drop_operation,
            })
            .unwrap();
        let authority = ValidatedVectorCleanupAuthority::try_from_cleaning::<Cosine>(
            DataScope::LegacyUnscoped,
            &dropping,
            drop_operation,
        )
        .unwrap();
        (authority, generation)
    }

    fn store(identity: &VectorCacheIdentity) -> VectorMemoryStore {
        VectorMemoryStoreBuilder::new(identity.scope(), identity.physical_index_id(), 0).build()
    }

    /// Builds a store hydrated at `visible_seq` that caches `node_id` as `value`.
    pub(super) fn store_at(
        handle: &ValidatedVectorGenerationHandle,
        visible_seq: u64,
        node_id: u64,
        value: &'static [u8],
    ) -> VectorMemoryStore {
        let mut store =
            VectorMemoryStoreBuilder::new(handle.scope(), handle.physical_index_id(), visible_seq);
        store.insert_upper_vector(node_id, Bytes::from_static(value));
        store.build()
    }

    /// The store `handle` publishes now, held outside any read guard.
    pub(super) fn resident(
        registry: &VectorCacheRegistry,
        handle: &ValidatedVectorGenerationHandle,
    ) -> Arc<VectorMemoryStore> {
        Arc::clone(registry.resident_guard_for(handle).unwrap().store())
    }

    /// Prepares one commit whose write set dirties `node_id`.
    fn prepare_dirty_commit(
        registry: &VectorCacheRegistry,
        handle: &ValidatedVectorGenerationHandle,
        node_id: u64,
    ) -> VectorCachePendingCommit {
        let writes = super::super::commit::VectorCacheWriteSet::default();
        writes.dirty_rows_for(handle).mark_node_dirty(node_id);
        registry
            .prepare_commit(&writes.entries().pop().unwrap())
            .expect("a non-empty write set is fenced")
    }

    /// Reserves the first hydration of an identity with no published store.
    pub(super) fn reserve_initial(
        registry: &VectorCacheRegistry,
        handle: &ValidatedVectorGenerationHandle,
        admission: store::VectorMemoryAdmissionBudget,
    ) -> VectorCacheReservation {
        let Ok(initial) = registry.prepare_hydration(handle, admission) else {
            panic!("the identity must grant initial hydration");
        };
        assert_eq!(initial.entry.lifecycle(), VectorCacheLifecycle::Hydrating);
        initial
    }

    /// Reserves the single refresh of a ready identity.
    pub(super) fn reserve_refresh(
        registry: &VectorCacheRegistry,
        handle: &ValidatedVectorGenerationHandle,
        admission: store::VectorMemoryAdmissionBudget,
    ) -> VectorCacheReservation {
        let Ok(refresh) = registry.prepare_hydration(handle, admission) else {
            panic!("a ready identity must grant one refresh");
        };
        assert_eq!(refresh.entry.lifecycle(), VectorCacheLifecycle::Ready);
        refresh
    }

    /// Publishes `store` through the production initial-hydration reservation.
    async fn publish_initial(
        registry: &VectorCacheRegistry,
        handle: &ValidatedVectorGenerationHandle,
        store: VectorMemoryStore,
    ) -> bool {
        reserve_initial(
            registry,
            handle,
            store::VectorMemoryAdmissionBudget::Unbounded,
        )
        .finish_published(store)
        .await
    }

    /// Returns every identity whose commit fence the registry still holds.
    fn fenced_identities(registry: &VectorCacheRegistry) -> HashSet<VectorCacheIdentity> {
        registry
            .state
            .read()
            .scopes
            .values()
            .flat_map(|scope| scope.fences.keys().cloned())
            .collect()
    }

    /// Returns the staleness that rejects a guard for `snapshot_seq`, if any.
    fn staleness(
        registry: &VectorCacheRegistry,
        handle: &ValidatedVectorGenerationHandle,
        snapshot_seq: u64,
    ) -> Option<VectorCacheStaleness> {
        match registry.read_guard_for(handle, snapshot_seq) {
            Ok(_) => None,
            Err(VectorCacheReadGuardError::NotCurrent(staleness)) => Some(staleness),
            Err(error) => panic!("a ready store must be readable or not current: {error}"),
        }
    }

    #[test]
    fn identity_is_full_descriptor_and_generation_specific() {
        let first = VectorCacheIdentity::from_validated(&validated(1));
        let same = VectorCacheIdentity::from_validated(&validated(1));
        let successor = VectorCacheIdentity::from_validated(&validated(2));
        let another_scope = VectorCacheIdentity::from_validated(&validated_exact(
            DataScope::Tenant(crate::encoding::keys::scope::TenantId::from_u128(1)),
            7,
            1,
            70,
            1,
        ));
        let another_index = VectorCacheIdentity::from_validated(&validated_exact(
            DataScope::LegacyUnscoped,
            8,
            1,
            70,
            1,
        ));
        let another_physical = VectorCacheIdentity::from_validated(&validated_exact(
            DataScope::LegacyUnscoped,
            7,
            1,
            71,
            1,
        ));
        let another_revision = VectorCacheIdentity::from_validated(&validated_exact(
            DataScope::LegacyUnscoped,
            7,
            1,
            70,
            2,
        ));

        assert_eq!(first, same);
        assert_ne!(first, successor);
        assert_ne!(first, another_scope);
        assert_ne!(first, another_index);
        assert_ne!(first, another_physical);
        assert_ne!(first, another_revision);
        assert_eq!(
            first.generation(),
            crate::index_lifecycle::IndexGenerationId::initial()
        );
        assert_eq!(
            first.index_id(),
            crate::index_lifecycle::IndexId::new(7).unwrap()
        );
        assert_eq!(first.physical_index_id(), 70);
        assert_eq!(
            first.record_revision(),
            crate::index_lifecycle::IndexRevision::initial()
        );
    }

    #[tokio::test]
    async fn retirement_rejects_new_guards_and_waits_for_active_reader() {
        let registry = Arc::new(VectorCacheRegistry::default());
        let handle = validated(1);
        assert!(
            publish_initial(
                &registry,
                &handle,
                store(&VectorCacheIdentity::from_validated(&handle))
            )
            .await
        );
        let entry = registry.entry(&handle).unwrap();
        let guard = registry.resident_guard_for(&handle).unwrap();
        let retirement_registry = Arc::clone(&registry);
        let retirement_handle = handle.clone();
        let retirement =
            tokio::spawn(async move { retirement_registry.retire(&retirement_handle).await });

        tokio::task::yield_now().await;
        assert_eq!(entry.lifecycle(), VectorCacheLifecycle::Retiring);
        assert!(matches!(
            registry.resident_guard_for(&handle),
            Err(VectorCacheReadGuardError::Unavailable(
                VectorCacheLifecycle::Retiring
            ))
        ));
        assert!(!retirement.is_finished());
        drop(guard);

        assert_eq!(
            retirement.await.unwrap(),
            VectorCacheRetirement::ClosedResident
        );
        assert_eq!(entry.lifecycle(), VectorCacheLifecycle::Closed);
        assert!(registry.resident_guard_for(&handle).is_err());
    }

    #[tokio::test]
    async fn generation_cleanup_fence_closes_late_hydration_until_post_commit_forget() {
        let registry = VectorCacheRegistry::default();
        let (authority, stale_active_generation) = cleaning_authority();

        assert_eq!(registry.retire_cleanup_generation(&authority).await, 0);
        assert_eq!(
            registry
                .prepare_hydration(
                    &stale_active_generation,
                    store::VectorMemoryAdmissionBudget::Unbounded
                )
                .err(),
            Some(VectorCacheLifecycle::Closed)
        );
        assert!(registry.forget_cleanup_generation(&authority));

        let reopened = reserve_initial(
            &registry,
            &stale_active_generation,
            store::VectorMemoryAdmissionBudget::Unbounded,
        );
        assert_eq!(reopened.entry.lifecycle(), VectorCacheLifecycle::Hydrating);
    }

    #[tokio::test]
    async fn retiring_hydration_discards_store_and_closed_tombstone_blocks_reopen() {
        let registry = Arc::new(VectorCacheRegistry::default());
        let handle = validated(1);
        let identity = VectorCacheIdentity::from_validated(&handle);
        let initial = reserve_initial(
            &registry,
            &handle,
            store::VectorMemoryAdmissionBudget::Unbounded,
        );
        let entry = Arc::clone(&initial.entry);
        let retirement_registry = Arc::clone(&registry);
        let retirement_handle = handle.clone();
        let retirement =
            tokio::spawn(async move { retirement_registry.retire(&retirement_handle).await });

        tokio::task::yield_now().await;
        assert_eq!(entry.lifecycle(), VectorCacheLifecycle::Retiring);
        assert!(
            !initial
                .finish_published(store_at(&handle, 0, 9, b"stale"))
                .await
        );
        assert_eq!(
            retirement.await.unwrap(),
            VectorCacheRetirement::ClosedResident
        );

        assert_eq!(
            registry
                .prepare_hydration(&handle, store::VectorMemoryAdmissionBudget::Unbounded)
                .err(),
            Some(VectorCacheLifecycle::Closed)
        );
        assert!(Arc::ptr_eq(&entry, &registry.entry(&handle).unwrap()));
        assert!(registry.forget_closed(&identity));
        let replacement = reserve_initial(
            &registry,
            &handle,
            store::VectorMemoryAdmissionBudget::Unbounded,
        );
        assert!(!Arc::ptr_eq(&entry, &replacement.entry));
    }

    #[tokio::test]
    async fn successor_generation_never_reuses_closed_predecessor_entry() {
        let registry = VectorCacheRegistry::default();
        let first = validated(1);
        let successor = validated(2);
        assert!(
            publish_initial(
                &registry,
                &first,
                store(&VectorCacheIdentity::from_validated(&first))
            )
            .await
        );
        let first_entry = registry.entry(&first).unwrap();
        assert_eq!(
            registry.retire(&first).await,
            VectorCacheRetirement::ClosedResident
        );

        let successor_reservation = reserve_initial(
            &registry,
            &successor,
            store::VectorMemoryAdmissionBudget::Unbounded,
        );
        assert_ne!(
            first_entry.identity(),
            successor_reservation.entry.identity()
        );
        assert_eq!(first_entry.lifecycle(), VectorCacheLifecycle::Closed);
    }

    #[tokio::test]
    async fn inactive_sweep_releases_entries_but_keeps_retirement_tombstones() {
        let registry = VectorCacheRegistry::default();
        let kept = validated(1);
        let released = validated(2);
        let retired = validated(3);
        let other_scope = validated_exact(
            DataScope::Tenant(crate::encoding::keys::scope::TenantId::from_u128(1)),
            7,
            1,
            70,
            1,
        );
        for handle in [&kept, &released, &other_scope] {
            assert!(
                publish_initial(
                    &registry,
                    handle,
                    store(&VectorCacheIdentity::from_validated(handle))
                )
                .await
            );
        }
        assert_eq!(
            registry.retire(&retired).await,
            VectorCacheRetirement::ClosedEmpty
        );
        let released_guard = registry.resident_guard_for(&released).unwrap();

        registry.sweep(
            DataScope::LegacyUnscoped,
            &HashSet::from([VectorCacheIdentity::from_validated(&kept)]),
        );

        assert!(registry.resident_guard_for(&kept).is_ok());
        assert!(matches!(
            registry.resident_guard_for(&released),
            Err(VectorCacheReadGuardError::Absent)
        ));
        assert!(
            registry.resident_guard_for(&other_scope).is_ok(),
            "the sweep is bounded to its own scope"
        );
        assert_eq!(
            registry
                .entry(&retired)
                .map(|tombstone| tombstone.lifecycle()),
            Some(VectorCacheLifecycle::Closed),
            "retirement tombstones survive the sweep"
        );
        assert_eq!(
            released_guard.store().visible_seq(),
            0,
            "a retained guard keeps its released store usable"
        );
        drop(released_guard);
    }

    #[tokio::test]
    async fn sweeps_visit_only_their_own_scope_and_drop_emptied_scopes() {
        let registry = VectorCacheRegistry::new(VectorCacheRole::Writer);
        let tenant = DataScope::Tenant(crate::encoding::keys::scope::TenantId::from_u128(1));
        let unscoped = validated(1);
        let scoped = validated_exact(tenant, 7, 1, 70, 1);
        for handle in [&unscoped, &scoped] {
            prepare_dirty_commit(&registry, handle, 7)
                .resolve(VectorCacheCommitOutcome::Rejected)
                .await;
        }
        assert_eq!(
            fenced_identities(&registry).len(),
            2,
            "resolved commits leave one orphaned fence per scope"
        );

        registry.sweep(DataScope::LegacyUnscoped, &HashSet::new());
        assert_eq!(
            fenced_identities(&registry),
            HashSet::from([VectorCacheIdentity::from_validated(&scoped)]),
            "a sweep never visits another scope's fences"
        );
        assert!(
            !registry
                .state
                .read()
                .scopes
                .contains_key(&DataScope::LegacyUnscoped),
            "a scope left without entries or fences is dropped"
        );

        registry.sweep(tenant, &HashSet::new());
        assert!(registry.state.read().scopes.is_empty());
    }

    #[tokio::test]
    async fn drop_before_admission_installs_closed_tombstone() {
        let registry = VectorCacheRegistry::default();
        let handle = validated(1);

        assert_eq!(
            registry.retire(&handle).await,
            VectorCacheRetirement::ClosedEmpty
        );
        assert_eq!(
            registry
                .prepare_hydration(&handle, store::VectorMemoryAdmissionBudget::Unbounded)
                .err(),
            Some(VectorCacheLifecycle::Closed)
        );
        assert!(registry.forget_validated_closed(&handle));
    }

    #[tokio::test]
    async fn pending_commit_fences_then_evicts_while_abort_publishes_nothing() {
        let registry = VectorCacheRegistry::default();
        let handle = validated(1);
        let identity = VectorCacheIdentity::from_validated(&handle);
        let mut builder =
            VectorMemoryStoreBuilder::new(identity.scope(), identity.physical_index_id(), 0);
        builder.insert_simhash(7, crate::search::vector::SimHash::from_bits(11));
        builder.insert_upper_vector(7, Bytes::from_static(b"vector"));
        assert!(publish_initial(&registry, &handle, builder.build()).await);
        let store = resident(&registry, &handle);
        let entry = registry.entry(&handle).unwrap();

        let writes = super::super::commit::VectorCacheWriteSet::default();
        writes.dirty_rows_for(&handle).mark_node_dirty(7);
        let write = writes.entries().pop().unwrap();
        let aborted = registry.prepare_commit(&write).unwrap();
        assert!(entry.pending_dirty.is_node_dirty(7));
        assert!(entry.pending_dirty.has_pending_commits());
        aborted.resolve(VectorCacheCommitOutcome::Rejected).await;
        assert!(!entry.pending_dirty.is_node_dirty(7));
        assert!(!entry.pending_dirty.has_pending_commits());
        assert!(store.get_upper_vector(7).is_some());
        assert_eq!(entry.pending_dirty.generation(), 0);

        let committed = registry.prepare_commit(&write).unwrap();
        assert!(entry.pending_dirty.is_node_dirty(7));
        committed
            .resolve(VectorCacheCommitOutcome::MaybeApplied)
            .await;
        assert!(!entry.pending_dirty.is_node_dirty(7));
        assert!(store.get_simhash(7).is_none());
        assert!(store.get_upper_vector(7).is_none());
        assert_eq!(entry.pending_dirty.generation(), 1);
    }

    #[tokio::test]
    async fn hydration_reservations_publish_immutable_newer_stores_single_flight() {
        let registry = VectorCacheRegistry::default();
        let handle = validated(1);
        let initial = reserve_initial(
            &registry,
            &handle,
            store::VectorMemoryAdmissionBudget::Unbounded,
        );
        assert!(
            initial
                .finish_published(store_at(&handle, 1, 7, b"first"))
                .await
        );
        let old_guard = registry.resident_guard_for(&handle).unwrap();

        let refresh = reserve_refresh(
            &registry,
            &handle,
            store::VectorMemoryAdmissionBudget::Unbounded,
        );
        assert!(matches!(
            registry.prepare_hydration(&handle, store::VectorMemoryAdmissionBudget::Unbounded),
            Err(VectorCacheLifecycle::Ready)
        ));
        assert!(
            refresh
                .finish_published(store_at(&handle, 2, 7, b"second"))
                .await
        );

        assert_eq!(old_guard.store().visible_seq(), 1);
        assert_eq!(
            old_guard.store().get_upper_vector(7).unwrap().as_ref(),
            b"first"
        );
        let new_guard = registry.resident_guard_for(&handle).unwrap();
        assert_eq!(new_guard.store().visible_seq(), 2);
        assert_eq!(
            new_guard.store().get_upper_vector(7).unwrap().as_ref(),
            b"second"
        );
        let equal_refresh = reserve_refresh(
            &registry,
            &handle,
            store::VectorMemoryAdmissionBudget::Unbounded,
        );
        let equal =
            VectorMemoryStoreBuilder::new(DataScope::LegacyUnscoped, handle.physical_index_id(), 2)
                .build();
        assert!(equal_refresh.finish_published(equal).await);
        assert!(registry
            .resident_guard_for(&handle)
            .unwrap()
            .store()
            .get_upper_vector(7)
            .is_none());
        assert_eq!(
            new_guard.store().get_upper_vector(7).unwrap().as_ref(),
            b"second"
        );
    }

    #[tokio::test]
    async fn commit_generation_changes_discard_initial_and_refresh_hydration() {
        let registry = VectorCacheRegistry::default();
        let handle = validated(1);
        let initial = reserve_initial(
            &registry,
            &handle,
            store::VectorMemoryAdmissionBudget::Unbounded,
        );
        initial.entry.pending_dirty.bump_generation();
        assert!(
            !initial
                .finish_published(store_at(&handle, 1, 7, b"stale"))
                .await
        );
        assert_eq!(
            registry
                .entry(&handle)
                .map(|discarded| discarded.lifecycle()),
            Some(VectorCacheLifecycle::Vacant)
        );
        assert!(
            !registry.forget_validated_closed(&handle),
            "a discarded hydration is not a retirement tombstone"
        );

        let initial = reserve_initial(
            &registry,
            &handle,
            store::VectorMemoryAdmissionBudget::Unbounded,
        );
        assert!(
            initial
                .finish_published(store_at(&handle, 2, 7, b"resident"))
                .await
        );
        let published = resident(&registry, &handle);
        let refresh = reserve_refresh(
            &registry,
            &handle,
            store::VectorMemoryAdmissionBudget::Unbounded,
        );
        refresh.entry.pending_dirty.bump_generation();
        assert!(
            !refresh
                .finish_published(store_at(&handle, 3, 7, b"stale-refresh"))
                .await
        );
        assert!(Arc::ptr_eq(
            registry.resident_guard_for(&handle).unwrap().store(),
            &published
        ));
    }

    #[test]
    fn dropped_initial_hydration_returns_the_entry_to_vacant() {
        let registry = VectorCacheRegistry::default();
        let handle = validated(1);
        let initial = reserve_initial(
            &registry,
            &handle,
            store::VectorMemoryAdmissionBudget::Unbounded,
        );
        let entry = Arc::clone(&initial.entry);
        drop(initial);

        assert_eq!(entry.lifecycle(), VectorCacheLifecycle::Vacant);
        assert!(matches!(
            registry.resident_guard_for(&handle),
            Err(VectorCacheReadGuardError::Unavailable(
                VectorCacheLifecycle::Vacant
            ))
        ));
        assert_eq!(entry.estimated_bytes(), 0);
        assert!(!registry.forget_validated_closed(&handle));
        let retry = reserve_initial(
            &registry,
            &handle,
            store::VectorMemoryAdmissionBudget::Unbounded,
        );
        assert!(matches!(
            registry.prepare_hydration(&handle, store::VectorMemoryAdmissionBudget::Unbounded),
            Err(VectorCacheLifecycle::Hydrating)
        ));
        drop(retry);
    }

    #[tokio::test]
    async fn retirement_waits_for_refresh_and_discards_its_unpublished_store() {
        let registry = VectorCacheRegistry::default();
        let handle = validated(1);
        let initial = reserve_initial(
            &registry,
            &handle,
            store::VectorMemoryAdmissionBudget::Unbounded,
        );
        let first =
            VectorMemoryStoreBuilder::new(DataScope::LegacyUnscoped, handle.physical_index_id(), 1)
                .build();
        assert!(initial.finish_published(first).await);
        let refresh = reserve_refresh(
            &registry,
            &handle,
            store::VectorMemoryAdmissionBudget::Unbounded,
        );
        let replacement = store_at(&handle, 2, 7, b"unpublished");
        let retirement = registry.retire(&handle);
        tokio::pin!(retirement);
        assert!(
            tokio::time::timeout(std::time::Duration::from_millis(10), &mut retirement)
                .await
                .is_err()
        );

        assert!(!refresh.finish_published(replacement).await);
        assert_eq!(retirement.await, VectorCacheRetirement::ClosedResident);
        assert!(matches!(
            registry.resident_guard_for(&handle),
            Err(VectorCacheReadGuardError::Unavailable(
                VectorCacheLifecycle::Closed
            ))
        ));
    }

    #[tokio::test]
    async fn exact_sequence_visibility_attaches_only_the_hydrated_sequence() {
        let registry = VectorCacheRegistry::default();
        let handle = validated(1);
        assert!(publish_initial(&registry, &handle, store_at(&handle, 5, 7, b"cached")).await);

        assert_eq!(staleness(&registry, &handle, 5), None);
        assert_eq!(
            staleness(&registry, &handle, 4),
            Some(VectorCacheStaleness::SnapshotSequence)
        );
        assert_eq!(
            staleness(&registry, &handle, 6),
            Some(VectorCacheStaleness::SnapshotSequence),
            "without commit fences a newer snapshot may see rows the store lacks"
        );
        let refresh = reserve_refresh(
            &registry,
            &handle,
            store::VectorMemoryAdmissionBudget::Unbounded,
        );
        assert!(refresh.retain_if_current(5).await.is_ok());
        let refresh = reserve_refresh(
            &registry,
            &handle,
            store::VectorMemoryAdmissionBudget::Unbounded,
        );
        assert!(
            refresh.retain_if_current(6).await.is_err(),
            "a newer exact sequence always rehydrates"
        );
    }

    #[tokio::test]
    async fn commit_fenced_visibility_requires_an_older_store_and_a_quiet_evicted_fence() {
        let registry = VectorCacheRegistry::new(VectorCacheRole::Writer);
        let handle = validated(1);
        let mut builder =
            VectorMemoryStoreBuilder::new(handle.scope(), handle.physical_index_id(), 5);
        builder.insert_upper_vector(7, Bytes::from_static(b"stale"));
        builder.insert_upper_vector(8, Bytes::from_static(b"untouched"));
        assert!(publish_initial(&registry, &handle, builder.build()).await);
        let resident = resident(&registry, &handle);

        assert_eq!(
            staleness(&registry, &handle, 4),
            Some(VectorCacheStaleness::SnapshotSequence)
        );
        assert_eq!(staleness(&registry, &handle, 5), None);
        assert_eq!(
            staleness(&registry, &handle, 9),
            None,
            "writes that pass no vector fence keep an older store current"
        );

        let rejected = prepare_dirty_commit(&registry, &handle, 7);
        assert_eq!(
            staleness(&registry, &handle, 9),
            Some(VectorCacheStaleness::CommitInFlight)
        );
        rejected.resolve(VectorCacheCommitOutcome::Rejected).await;
        assert_eq!(staleness(&registry, &handle, 9), None);
        assert!(resident.get_upper_vector(7).is_some());

        let applied = prepare_dirty_commit(&registry, &handle, 7);
        assert_eq!(
            staleness(&registry, &handle, 9),
            Some(VectorCacheStaleness::CommitInFlight)
        );
        applied
            .resolve(VectorCacheCommitOutcome::MaybeApplied)
            .await;
        let guard = registry
            .read_guard_for(&handle, 9)
            .expect("an evicted store stays current for newer snapshots");
        assert!(guard.store().get_upper_vector(7).is_none());
        assert!(guard.store().get_upper_vector(8).is_some());
        drop(guard);

        let second = prepare_dirty_commit(&registry, &handle, 8);
        second.resolve(VectorCacheCommitOutcome::MaybeApplied).await;
        assert_eq!(
            staleness(&registry, &handle, 9),
            None,
            "consecutive evictions keep advancing the store's evicted generation"
        );
        assert!(resident.get_upper_vector(8).is_none());
    }

    #[tokio::test]
    async fn unresolved_commit_drop_invalidates_until_a_refresh_rehydrates() {
        let registry = VectorCacheRegistry::new(VectorCacheRole::Writer);
        let handle = validated(1);
        assert!(publish_initial(&registry, &handle, store_at(&handle, 5, 7, b"maybe-stale")).await);
        let resident = resident(&registry, &handle);

        let abandoned = prepare_dirty_commit(&registry, &handle, 7);
        drop(abandoned);

        assert_eq!(
            staleness(&registry, &handle, 9),
            Some(VectorCacheStaleness::UnevictedCommit),
            "an unobserved outcome may have changed rows the store still holds"
        );
        let refresh = reserve_refresh(
            &registry,
            &handle,
            store::VectorMemoryAdmissionBudget::Unbounded,
        );
        let refresh = refresh
            .retain_if_current(9)
            .await
            .expect_err("the store is not retained");
        assert!(
            refresh
                .finish_published(store_at(&handle, 9, 7, b"fresh"))
                .await
        );
        let guard = registry.read_guard_for(&handle, 9).unwrap();
        assert_eq!(
            guard.store().get_upper_vector(7).as_deref(),
            Some(b"fresh".as_slice())
        );
        assert_eq!(
            staleness(&registry, &handle, 8),
            Some(VectorCacheStaleness::SnapshotSequence)
        );
        assert_eq!(
            resident.get_upper_vector(7).as_deref(),
            Some(b"maybe-stale".as_slice()),
            "the superseded store is never attached again"
        );
    }

    #[tokio::test]
    async fn resolve_cancelled_before_the_publication_lock_invalidates_conservatively() {
        use futures::FutureExt;

        let registry = VectorCacheRegistry::new(VectorCacheRole::Writer);
        let handle = validated(1);
        assert!(publish_initial(&registry, &handle, store_at(&handle, 5, 7, b"pre-commit")).await);
        let resident = resident(&registry, &handle);
        let applied = prepare_dirty_commit(&registry, &handle, 7);
        let fence = Arc::clone(&applied.fence);

        let publication = fence.lock_publish().await;
        assert!(
            applied
                .resolve(VectorCacheCommitOutcome::MaybeApplied)
                .now_or_never()
                .is_none(),
            "resolution waits for the held publication lock and is then dropped"
        );
        drop(publication);

        assert!(!fence.has_pending_commits());
        assert_eq!(
            resident.get_upper_vector(7).as_deref(),
            Some(b"pre-commit".as_slice()),
            "the cancelled resolution evicted nothing"
        );
        assert_eq!(
            staleness(&registry, &handle, 9),
            Some(VectorCacheStaleness::UnevictedCommit),
            "an applied commit whose eviction never ran must not expose its stale rows"
        );
    }

    #[tokio::test]
    async fn commit_fenced_refresh_retains_across_sequences_until_a_commit_resolves() {
        let registry = VectorCacheRegistry::new(VectorCacheRole::Writer);
        let handle = validated(1);
        assert!(publish_initial(&registry, &handle, store_at(&handle, 3, 7, b"resident")).await);
        let resident = resident(&registry, &handle);

        let refresh = reserve_refresh(
            &registry,
            &handle,
            store::VectorMemoryAdmissionBudget::Unbounded,
        );
        assert_eq!(
            refresh.retain_if_current(10).await.ok(),
            Some(resident.estimated_bytes()),
            "non-vector commits advance the snapshot without forcing a rescan"
        );
        assert!(Arc::ptr_eq(
            registry.read_guard_for(&handle, 10).unwrap().store(),
            &resident
        ));

        prepare_dirty_commit(&registry, &handle, 9)
            .resolve(VectorCacheCommitOutcome::MaybeApplied)
            .await;
        let refresh = reserve_refresh(
            &registry,
            &handle,
            store::VectorMemoryAdmissionBudget::Unbounded,
        );
        let refresh = refresh
            .retain_if_current(10)
            .await
            .expect_err("a resolved vector commit may have added rows, so the store is rescanned");
        assert!(
            refresh
                .finish_published(store_at(&handle, 10, 9, b"added"))
                .await
        );
        let refresh = reserve_refresh(
            &registry,
            &handle,
            store::VectorMemoryAdmissionBudget::Unbounded,
        );
        assert!(refresh.retain_if_current(12).await.is_ok());
    }

    #[tokio::test]
    async fn commit_prepared_before_admission_discards_a_crossing_initial_hydration() {
        let registry = VectorCacheRegistry::new(VectorCacheRole::Writer);
        let handle = validated(1);
        let pending = prepare_dirty_commit(&registry, &handle, 7);
        assert!(matches!(
            registry.resident_guard_for(&handle),
            Err(VectorCacheReadGuardError::Absent)
        ));

        let initial = reserve_initial(
            &registry,
            &handle,
            store::VectorMemoryAdmissionBudget::Unbounded,
        );
        assert!(
            Arc::ptr_eq(&initial.entry.pending_dirty, &pending.fence),
            "an entry created after the commit adopts the commit's fence"
        );
        let crossed = store_at(&handle, 1, 7, b"pre-commit");
        pending
            .resolve(VectorCacheCommitOutcome::MaybeApplied)
            .await;

        assert!(!initial.finish_published(crossed).await);
        assert!(publish_initial(&registry, &handle, store_at(&handle, 2, 7, b"post-commit")).await);
        let guard = registry.read_guard_for(&handle, 2).unwrap();
        assert_eq!(
            guard.store().get_upper_vector(7).as_deref(),
            Some(b"post-commit".as_slice())
        );
    }

    #[tokio::test]
    async fn store_published_during_an_unadmitted_commit_waits_for_a_refresh() {
        let registry = VectorCacheRegistry::new(VectorCacheRole::Writer);
        let handle = validated(1);
        let pending = prepare_dirty_commit(&registry, &handle, 7);
        assert!(
            publish_initial(&registry, &handle, store_at(&handle, 1, 7, b"pre-commit")).await,
            "publication before the commit resolves observes an unchanged generation"
        );
        assert_eq!(
            staleness(&registry, &handle, 5),
            Some(VectorCacheStaleness::CommitInFlight)
        );

        pending
            .resolve(VectorCacheCommitOutcome::MaybeApplied)
            .await;

        assert_eq!(
            staleness(&registry, &handle, 5),
            Some(VectorCacheStaleness::UnevictedCommit),
            "the commit had no entry to evict from, so the store is never proven current"
        );
        let refresh = reserve_refresh(
            &registry,
            &handle,
            store::VectorMemoryAdmissionBudget::Unbounded,
        );
        let refresh = refresh
            .retain_if_current(5)
            .await
            .expect_err("the store is not retained");
        assert!(
            refresh
                .finish_published(store_at(&handle, 5, 7, b"post-commit"))
                .await
        );
        assert_eq!(staleness(&registry, &handle, 5), None);
    }

    #[tokio::test]
    async fn store_superseded_while_a_commit_is_pending_is_never_attached_again() {
        let registry = VectorCacheRegistry::new(VectorCacheRole::Writer);
        let handle = validated(1);
        assert!(publish_initial(&registry, &handle, store_at(&handle, 1, 7, b"old")).await);
        let superseded = resident(&registry, &handle);
        let earlier_reader = registry.read_guard_for(&handle, 1).unwrap();

        let pending = prepare_dirty_commit(&registry, &handle, 7);
        let refresh = reserve_refresh(
            &registry,
            &handle,
            store::VectorMemoryAdmissionBudget::Unbounded,
        );
        assert!(
            refresh
                .finish_published(store_at(&handle, 3, 7, b"new"))
                .await,
            "a refresh finishing before the commit resolves may publish"
        );
        let replacement = resident(&registry, &handle);
        assert_eq!(
            staleness(&registry, &handle, 3),
            Some(VectorCacheStaleness::CommitInFlight),
            "no reader may attach either store while the commit is unresolved"
        );
        pending
            .resolve(VectorCacheCommitOutcome::MaybeApplied)
            .await;

        let later_reader = registry.read_guard_for(&handle, 3).unwrap();
        assert!(Arc::ptr_eq(later_reader.store(), &replacement));
        assert!(
            replacement.get_upper_vector(7).is_none(),
            "the commit evicts from the store that is resident when it resolves"
        );
        assert!(
            Arc::ptr_eq(earlier_reader.store(), &superseded),
            "a reader whose snapshot precedes the commit keeps its immutable store"
        );
        assert_eq!(
            staleness(&registry, &handle, 2),
            Some(VectorCacheStaleness::SnapshotSequence),
            "the superseded store can no longer be granted to any snapshot"
        );
    }

    #[tokio::test]
    async fn refresh_reserved_before_a_commit_resolves_is_discarded() {
        let registry = VectorCacheRegistry::new(VectorCacheRole::Writer);
        let handle = validated(1);
        assert!(publish_initial(&registry, &handle, store_at(&handle, 1, 7, b"old")).await);
        let resident = resident(&registry, &handle);
        let pending = prepare_dirty_commit(&registry, &handle, 7);
        let refresh = reserve_refresh(
            &registry,
            &handle,
            store::VectorMemoryAdmissionBudget::Unbounded,
        );
        let crossed = store_at(&handle, 2, 7, b"crossed");

        pending
            .resolve(VectorCacheCommitOutcome::MaybeApplied)
            .await;

        assert!(!refresh.finish_published(crossed).await);
        assert!(Arc::ptr_eq(
            registry.read_guard_for(&handle, 2).unwrap().store(),
            &resident
        ));
        assert!(resident.get_upper_vector(7).is_none());
    }

    #[tokio::test]
    async fn commit_fences_outlive_replaced_entries_and_are_pruned_once_orphaned() {
        let registry = VectorCacheRegistry::new(VectorCacheRole::Reader);
        let handle = validated(1);
        let identity = VectorCacheIdentity::from_validated(&handle);
        assert!(publish_initial(&registry, &handle, store_at(&handle, 1, 7, b"old")).await);
        let pending = prepare_dirty_commit(&registry, &handle, 7);

        registry.sweep(DataScope::LegacyUnscoped, &HashSet::new());
        assert!(matches!(
            registry.resident_guard_for(&handle),
            Err(VectorCacheReadGuardError::Absent)
        ));
        assert!(
            fenced_identities(&registry).contains(&identity),
            "an unresolved commit keeps its fence after the entry is released"
        );
        let initial = reserve_initial(
            &registry,
            &handle,
            store::VectorMemoryAdmissionBudget::Unbounded,
        );
        assert!(Arc::ptr_eq(&initial.entry.pending_dirty, &pending.fence));
        pending
            .resolve(VectorCacheCommitOutcome::MaybeApplied)
            .await;
        assert!(
            !initial
                .finish_published(store_at(&handle, 1, 7, b"crossed"))
                .await,
            "the replacement entry observes the commit through the shared fence"
        );

        registry.sweep(DataScope::LegacyUnscoped, &HashSet::new());
        assert!(fenced_identities(&registry).is_empty());

        let registry = VectorCacheRegistry::new(VectorCacheRole::Writer);
        let kept = validated(2);
        assert!(publish_initial(&registry, &kept, store_at(&kept, 1, 7, b"kept")).await);
        let unadmitted = validated(3);
        let pending = prepare_dirty_commit(&registry, &unadmitted, 7);
        registry.sweep(DataScope::LegacyUnscoped, &HashSet::new());
        assert_eq!(fenced_identities(&registry).len(), 2);
        pending.resolve(VectorCacheCommitOutcome::Rejected).await;
        registry.sweep(DataScope::LegacyUnscoped, &HashSet::new());
        assert!(
            registry.resident_guard_for(&kept).is_ok(),
            "writer sweeps never release entries"
        );
        assert_eq!(
            fenced_identities(&registry),
            HashSet::from([VectorCacheIdentity::from_validated(&kept)])
        );
    }

    #[tokio::test]
    async fn forgetting_tombstones_releases_fences_not_held_by_unresolved_commits() {
        let registry = VectorCacheRegistry::new(VectorCacheRole::Writer);
        let handle = validated(1);
        let identity = VectorCacheIdentity::from_validated(&handle);
        let pending = prepare_dirty_commit(&registry, &handle, 7);
        assert_eq!(
            registry.retire(&handle).await,
            VectorCacheRetirement::ClosedEmpty
        );
        assert!(registry.forget_closed(&identity));
        assert!(fenced_identities(&registry).contains(&identity));
        pending.resolve(VectorCacheCommitOutcome::Rejected).await;

        assert_eq!(
            registry.retire(&handle).await,
            VectorCacheRetirement::ClosedEmpty
        );
        assert!(registry.forget_closed(&identity));
        assert!(fenced_identities(&registry).is_empty());

        let (authority, generation) = cleaning_authority();
        assert!(publish_initial(&registry, &generation, store_at(&generation, 1, 7, b"x")).await);
        assert_eq!(registry.retire_cleanup_generation(&authority).await, 1);
        assert!(registry.forget_cleanup_generation(&authority));
        assert!(fenced_identities(&registry).is_empty());
    }

    #[tokio::test]
    async fn vacant_entries_retire_directly_to_closed() {
        let registry = VectorCacheRegistry::default();
        let handle = validated(1);
        let initial = reserve_initial(
            &registry,
            &handle,
            store::VectorMemoryAdmissionBudget::Unbounded,
        );
        let entry = Arc::clone(&initial.entry);
        drop(initial);
        assert_eq!(entry.lifecycle(), VectorCacheLifecycle::Vacant);

        assert_eq!(
            registry.retire(&handle).await,
            VectorCacheRetirement::ClosedResident
        );
        assert_eq!(entry.lifecycle(), VectorCacheLifecycle::Closed);
        assert!(matches!(
            registry.prepare_hydration(&handle, store::VectorMemoryAdmissionBudget::Unbounded),
            Err(VectorCacheLifecycle::Closed)
        ));
        assert!(registry.forget_validated_closed(&handle));
    }
}
