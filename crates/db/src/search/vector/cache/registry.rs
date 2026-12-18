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
        // The replaced or rejected store, freed after both locks are released.
        let released = {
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
                    published.replace(resident)
                }
                VectorCacheEntryState::Open(_)
                | VectorCacheEntryState::Retiring(_)
                | VectorCacheEntryState::Closed => Some(resident),
            }
        };
        drop(released);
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
    /// resolve their [`super::commit::VectorCacheFences`] on the detached task
    /// of `crate::transaction::applied::commit`, which the caller cannot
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
    pub(crate) async fn retire(&self, handle: &ValidatedVectorGenerationHandle) {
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
            return;
        };
        entry.retire().await;
    }

    /// Atomically fences and drains every cache revision/partition in a generation.
    ///
    /// Installing the generation fence and collecting existing entries happen
    /// under one lock. A concurrent stale hydration therefore either appears in
    /// the collected set or observes the fence and receives a closed entry.
    pub(crate) async fn retire_cleanup_generation(
        &self,
        authority: &ValidatedVectorCleanupAuthority,
    ) {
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
        for entry in entries {
            entry.retire().await;
        }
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
mod tests;
