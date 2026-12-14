//! Descriptor-bound lifecycle registry for vector memory-cache generations.
//!
//! [`VectorCacheRegistry`] is the only owner of cache entries whose identity is
//! derived from a [`ValidatedVectorGenerationHandle`]. Each entry follows the
//! explicit `Vacant <-> Hydrating -> Ready -> Retiring -> Closed` lifecycle.
//! Any operation must hold a [`VectorCacheReadGuard`] while using its store;
//! retirement changes the entry to `Retiring`, rejects new guards, waits for
//! existing guards and hydration to finish, acquires the independent all-dirty
//! publication guard, clears the exact store, and only then reaches `Closed`.
//!
//! Every identity has one commit fence owned by the registry rather than by
//! its entry, so a storage commit is fenced even before the first hydration
//! creates the entry and even if the entry is replaced while the commit is in
//! flight. [`VectorCacheVisibility`] decides how a published store's hydration
//! sequence and that fence authorize a request snapshot.
//!
//! Closed entries deliberately remain registered until physical cleanup calls
//! [`VectorCacheRegistry::forget_closed`]. That tombstone prevents a concurrent
//! or stale background hydration from reopening a generation after retirement
//! but before its current-format rows have been deleted. The registry is
//! process-local disposable state and writes no database key or value.

use std::collections::{hash_map, HashMap, HashSet};
use std::sync::Arc;

#[cfg(test)]
use bytes::Bytes;
use parking_lot::{Mutex, RwLock};
use tokio::sync::Notify;

use super::store;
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

/// How a registry proves that a published store is current for a request snapshot.
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq)]
pub(crate) enum VectorCacheVisibility {
    /// Only a store hydrated at exactly the request sequence is current.
    ///
    /// Sound for every storage source, including reader nodes, which observe
    /// writer commits without passing any commit fence.
    #[default]
    ExactSequence,
    /// A store hydrated at or before the request sequence is current while its
    /// identity has no unresolved commit and every resolved commit was evicted
    /// from it.
    ///
    /// Sound only when every commit that changes this registry's vector rows
    /// passes [`VectorCacheRegistry::prepare_commit`] and is resolved with its
    /// storage outcome, which holds on the writer node that owns the registry.
    CommitFenced,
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

/// Process-local state one hydration pass may release.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) enum VectorCacheSweep {
    /// Writer node: retirement owns every entry, so only fences guarding no
    /// entry and no unresolved commit are released.
    OrphanFences,
    /// Reader node: nothing retires entries, so entries of the swept scope
    /// outside the Active inventory are released before orphaned fences.
    InactiveEntries,
}

/// Runtime state of one complete vector cache identity.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) enum VectorCacheLifecycle {
    /// No store is published and no hydration owns the entry; the next pass
    /// may reserve initial hydration.
    Vacant,
    /// A store is being populated but is not visible to readers.
    Hydrating,
    /// A fully published store may issue cache read guards.
    Ready,
    /// New guards are rejected while hydration/readers/publication drain.
    Retiring,
    /// The store is cleared and may no longer issue guards or be hydrated.
    Closed,
}

struct ResidentVectorCache {
    store: Arc<VectorMemoryStore>,
    active_readers: usize,
    refresh_inflight: bool,
    admission: store::VectorMemoryAdmissionBudget,
    /// Fence generation observed before the store's snapshot. A newer fence
    /// generation means a commit may have added rows the store never loaded,
    /// so the next refresh rescans instead of retaining it.
    hydrated_dirty_generation: u64,
    /// Fence generation through which every commit's rows were evicted from
    /// this store; commit-fenced guards require it to equal the fence.
    evicted_dirty_generation: u64,
}

enum VectorCacheEntryState {
    Vacant,
    Hydrating,
    Ready(ResidentVectorCache),
    Retiring {
        resident: Option<ResidentVectorCache>,
        hydration_inflight: bool,
    },
    Closed,
}

impl VectorCacheEntryState {
    /// Projects private payload state into the externally testable lifecycle.
    const fn lifecycle(&self) -> VectorCacheLifecycle {
        match self {
            Self::Vacant => VectorCacheLifecycle::Vacant,
            Self::Hydrating => VectorCacheLifecycle::Hydrating,
            Self::Ready(_) => VectorCacheLifecycle::Ready,
            Self::Retiring { .. } => VectorCacheLifecycle::Retiring,
            Self::Closed => VectorCacheLifecycle::Closed,
        }
    }
}

/// One complete-identity cache entry with reader and publication coordination.
pub(crate) struct VectorMemoryCacheEntry {
    identity: VectorCacheIdentity,
    /// The identity's registry-owned commit fence, shared with any successor entry.
    pending_dirty: Arc<VectorMemoryPendingDirtyRows>,
    state: Mutex<VectorCacheEntryState>,
    changed: Notify,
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
            changed: Notify::new(),
        }
    }

    /// Returns the complete identity that every read guard retains.
    #[cfg(test)]
    pub(crate) const fn identity(&self) -> &VectorCacheIdentity {
        &self.identity
    }

    /// Returns the current typed lifecycle without exposing resident payloads.
    pub(crate) fn lifecycle(&self) -> VectorCacheLifecycle {
        self.state.lock().lifecycle()
    }

    fn estimated_bytes(&self) -> u64 {
        match &*self.state.lock() {
            VectorCacheEntryState::Ready(resident) => resident.store.estimated_bytes(),
            VectorCacheEntryState::Vacant
            | VectorCacheEntryState::Hydrating
            | VectorCacheEntryState::Retiring { .. }
            | VectorCacheEntryState::Closed => 0,
        }
    }

    /// Publishes a manually constructed fixture without a storage scan.
    #[cfg(test)]
    pub(crate) fn finish_hydration(&self, store: Arc<VectorMemoryStore>) -> bool {
        self.publish_initial(
            store,
            store::VectorMemoryAdmissionBudget::Unbounded,
            self.pending_dirty.generation(),
        )
    }

    /// Publishes a completely hydrated store or discards it after retirement.
    ///
    /// Hydration callers must build the store off-entry and invoke this exactly
    /// once. If drop changed the entry to `Retiring`, the unpublished store is
    /// cleared and retirement is notified instead of exposing partial or stale
    /// rows. Calling this outside `Hydrating` or `Retiring` is an invariant
    /// violation.
    fn publish_initial(
        &self,
        store: Arc<VectorMemoryStore>,
        admission: store::VectorMemoryAdmissionBudget,
        hydrated_dirty_generation: u64,
    ) -> bool {
        assert_eq!(store.scope(), self.identity.scope());
        assert_eq!(store.index_id(), self.identity.physical_index_id());
        let published = {
            let mut state = self.state.lock();
            match &mut *state {
                VectorCacheEntryState::Hydrating => {
                    *state = VectorCacheEntryState::Ready(ResidentVectorCache {
                        store,
                        active_readers: 0,
                        refresh_inflight: false,
                        admission,
                        hydrated_dirty_generation,
                        evicted_dirty_generation: hydrated_dirty_generation,
                    });
                    true
                }
                VectorCacheEntryState::Retiring {
                    hydration_inflight, ..
                } => {
                    store.clear();
                    *hydration_inflight = false;
                    false
                }
                VectorCacheEntryState::Vacant
                | VectorCacheEntryState::Ready(_)
                | VectorCacheEntryState::Closed => {
                    panic!("vector cache hydration may finish exactly once from Hydrating")
                }
            }
        };
        self.changed.notify_waiters();
        published
    }

    /// Cancels unpublished initial hydration and wakes retirement waiters.
    ///
    /// Background hydration owns this transition through an RAII permit. A
    /// dropped or commit-discarded permit returns the entry to `Vacant`, so a
    /// later pass hydrates it again, while retirement keeps its own tombstone
    /// path and only learns that hydration drained.
    fn cancel_initial_hydration(&self) {
        {
            let mut state = self.state.lock();
            match &mut *state {
                VectorCacheEntryState::Hydrating => {
                    *state = VectorCacheEntryState::Vacant;
                }
                VectorCacheEntryState::Retiring {
                    hydration_inflight, ..
                } => {
                    *hydration_inflight = false;
                }
                VectorCacheEntryState::Vacant
                | VectorCacheEntryState::Ready(_)
                | VectorCacheEntryState::Closed => {}
            }
        }
        self.changed.notify_waiters();
    }

    /// Claims the single hydration slot of an existing entry.
    ///
    /// A `Vacant` entry grants a new initial hydration and a `Ready` entry
    /// grants one refresh while readers retain the published store. Both
    /// reservations observe the fence generation before the caller's snapshot.
    /// Every other state is an explicit unavailable lifecycle.
    fn reserve_hydration(
        self: &Arc<Self>,
        visibility: VectorCacheVisibility,
        admission: store::VectorMemoryAdmissionBudget,
    ) -> VectorCacheHydration {
        let mut state = self.state.lock();
        match &mut *state {
            VectorCacheEntryState::Vacant => {
                *state = VectorCacheEntryState::Hydrating;
                VectorCacheHydration::Initial(VectorCacheInitialHydration {
                    entry: Arc::clone(self),
                    observed_dirty_generation: self.pending_dirty.generation(),
                    admission,
                    completed: false,
                })
            }
            VectorCacheEntryState::Ready(resident) if !resident.refresh_inflight => {
                resident.refresh_inflight = true;
                VectorCacheHydration::Refresh(VectorCacheRefresh {
                    entry: Arc::clone(self),
                    observed_dirty_generation: self.pending_dirty.generation(),
                    visibility,
                    admission,
                    completed: false,
                })
            }
            unavailable @ (VectorCacheEntryState::Hydrating
            | VectorCacheEntryState::Ready(_)
            | VectorCacheEntryState::Retiring { .. }
            | VectorCacheEntryState::Closed) => {
                VectorCacheHydration::Unavailable(unavailable.lifecycle())
            }
        }
    }

    /// Releases a refresh reservation without changing the published store.
    fn cancel_refresh(&self) {
        {
            let mut state = self.state.lock();
            match &mut *state {
                VectorCacheEntryState::Ready(resident) => {
                    resident.refresh_inflight = false;
                }
                VectorCacheEntryState::Retiring {
                    hydration_inflight, ..
                } => {
                    *hydration_inflight = false;
                }
                VectorCacheEntryState::Closed => {}
                VectorCacheEntryState::Vacant | VectorCacheEntryState::Hydrating => {
                    unreachable!("a refresh reservation starts only from Ready")
                }
            }
        }
        self.changed.notify_waiters();
    }

    /// Acquires active-reader ownership of a store proven current for one snapshot.
    ///
    /// The guard retains both the exact identity and immutable store `Arc`.
    /// `Vacant`, `Hydrating`, `Retiring`, and `Closed` are explicit
    /// non-readable states, and a ready store that `visibility` cannot prove
    /// current is rejected with its [`VectorCacheStaleness`]; callers fall back
    /// to storage rather than guessing cache compatibility. The checks run
    /// under the entry lock that commit eviction also holds, so a guard is
    /// never granted between a commit's row eviction and its generation advance.
    pub(crate) fn acquire_read_guard(
        self: &Arc<Self>,
        visibility: VectorCacheVisibility,
        snapshot_seq: u64,
    ) -> Result<VectorCacheReadGuard, VectorCacheReadGuardError> {
        self.grant_read_guard(|resident| match visibility {
            VectorCacheVisibility::ExactSequence
                if !resident.store.is_visible_to_snapshot(snapshot_seq) =>
            {
                Err(VectorCacheStaleness::SnapshotSequence)
            }
            VectorCacheVisibility::CommitFenced
                if !resident.store.is_usable_for_writer_snapshot(snapshot_seq) =>
            {
                Err(VectorCacheStaleness::SnapshotSequence)
            }
            VectorCacheVisibility::CommitFenced if self.pending_dirty.has_pending_commits() => {
                Err(VectorCacheStaleness::CommitInFlight)
            }
            VectorCacheVisibility::CommitFenced
                if self.pending_dirty.generation() != resident.evicted_dirty_generation =>
            {
                Err(VectorCacheStaleness::UnevictedCommit)
            }
            VectorCacheVisibility::ExactSequence | VectorCacheVisibility::CommitFenced => Ok(()),
        })
    }

    /// Acquires the published store without a currency proof, for inspection only.
    #[cfg(test)]
    pub(crate) fn acquire_resident_guard(
        self: &Arc<Self>,
    ) -> Result<VectorCacheReadGuard, VectorCacheReadGuardError> {
        self.grant_read_guard(|_| Ok(()))
    }

    /// Grants a guard on the published store once `current` accepts it.
    fn grant_read_guard(
        self: &Arc<Self>,
        current: impl FnOnce(&ResidentVectorCache) -> Result<(), VectorCacheStaleness>,
    ) -> Result<VectorCacheReadGuard, VectorCacheReadGuardError> {
        let store = {
            let mut state = self.state.lock();
            let VectorCacheEntryState::Ready(resident) = &mut *state else {
                return Err(VectorCacheReadGuardError::Unavailable(state.lifecycle()));
            };
            current(resident).map_err(VectorCacheReadGuardError::NotCurrent)?;
            resident.active_readers = resident
                .active_readers
                .checked_add(1)
                .expect("process-local vector cache reader count cannot overflow");
            Arc::clone(&resident.store)
        };
        Ok(VectorCacheReadGuard {
            entry: Arc::clone(self),
            store,
        })
    }

    /// Retires, drains, clears, and closes this exact generation entry.
    ///
    /// The first call atomically rejects new guards. It then waits for any
    /// unpublished hydration and active guards, independently acquires the
    /// all-dirty guard plus publication lock, clears the store, and publishes
    /// `Closed`. Cancellation leaves `Retiring`, so a retry resumes safely.
    async fn retire(&self) {
        {
            let mut state = self.state.lock();
            match &mut *state {
                VectorCacheEntryState::Vacant => {
                    *state = VectorCacheEntryState::Retiring {
                        resident: None,
                        hydration_inflight: false,
                    };
                }
                VectorCacheEntryState::Hydrating => {
                    *state = VectorCacheEntryState::Retiring {
                        resident: None,
                        hydration_inflight: true,
                    };
                }
                VectorCacheEntryState::Ready(_) => {
                    let VectorCacheEntryState::Ready(mut resident) =
                        std::mem::replace(&mut *state, VectorCacheEntryState::Closed)
                    else {
                        unreachable!("ready state was matched before replacement")
                    };
                    let hydration_inflight = resident.refresh_inflight;
                    resident.refresh_inflight = false;
                    *state = VectorCacheEntryState::Retiring {
                        resident: Some(resident),
                        hydration_inflight,
                    };
                }
                VectorCacheEntryState::Retiring { .. } => {}
                VectorCacheEntryState::Closed => return,
            }
        }
        self.changed.notify_waiters();

        loop {
            let changed = self.changed.notified();
            let drained = {
                let state = self.state.lock();
                match &*state {
                    VectorCacheEntryState::Retiring {
                        resident,
                        hydration_inflight,
                    } => {
                        !*hydration_inflight
                            && resident
                                .as_ref()
                                .is_none_or(|resident| resident.active_readers == 0)
                    }
                    VectorCacheEntryState::Closed => return,
                    VectorCacheEntryState::Vacant
                    | VectorCacheEntryState::Hydrating
                    | VectorCacheEntryState::Ready(_) => {
                        unreachable!("retirement cannot return to a guard-admitting state")
                    }
                }
            };
            if drained {
                break;
            }
            changed.await;
        }

        let _all_dirty = self.pending_dirty.acquire_all();
        let _publication = self.pending_dirty.lock_publish().await;
        {
            let mut state = self.state.lock();
            let VectorCacheEntryState::Retiring {
                resident,
                hydration_inflight: false,
            } = &mut *state
            else {
                if matches!(&*state, VectorCacheEntryState::Closed) {
                    return;
                }
                unreachable!("retirement drain proof changed before close")
            };
            if let Some(resident) = resident.take() {
                assert_eq!(resident.active_readers, 0);
                resident.store.clear();
            }
            *state = VectorCacheEntryState::Closed;
        }
        self.changed.notify_waiters();
    }
}

/// Exclusive ownership of an unpublished first store for one generation.
pub(crate) struct VectorCacheInitialHydration {
    entry: Arc<VectorMemoryCacheEntry>,
    observed_dirty_generation: u64,
    admission: store::VectorMemoryAdmissionBudget,
    completed: bool,
}

impl VectorCacheInitialHydration {
    /// Publishes the first immutable store if no commit crossed its snapshot.
    ///
    /// A commit that advanced the fence since the reservation discards the
    /// store and returns the entry to `Vacant` for the next pass.
    pub(crate) async fn finish(mut self, store: Arc<VectorMemoryStore>) -> bool {
        let _publication = self.entry.pending_dirty.lock_publish().await;
        if self.entry.pending_dirty.generation() != self.observed_dirty_generation {
            store.clear();
            self.entry.cancel_initial_hydration();
            self.completed = true;
            return false;
        }
        let published =
            self.entry
                .publish_initial(store, self.admission, self.observed_dirty_generation);
        self.completed = true;
        published
    }
}

impl Drop for VectorCacheInitialHydration {
    fn drop(&mut self) {
        if !self.completed {
            self.entry.cancel_initial_hydration();
        }
    }
}

/// Exclusive refresh reservation retaining the currently published store.
pub(crate) struct VectorCacheRefresh {
    entry: Arc<VectorMemoryCacheEntry>,
    observed_dirty_generation: u64,
    visibility: VectorCacheVisibility,
    admission: store::VectorMemoryAdmissionBudget,
    completed: bool,
}

impl VectorCacheRefresh {
    /// Releases this reservation without scanning when the published store is
    /// still visible to the fresh snapshot, matches the assigned budget, and no
    /// commit advanced the fence since it was hydrated.
    ///
    /// Under [`VectorCacheVisibility::CommitFenced`] a newer snapshot alone
    /// never forces a rescan, so writes that touch no fenced vector row keep
    /// the store. Returns retained resident bytes for the caller's admission
    /// accounting. The caller must acquire its snapshot after reserving this
    /// refresh.
    pub(crate) async fn retain_if_current(&mut self, snapshot_seq: u64) -> Option<u64> {
        let _publication = self.entry.pending_dirty.lock_publish().await;
        let retained_bytes = {
            let mut state = self.entry.state.lock();
            let VectorCacheEntryState::Ready(resident) = &mut *state else {
                return None;
            };
            assert!(resident.refresh_inflight);
            let visible = match self.visibility {
                VectorCacheVisibility::ExactSequence => {
                    resident.store.is_visible_to_snapshot(snapshot_seq)
                }
                VectorCacheVisibility::CommitFenced => {
                    resident.store.is_usable_for_writer_snapshot(snapshot_seq)
                }
            };
            if !visible
                || resident.admission != self.admission
                || resident.hydrated_dirty_generation != self.observed_dirty_generation
                || self.entry.pending_dirty.generation() != self.observed_dirty_generation
            {
                return None;
            }
            resident.refresh_inflight = false;
            resident.store.estimated_bytes()
        };
        self.completed = true;
        self.entry.changed.notify_waiters();
        Some(retained_bytes)
    }

    /// Atomically publishes a newer immutable store under the commit lock.
    ///
    /// Existing guards keep their previous `Arc`. Equal visibility may replace
    /// a store to enforce a smaller admission share; older visibility is
    /// discarded. A commit-generation change or retirement always wins.
    pub(crate) async fn finish(mut self, store: Arc<VectorMemoryStore>) -> bool {
        assert_eq!(store.scope(), self.entry.identity.scope());
        assert_eq!(store.index_id(), self.entry.identity.physical_index_id());
        let _publication = self.entry.pending_dirty.lock_publish().await;
        if self.entry.pending_dirty.generation() != self.observed_dirty_generation {
            store.clear();
            self.entry.cancel_refresh();
            self.completed = true;
            return false;
        }
        let published = {
            let mut state = self.entry.state.lock();
            match &mut *state {
                VectorCacheEntryState::Ready(resident) => {
                    assert!(resident.refresh_inflight);
                    resident.refresh_inflight = false;
                    if store.visible_seq() >= resident.store.visible_seq() {
                        resident.store = store;
                        resident.admission = self.admission;
                        resident.hydrated_dirty_generation = self.observed_dirty_generation;
                        resident.evicted_dirty_generation = self.observed_dirty_generation;
                        true
                    } else {
                        store.clear();
                        false
                    }
                }
                VectorCacheEntryState::Retiring {
                    hydration_inflight, ..
                } => {
                    store.clear();
                    *hydration_inflight = false;
                    false
                }
                VectorCacheEntryState::Closed => {
                    store.clear();
                    false
                }
                VectorCacheEntryState::Vacant | VectorCacheEntryState::Hydrating => {
                    unreachable!("a refresh reservation cannot leave Ready for Vacant or Hydrating")
                }
            }
        };
        self.completed = true;
        self.entry.changed.notify_waiters();
        published
    }
}

impl Drop for VectorCacheRefresh {
    fn drop(&mut self) {
        if !self.completed {
            self.entry.cancel_refresh();
        }
    }
}

/// Typed result of attempting one single-flight hydration reservation.
pub(crate) enum VectorCacheHydration {
    /// The caller owns the first unpublished store for this identity.
    Initial(VectorCacheInitialHydration),
    /// The caller may build a replacement while readers retain the old store.
    Refresh(VectorCacheRefresh),
    /// Another owner is hydrating/refreshing or the generation is retiring/closed.
    Unavailable(VectorCacheLifecycle),
}

/// Active-reader ownership for one exact vector cache generation.
pub(crate) struct VectorCacheReadGuard {
    entry: Arc<VectorMemoryCacheEntry>,
    store: Arc<VectorMemoryStore>,
}

impl VectorCacheReadGuard {
    /// Returns the exact identity whose active-reader count this guard owns.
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
                    let (VectorCacheEntryState::Ready(resident)
                    | VectorCacheEntryState::Retiring {
                        resident: Some(resident),
                        ..
                    }) = &mut *state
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

impl Drop for VectorCacheReadGuard {
    fn drop(&mut self) {
        {
            let mut state = self.entry.state.lock();
            let resident = match &mut *state {
                VectorCacheEntryState::Ready(resident)
                | VectorCacheEntryState::Retiring {
                    resident: Some(resident),
                    ..
                } => resident,
                VectorCacheEntryState::Vacant
                | VectorCacheEntryState::Hydrating
                | VectorCacheEntryState::Retiring { resident: None, .. }
                | VectorCacheEntryState::Closed => {
                    unreachable!("a live vector cache read guard must retain resident state")
                }
            };
            resident.active_readers = resident
                .active_readers
                .checked_sub(1)
                .expect("a vector cache read guard releases one acquired reader");
        }
        self.entry.changed.notify_waiters();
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
    visibility: VectorCacheVisibility,
}

impl VectorCacheRegistry {
    /// Creates an empty registry whose read guards prove currency with `visibility`.
    pub(crate) fn new(visibility: VectorCacheVisibility) -> Self {
        Self {
            state: RwLock::default(),
            visibility,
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

    /// Claims initial hydration or refresh ownership for an exact descriptor.
    ///
    /// This is the background loader's only entry point. It prevents duplicate
    /// work per identity and represents unavailable lifecycle states explicitly
    /// instead of returning an entry plus loosely related booleans.
    pub(crate) fn prepare_hydration(
        &self,
        handle: &ValidatedVectorGenerationHandle,
        admission: store::VectorMemoryAdmissionBudget,
    ) -> VectorCacheHydration {
        let (entry, owns_initial) = self.entry_for(handle);
        if owns_initial {
            let observed_dirty_generation = entry.pending_dirty.generation();
            return VectorCacheHydration::Initial(VectorCacheInitialHydration {
                entry,
                observed_dirty_generation,
                admission,
                completed: false,
            });
        }
        entry.reserve_hydration(self.visibility, admission)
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
        entry.acquire_read_guard(self.visibility, snapshot_seq)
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
        entry.acquire_resident_guard()
    }

    /// Returns the single entry for `handle`, creating a hydrating one if absent.
    ///
    /// The boolean is true only for the caller that inserted a new `Hydrating`
    /// entry and therefore owns hydration. Existing entries in any lifecycle,
    /// including closed tombstones, are returned rather than replaced;
    /// recreation must carry a distinct lifecycle generation.
    pub(crate) fn entry_for(
        &self,
        handle: &ValidatedVectorGenerationHandle,
    ) -> (Arc<VectorMemoryCacheEntry>, bool) {
        let identity = VectorCacheIdentity::from_validated(handle);
        let mut state = self.state.write();
        let VectorCacheRegistryState {
            scopes,
            retired_generations,
        } = &mut *state;
        let retired =
            retired_generations.contains(&VectorCacheGenerationFence::from_identity(&identity));
        let VectorCacheScopeState { entries, fences } = scopes.entry(identity.scope()).or_default();
        match entries.entry(identity) {
            hash_map::Entry::Occupied(entry) => (Arc::clone(entry.get()), false),
            hash_map::Entry::Vacant(entry) => {
                let cache_entry = Arc::new(VectorMemoryCacheEntry::new(
                    entry.key().clone(),
                    Arc::clone(fences.entry(entry.key().clone()).or_default()),
                    if retired {
                        VectorCacheEntryState::Closed
                    } else {
                        VectorCacheEntryState::Hydrating
                    },
                ));
                entry.insert(Arc::clone(&cache_entry));
                (cache_entry, !retired)
            }
        }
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
    /// With [`VectorCacheSweep::InactiveEntries`] (reader nodes, which never
    /// run drop or partition retirement) entries outside `active` are removed
    /// first; `Retiring` and `Closed` entries are retirement tombstones owned
    /// by physical cleanup and are always kept. Removing any other entry only
    /// causes storage fallback: a retained read guard keeps its own entry and
    /// store alive until it is dropped. Every sweep then drops fences that
    /// only this map references: they guard no entry and no unresolved
    /// commit, and the next commit or entry for that identity creates a fresh
    /// one. Only `scope`'s identities are visited, so each loaded scope pays
    /// for its own state once per pass.
    pub(crate) fn sweep(
        &self,
        scope: DataScope,
        active: &HashSet<VectorCacheIdentity>,
        sweep: VectorCacheSweep,
    ) {
        let mut state = self.state.write();
        let hash_map::Entry::Occupied(mut scoped) = state.scopes.entry(scope) else {
            return;
        };
        let VectorCacheScopeState { entries, fences } = scoped.get_mut();
        match sweep {
            VectorCacheSweep::OrphanFences => {}
            VectorCacheSweep::InactiveEntries => entries.retain(|identity, entry| {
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
mod tests;
