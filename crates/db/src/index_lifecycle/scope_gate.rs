//! Process-local mutation/activation exclusion by logical data scope.
//!
//! Planning retains a shared [`IndexScopeCatalogPermit`] until its graph
//! transaction has opened and loaded the canonical mutation catalog. Ordinary
//! graph transactions separately retain a shared [`IndexScopeMutationPermit`]
//! until commit or abort. Active lifecycle publication takes both gates
//! exclusively, while DROP takes only catalog exclusivity and relies on the
//! graph transaction's canonical reads for serializable conflict detection.
//! Build steps that must see no concurrent graph write but leave the Active
//! index set unchanged take only mutation exclusivity
//! ([`IndexScopeWriteFencePermit`]), so planning and reads continue. Each
//! family names the gate of every step through one exhaustive [`StepGate`]
//! mapping.
//! The mutation, refresh, and publication registries store weak references
//! so one-off tenant scopes do not accumulate forever.
//!
//! Each scope's catalog gate also carries a [`CatalogVersion`] that exclusive
//! catalog permits advance when released, so planning can reuse a catalog
//! loaded under an earlier shared permit instead of rescanning canonical
//! records. Catalog gates are therefore strong and never removed.
//!
//! This gate coordinates only the single writer process. Readers need no gate:
//! their request-scoped SlateDB snapshots retain the versions they observe.

use std::collections::HashMap;
use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::{Arc, Mutex, Weak};

use tokio::sync::{
    Mutex as AsyncMutex, OwnedMutexGuard, OwnedRwLockReadGuard, OwnedRwLockWriteGuard, RwLock,
};

use super::secondary::delta_ledger::{DeltaLedgers, StagedBuildDeltas};
use crate::encoding::v2::keys::scope::DataScope;

/// Shared authority retained by one graph mutation transaction.
///
/// It also carries the build deltas the transaction staged, and records them
/// in their generations' ledgers when dropped, before the gate unlocks: the
/// holder keeps it until its commit has applied or failed, so a delta is
/// recorded after it can be read and before a fenced step can run (see
/// [`DeltaLedgers`]).
#[derive(Debug)]
pub(crate) struct IndexScopeMutationPermit {
    staged: StagedBuildDeltas,
    ledgers: Arc<DeltaLedgers>,
    _guard: OwnedRwLockReadGuard<()>,
}

impl IndexScopeMutationPermit {
    /// Adds deltas this permit's transaction staged, recorded once it is
    /// dropped.
    pub(crate) fn stage_build_deltas(&mut self, staged: StagedBuildDeltas) {
        self.staged.append(staged);
    }
}

impl Drop for IndexScopeMutationPermit {
    fn drop(&mut self) {
        self.ledgers.record(std::mem::take(&mut self.staged));
    }
}

/// Version of one scope's planner-visible canonical catalog.
///
/// Every canonical change that can alter a scope's Active index set commits
/// while an exclusive catalog permit ([`IndexScopeCatalogChangePermit`] or
/// [`IndexScopeLifecyclePermit`]) is held, and that permit advances the
/// version as it is released, before its gate unlocks. The version cannot
/// change while any shared [`IndexScopeCatalogPermit`] is held. So a catalog
/// loaded under a shared permit at version `v` is still exact for any later
/// request that observes `v` under its own shared permit.
#[derive(Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord)]
pub(crate) struct CatalogVersion(u64);

/// Advances one scope's catalog version when dropped.
///
/// A permit that is released without committing a change still advances the
/// version; that only costs the next planner one catalog reload.
#[derive(Debug)]
struct CatalogVersionAdvance(Arc<AtomicU64>);

impl Drop for CatalogVersionAdvance {
    fn drop(&mut self) {
        // Release pairs with the Acquire load in `catalog_permit`. The gate's
        // own unlock also orders this store before any later shared holder.
        self.0.fetch_add(1, Ordering::Release);
    }
}

/// Shared catalog authority transferred from planning through write-view open.
#[derive(Debug)]
pub(crate) struct IndexScopeCatalogPermit {
    version: CatalogVersion,
    _guard: OwnedRwLockReadGuard<()>,
}

impl IndexScopeCatalogPermit {
    /// Returns the scope's catalog version, fixed for as long as this permit is held.
    pub(crate) const fn version(&self) -> CatalogVersion {
        self.version
    }
}

/// Exclusive authority for a canonical change visible to planning.
///
/// Fields drop in declaration order, so the version advances before the
/// gate unlocks.
#[derive(Debug)]
pub(crate) struct IndexScopeCatalogChangePermit {
    _advance: CatalogVersionAdvance,
    _guard: OwnedRwLockWriteGuard<()>,
}

/// Exclusive catalog and mutation authority for Active publication or cleanup.
///
/// Fields drop in declaration order, so the version advances before either
/// gate unlocks.
#[derive(Debug)]
pub(crate) struct IndexScopeLifecyclePermit {
    _advance: CatalogVersionAdvance,
    _catalog_guard: OwnedRwLockWriteGuard<()>,
    _mutation_guard: OwnedRwLockWriteGuard<()>,
}

/// Exclusive mutation authority for a build step that leaves the Active index
/// set unchanged.
///
/// It excludes every graph transaction in the scope, so a step that drains or
/// validates a generation observes no new build delta. It does not exclude
/// planning: the planner-visible catalog holds only Active indexes, and graph
/// transactions read Building and Dropping records through their own
/// serializable transaction, so the step neither takes the catalog gate nor
/// advances the catalog version.
///
/// Lock order is catalog, then mutation. A holder must never wait for a
/// catalog permit: a graph transaction holding a shared catalog permit can be
/// queued for the mutation gate this permit holds, and an exclusive catalog
/// waiter queued behind that transaction blocks every later shared one.
#[derive(Debug)]
pub(crate) struct IndexScopeWriteFencePermit {
    _mutation_guard: OwnedRwLockWriteGuard<()>,
}

/// The scope coordination one index operation step holds through its commit.
///
/// Every family maps each of its steps to exactly one gate in an exhaustive
/// match, so a new stage cannot inherit a gate by omission.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) enum StepGate {
    /// The step coordinates through its own transaction alone.
    None,
    /// The step must observe no concurrent graph write but leaves the Active
    /// index set unchanged.
    WriteFence,
    /// The step changes the scope's Active index set.
    Lifecycle,
}

/// Exclusive process-local ownership of one generation's physical publication.
///
/// Queued publication into an Active generation, build steps, activation,
/// retirement, and compaction of the same generation serialize on this
/// permit. Work that touches only the queue (deferral, reconciliation, and
/// discards) does not take it. It complements, and never replaces, the
/// transactional checks each publication makes against the canonical record
/// and SlateDB writer fencing.
#[derive(Debug)]
pub(crate) struct IndexGenerationPublicationPermit {
    target: super::queue::QueueTarget,
    _guard: OwnedMutexGuard<()>,
}

impl IndexGenerationPublicationPermit {
    /// Returns the generation this permit owns.
    pub(crate) const fn target(&self) -> super::queue::QueueTarget {
        self.target
    }
}

/// One scope's catalog gate and the version its exclusive permits advance.
///
/// Entries are strong and never removed: a removed version would restart at
/// a value an earlier cached catalog recorded. That is one lock and one
/// counter per scope, matching the runtime catalog map, which also keeps
/// every scope it has loaded.
#[derive(Debug, Clone, Default)]
struct CatalogGate {
    lock: Arc<RwLock<()>>,
    version: Arc<AtomicU64>,
}

/// Exact-scope gate registry shared by mutation contexts and family drivers.
#[derive(Debug, Default)]
pub(crate) struct IndexScopeGates {
    gates: Mutex<HashMap<DataScope, Weak<RwLock<()>>>>,
    catalogs: Mutex<HashMap<DataScope, CatalogGate>>,
    catalog_refreshes: Mutex<HashMap<DataScope, Weak<AsyncMutex<()>>>>,
    publications: Mutex<HashMap<super::queue::QueueTarget, Weak<AsyncMutex<()>>>>,
    build_steps: Mutex<HashMap<DataScope, Weak<AsyncMutex<()>>>>,
    delta_ledgers: Arc<DeltaLedgers>,
}

impl IndexScopeGates {
    /// Acquires shared scope authority before a graph transaction takes its snapshot.
    pub(crate) async fn mutation_permit(&self, scope: DataScope) -> IndexScopeMutationPermit {
        IndexScopeMutationPermit {
            staged: StagedBuildDeltas::default(),
            ledgers: Arc::clone(&self.delta_ledgers),
            _guard: self.mutation_gate(scope).read_owned().await,
        }
    }

    /// Every building secondary generation's pending-delta ledger.
    pub(crate) fn delta_ledgers(&self) -> &DeltaLedgers {
        &self.delta_ledgers
    }

    /// Acquires shared authority before refreshing the catalog used for planning.
    ///
    /// The version is read after the gate is held, so it is the version every
    /// canonical record visible under this permit was published at.
    pub(crate) async fn catalog_permit(&self, scope: DataScope) -> IndexScopeCatalogPermit {
        let gate = self.catalog_gate(scope);
        let guard = gate.lock.read_owned().await;
        IndexScopeCatalogPermit {
            version: CatalogVersion(gate.version.load(Ordering::Acquire)),
            _guard: guard,
        }
    }

    /// Acquires exclusive catalog authority for Active-to-Dropping publication.
    pub(crate) async fn catalog_change_permit(
        &self,
        scope: DataScope,
    ) -> IndexScopeCatalogChangePermit {
        let gate = self.catalog_gate(scope);
        let guard = gate.lock.write_owned().await;
        IndexScopeCatalogChangePermit {
            _advance: CatalogVersionAdvance(gate.version),
            _guard: guard,
        }
    }

    /// Acquires catalog then mutation exclusivity for one lifecycle transaction.
    pub(crate) async fn lifecycle_permit(&self, scope: DataScope) -> IndexScopeLifecyclePermit {
        let catalog = self.catalog_gate(scope);
        let catalog_guard = catalog.lock.write_owned().await;
        let mutation_guard = self.mutation_gate(scope).write_owned().await;
        IndexScopeLifecyclePermit {
            _advance: CatalogVersionAdvance(catalog.version),
            _catalog_guard: catalog_guard,
            _mutation_guard: mutation_guard,
        }
    }

    /// Acquires mutation exclusivity only, for a step that leaves the Active
    /// index set unchanged. See [`IndexScopeWriteFencePermit`] for the lock
    /// order its holders must keep.
    pub(crate) async fn write_fence_permit(&self, scope: DataScope) -> IndexScopeWriteFencePermit {
        IndexScopeWriteFencePermit {
            _mutation_guard: self.mutation_gate(scope).write_owned().await,
        }
    }

    /// Acquires the permit `gate` names for one operation step.
    ///
    /// Gated steps of one scope first queue on the scope's build-step gate,
    /// so at most one waits for the fair mutation gate at a time: graph
    /// transactions, which take it shared, queue behind one step's exclusive
    /// wait however many of the scope's builds run. Nothing waits for the
    /// build-step gate while holding a scope gate, so it adds no lock cycle.
    /// The tuple drops the scope permit before the build-step gate.
    ///
    /// Once queued, a gated step uploads every commit applied so far before
    /// it fences anyone. Build steps commit without waiting for their WAL
    /// upload, and a durable commit under the gate (an activation, a
    /// blocker, a cleanup's completion) waits for every lower sequence: it
    /// would otherwise hold writers, and for activation planning, through
    /// the upload of the build's whole unflushed tail instead of only what
    /// committed while the gate was held. A failed upload fails the step.
    pub(crate) async fn step_permit(
        &self,
        db: &slatedb::Db,
        scope: DataScope,
        gate: StepGate,
    ) -> crate::error::Result<Box<dyn super::outbox::IndexOperationStepPermit>> {
        Ok(match gate {
            StepGate::None => Box::new(()),
            StepGate::WriteFence => {
                let queued = self.build_step_gate(scope).lock_owned().await;
                db.flush().await?;
                Box::new((self.write_fence_permit(scope).await, queued))
            }
            StepGate::Lifecycle => {
                let queued = self.build_step_gate(scope).lock_owned().await;
                db.flush().await?;
                Box::new((self.lifecycle_permit(scope).await, queued))
            }
        })
    }

    /// Serializes persisted-catalog refreshes for one handle and scope.
    ///
    /// Storage scans happen outside the synchronous runtime-state lock. This
    /// separate gate prevents an older overlapping scan from publishing after
    /// a newer scan without serializing unrelated tenant scopes.
    pub(crate) async fn catalog_refresh_permit(&self, scope: DataScope) -> OwnedMutexGuard<()> {
        self.catalog_refresh_gate(scope).lock_owned().await
    }

    /// Acquires exclusive physical-publication ownership of one generation.
    pub(crate) async fn publication_permit(
        &self,
        target: super::queue::QueueTarget,
    ) -> IndexGenerationPublicationPermit {
        IndexGenerationPublicationPermit {
            target,
            _guard: self.publication_gate(target).lock_owned().await,
        }
    }

    /// Returns how many tasks hold or await `target`'s publication permit.
    #[cfg(test)]
    pub(crate) fn publication_permit_holders(&self, target: super::queue::QueueTarget) -> usize {
        self.publications
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner)
            .get(&target)
            .map_or(0, Weak::strong_count)
    }

    /// Returns how many tasks hold or await `scope`'s catalog gate.
    #[cfg(test)]
    pub(crate) fn catalog_permit_holders(&self, scope: DataScope) -> usize {
        self.catalogs
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner)
            .get(&scope)
            .map_or(0, |gate| Arc::strong_count(&gate.lock) - 1)
    }

    fn publication_gate(&self, target: super::queue::QueueTarget) -> Arc<AsyncMutex<()>> {
        let mut gates = self
            .publications
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner);
        let Some(gate) = gates.get(&target).and_then(Weak::upgrade) else {
            gates.retain(|_, gate| gate.strong_count() != 0);
            let gate = Arc::new(AsyncMutex::new(()));
            gates.insert(target, Arc::downgrade(&gate));
            return gate;
        };
        gate
    }

    fn mutation_gate(&self, scope: DataScope) -> Arc<RwLock<()>> {
        let mut gates = self
            .gates
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner);
        let Some(gate) = gates.get(&scope).and_then(Weak::upgrade) else {
            gates.retain(|_, gate| gate.strong_count() != 0);
            let gate = Arc::new(RwLock::new(()));
            gates.insert(scope, Arc::downgrade(&gate));
            return gate;
        };
        gate
    }

    fn catalog_gate(&self, scope: DataScope) -> CatalogGate {
        self.catalogs
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner)
            .entry(scope)
            .or_default()
            .clone()
    }

    fn build_step_gate(&self, scope: DataScope) -> Arc<AsyncMutex<()>> {
        let mut gates = self
            .build_steps
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner);
        let Some(gate) = gates.get(&scope).and_then(Weak::upgrade) else {
            gates.retain(|_, gate| gate.strong_count() != 0);
            let gate = Arc::new(AsyncMutex::new(()));
            gates.insert(scope, Arc::downgrade(&gate));
            return gate;
        };
        gate
    }

    fn catalog_refresh_gate(&self, scope: DataScope) -> Arc<AsyncMutex<()>> {
        let mut gates = self
            .catalog_refreshes
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner);
        let Some(gate) = gates.get(&scope).and_then(Weak::upgrade) else {
            gates.retain(|_, gate| gate.strong_count() != 0);
            let gate = Arc::new(AsyncMutex::new(()));
            gates.insert(scope, Arc::downgrade(&gate));
            return gate;
        };
        gate
    }
}

#[cfg(test)]
mod tests;
