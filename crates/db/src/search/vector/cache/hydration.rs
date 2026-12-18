//! Descriptor-bound background hydration for V2 vector caches.
//!
//! Lifecycle lists the validated physical namespaces of one scope's Active
//! generations; the runtime supplies them with a [`VectorCacheSnapshotSource`]
//! for the node's storage. This module divides the configured budget
//! deterministically, releases reader entries whose generations left the
//! inventory, and publishes stores through [`VectorCacheRegistry`]. Partial
//! budget-limited stores are safe because managed reads fall back to the same
//! snapshot for every absent row. Corrupt or cancelled loads never publish.

use std::sync::Arc;

use tokio::sync::watch;

use super::registry::{VectorCacheIdentity, VectorCacheRegistry, VectorCacheRole};
use super::store::{
    VectorMemoryAdmissionBudget, VectorMemoryStore, VectorMemoryStoreLoadCompletion,
};
use crate::encoding::v2::keys::scope::DataScope;
#[cfg(test)]
use crate::encoding::v2::keys::DataKey;
use crate::error::{HelixDbError, Result};
use crate::search::vector::ValidatedVectorGenerationHandle;

/// Storage handle whose stable snapshots feed one hydration pass.
///
/// Both variants pin SlateDB snapshots in the sequence domain that request read
/// views report, so a published store's `visible_seq` is directly comparable
/// with a request snapshot on the same node.
#[derive(Clone, Copy)]
pub(crate) enum VectorCacheSnapshotSource<'a> {
    /// Writer node: snapshots include every locally committed write.
    Writer(&'a slatedb::Db),
    /// Reader node: snapshots include the WAL and manifest state its poller applied.
    Reader(&'a slatedb::DbReader),
}

impl VectorCacheSnapshotSource<'_> {
    /// The cache role of the node whose storage this is.
    pub(crate) const fn role(self) -> VectorCacheRole {
        match self {
            Self::Writer(_) => VectorCacheRole::Writer,
            Self::Reader(_) => VectorCacheRole::Reader,
        }
    }

    /// Pins the node's latest visible state.
    pub(crate) async fn snapshot(self) -> Result<Arc<slatedb::DbSnapshot>> {
        Ok(match self {
            Self::Writer(db) => db.snapshot()?,
            Self::Reader(reader) => reader.snapshot().await?,
        })
    }
}

/// Resolves with the reader's applied sequence once it rises above `current_through`.
///
/// `sequence` projects the applied sequence out of a reader status. Status
/// changes that keep it, such as manifest-only updates, never resolve this,
/// and neither does a closed status channel: a closed reader applies no newer
/// state.
pub(crate) async fn reader_advances_past<T>(
    status: &mut watch::Receiver<T>,
    sequence: impl Fn(&T) -> u64,
    current_through: u64,
) -> u64 {
    let Ok(advanced) = status
        .wait_for(|status| sequence(status) > current_through)
        .await
    else {
        return std::future::pending().await;
    };
    sequence(&advanced)
}

/// Whether a reader outran any load of one hydration pass.
///
/// Ordered so that combining passes keeps the outrun one:
/// `Settled < Outrun`.
#[derive(Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord)]
pub(crate) enum VectorCacheHydrationOutcome {
    /// Every target was retained, published, discarded by a crossing commit,
    /// or skipped as unavailable.
    Settled,
    /// A reader node applied newer state while at least one target was
    /// loading, and that target's store was dropped unpublished because it
    /// could never attach.
    Outrun,
}

/// Runtime share assigned to one scope after the configured global budget is split.
///
/// A scope may legitimately receive zero bytes when the positive global budget
/// is smaller than the loaded-scope count, while `Unbounded` remains reachable
/// only from the test-only configuration state.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) enum VectorCacheHydrationBudget {
    /// Exact maximum resident row bytes for this scope.
    Bounded(u64),
    /// Test-only unbounded admission inherited from configuration.
    Unbounded,
}

impl VectorCacheHydrationBudget {
    /// Converts the optional byte representation used by validated configuration.
    pub(crate) const fn from_optional_bytes(bytes: Option<u64>) -> Self {
        match bytes {
            Some(bytes) => Self::Bounded(bytes),
            None => Self::Unbounded,
        }
    }

    /// Returns the bounded byte ceiling, when one exists.
    const fn bytes(self) -> Option<u64> {
        match self {
            Self::Bounded(bytes) => Some(bytes),
            Self::Unbounded => None,
        }
    }
}

/// Hydrates `targets`, the validated physical namespaces of `scope`'s Active
/// generations in a deterministic order.
///
/// Each cache reservation is acquired before its own fresh data snapshot so a graph
/// commit either evicts the published store or changes the reservation's commit
/// generation and forces the unpublished store to be discarded. On a
/// [`VectorCacheRole::Reader`] registry, which never runs retirement, entries of
/// `scope` outside the validated inventory are released before any load so
/// dropped generations are not retained. Production builds `source` and the
/// registry's role from the same node storage.
///
/// A reader store attaches only to request snapshots at the exact sequence it
/// was hydrated at, so a load the reader outruns could never serve. Each
/// reader load races the reader's status: once the reader applies state past
/// that target's snapshot, only that load is dropped with its reservation,
/// which keeps a published store or returns an initial entry to `Vacant`,
/// and the pass continues with the next target on a fresh snapshot. The pass
/// then reports [`VectorCacheHydrationOutcome::Outrun`]. Writer loads always
/// run to completion.
pub(crate) async fn hydrate_targets(
    source: VectorCacheSnapshotSource<'_>,
    scope: DataScope,
    targets: Vec<ValidatedVectorGenerationHandle>,
    registry: &VectorCacheRegistry,
    budget: VectorCacheHydrationBudget,
    mut shutdown: Option<&mut watch::Receiver<bool>>,
) -> Result<VectorCacheHydrationOutcome> {
    let mut reader_status = match source {
        VectorCacheSnapshotSource::Writer(_) => None,
        VectorCacheSnapshotSource::Reader(reader) => Some(reader.subscribe()),
    };
    let mut outcome = VectorCacheHydrationOutcome::Settled;
    let Ok(target_count) = u64::try_from(targets.len()) else {
        return Err(HelixDbError::InvariantViolation(
            "vector cache hydration target count exceeds u64".to_string(),
        ));
    };
    registry.sweep(
        scope,
        &targets
            .iter()
            .map(VectorCacheIdentity::from_validated)
            .collect(),
    );
    if target_count == 0 {
        return Ok(outcome);
    }

    let mut admitted_bytes = 0u64;
    for (ordinal, handle) in targets.into_iter().enumerate() {
        if shutdown.as_ref().is_some_and(|receiver| *receiver.borrow()) {
            break;
        }
        let Ok(ordinal) = u64::try_from(ordinal) else {
            return Err(HelixDbError::InvariantViolation(
                "vector cache hydration ordinal exceeds u64".to_string(),
            ));
        };
        let admission = match budget.bytes() {
            Some(bytes) => {
                let equal_share = bytes / target_count;
                let remainder = bytes % target_count;
                VectorMemoryAdmissionBudget::Bounded(equal_share + u64::from(ordinal < remainder))
            }
            None => VectorMemoryAdmissionBudget::Unbounded,
        };
        let reservation = match registry.prepare_hydration(&handle, admission) {
            Ok(reservation) => reservation,
            Err(lifecycle) => {
                tracing::debug!(
                    ?lifecycle,
                    physical_index_id = handle.physical_index_id(),
                    "skipping unavailable vector cache hydration"
                );
                continue;
            }
        };
        // The status is read before the snapshot: the poller reports a new
        // sequence before it installs the state, so a sequence above both
        // values proves the reader moved past this snapshot.
        let reader_observed = reader_status
            .as_ref()
            .map(|status| status.borrow().durable_seq);
        let snapshot = source.snapshot().await?;
        let (estimated_bytes, publication) =
            match reservation.retain_if_current(snapshot.seq()).await {
                Ok(retained_bytes) => (retained_bytes, None),
                Err(reservation) => {
                    let load = VectorMemoryStore::load(
                        snapshot.as_ref(),
                        handle.scope(),
                        handle.physical_index_id(),
                        snapshot.seq(),
                        admission,
                        shutdown.as_deref_mut(),
                    );
                    // An advance that is ready with a finished load still wins:
                    // that store is already stale.
                    let loaded = match reader_status.as_mut().zip(reader_observed) {
                        Some((status, observed)) => tokio::select! {
                            biased;
                            _ = reader_advances_past(
                                status,
                                |reader: &slatedb::DbStatus| reader.durable_seq,
                                observed.max(snapshot.seq()),
                            ) => None,
                            loaded = load => Some(loaded),
                        },
                        None => Some(load.await),
                    };
                    let Some(loaded) = loaded else {
                        // Dropping the reservation keeps a refreshed entry's
                        // published store or returns an initial entry to `Vacant`.
                        tracing::debug!(
                            physical_index_id = handle.physical_index_id(),
                            "reader advanced during a vector cache load"
                        );
                        outcome = VectorCacheHydrationOutcome::Outrun;
                        continue;
                    };
                    let (store, summary) = match loaded {
                        Ok(loaded) => loaded,
                        // Dropping the reservation returns an initial entry to
                        // `Vacant` or keeps a refreshed entry's published store.
                        Err(error) => return Err(error),
                    };
                    if summary.completion == VectorMemoryStoreLoadCompletion::Shutdown {
                        break;
                    }
                    (summary.estimated_bytes, Some((reservation, store)))
                }
            };
        let Some(next_admitted_bytes) = admitted_bytes.checked_add(estimated_bytes) else {
            return Err(HelixDbError::InvariantViolation(
                "vector cache admitted byte count overflowed u64".to_string(),
            ));
        };
        admitted_bytes = next_admitted_bytes;
        if budget
            .bytes()
            .is_some_and(|configured| admitted_bytes > configured)
        {
            return Err(HelixDbError::InvariantViolation(
                "vector cache hydration exceeded its configured budget".to_string(),
            ));
        }
        let Some((reservation, store)) = publication else {
            continue;
        };
        reservation.finish(store).await;
    }
    Ok(outcome)
}

#[cfg(test)]
#[path = "../../../../tests/unit/vector/hydration.rs"]
mod tests;
