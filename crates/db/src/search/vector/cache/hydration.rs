//! Descriptor-bound background hydration for V2 vector caches.
//!
//! The runtime supplies canonical [`ActiveIndexHandle`] values for one scope and
//! a [`VectorCacheSnapshotSource`] for the node's storage. This module
//! enumerates only physical namespaces owned by those Active generations,
//! validates every tenant-partition mapping through the canonical key/value
//! codecs, divides the configured budget deterministically, releases reader
//! entries whose generations left the inventory, and publishes stores through
//! [`VectorCacheRegistry`]. Partial budget-limited stores are safe because
//! managed reads fall back to the same snapshot for every absent row. Corrupt
//! or cancelled loads never publish.

use std::collections::HashSet;
use std::sync::Arc;

use tokio::sync::watch;

use super::registry::{
    VectorCacheHydration, VectorCacheIdentity, VectorCacheRegistry, VectorCacheSweep,
};
use super::store::{
    VectorMemoryAdmissionBudget, VectorMemoryStore, VectorMemoryStoreLoadCompletion,
};
use crate::encoding::v2::keys::scope::DataScope;
use crate::encoding::v2::keys::ManagedIndexKey as IndexKey;
#[cfg(test)]
use crate::encoding::v2::keys::{DataKey, DataKeyKind};
use crate::encoding::v2::keys::{RecordKind, ScopedKey};
use crate::encoding::v2::values::decode_partition_mapping;
use crate::error::{HelixDbError, Result};
use crate::index_lifecycle::{ActiveIndexHandle, VectorPhysicalLayout};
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
    /// Pins the node's latest visible state.
    async fn snapshot(self) -> Result<Arc<slatedb::DbSnapshot>> {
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

/// Hydrates every concrete physical namespace owned by `scope`'s Active records.
///
/// Partition mappings are enumerated from one stable inventory snapshot. Each
/// cache reservation is acquired before its own fresh data snapshot so a graph
/// commit either evicts the published store or changes the reservation's commit
/// generation and forces the unpublished store to be discarded. On a reader
/// node, which never runs retirement, entries of `scope` outside the validated
/// inventory are released before any load so dropped generations are not
/// retained.
///
/// A reader store attaches only to request snapshots at the exact sequence it
/// was hydrated at, so a load the reader outruns could never serve. Each
/// reader load races the reader's status: once the reader applies state past
/// that target's snapshot, only that load is dropped with its reservation,
/// which keeps a published store or returns an initial entry to `Vacant`,
/// and the pass continues with the next target on a fresh snapshot. The pass
/// then reports [`VectorCacheHydrationOutcome::Outrun`]. Writer loads always
/// run to completion.
pub(crate) async fn hydrate_active_generations(
    source: VectorCacheSnapshotSource<'_>,
    scope: DataScope,
    active: Vec<ActiveIndexHandle>,
    registry: &VectorCacheRegistry,
    budget: VectorCacheHydrationBudget,
    mut shutdown: Option<&mut watch::Receiver<bool>>,
) -> Result<VectorCacheHydrationOutcome> {
    let mut reader_status = match source {
        VectorCacheSnapshotSource::Writer(_) => None,
        VectorCacheSnapshotSource::Reader(reader) => Some(reader.subscribe()),
    };
    let mut outcome = VectorCacheHydrationOutcome::Settled;
    let inventory = source.snapshot().await?;
    let targets = active_vector_targets(inventory.as_ref(), scope, active).await?;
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
        match source {
            // Writer entries are released only by retirement, whose tombstones
            // outlive the Active inventory until physical cleanup completes.
            VectorCacheSnapshotSource::Writer(_) => VectorCacheSweep::OrphanFences,
            VectorCacheSnapshotSource::Reader(_) => VectorCacheSweep::InactiveEntries,
        },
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
        let mut hydration = registry.prepare_hydration(&handle, admission);
        match &hydration {
            VectorCacheHydration::Unavailable(lifecycle) => {
                tracing::debug!(
                    ?lifecycle,
                    physical_index_id = handle.physical_index_id(),
                    "skipping unavailable vector cache hydration"
                );
                continue;
            }
            VectorCacheHydration::Initial(_) | VectorCacheHydration::Refresh(_) => {}
        }
        // The status is read before the snapshot: the poller reports a new
        // sequence before it installs the state, so a sequence above both
        // values proves the reader moved past this snapshot.
        let reader_observed = reader_status
            .as_ref()
            .map(|status| status.borrow().durable_seq);
        let snapshot = source.snapshot().await?;
        let retained_bytes = match &mut hydration {
            VectorCacheHydration::Refresh(refresh) => {
                refresh.retain_if_current(snapshot.seq()).await
            }
            VectorCacheHydration::Initial(_) | VectorCacheHydration::Unavailable(_) => None,
        };
        let (estimated_bytes, publication) = match retained_bytes {
            Some(bytes) => (bytes, None),
            None => {
                let store = Arc::new(VectorMemoryStore::new(
                    handle.scope(),
                    handle.physical_index_id(),
                    snapshot.seq(),
                ));
                let load = store.load_descriptor_bound_with_budget(
                    snapshot.as_ref(),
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
                let summary = match loaded {
                    Ok(summary) => summary,
                    // Dropping the reservation returns an initial entry to
                    // `Vacant` or keeps a refreshed entry's published store.
                    Err(error) => return Err(error),
                };
                if summary.completion == VectorMemoryStoreLoadCompletion::Shutdown {
                    break;
                }
                (summary.estimated_bytes, Some((hydration, store)))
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
        let Some((hydration, store)) = publication else {
            continue;
        };
        match hydration {
            VectorCacheHydration::Initial(initial) => {
                initial.finish(store).await;
            }
            VectorCacheHydration::Refresh(refresh) => {
                refresh.finish(store).await;
            }
            VectorCacheHydration::Unavailable(_) => {
                return Err(HelixDbError::InvariantViolation(
                    "unavailable vector hydration reached storage completion".to_string(),
                ));
            }
        }
    }
    Ok(outcome)
}

/// Validated handles for every physical namespace owned by `scope`'s Active
/// vector generations, in a deterministic order.
///
/// Partition mappings come from `inventory`, one stable view, and are
/// cross-checked against their keys. Another scope's generation, a mapping
/// that disagrees with its key, or two generations owning one physical index
/// ID are corruption.
pub(crate) async fn active_vector_targets<R>(
    inventory: &R,
    scope: DataScope,
    active: Vec<ActiveIndexHandle>,
) -> Result<Vec<ValidatedVectorGenerationHandle>>
where
    R: slatedb::DbReadOps + Sync + ?Sized,
{
    let mut targets = Vec::new();
    let mut physical_ids = HashSet::new();
    for active in active {
        let ActiveIndexHandle::Vector {
            scope: active_scope,
            index_id,
            generation,
            layout,
            ..
        } = &active
        else {
            continue;
        };
        if *active_scope != scope {
            return Err(HelixDbError::InvariantViolation(
                "vector targets received an Active generation from another scope".to_string(),
            ));
        }
        match layout {
            VectorPhysicalLayout::Unpartitioned { physical_index_id } => {
                if !physical_ids.insert(physical_index_id.get()) {
                    return Err(HelixDbError::IndexCatalogCorruption(
                        "two Active vector generations in one scope own the same physical index ID"
                            .to_string(),
                    ));
                }
                targets.push(
                    ValidatedVectorGenerationHandle::try_from_active_current(
                        &active,
                        *physical_index_id,
                    )
                    .map_err(|error| HelixDbError::IndexCatalogCorruption(error.to_string()))?,
                );
            }
            VectorPhysicalLayout::Partitioned => {
                let prefix = IndexKey::data_prefix(
                    scope,
                    ScopedKey::generation_prefix(
                        RecordKind::VectorPartitionMapping,
                        *index_id,
                        *generation,
                    ),
                );
                let mut mappings = inventory.scan_prefix(prefix, ..).await?;
                while let Some(row) = mappings.next().await? {
                    let IndexKey::Data {
                        kind: ScopedKey::VectorPartitionMapping(mapping_key),
                        ..
                    } = IndexKey::parse_from_slice(scope, &row.key)?
                    else {
                        return Err(HelixDbError::IndexCatalogCorruption(
                            "vector partition prefix yielded another key kind".to_string(),
                        ));
                    };
                    let mapping = decode_partition_mapping(&row.value)?;
                    if mapping_key.index_id != *index_id
                        || mapping_key.generation != *generation
                        || mapping.index_id != *index_id
                        || mapping.generation != *generation
                        || mapping_key.partition != mapping.partition.fingerprint()
                    {
                        return Err(HelixDbError::IndexCatalogCorruption(
                            "vector partition mapping key and value disagree".to_string(),
                        ));
                    }
                    if !physical_ids.insert(mapping.physical_index_id.get()) {
                        return Err(HelixDbError::IndexCatalogCorruption(
                            "two Active vector partitions in one scope own the same physical index ID"
                                .to_string(),
                        ));
                    }
                    targets.push(
                        ValidatedVectorGenerationHandle::try_from_active_current(
                            &active,
                            mapping.physical_index_id,
                        )
                        .map_err(|error| HelixDbError::IndexCatalogCorruption(error.to_string()))?,
                    );
                }
            }
        }
    }

    targets.sort_unstable_by_key(|handle| {
        let identity = handle.identity();
        (
            identity.scope(),
            identity.index_id().get(),
            identity.generation().get(),
            identity.physical_index_id().get(),
            identity.record_revision().get(),
        )
    });
    Ok(targets)
}

#[cfg(test)]
#[path = "../../../../tests/unit/vector/hydration.rs"]
mod contract_tests;

#[cfg(test)]
mod tests;
