//! The physical namespaces a scope's Active vector generations own.
//!
//! Cache hydration and the object-store part warm both serve exactly these
//! namespaces. Lifecycle lists them here, reading the canonical partition
//! mappings and cross-checking each against its key, and hands the cache only
//! validated generation handles.

use std::collections::HashSet;

use tokio::sync::watch;

use crate::encoding::v2::keys::scope::DataScope;
use crate::encoding::v2::keys::{ManagedIndexKey as IndexKey, RecordKind, ScopedKey};
use crate::encoding::v2::values::decode_partition_mapping;
use crate::error::{HelixDbError, Result};
use crate::index_lifecycle::{ActiveIndexHandle, VectorPhysicalLayout};
use crate::search::vector::{
    self, ValidatedVectorGenerationHandle, VectorCacheHydrationBudget, VectorCacheHydrationOutcome,
    VectorCacheRegistry, VectorCacheSnapshotSource,
};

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
    // Scope and physical ID are unique among the targets, so the identity's
    // leading fields already order them totally.
    targets.sort_unstable_by(|left, right| left.identity().cmp(right.identity()));
    Ok(targets)
}

/// Hydrates every physical namespace `scope`'s Active generations own.
///
/// The namespaces are listed from one inventory snapshot of `source`
/// ([`active_vector_targets`]); the cache then loads each from a fresh
/// snapshot of its own ([`vector::hydrate_targets`]).
pub(crate) async fn hydrate_active_generations(
    source: VectorCacheSnapshotSource<'_>,
    scope: DataScope,
    active: Vec<ActiveIndexHandle>,
    registry: &VectorCacheRegistry,
    budget: VectorCacheHydrationBudget,
    shutdown: Option<&mut watch::Receiver<bool>>,
) -> Result<VectorCacheHydrationOutcome> {
    let inventory = source.snapshot().await?;
    let targets = active_vector_targets(inventory.as_ref(), scope, active).await?;
    vector::hydrate_targets(source, scope, targets, registry, budget, shutdown).await
}

#[cfg(test)]
#[path = "../../../tests/unit/vector/target_pins.rs"]
mod target_pins;
