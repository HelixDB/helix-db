//! Per-entity planning shared by builds and queue publication.
//!
//! [`plan_and_apply`] plans one entity's transition in a disposable
//! transaction and applies the captured writes, with the lifecycle rows they
//! need, only once the step's [`VectorBatchAccounting`] admits it. A build
//! step and a publication attempt plan every entity this way, each as the
//! only writer of its generation's physical rows ([`VectorPlanTarget`]).

use std::sync::Arc;

use bytes::Bytes;
use rand::{rngs::StdRng, SeedableRng};
use sha2::{Digest, Sha256};
use slatedb::{Db, DbTransaction};

use crate::config::SearchIndexBatchLimits;
use crate::encoding::v2::keys::indexes::vector::{VectorIndexMetadataKey, VectorKey};
use crate::encoding::v2::keys::scope::DataScope;
use crate::encoding::v2::keys::{DataKey, DataKeyKind};
use crate::error::{HelixDbError, Result};
use crate::search::vector::{
    self, Distance, MeasuredVectorTransaction, ValidatedVectorBuildGenerationHandle,
    ValidatedVectorGenerationHandle, VectorBuildSessionStats, VectorIndex, VectorIndexConfig,
    VectorWriteRecorder,
};
use crate::transaction::recording;

use crate::index_lifecycle::outbox::VectorPlanningUsage;
use crate::index_lifecycle::vector::VectorIndexedDocument;
use crate::index_lifecycle::work::VectorTenantPartition;
use crate::index_lifecycle::{
    ActiveIndexHandle, IndexElementKind, IndexEntityId, IndexGenerationId, IndexId,
    IndexOperationBlocker, IndexOperationRecord, IndexRecordV2, OperationCounters,
    PhysicalGeneration, TextPartition, ValidatedVectorIndexDefinition, VectorPhysicalIndexId,
    VectorPhysicalLayout,
};

use super::planning_cache::CheckedOutSession;
use super::rows::{applied_row, checked_add, corruption, measurement_error};
use super::source_row;

/// Generation one planner writes, and the owner its physical rows answer to.
///
/// Either owner is the only writer of the generation's physical rows while it
/// plans, so planning may read committed rows outside the transaction that
/// commits the plan: `RetainedVectorBuild` ([`super::planning_cache`]) states
/// the build's exclusivity and
/// [`VectorPublicationCheckpoint`](super::planning_cache::VectorPublicationCheckpoint)
/// the publisher's.
pub(in crate::index_lifecycle::vector) struct VectorPlanTarget<'a> {
    scope: DataScope,
    index_id: IndexId,
    generation: IndexGenerationId,
    layout: VectorPhysicalLayout,
    owner: VectorPlanOwner<'a>,
}

/// Lifecycle owner of a planned generation.
#[derive(Clone, Copy)]
enum VectorPlanOwner<'a> {
    /// The build of a hidden generation. It plans each source entity once,
    /// before any other state of it, so its insertions are proven fresh.
    Build {
        operation: &'a IndexOperationRecord,
        record: &'a IndexRecordV2,
    },
    /// Queue publication into an Active generation. An entity may already be
    /// indexed, a tenant partition its removal empties is reclaimed, and the
    /// admitted writes to resident-cache rows are fenced in `cache_writes`.
    /// Publication writes no applied-state rows.
    Publication {
        active: &'a ActiveIndexHandle,
        cache_writes: &'a vector::VectorCacheWriteSet,
    },
}

impl<'a> VectorPlanTarget<'a> {
    /// Targets the hidden generation `operation` builds.
    pub(super) fn build(
        scope: DataScope,
        operation: &'a IndexOperationRecord,
        record: &'a IndexRecordV2,
    ) -> Result<Self> {
        let layout = vector_layout(record)?;
        Ok(Self {
            scope,
            index_id: operation.index_id(),
            generation: operation.generation(),
            layout,
            owner: VectorPlanOwner::Build { operation, record },
        })
    }

    /// Targets the Active generation `active` for queue publication.
    pub(in crate::index_lifecycle::vector) fn publication(
        active: &'a ActiveIndexHandle,
        cache_writes: &'a vector::VectorCacheWriteSet,
    ) -> Result<Self> {
        let ActiveIndexHandle::Vector {
            scope,
            index_id,
            generation,
            layout,
            ..
        } = active
        else {
            return Err(corruption(
                "vector publication received another family handle",
            ));
        };
        Ok(Self {
            scope: *scope,
            index_id: *index_id,
            generation: *generation,
            layout: *layout,
            owner: VectorPlanOwner::Publication {
                active,
                cache_writes,
            },
        })
    }

    /// Projects one physical namespace of the generation under its owner.
    pub(super) fn physical<D: Distance>(
        &self,
        physical_index_id: VectorPhysicalIndexId,
    ) -> Result<ValidatedVectorGenerationHandle> {
        match self.owner {
            VectorPlanOwner::Build { operation, record } => {
                ValidatedVectorBuildGenerationHandle::try_from_building::<D>(
                    self.scope,
                    record,
                    operation.operation_id(),
                    physical_index_id,
                )
                .map(|handle| handle.generation().clone())
            }
            VectorPlanOwner::Publication { active, .. } => {
                ValidatedVectorGenerationHandle::try_from_active::<D>(active, physical_index_id)
            }
        }
        .map_err(|error| corruption(error.to_string()))
    }
}

/// Starts workers scoring `effects`' upcoming inserts beside the planner.
///
/// Workers read a snapshot of their own, because planning writes through its
/// transaction. Nothing has committed to the generation since the session's
/// checkpoint, since publication is its sole writer. Tenant-partitioned
/// generations plan alone: each entity would need its own partition's graph.
///
/// Workers only save the planner work, so a failure here leaves it to plan
/// alone and report whatever is wrong, per entity.
pub(in crate::index_lifecycle::vector) async fn start_presearch<D: Distance + 'static>(
    db: &Db,
    target: &VectorPlanTarget<'_>,
    definition: &ValidatedVectorIndexDefinition,
    effects: &[crate::index_lifecycle::vector::publication::QueuedVectorEffect],
    resources: &crate::index_lifecycle::queue::publication::VectorPublicationResources,
    session: &mut CheckedOutSession<D>,
) -> Option<vector::PresearchRun<D>> {
    try_start_presearch(db, target, definition, effects, resources, session)
        .await
        .unwrap_or_else(|error| {
            tracing::debug!(%error, "vector publication plans without workers");
            None
        })
}

async fn try_start_presearch<D: Distance + 'static>(
    db: &Db,
    target: &VectorPlanTarget<'_>,
    definition: &ValidatedVectorIndexDefinition,
    effects: &[crate::index_lifecycle::vector::publication::QueuedVectorEffect],
    resources: &crate::index_lifecycle::queue::publication::VectorPublicationResources,
    session: &mut CheckedOutSession<D>,
) -> Result<Option<vector::PresearchRun<D>>> {
    let (Some(workers), VectorPhysicalLayout::Unpartitioned { physical_index_id }) =
        (resources.presearch_workers, target.layout)
    else {
        return Ok(None);
    };
    resources.planning_cache.seam().before_presearch_start()?;
    let handle = target.physical::<D>(physical_index_id)?;
    let index =
        VectorIndex::<D>::from_generation(&handle, Arc::clone(&resources.simhasher_registry))
            .with_batch_reads(resources.batch_reads);
    let jobs = effects
        .iter()
        .map(|effect| {
            effect.replacement.as_ref().map(|replacement| {
                let document = VectorIndexedDocument {
                    partition: replacement.partition().clone(),
                    vector: replacement.vector().to_vec(),
                };
                let layer = deterministic_layer(
                    target.index_id,
                    target.generation,
                    definition,
                    effect.entity_id,
                    &document,
                );
                vector::PresearchJob {
                    node_id: effect.entity_id.get(),
                    vector: document.vector,
                    layer,
                }
            })
        })
        .collect::<Vec<_>>();
    let changed = effects
        .iter()
        .map(|effect| effect.entity_id.get())
        .collect::<foldhash::HashSet<_>>();
    let snapshot = db.begin(slatedb::IsolationLevel::Snapshot)?;
    index
        .start_presearch(snapshot, jobs, changed, workers, session)
        .await
}

/// What planning every entity of one step shares.
pub(in crate::index_lifecycle::vector) struct VectorPlanner<'a, 't> {
    /// The disposable transaction planning reads and writes.
    pub(in crate::index_lifecycle::vector) planning: &'a DbTransaction,
    pub(in crate::index_lifecycle::vector) recorder: &'a VectorWriteRecorder,
    /// The transaction an admitted entity's writes commit in.
    pub(in crate::index_lifecycle::vector) transaction: &'a DbTransaction,
    pub(in crate::index_lifecycle::vector) target: &'a VectorPlanTarget<'t>,
    pub(in crate::index_lifecycle::vector) definition: &'a ValidatedVectorIndexDefinition,
    pub(in crate::index_lifecycle::vector) simhasher_registry: &'a Arc<vector::SimHasherRegistry>,
    pub(in crate::index_lifecycle::vector) batch_reads: crate::batch_reads::BatchReads,
}

/// One entity's transition: out of every `previous` partition other than the
/// next one, then into `next_document`'s, its insert replaying `memo`.
pub(in crate::index_lifecycle::vector) struct EntityTransition<'a> {
    pub(in crate::index_lifecycle::vector) entity_id: IndexEntityId,
    pub(in crate::index_lifecycle::vector) previous: &'a [TextPartition],
    pub(in crate::index_lifecycle::vector) next_document: Option<&'a VectorIndexedDocument>,
    pub(in crate::index_lifecycle::vector) memo: Option<vector::DistanceMemo>,
}

/// Plans one entity's transition and applies it to `transaction` if it fits.
///
/// The entity is removed from every `previous` partition other than its next
/// one, then inserted at its deterministic layer. Planning reads and writes
/// only the disposable `planning` transaction; `transaction` receives new
/// tenant mappings, publication's reclamations, and the captured plan only
/// once `accounting` admits the entity. The session admits exactly the
/// entities that return [`EntityPlanOutcome::Admitted`] and discards every
/// other planned one; one that fails leaves the session to be discarded.
pub(in crate::index_lifecycle::vector) async fn plan_and_apply<D: Distance>(
    planner: &VectorPlanner<'_, '_>,
    transition: EntityTransition<'_>,
    accounting: &VectorBatchAccounting,
    build_session: &mut CheckedOutSession<D>,
) -> Result<EntityPlanOutcome> {
    let VectorPlanner {
        planning,
        recorder: planning_recorder,
        transaction,
        target,
        definition,
        ..
    } = *planner;
    let EntityTransition {
        entity_id,
        previous,
        next_document,
        memo,
    } = transition;
    let CheckedOutSession {
        session,
        bound,
        lease,
    } = build_session;
    let next_partition = next_document.map(|document| document.partition().clone());
    let next = match next_document {
        Some(document) => {
            let resolution =
                resolve_build_physical(transaction, target, document.partition(), true).await?;
            let handle = target.physical::<D>(resolution.physical_index_id)?;
            if resolution.mapping_is_new {
                require_unallocated_namespace(planning, transaction, &handle).await?;
            }
            Some((resolution, handle))
        }
        None => None,
    };
    let mut removals = Vec::new();
    for partition in previous
        .iter()
        .filter(|partition| Some(*partition) != next_partition.as_ref())
    {
        let Some(physical_index_id) =
            resolve_existing_build_physical(transaction, target, partition).await?
        else {
            // The partition never materialized, so nothing is indexed there.
            continue;
        };
        removals.push((partition, target.physical::<D>(physical_index_id)?));
    }
    let layer = next_document.map(|document| {
        deterministic_layer(
            target.index_id,
            target.generation,
            definition,
            entity_id,
            document,
        )
    });
    let planning_write = planning_recorder.bind(planning);
    let checkpoint = planning_write.checkpoint();
    let mut staging = session.begin_entity(memo);
    apply_planned_change::<D>(
        planner,
        &planning_write,
        entity_id,
        &removals,
        next.as_ref().zip(next_document).zip(layer).map(
            |(((resolution, handle), document), layer)| PlannedInsertion {
                resolution,
                handle,
                document,
                layer,
            },
        ),
        &mut staging,
    )
    .await?;
    let mut flushed = staging.flush(&planning_write)?;
    flushed.rebind(bound, lease.share()).await;
    let settled = flushed.enforce_limits(&planning_write)?;
    let reclaimed = match target.owner {
        VectorPlanOwner::Build { .. } => Vec::new(),
        VectorPlanOwner::Publication { .. } => {
            let mut reclaimed = Vec::new();
            for (partition, handle) in &removals {
                let TextPartition::TenantValue(_) = partition else {
                    continue;
                };
                if crate::index_lifecycle::vector::publication::stage_empty_tenant_reclamation(
                    &planning_write,
                    handle,
                )
                .await?
                {
                    let tenant = VectorTenantPartition::try_from_partition((*partition).clone())
                        .map_err(|error| corruption(error.to_string()))?;
                    reclaimed.push((tenant, handle.clone()));
                }
            }
            reclaimed
        }
    };
    let plan: recording::PlannedWrites = planning_write
        .plan_since(checkpoint)
        .map_err(measurement_error)?;
    let entity_vector = plan.measurement();
    let cumulative_vector = planning_write.measurement().map_err(measurement_error)?;
    let applied_transition = match (target.owner, next_partition.as_ref()) {
        (VectorPlanOwner::Build { .. }, Some(partition)) => AppliedStateTransition::Put(partition),
        (VectorPlanOwner::Publication { .. }, _) | (VectorPlanOwner::Build { .. }, None) => {
            AppliedStateTransition::Absent
        }
    };
    let new_mapping = next_partition.as_ref().zip(
        next.as_ref()
            .filter(|(resolution, _)| resolution.mapping_is_new)
            .map(|(resolution, _)| resolution.physical_index_id),
    );
    let (lifecycle_operations, lifecycle_bytes) = lifecycle_write_measurement(
        target,
        definition.element_kind(),
        entity_id,
        applied_transition,
        new_mapping,
        &reclaimed,
    )?;
    match source_row::admission(
        accounting,
        definition.element_kind(),
        entity_id,
        entity_vector.encoded_bytes(),
        cumulative_vector,
        lifecycle_operations,
        lifecycle_bytes,
    ) {
        source_row::Admission::Admit => {}
        source_row::Admission::BatchFull => {
            settled.discard();
            return Ok(EntityPlanOutcome::BatchFull);
        }
        source_row::Admission::Blocked(blocker) => {
            settled.discard();
            return Ok(EntityPlanOutcome::Blocked(blocker));
        }
    }
    if let Some((partition, physical_index_id)) = new_mapping {
        let partition = VectorTenantPartition::try_from_partition(partition.clone())
            .map_err(|error| corruption(error.to_string()))?;
        let allocated = crate::index_lifecycle::repository::stage_vector_partition_mapping(
            transaction,
            target.scope,
            target.index_id,
            target.generation,
            VectorPhysicalLayout::Partitioned,
            &partition,
        )
        .await?;
        if allocated != physical_index_id {
            return Err(corruption(
                "vector physical allocation changed after admitted planning",
            ));
        }
    }
    match target.owner {
        VectorPlanOwner::Build { .. } => {}
        VectorPlanOwner::Publication { cache_writes, .. } => {
            for (tenant, handle) in &reclaimed {
                crate::index_lifecycle::repository::stage_delete_vector_partition_mapping(
                    transaction,
                    target.scope,
                    target.index_id,
                    target.generation,
                    target.layout,
                    tenant,
                    handle.identity().physical_index_id(),
                )
                .await?;
            }
            for handle in removals
                .iter()
                .map(|(_, handle)| handle)
                .chain(next.iter().map(|(_, handle)| handle))
            {
                cache_writes.record_planned(handle, &plan)?;
            }
            // Retirement replaces the reclaimed namespaces' dirty rows.
            for (_, handle) in &reclaimed {
                cache_writes.retire_after_commit(handle);
            }
        }
    }
    plan.apply_to(transaction)?;
    settled.admit();
    Ok(EntityPlanOutcome::Admitted {
        vector_writes: cumulative_vector,
        single_vector_output_bytes: entity_vector.encoded_bytes(),
        lifecycle_operations,
        lifecycle_bytes,
        next_partition,
    })
}

/// The insertion that ends an entity's transition: its document at `layer` of
/// the namespace `resolution` resolved.
struct PlannedInsertion<'a> {
    resolution: &'a BuildPhysicalResolution,
    handle: &'a ValidatedVectorGenerationHandle,
    document: &'a VectorIndexedDocument,
    layer: u16,
}

/// Stages through `staging` the deletion of the entity from every removed
/// namespace, then its insertion at `layer` into the next one.
async fn apply_planned_change<D: Distance>(
    planner: &VectorPlanner<'_, '_>,
    write: &MeasuredVectorTransaction<'_>,
    entity_id: IndexEntityId,
    removals: &[(&TextPartition, ValidatedVectorGenerationHandle)],
    next: Option<PlannedInsertion<'_>>,
    staging: &mut vector::EntityStaging<'_, D>,
) -> Result<()> {
    let VectorPlanner {
        target,
        definition,
        simhasher_registry,
        batch_reads,
        ..
    } = *planner;
    // Every existing namespace is checked against the canonical definition
    // before planning reads its degree limits or entry point, so corrupt
    // metadata fails closed instead of being planned under.
    for (_, handle) in removals {
        match handle.open(write).await? {
            vector::VectorMetadataOpen::Proven(_) => {}
            vector::VectorMetadataOpen::Missing => {
                return Err(corruption(NAMESPACE_WITHOUT_METADATA));
            }
            vector::VectorMetadataOpen::AnotherContract { .. } => {
                return Err(corruption(METADATA_OF_ANOTHER_CONTRACT));
            }
        }
        let index = VectorIndex::<D>::from_generation(handle, Arc::clone(simhasher_registry))
            .with_batch_reads(batch_reads);
        staging.delete(&index, write, entity_id.get()).await?;
    }
    let Some(PlannedInsertion {
        resolution,
        handle,
        document,
        layer,
    }) = next
    else {
        return Ok(());
    };
    let index = VectorIndex::<D>::from_generation(handle, Arc::clone(simhasher_registry))
        .with_batch_reads(batch_reads);
    // A newly allocated namespace was proven absent before planning. Only a
    // build creates an existing namespace, its unpartitioned one, with its
    // first scanned entity: an Active generation's metadata was written before
    // activation, and a tenant mapping commits with its namespace's metadata.
    let create = resolution.mapping_is_new
        || match (handle.open(write).await?, target.owner, target.layout) {
            (vector::VectorMetadataOpen::Proven(_), ..) => false,
            (vector::VectorMetadataOpen::AnotherContract { .. }, ..) => {
                return Err(corruption(METADATA_OF_ANOTHER_CONTRACT));
            }
            (
                vector::VectorMetadataOpen::Missing,
                VectorPlanOwner::Build { .. },
                VectorPhysicalLayout::Unpartitioned { .. },
            ) => true,
            (vector::VectorMetadataOpen::Missing, ..) => {
                return Err(corruption(NAMESPACE_WITHOUT_METADATA));
            }
        };
    if create {
        index
            .stage_create(
                write,
                VectorIndexConfig::from_v2_definition(definition, handle.physical_name()),
            )
            .await?;
    }
    match target.owner {
        VectorPlanOwner::Build { operation, record } => {
            let proof = ValidatedVectorBuildGenerationHandle::try_from_building::<D>(
                target.scope,
                record,
                operation.operation_id(),
                resolution.physical_index_id,
            )
            .map_err(|error| corruption(error.to_string()))?
            .fresh_insert_proof();
            staging
                .insert_known_fresh_at_layer(
                    &index,
                    write,
                    entity_id.get(),
                    document.vector(),
                    layer,
                    proof,
                )
                .await
        }
        VectorPlanOwner::Publication { .. } => {
            staging
                .upsert_at_layer(&index, write, entity_id.get(), document.vector(), layer)
                .await
        }
    }
}

pub(super) async fn resolve_build_physical(
    transaction: &DbTransaction,
    target: &VectorPlanTarget<'_>,
    partition: &TextPartition,
    create_missing: bool,
) -> Result<BuildPhysicalResolution> {
    match (target.layout, partition) {
        (
            VectorPhysicalLayout::Unpartitioned { physical_index_id },
            TextPartition::Unpartitioned,
        ) => Ok(BuildPhysicalResolution {
            physical_index_id,
            mapping_is_new: false,
        }),
        (VectorPhysicalLayout::Partitioned, TextPartition::TenantValue(_)) => {
            let tenant = VectorTenantPartition::try_from_partition(partition.clone())
                .map_err(|error| corruption(error.to_string()))?;
            if let Some(physical_index_id) =
                crate::index_lifecycle::repository::load_vector_partition_mapping(
                    transaction,
                    target.scope,
                    target.index_id,
                    target.generation,
                    target.layout,
                    &tenant,
                )
                .await?
            {
                return Ok(BuildPhysicalResolution {
                    physical_index_id,
                    mapping_is_new: false,
                });
            }
            if !create_missing {
                return Err(corruption(
                    "builder-applied vector partition has no physical mapping",
                ));
            }
            Ok(BuildPhysicalResolution {
                physical_index_id: crate::index_lifecycle::repository::peek_vector_physical_id(
                    transaction,
                )
                .await?,
                mapping_is_new: true,
            })
        }
        (VectorPhysicalLayout::Unpartitioned { .. }, TextPartition::TenantValue(_))
        | (VectorPhysicalLayout::Partitioned, TextPartition::Unpartitioned) => Err(corruption(
            "vector document partition disagrees with physical layout",
        )),
    }
}

pub(super) async fn resolve_existing_build_physical(
    transaction: &DbTransaction,
    target: &VectorPlanTarget<'_>,
    partition: &TextPartition,
) -> Result<Option<VectorPhysicalIndexId>> {
    match (target.layout, partition) {
        (
            VectorPhysicalLayout::Unpartitioned { physical_index_id },
            TextPartition::Unpartitioned,
        ) => Ok(Some(physical_index_id)),
        (VectorPhysicalLayout::Partitioned, TextPartition::TenantValue(_)) => {
            let tenant = VectorTenantPartition::try_from_partition(partition.clone())
                .map_err(|error| corruption(error.to_string()))?;
            crate::index_lifecycle::repository::load_vector_partition_mapping(
                transaction,
                target.scope,
                target.index_id,
                target.generation,
                target.layout,
                &tenant,
            )
            .await
        }
        (VectorPhysicalLayout::Unpartitioned { .. }, TextPartition::TenantValue(_))
        | (VectorPhysicalLayout::Partitioned, TextPartition::Unpartitioned) => Err(corruption(
            "vector removal partition disagrees with physical layout",
        )),
    }
}

/// Proves the namespace `transaction` newly allocates has no metadata row
/// under any name in the `planning` snapshot.
///
/// `transaction` read the physical-ID watermark before `planning` opened, so
/// another index in the scope may have allocated the same ID and committed its
/// namespace in between. That commit postdates the transaction's snapshot and
/// the transaction read the watermark it advanced, so the transaction cannot
/// commit: the conflict is returned now, before planning reads the foreign
/// namespace, and either owner retries. A row the transaction sees too means
/// the watermark trails an existing namespace, which fails closed.
async fn require_unallocated_namespace(
    planning: &DbTransaction,
    transaction: &DbTransaction,
    handle: &ValidatedVectorGenerationHandle,
) -> Result<()> {
    let key = DataKey::Data {
        scope: handle.scope(),
        kind: DataKeyKind::Vector(VectorKey::IndexMetadata(VectorIndexMetadataKey::new(
            handle.physical_index_id(),
        ))),
    }
    .to_bytes();
    if planning.get(&key).await?.is_none() {
        return Ok(());
    }
    if transaction.get(&key).await?.is_some() {
        return Err(corruption(
            "vector physical-ID watermark trails an existing namespace",
        ));
    }
    Err(HelixDbError::TransactionConflict(format!(
        "vector physical index {} was allocated by a concurrent commit",
        handle.physical_index_id()
    )))
}

#[derive(Debug, Clone, Copy)]
pub(super) struct BuildPhysicalResolution {
    pub(super) physical_index_id: VectorPhysicalIndexId,
    mapping_is_new: bool,
}

/// The physical layout of the vector generation `record` holds.
pub(super) fn vector_layout(record: &IndexRecordV2) -> Result<VectorPhysicalLayout> {
    let Some(PhysicalGeneration::Vector { layout, .. }) = record.state().physical() else {
        return Err(corruption(
            "vector operation record has another physical family",
        ));
    };
    Ok(*layout)
}

/// Selects the HNSW layer of one entity in one partition of a generation.
///
/// The layer depends only on the logical index, generation, entity, and
/// partition, so a build and queue publication place an entity alike and a
/// replanned entity keeps its layer.
pub(super) fn deterministic_layer(
    index_id: IndexId,
    generation: IndexGenerationId,
    definition: &ValidatedVectorIndexDefinition,
    entity_id: IndexEntityId,
    document: &VectorIndexedDocument,
) -> u16 {
    let mut digest = Sha256::new();
    digest.update(index_id.get().to_be_bytes());
    digest.update(generation.get().to_be_bytes());
    digest.update(entity_id.get().to_be_bytes());
    crate::encoding::v2::values::partition_canonical_parts(document.partition(), |part| {
        digest.update(part)
    });
    let bytes: [u8; 32] = digest.finalize().into();
    let seed = u64::from_be_bytes(
        bytes[..core::mem::size_of::<u64>()]
            .try_into()
            .expect("SHA-256 prefix is eight bytes"),
    );
    let mut rng = StdRng::seed_from_u64(seed);
    vector::select_layer(definition.ml(), &mut rng)
}

/// What planning answers for a namespace that should hold metadata and does not.
const NAMESPACE_WITHOUT_METADATA: &str = "vector physical namespace has no metadata";

/// What the driver answers for a namespace whose metadata row is valid but is
/// not the row its definition gives it.
pub(super) const METADATA_OF_ANOTHER_CONTRACT: &str =
    "physical vector metadata disagrees with canonical descriptor";

/// Closed applied-state write selected by one authoritative entity transition.
///
/// Only builds keep applied state, and a build only ever adds an entity it
/// indexes: its scan starts past every applied row, so no build entity has a
/// previous partition to leave. Publication always measures `Absent`.
#[derive(Debug, Clone, Copy)]
pub(super) enum AppliedStateTransition<'a> {
    Absent,
    Put(&'a TextPartition),
}

/// Measures the lifecycle rows one admitted entity stages beside its vector
/// writes: its applied state, a new tenant mapping with the physical-ID
/// watermark, and the mapping deletion of every partition it reclaims.
///
/// Each row is built by the function that stages it, so the count cannot
/// drift from what admission lets through.
pub(super) fn lifecycle_write_measurement(
    target: &VectorPlanTarget<'_>,
    entity_kind: IndexElementKind,
    entity_id: IndexEntityId,
    applied_transition: AppliedStateTransition<'_>,
    new_mapping: Option<(&TextPartition, VectorPhysicalIndexId)>,
    reclaimed: &[(VectorTenantPartition, ValidatedVectorGenerationHandle)],
) -> Result<(u64, u64)> {
    let applied = |partition| {
        applied_row(
            target.scope,
            target.index_id,
            target.generation,
            entity_kind,
            entity_id,
            partition,
        )
    };
    let mut rows = match applied_transition {
        AppliedStateTransition::Put(partition) => {
            let (key, value) = applied(partition.clone());
            vec![(key, Some(value))]
        }
        AppliedStateTransition::Absent => Vec::new(),
    };
    if let Some((partition, physical_index_id)) = new_mapping {
        let tenant = VectorTenantPartition::try_from_partition(partition.clone())
            .map_err(|error| corruption(error.to_string()))?;
        let (mapping_key, mapping_value) =
            crate::index_lifecycle::repository::vector_partition_mapping_row(
                target.scope,
                target.index_id,
                target.generation,
                &tenant,
                physical_index_id,
            );
        let (watermark_key, watermark_value) =
            crate::index_lifecycle::repository::vector_physical_watermark_row(
                physical_index_id.checked_next()?,
            );
        rows.push((mapping_key, Some(mapping_value)));
        rows.push((watermark_key, Some(watermark_value)));
    }
    rows.extend(reclaimed.iter().map(|(tenant, _)| {
        let key = crate::index_lifecycle::repository::vector_partition_mapping_key(
            target.scope,
            target.index_id,
            target.generation,
            tenant,
        );
        (key, None)
    }));
    Ok((
        rows.len() as u64,
        rows.iter()
            .map(|(key, value)| {
                key.len()
                    .saturating_add(value.as_ref().map_or(0, Bytes::len)) as u64
            })
            .fold(0, u64::saturating_add),
    ))
}

/// Admission of one planned entity.
pub(in crate::index_lifecycle::vector) enum EntityPlanOutcome {
    /// The plan was applied to the target transaction.
    Admitted {
        vector_writes: recording::WriteMeasurement,
        single_vector_output_bytes: u64,
        lifecycle_operations: u64,
        lifecycle_bytes: u64,
        next_partition: Option<TextPartition>,
    },
    /// The entity does not fit beside the admitted ones; nothing was applied.
    BatchFull,
    /// The entity cannot fit any batch, and the batch has staged nothing;
    /// nothing was applied.
    Blocked(IndexOperationBlocker),
}

/// Input and output one batch has admitted against its limits.
pub(in crate::index_lifecycle::vector) struct VectorBatchAccounting {
    counters: OperationCounters,
    pub(super) limits: SearchIndexBatchLimits,
    pub(super) entities: usize,
    pub(super) input_bytes: u64,
    pub(super) vector_writes: recording::WriteMeasurement,
    max_single_vector_output_bytes: u64,
    lifecycle_operations: u64,
    pub(super) lifecycle_bytes: u64,
    planning_executions: u64,
}

impl VectorBatchAccounting {
    pub(super) fn new(counters: OperationCounters, limits: SearchIndexBatchLimits) -> Self {
        Self {
            counters,
            limits,
            entities: 0,
            input_bytes: 0,
            vector_writes: recording::WriteMeasurement::zero(),
            max_single_vector_output_bytes: 0,
            lifecycle_operations: 0,
            lifecycle_bytes: 0,
            planning_executions: 0,
        }
    }

    /// Starts a batch whose output budget already carries writes staged beside
    /// its entities, such as a queue acknowledgement.
    pub(in crate::index_lifecycle::vector) fn reserving(
        limits: SearchIndexBatchLimits,
        reserved_operations: u64,
        reserved_bytes: u64,
    ) -> Self {
        Self {
            lifecycle_operations: reserved_operations,
            lifecycle_bytes: reserved_bytes,
            ..Self::new(OperationCounters::default(), limits)
        }
    }

    pub(super) fn is_empty(&self) -> bool {
        self.entities == 0
    }

    /// Whether the batch has staged nothing: no entity, and no vector write
    /// beside them. A step blocks only while this holds, because a blocked
    /// step commits what it staged with unchanged progress.
    pub(super) fn nothing_staged(&self) -> bool {
        self.is_empty() && self.vector_writes.operations() == 0
    }

    pub(super) fn can_read_another(&self) -> bool {
        self.entities < self.limits.max_entities().get()
    }

    pub(super) fn can_admit_input(&self, bytes: u64) -> bool {
        self.input_bytes.saturating_add(bytes) <= self.limits.max_input_bytes().get()
    }

    /// Input bytes the batch may still read: [`Self::can_admit_input`]
    /// admits a row of at most these.
    pub(super) fn input_room(&self) -> u64 {
        self.limits
            .max_input_bytes()
            .get()
            .saturating_sub(self.input_bytes)
    }

    pub(super) fn can_admit_output(
        &self,
        cumulative_vector: recording::WriteMeasurement,
        lifecycle_operations: u64,
        lifecycle_bytes: u64,
    ) -> bool {
        cumulative_vector
            .operations()
            .saturating_add(self.lifecycle_operations)
            .saturating_add(lifecycle_operations)
            <= self.limits.max_output_operations().get()
            && cumulative_vector
                .encoded_bytes()
                .saturating_add(self.lifecycle_bytes)
                .saturating_add(lifecycle_bytes)
                <= self.limits.max_output_bytes().get()
    }

    pub(super) fn record_planning(&mut self) {
        self.planning_executions = self.planning_executions.saturating_add(1);
    }

    pub(super) fn planning_usage(&self, stats: VectorBuildSessionStats) -> VectorPlanningUsage {
        VectorPlanningUsage {
            planning_executions: self.planning_executions,
            planned_writes: self.vector_writes.operations(),
            replay_executions: 0,
            item_hits: stats.item_hits(),
            item_misses: stats.item_misses(),
            neighbor_hits: stats.neighbor_hits(),
            neighbor_misses: stats.neighbor_misses(),
            simhash_hits: stats.simhash_hits(),
            simhash_misses: stats.simhash_misses(),
            item_evictions: stats.item_evictions(),
            neighbor_evictions: stats.neighbor_evictions(),
            simhash_evictions: stats.simhash_evictions(),
            dirty_neighbor_flushes: stats.dirty_neighbor_flushes(),
            retained_payload_bytes: stats.max_retained_payload_bytes(),
        }
    }

    pub(in crate::index_lifecycle::vector) fn admit(
        &mut self,
        input_bytes: u64,
        cumulative_vector: recording::WriteMeasurement,
        single_vector_output_bytes: u64,
        lifecycle_operations: u64,
        lifecycle_bytes: u64,
    ) -> Result<()> {
        self.entities += 1;
        self.input_bytes = checked_add(self.input_bytes, input_bytes, "batch input bytes")?;
        self.vector_writes = cumulative_vector;
        self.max_single_vector_output_bytes = self
            .max_single_vector_output_bytes
            .max(single_vector_output_bytes);
        self.lifecycle_operations = checked_add(
            self.lifecycle_operations,
            lifecycle_operations,
            "batch lifecycle operations",
        )?;
        self.lifecycle_bytes = checked_add(
            self.lifecycle_bytes,
            lifecycle_bytes,
            "batch lifecycle bytes",
        )?;
        Ok(())
    }

    /// Records vector writes no source entity of the batch accounts for.
    pub(super) fn admit_vector_writes(
        &mut self,
        cumulative_vector: recording::WriteMeasurement,
        single_vector_output_bytes: u64,
    ) {
        self.vector_writes = cumulative_vector;
        self.max_single_vector_output_bytes = self
            .max_single_vector_output_bytes
            .max(single_vector_output_bytes);
    }

    pub(super) fn finish(self) -> Result<OperationCounters> {
        Ok(OperationCounters {
            entities: checked_add(
                self.counters.entities,
                self.entities as u64,
                "cumulative entities",
            )?,
            input_bytes: checked_add(
                self.counters.input_bytes,
                self.input_bytes,
                "cumulative input bytes",
            )?,
            output_operations: checked_add(
                self.counters.output_operations,
                self.vector_writes
                    .operations()
                    .saturating_add(self.lifecycle_operations),
                "cumulative output operations",
            )?,
            output_bytes: checked_add(
                self.counters.output_bytes,
                self.vector_writes
                    .encoded_bytes()
                    .saturating_add(self.lifecycle_bytes),
                "cumulative output bytes",
            )?,
        })
    }

    pub(super) fn finish_with_max(self) -> Result<(OperationCounters, u64)> {
        let max_single_vector_output_bytes = self.max_single_vector_output_bytes;
        Ok((self.finish()?, max_single_vector_output_bytes))
    }
}

#[cfg(test)]
#[path = "../../../../tests/unit/vector_publication_contracts.rs"]
mod publication_contract_tests;

#[cfg(test)]
mod tests {
    use super::super::driver_contracts::{
        create_build, definition, read_index, read_operation, test_db,
    };
    use super::super::rows::{generation_prefix, stage_applied};
    use super::*;
    use crate::config::SearchIndexBackfillLimits;
    use crate::encoding::v2::keys::ManagedIndexKey as IndexKey;
    use crate::encoding::v2::keys::{GlobalKey, RecordKind};
    use crate::index_lifecycle::ValidatedDynamicIndexDefinition;
    use slatedb::IsolationLevel;

    /// An entity's layer is stored in its entry-candidate row and in the
    /// keys of its upper-layer rows, and queue publication derives it again
    /// for every later write of the entity. Pins which of the first 256
    /// entities are placed on layers 1 and 2, without and with a partition;
    /// the rest are on layer 0.
    #[test]
    fn deterministic_layers_are_frozen() {
        let ValidatedDynamicIndexDefinition::Vector(definition) = definition(None) else {
            unreachable!("the fixture defines a vector index");
        };
        let entities_by_layer = |partition: TextPartition| {
            let document = VectorIndexedDocument {
                partition,
                vector: Vec::new(),
            };
            let mut by_layer = [Vec::new(), Vec::new(), Vec::new()];
            for entity_id in 0..256_u64 {
                let layer = deterministic_layer(
                    IndexId::new(1).unwrap(),
                    IndexGenerationId::new(1).unwrap(),
                    &definition,
                    IndexEntityId::new(entity_id),
                    &document,
                );
                by_layer[usize::from(layer)].push(entity_id);
            }
            let [ground, first, second] = by_layer;
            assert_eq!(ground.len() + first.len() + second.len(), 256);
            (first, second)
        };
        assert_eq!(
            entities_by_layer(TextPartition::Unpartitioned),
            (
                vec![
                    11, 12, 25, 31, 56, 65, 69, 109, 145, 175, 191, 192, 204, 213, 218, 241, 242,
                    246
                ],
                vec![21, 75, 88]
            )
        );
        assert_eq!(
            entities_by_layer(
                TextPartition::try_tenant_value(bytes::Bytes::from_static(b"acme")).unwrap()
            ),
            (
                vec![
                    7, 21, 31, 40, 68, 72, 78, 90, 99, 101, 145, 152, 171, 181, 184, 188, 211, 213,
                    218, 224, 240, 246
                ],
                vec![51]
            )
        );
    }

    #[test]
    fn batch_admission_uses_cumulative_last_write_wins_vector_measurement() {
        let limits = SearchIndexBackfillLimits::default().batch();
        let mut accounting = VectorBatchAccounting::new(OperationCounters::default(), limits);
        accounting
            .admit(
                10,
                recording::WriteMeasurement::from_exact_parts(2, 20),
                20,
                1,
                5,
            )
            .unwrap();
        accounting
            .admit(
                10,
                recording::WriteMeasurement::from_exact_parts(2, 14),
                8,
                1,
                5,
            )
            .unwrap();

        let counters = accounting.finish().unwrap();
        assert_eq!(counters.entities, 2);
        assert_eq!(counters.output_operations, 4);
        assert_eq!(counters.output_bytes, 24);
    }

    /// Returns every row under `prefix` that `transaction` sees, as
    /// `key.len() + value.len()` per row.
    async fn staged_row_bytes(transaction: &DbTransaction, prefix: Bytes) -> Vec<u64> {
        let mut rows = transaction.scan_prefix(prefix, ..).await.unwrap();
        let mut bytes = Vec::new();
        while let Some(row) = rows.next().await.unwrap() {
            bytes.push(row.key.len().saturating_add(row.value.len()) as u64);
        }
        bytes
    }

    /// Admission counts the lifecycle rows an entity stages beside its vector
    /// writes, and the operation's persisted counters add them up. Pins the
    /// counts of each transition against literals and against the rows
    /// staging them writes: an applied-state put, a new tenant mapping with
    /// its physical-ID watermark, and a reclaimed mapping's delete.
    #[tokio::test]
    async fn lifecycle_write_measurement_counts_the_rows_it_stages() {
        let scope = DataScope::LegacyUnscoped;
        let db = test_db("vector-lifecycle-write-measurement").await;
        let definition = definition(Some("account_id"));
        let (build_id, index_id, generation) = create_build(&db, scope, &definition, 10).await;
        let operation = read_operation(&db, scope, build_id).await;
        let record = read_index(&db, scope, &definition).await;
        let target = VectorPlanTarget::build(scope, &operation, &record).unwrap();
        let partition = TextPartition::try_tenant_value(Bytes::from_static(b"acme")).unwrap();
        let tenant = VectorTenantPartition::try_from_partition(partition.clone()).unwrap();
        let entity_id = IndexEntityId::new(7);
        let kind = IndexElementKind::Node;

        let transaction = db.begin(IsolationLevel::SerializableSnapshot).unwrap();
        let physical_index_id =
            crate::index_lifecycle::repository::peek_vector_physical_id(&transaction)
                .await
                .unwrap();
        let handle = target
            .physical::<vector::distance::Euclidean>(physical_index_id)
            .unwrap();
        let measure =
            |applied: AppliedStateTransition<'_>,
             new_mapping: Option<(&TextPartition, VectorPhysicalIndexId)>,
             reclaimed: &[(VectorTenantPartition, ValidatedVectorGenerationHandle)]| {
                lifecycle_write_measurement(
                    &target,
                    kind,
                    entity_id,
                    applied,
                    new_mapping,
                    reclaimed,
                )
                .unwrap()
            };
        assert_eq!(measure(AppliedStateTransition::Absent, None, &[]), (0, 0));
        let applied_key_bytes = 27_u64;
        let applied_put = measure(AppliedStateTransition::Put(&partition), None, &[]);
        let new_mapping = measure(
            AppliedStateTransition::Absent,
            Some((&partition, physical_index_id)),
            &[],
        );
        let reclaimed_tenant = [(tenant.clone(), handle)];
        let reclaimed = measure(AppliedStateTransition::Absent, None, &reclaimed_tenant);
        assert_eq!(applied_put, (1, 65));
        assert_eq!(new_mapping, (2, 113));
        assert_eq!(reclaimed, (1, 50));
        assert_eq!(
            measure(
                AppliedStateTransition::Put(&partition),
                Some((&partition, physical_index_id)),
                &reclaimed_tenant,
            ),
            (4, applied_put.1 + new_mapping.1 + reclaimed.1)
        );

        stage_applied(
            &transaction,
            scope,
            &operation,
            kind,
            entity_id,
            partition.clone(),
        )
        .unwrap();
        let applied_prefix =
            generation_prefix(scope, RecordKind::AppliedState, index_id, generation);
        assert_eq!(
            staged_row_bytes(&transaction, applied_prefix.clone()).await,
            vec![applied_put.1]
        );
        let watermark_key = IndexKey::Global {
            kind: GlobalKey::VectorPhysicalIdWatermark,
        }
        .to_bytes();
        let allocated = crate::index_lifecycle::repository::stage_vector_partition_mapping(
            &transaction,
            scope,
            index_id,
            generation,
            VectorPhysicalLayout::Partitioned,
            &tenant,
        )
        .await
        .unwrap();
        assert_eq!(allocated, physical_index_id);
        let mapping_prefix = generation_prefix(
            scope,
            RecordKind::VectorPartitionMapping,
            index_id,
            generation,
        );
        let mapping_rows = staged_row_bytes(&transaction, mapping_prefix.clone()).await;
        let watermark = transaction.get(&watermark_key).await.unwrap().unwrap();
        assert_eq!(
            mapping_rows.iter().sum::<u64>() + (watermark_key.len() + watermark.len()) as u64,
            new_mapping.1
        );
        let mut mapping = transaction.scan_prefix(mapping_prefix, ..).await.unwrap();
        let mapping_key = mapping.next().await.unwrap().unwrap().key;
        assert_eq!(mapping_key.len() as u64, reclaimed.1);
        let applied_key = transaction
            .scan_prefix(applied_prefix, ..)
            .await
            .unwrap()
            .next()
            .await
            .unwrap()
            .unwrap()
            .key;
        assert_eq!(applied_key.len() as u64, applied_key_bytes);
    }
}
