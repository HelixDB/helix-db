//! Descriptor validation after a build's scan: every applied-state row is
//! checked against its partition's physical metadata and deleted, then every
//! tenant mapping's namespace is proven to hold its definition's contract.

use std::ops::Bound;
use std::sync::Arc;

use bytes::Bytes;
use slatedb::{Db, DbTransaction, IsolationLevel};

use crate::config::SearchIndexBatchLimits;
use crate::encoding::v2::keys::scope::DataScope;
use crate::encoding::v2::keys::ManagedIndexKey as IndexKey;
use crate::encoding::v2::keys::RecordKind;
use crate::error::Result;
use crate::search::vector::{
    self, Distance, MeasuredVectorTransaction, ValidatedVectorBuildGenerationHandle, VectorIndex,
    VectorIndexConfig,
};
use crate::transaction::recording;

use crate::index_lifecycle::outbox::IndexOperationStepResult;
use crate::index_lifecycle::work::AppliedFamilyState;
use crate::index_lifecycle::{
    IndexCursor, IndexEntityId, IndexOperationBlocker, IndexOperationRecord, IndexRecordV2,
    NoCursorProgress, OperationCounters, PrefixScanProgress, TextPartition,
    ValidatedVectorIndexDefinition, VectorBuildStage, VectorPhysicalLayout,
};

use super::planner::{
    resolve_build_physical, vector_layout, VectorBatchAccounting, VectorPlanTarget,
    METADATA_OF_ANOTHER_CONTRACT,
};
use super::rows::{
    checked_add, corruption, cursor_suffix, decode_applied, decode_mapping, generation_prefix,
    measurement_error, operation_error,
};
use super::{legacy, progressed_build, source_row};

/// Most applied-state rows one validation step reads and deletes.
///
/// A validation step fences writers, so it must stay short, and it pays a
/// fixed cost to start. What a row costs is the metadata read that proves its
/// partition, which a step repeats only when the partition changes: the
/// entity ceiling bounds those reads as it did when every row paid one, and
/// this bounds the rows that follow a proven partition for the price of a
/// delete. At this size an unpartitioned step takes tens of milliseconds and
/// a build of a million entities validates in a few hundred steps. Under the
/// entity ceiling of 512 alone it took 2,000 steps and 90 s, measured on S3:
/// little beside a scan that inserts vectors one at a time for half an hour,
/// and 40% of a build whose scan stores a graph linked in memory.
pub(super) const VALIDATION_STEP_ROWS: usize = 4096;

#[allow(
    clippy::too_many_arguments,
    reason = "descriptor validation cross-checks the independent database, owner, record, policy, and cache identities"
)]
pub(super) async fn validate_descriptor<D: Distance>(
    db: &Db,
    transaction: &DbTransaction,
    scope: DataScope,
    operation: &IndexOperationRecord,
    record: &IndexRecordV2,
    definition: &ValidatedVectorIndexDefinition,
    progress: &PrefixScanProgress,
    limits: SearchIndexBatchLimits,
    simhasher_registry: Arc<vector::SimHasherRegistry>,
) -> Result<IndexOperationStepResult> {
    if legacy::has_pre_queue_deltas(transaction, scope, operation).await? {
        return Ok(IndexOperationStepResult::Blocked(
            IndexOperationBlocker::InvariantViolation,
        ));
    }
    let cursor_kind = progress
        .cursor
        .as_ref()
        .map(|cursor| IndexKey::parse_from_slice(scope, cursor.as_bytes()))
        .transpose()?
        .and_then(|key| match key {
            IndexKey::Data { kind: key, .. } => Some(key.record_kind()),
            IndexKey::Global { .. } => None,
        });
    if !matches!(cursor_kind, Some(RecordKind::VectorPartitionMapping)) {
        let prefix = generation_prefix(
            scope,
            RecordKind::AppliedState,
            operation.index_id(),
            operation.generation(),
        );
        let start = cursor_suffix(&prefix, progress.cursor.as_ref())?
            .map_or(Bound::Unbounded, Bound::Excluded);
        let mut rows = transaction
            .scan_prefix(&prefix, (start, Bound::<Bytes>::Unbounded))
            .await?;
        let mut accounting = VectorBatchAccounting::new(progress.counters, limits);
        let mut cursor = progress.cursor.clone();
        let mut exhausted = true;
        // Applied-state rows are not decoded source entities: the step keeps
        // only their keys. `validated` is the partition the previous row
        // proved valid. Every read of a step sees one snapshot, so the next
        // row of that partition proves nothing more: an unpartitioned
        // generation reads its metadata once a step instead of once an
        // entity. See [`VALIDATION_STEP_ROWS`] for the two bounds.
        let mut validated = None::<TextPartition>;
        let mut partition_checks = 0_usize;
        loop {
            if accounting.entities >= VALIDATION_STEP_ROWS {
                exhausted = false;
                break;
            }
            let Some(row) = rows.next().await? else {
                break;
            };
            let input_bytes = source_row::input_bytes(&row.key, &row.value);
            let (entity, applied) = decode_applied(scope, &row.key, &row.value)?;
            let AppliedFamilyState::Vector(Some(partition)) = applied.state else {
                return Err(corruption(
                    "vector validation found non-vector or empty applied state",
                ));
            };
            if applied.index_id != operation.index_id()
                || applied.generation != operation.generation()
                || entity.kind != definition.element_kind()
            {
                return Err(corruption("vector applied-state ownership mismatch"));
            }
            if validated.as_ref() != Some(&partition) {
                if partition_checks >= limits.max_entities().get() {
                    exhausted = false;
                    break;
                }
                partition_checks += 1;
                validate_partition_metadata::<D>(transaction, scope, operation, record, &partition)
                    .await?;
                validated = Some(partition);
            }
            let output_bytes = row.key.len() as u64;
            if !accounting.can_admit_input(input_bytes)
                || !accounting.can_admit_output(
                    recording::WriteMeasurement::zero(),
                    1,
                    output_bytes,
                )
            {
                if accounting.is_empty() {
                    return Ok(IndexOperationStepResult::Blocked(
                        IndexOperationBlocker::OversizedEntity {
                            entity_kind: entity.kind,
                            entity_id: entity.id,
                            observed: input_bytes.max(output_bytes),
                            limit: limits
                                .max_input_bytes()
                                .get()
                                .min(limits.max_output_bytes().get()),
                        },
                    ));
                }
                exhausted = false;
                break;
            }
            transaction.delete(&row.key)?;
            accounting.admit(
                input_bytes,
                recording::WriteMeasurement::zero(),
                0,
                1,
                output_bytes,
            )?;
            cursor = Some(IndexCursor::try_new(row.key).map_err(operation_error)?);
        }
        // Validation revisits entities the scan and catch-up already counted:
        // its rows bound the batch and add bytes and operations, never entities.
        let counters = OperationCounters {
            entities: progress.counters.entities,
            ..accounting.finish()?
        };
        if !exhausted {
            return Ok(progressed_build(VectorBuildStage::ValidateDescriptor(
                PrefixScanProgress { cursor, counters },
            )));
        }
        return validate_mappings_or_finish::<D>(
            db,
            transaction,
            scope,
            operation,
            record,
            definition,
            None,
            counters,
            limits,
            simhasher_registry,
        )
        .await;
    }
    validate_mappings_or_finish::<D>(
        db,
        transaction,
        scope,
        operation,
        record,
        definition,
        progress.cursor.as_ref(),
        progress.counters,
        limits,
        simhasher_registry,
    )
    .await
}

#[allow(
    clippy::too_many_arguments,
    reason = "descriptor validation binds exact canonical and physical identities"
)]
async fn validate_mappings_or_finish<D: Distance>(
    db: &Db,
    transaction: &DbTransaction,
    scope: DataScope,
    operation: &IndexOperationRecord,
    record: &IndexRecordV2,
    definition: &ValidatedVectorIndexDefinition,
    cursor: Option<&IndexCursor>,
    counters: OperationCounters,
    limits: SearchIndexBatchLimits,
    simhasher_registry: Arc<vector::SimHasherRegistry>,
) -> Result<IndexOperationStepResult> {
    let layout = vector_layout(record)?;
    if let VectorPhysicalLayout::Unpartitioned { physical_index_id } = layout {
        let handle = ValidatedVectorBuildGenerationHandle::try_from_building::<D>(
            scope,
            record,
            operation.operation_id(),
            physical_index_id,
        )
        .map_err(|error| corruption(error.to_string()))?;
        match handle.generation().open(transaction).await? {
            vector::VectorMetadataOpen::Proven(_) => {}
            vector::VectorMetadataOpen::AnotherContract { .. } => {
                return Err(corruption(METADATA_OF_ANOTHER_CONTRACT));
            }
            vector::VectorMetadataOpen::Missing => {
                let planning = db.begin(IsolationLevel::Snapshot)?;
                let planning_write = MeasuredVectorTransaction::new(&planning);
                let checkpoint = planning_write.checkpoint();
                VectorIndex::<D>::from_generation(handle.generation(), simhasher_registry)
                    .stage_create(
                        &planning_write,
                        VectorIndexConfig::from_v2_definition(
                            definition,
                            handle.generation().physical_name(),
                        ),
                    )
                    .await?;
                let plan: recording::PlannedWrites = planning_write
                    .plan_since(checkpoint)
                    .map_err(measurement_error)?;
                let writes = plan.measurement();
                if writes.operations() > limits.max_output_operations().get()
                    || writes.encoded_bytes() > limits.max_output_bytes().get()
                {
                    return Ok(IndexOperationStepResult::Blocked(
                        IndexOperationBlocker::OversizedEntity {
                            entity_kind: definition.element_kind(),
                            entity_id: IndexEntityId::initial(),
                            observed: writes.encoded_bytes(),
                            limit: limits.max_output_bytes().get(),
                        },
                    ));
                }
                plan.apply_to(transaction)?;
                let counters = OperationCounters {
                    entities: counters.entities,
                    input_bytes: counters.input_bytes,
                    output_operations: checked_add(
                        counters.output_operations,
                        writes.operations(),
                        "cumulative output operations",
                    )?,
                    output_bytes: checked_add(
                        counters.output_bytes,
                        writes.encoded_bytes(),
                        "cumulative output bytes",
                    )?,
                };
                return Ok(progressed_build(VectorBuildStage::Activate(
                    NoCursorProgress { counters },
                )));
            }
        }
        return Ok(progressed_build(VectorBuildStage::Activate(
            NoCursorProgress { counters },
        )));
    }
    let prefix = generation_prefix(
        scope,
        RecordKind::VectorPartitionMapping,
        operation.index_id(),
        operation.generation(),
    );
    let start = cursor_suffix(&prefix, cursor)?.map_or(Bound::Unbounded, Bound::Excluded);
    let mut rows = transaction
        .scan_prefix(&prefix, (start, Bound::<Bytes>::Unbounded))
        .await?;
    let mut accounting = VectorBatchAccounting::new(counters, limits);
    let mut next_cursor = cursor.cloned();
    let mut exhausted = true;
    while accounting.can_read_another() {
        let Some(row) = rows.next().await? else {
            break;
        };
        let input_bytes = source_row::input_bytes(&row.key, &row.value);
        if !accounting.can_admit_input(input_bytes) {
            if accounting.is_empty() {
                return Ok(IndexOperationStepResult::Blocked(
                    IndexOperationBlocker::OversizedEntity {
                        entity_kind: definition.element_kind(),
                        entity_id: IndexEntityId::initial(),
                        observed: input_bytes,
                        limit: limits.max_input_bytes().get(),
                    },
                ));
            }
            exhausted = false;
            break;
        }
        let mapping = decode_mapping(scope, &row.key, &row.value, operation)?;
        validate_partition_metadata::<D>(
            transaction,
            scope,
            operation,
            record,
            mapping.partition.as_partition(),
        )
        .await?;
        accounting.admit(input_bytes, recording::WriteMeasurement::zero(), 0, 0, 0)?;
        next_cursor = Some(IndexCursor::try_new(row.key).map_err(operation_error)?);
    }
    if !accounting.can_read_another() {
        exhausted = false;
    }
    // Mappings are partitions, not entities: they bound the batch only.
    let counters = OperationCounters {
        entities: counters.entities,
        ..accounting.finish()?
    };
    Ok(progressed_build(if exhausted {
        VectorBuildStage::Activate(NoCursorProgress { counters })
    } else {
        VectorBuildStage::ValidateDescriptor(PrefixScanProgress {
            cursor: next_cursor,
            counters,
        })
    }))
}

async fn validate_partition_metadata<D: Distance>(
    transaction: &DbTransaction,
    scope: DataScope,
    operation: &IndexOperationRecord,
    record: &IndexRecordV2,
    partition: &TextPartition,
) -> Result<()> {
    let resolution = resolve_build_physical(
        transaction,
        &VectorPlanTarget::build(scope, operation, record)?,
        partition,
        false,
    )
    .await?;
    let handle = ValidatedVectorBuildGenerationHandle::try_from_building::<D>(
        scope,
        record,
        operation.operation_id(),
        resolution.physical_index_id,
    )
    .map_err(|error| corruption(error.to_string()))?;
    match handle.generation().open(transaction).await? {
        vector::VectorMetadataOpen::Proven(_) => Ok(()),
        vector::VectorMetadataOpen::Missing => {
            Err(corruption("vector partition has no physical metadata"))
        }
        vector::VectorMetadataOpen::AnotherContract { .. } => {
            Err(corruption(METADATA_OF_ANOTHER_CONTRACT))
        }
    }
}

#[cfg(test)]
#[path = "../../../../tests/unit/vector_driver/validate.rs"]
mod tests;
