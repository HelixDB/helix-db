//! The serial source scan of a build: one bounded step over the label's
//! source rows, planned entity by entity, and the hand-over between the
//! serial and the bulk scan stage.

use std::sync::Arc;

use slatedb::{Db, DbTransaction, IsolationLevel};

use crate::config::{IndexLifecycleScanTuning, SearchIndexBatchLimits};
use crate::encoding::v2::keys::scope::DataScope;
use crate::encoding::v2::values::property::view;
use crate::error::Result;
use crate::search::vector::{self, Distance, VectorWriteRecorder};

use crate::index_lifecycle::outbox::{IndexOperationStepResult, StepCounters};
use crate::index_lifecycle::{
    IndexCursor, IndexOperationRecord, IndexRecordV2, SourceScanProgress,
    ValidatedVectorIndexDefinition, VectorBuildStage,
};

use super::planner::{
    plan_and_apply, EntityPlanOutcome, EntityTransition, VectorBatchAccounting, VectorPlanTarget,
    VectorPlanner,
};
use super::planning_cache::{CheckedOutSession, VectorBuildCache, VectorBuildCheckpoint};
use super::rows::{corruption, load_applied, operation_error, stage_applied};
use super::{bulk, progressed_build, source_row, VectorStepResult};

/// Runs one step of either scan stage: the bulk build's while the build is on
/// the bulk path, and otherwise the serial scan's, from the progress the bulk
/// path hands it.
pub(super) async fn step_scan<D: Distance>(
    scan: &bulk::ScanStep<'_>,
    build_cache: &VectorBuildCache,
    bulk: &bulk::BulkBuilds,
) -> Result<VectorStepResult> {
    let (progress, counters) = match bulk.scan_step::<D>(scan).await? {
        bulk::ScanOutcome::Bulk(step) => return Ok(*step),
        bulk::ScanOutcome::Serial { progress, counters } => (progress, counters),
    };
    let mut session = build_cache
        .checkout::<D>(&VectorBuildCheckpoint::new(
            scan.operation,
            scan.record,
            scan.operation.progress().clone(),
        ))
        .await;
    let stepped = scan_source::<D>(
        scan.db,
        scan.transaction,
        scan.scope,
        scan.operation,
        scan.record,
        scan.definition,
        &progress,
        scan.limits,
        scan.scan_tuning,
        Arc::clone(scan.simhasher_registry),
        scan.batch_reads,
        &mut session,
    )
    .await;
    // A serial scan that takes a build over from the bulk stage commits the
    // serial stage with its first rows. Where that step would block instead,
    // the build leaves the bulk stage first and blocks under the serial one
    // (see "Blocked builds" in [`bulk`]).
    let step = match (stepped, scan.stored) {
        (Ok(step), bulk::StoredScan::Serial(_)) => step,
        (Ok(step), bulk::StoredScan::Bulk(_)) => match step.result {
            // A blocked scan step staged nothing, and nothing of the bulk
            // attempts is stored: the next step meets the blocker again.
            IndexOperationStepResult::Blocked(_) => {
                return Ok(
                    VectorStepResult::ordinary(progressed_build(VectorBuildStage::Scan(progress)))
                        .with_counters(StepCounters::Restarted),
                );
            }
            IndexOperationStepResult::Progressed(_)
            | IndexOperationStepResult::TransientFailure
            | IndexOperationStepResult::Completed(_)
            | IndexOperationStepResult::LeftToCompactions { .. } => step,
        },
        (Err(error), bulk::StoredScan::Serial(_)) => return Err(error),
        (Err(error), bulk::StoredScan::Bulk(_)) => {
            return bulk.serial_scan_failed(scan, error).await;
        }
    };
    Ok(step
        .with_counters(counters)
        .retaining(scan.operation, scan.record, session))
}

/// Runs one bounded build `Scan` step over source rows after `progress`.
///
/// A blocked step commits whatever it staged with its operation's unchanged
/// progress (see [`IndexOperationStepResult::Blocked`]), and a later scan
/// cannot revisit an entity with applied state. A step therefore blocks
/// only with an empty batch: a blocker behind admitted entities ends the
/// step like a full batch, committing them with the cursor at the last one,
/// and the next step meets the blocker with nothing staged.
#[allow(
    clippy::too_many_arguments,
    reason = "source scanning retains exact operation and physical planning authority"
)]
pub(super) async fn scan_source<D: Distance>(
    db: &Db,
    transaction: &DbTransaction,
    scope: DataScope,
    operation: &IndexOperationRecord,
    record: &IndexRecordV2,
    definition: &ValidatedVectorIndexDefinition,
    progress: &SourceScanProgress,
    limits: SearchIndexBatchLimits,
    scan_tuning: IndexLifecycleScanTuning,
    simhasher_registry: Arc<vector::SimHasherRegistry>,
    batch_reads: crate::batch_reads::BatchReads,
    build_session: &mut CheckedOutSession<D>,
) -> Result<VectorStepResult> {
    let planning = db.begin(IsolationLevel::Snapshot)?;
    // Source rows are read untracked, from the planning snapshot; see
    // "Build source reads" in [`crate::index_lifecycle::queue`]. A blocker
    // is durable, so each one first reads its row through `transaction`: a
    // write that repairs the row before this step commits fails the commit.
    let Some(mut rows) = crate::index_lifecycle::label_source::LabelSource::open(
        &planning,
        scope,
        definition.element_kind(),
        definition.label().as_str(),
        progress,
        limits,
        scan_tuning,
    )
    .await?
    else {
        return Ok(VectorStepResult::ordinary(progressed_build(
            source_row::scan_finished(progress.counters),
        )));
    };
    let target = VectorPlanTarget::build(scope, operation, record)?;
    let planning_recorder = VectorWriteRecorder::new();
    let planner = VectorPlanner {
        planning: &planning,
        recorder: &planning_recorder,
        transaction,
        target: &target,
        definition,
        simhasher_registry: &simhasher_registry,
        batch_reads,
    };
    let mut accounting = VectorBatchAccounting::new(progress.counters, limits);
    let mut cursor = progress.cursor.clone();
    let mut exhausted = true;
    let mut scratch = view::Scratch::new();
    // The label source takes at most `max_entities` ids, so its end ends the
    // step.
    loop {
        let row = match rows.next().await? {
            crate::index_lifecycle::label_source::LabelRead::Row(row) => row,
            crate::index_lifecycle::label_source::LabelRead::Exhausted => break,
            crate::index_lifecycle::label_source::LabelRead::Paused(paused) => {
                cursor = Some(paused);
                exhausted = false;
                break;
            }
        };
        let entity_id = row.entity_id;
        let input_bytes = source_row::input_bytes(&row.key, &row.value);
        let document = match source_row::document(
            definition,
            accounting.input_room(),
            entity_id,
            input_bytes,
            &row.value,
            &mut scratch,
        ) {
            Ok(document) => document,
            Err(_) if !accounting.is_empty() => {
                exhausted = false;
                break;
            }
            Err(blocker) => {
                transaction.get(&row.key).await?;
                return Ok(VectorStepResult::ordinary(
                    IndexOperationStepResult::Blocked(blocker),
                ));
            }
        };
        let complete_cursor = IndexCursor::try_new(row.key.clone()).map_err(operation_error)?;
        if load_applied(
            transaction,
            scope,
            operation.index_id(),
            operation.generation(),
            definition.element_kind(),
            entity_id,
        )
        .await?
        .is_some()
        {
            return Err(corruption(
                "vector source cursor has not advanced past existing applied state",
            ));
        }
        let outcome = plan_and_apply::<D>(
            &planner,
            EntityTransition {
                entity_id,
                previous: &[],
                next_document: document.as_ref(),
                memo: None,
            },
            &accounting,
            build_session,
        )
        .await?;
        accounting.record_planning();
        let EntityPlanOutcome::Admitted {
            vector_writes,
            single_vector_output_bytes,
            lifecycle_operations,
            lifecycle_bytes,
            next_partition,
        } = outcome
        else {
            // A full batch ends the step; only a step that staged nothing blocks.
            let EntityPlanOutcome::Blocked(blocker) = outcome else {
                exhausted = false;
                break;
            };
            transaction.get(&row.key).await?;
            return Ok(
                VectorStepResult::ordinary(IndexOperationStepResult::Blocked(blocker))
                    .with_vector_planning(accounting.planning_usage(build_session.stats())),
            );
        };
        next_partition
            .map(|partition| {
                stage_applied(
                    transaction,
                    scope,
                    operation,
                    definition.element_kind(),
                    entity_id,
                    partition,
                )
            })
            .transpose()?;
        accounting.admit(
            input_bytes,
            vector_writes,
            single_vector_output_bytes,
            lifecycle_operations,
            lifecycle_bytes,
        )?;
        cursor = Some(complete_cursor);
    }
    let vector_planning = accounting.planning_usage(build_session.stats());
    let (counters, single_vector_output_bytes) = accounting.finish_with_max()?;
    let next = if exhausted {
        source_row::scan_finished(counters)
    } else {
        VectorBuildStage::Scan(SourceScanProgress {
            inclusive_upper_bound: progress.inclusive_upper_bound.clone(),
            cursor,
            counters,
        })
    };
    Ok(VectorStepResult {
        result: progressed_build(next),
        single_vector_output_bytes,
        physical_operations: 0,
        output_bytes: 0,
        vector_planning,
        counters: StepCounters::Continued,
        committed: None,
    })
}

#[cfg(test)]
#[path = "../../../../tests/unit/vector_driver/scan.rs"]
mod tests;
