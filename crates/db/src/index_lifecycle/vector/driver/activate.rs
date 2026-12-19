//! One build step: dispatch to the step of its stage, and activation, the
//! stage that ends a build.

use std::sync::Arc;

use slatedb::{Db, DbTransaction};

use crate::config::{IndexLifecycleScanTuning, SearchIndexBatchLimits};
use crate::encoding::v2::keys::scope::DataScope;
use crate::encoding::v2::keys::RecordKind;
use crate::error::Result;
use crate::search::vector::{self, Distance};

use crate::index_lifecycle::outbox::IndexOperationStepResult;
use crate::index_lifecycle::{
    BuildOperationOutcome, IndexOperationBlocker, IndexOperationOutcome, IndexOperationRecord,
    IndexRecordV2, PhysicalGeneration, PrefixScanProgress, ValidatedVectorIndexDefinition,
    VectorBuildStage, VectorPhysicalLayout,
};

use super::planner::vector_layout;
use super::planning_cache::VectorBuildCache;
use super::rows::{corruption, generation_has_rows};
use super::scan::step_scan;
use super::validate::validate_descriptor;
use super::{bulk, legacy, progressed_build, VectorStepResult};

/// What an activation step knows about its generation's applied state.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(super) enum AppliedStateCheck {
    /// The step's preparation found none before it took its permit.
    EmptyAtPreparation,
    /// Nothing was observed for this step: it scans in its transaction.
    InTransaction,
}

#[allow(
    clippy::too_many_arguments,
    reason = "one outbox step binds the exact durable operation, descriptor, limits, and runtime projection owner"
)]
pub(super) async fn step_build<D: Distance>(
    db: &Db,
    transaction: &DbTransaction,
    scope: DataScope,
    operation: &IndexOperationRecord,
    record: &IndexRecordV2,
    definition: &ValidatedVectorIndexDefinition,
    stage: &VectorBuildStage,
    applied_state: AppliedStateCheck,
    limits: SearchIndexBatchLimits,
    scan_tuning: IndexLifecycleScanTuning,
    simhasher_registry: Arc<vector::SimHasherRegistry>,
    batch_reads: crate::batch_reads::BatchReads,
    build_cache: &VectorBuildCache,
    bulk: &bulk::BulkBuilds,
) -> Result<VectorStepResult> {
    let scan_step = |stored, layout| bulk::ScanStep {
        db,
        transaction,
        scope,
        operation,
        record,
        layout,
        definition,
        stored,
        limits,
        scan_tuning,
        simhasher_registry: &simhasher_registry,
        batch_reads,
    };
    match stage {
        VectorBuildStage::AdoptLegacy(progress) => {
            legacy::adopt_legacy::<D>(
                transaction,
                scope,
                operation,
                record,
                definition,
                progress,
                limits,
            )
            .await
        }
        VectorBuildStage::ValidateAdoptedDirectory(progress) => {
            legacy::validate_adopted_directory::<D>(
                transaction,
                scope,
                operation,
                record,
                definition,
                progress,
                limits,
            )
            .await
        }
        VectorBuildStage::Scan(progress) => {
            let layout = vector_layout(record)?;
            step_scan::<D>(
                &scan_step(&bulk::StoredScan::Serial(progress.clone()), layout),
                build_cache,
                bulk,
            )
            .await
        }
        VectorBuildStage::BulkBuild(progress) => {
            let layout = vector_layout(record)?;
            step_scan::<D>(
                &scan_step(&bulk::StoredScan::Bulk(progress.clone()), layout),
                build_cache,
                bulk,
            )
            .await
        }
        VectorBuildStage::CatchUp(progress) => {
            legacy::catch_up(transaction, scope, operation, progress).await
        }
        VectorBuildStage::ValidateDescriptor(progress) => Ok(VectorStepResult::ordinary(
            validate_descriptor::<D>(
                db,
                transaction,
                scope,
                operation,
                record,
                definition,
                progress,
                limits,
                simhasher_registry,
            )
            .await?,
        )),
        VectorBuildStage::Activate(progress) => {
            let Some(PhysicalGeneration::Vector { layout, .. }) = record.state().physical() else {
                return Err(corruption(
                    "vector activation is not bound to a physical generation",
                ));
            };
            if let VectorPhysicalLayout::Unpartitioned { physical_index_id } = layout
                && let Some(reservation) =
                    crate::index_lifecycle::repository::load_legacy_vector_physical_reservation(
                        transaction,
                        *physical_index_id,
                    )
                    .await?
            {
                return legacy::activate_adopted::<D>(
                    transaction,
                    scope,
                    operation,
                    record,
                    definition,
                    *physical_index_id,
                    reservation,
                )
                .await;
            }
            if legacy::has_pre_queue_deltas(transaction, scope, operation).await? {
                return Ok(VectorStepResult::ordinary(
                    IndexOperationStepResult::Blocked(IndexOperationBlocker::InvariantViolation),
                ));
            }
            if applied_state == AppliedStateCheck::InTransaction
                && generation_has_rows(
                    transaction,
                    scope,
                    RecordKind::AppliedState,
                    operation.index_id(),
                    operation.generation(),
                )
                .await?
            {
                return Ok(VectorStepResult::ordinary(progressed_build(
                    VectorBuildStage::ValidateDescriptor(PrefixScanProgress {
                        cursor: None,
                        counters: progress.counters,
                    }),
                )));
            }
            Ok(VectorStepResult::ordinary(
                IndexOperationStepResult::Completed(IndexOperationOutcome::Build(
                    BuildOperationOutcome::Succeeded,
                )),
            ))
        }
    }
}

#[cfg(test)]
#[path = "../../../../tests/unit/vector_driver/activate.rs"]
mod tests;
