//! Bounded deletes of what an abandoned bulk attempt stored.

use bytes::Bytes;

use super::super::cleanup::{
    delete_delta_and_applied_rows, delete_physical_namespace, CleanupWorkOutcome,
    PhysicalCleanupOutcome, PhysicalRows, VectorCleanupResume,
};
use super::super::{progressed_build, VectorStepResult};
use super::state::scan_from_start;
use super::{BulkBuildCommit, ScanStep};
use crate::encoding::v2::keys::RecordKind;
use crate::error::Result;
use crate::index_lifecycle::outbox::{CommittedStepState, IndexOperationStepResult, StepCounters};
use crate::index_lifecycle::{
    BulkBuildProgress, OperationCounters, VectorBuildStage, VectorPhysicalIndexId,
};
use crate::search::vector::{Distance, VectorCleanupRow};

/// Last row a committed step deleted of a partially written graph.
///
/// Every row at or before it, in the order the rows are deleted, is gone. It
/// is never stored: without it a step scans from the start.
pub(crate) enum DiscardResume {
    /// Key of an applied-state row.
    AppliedState(Bytes),
    /// A physical row; no applied-state row is left.
    Physical(VectorCleanupRow),
}

/// Deletes one bounded batch of what the generation has stored, or returns
/// `None` when this step read the generation's applied-state rows and its
/// physical namespace from their start and found neither.
///
/// Every other step keeps the bulk stage and its attempt count and stores the
/// scan as restarted: the rows its cursor and counters stood for are going.
/// `resume` is the position the last committed deleting step of this process
/// left; a step given none scans from the start.
pub(super) async fn discard<D: Distance>(
    step: &ScanStep<'_>,
    stored: &BulkBuildProgress,
    physical_index_id: VectorPhysicalIndexId,
    resume: Option<&DiscardResume>,
) -> Result<Option<VectorStepResult>> {
    let blocked = |blocker| VectorStepResult::ordinary(IndexOperationStepResult::Blocked(blocker));
    let deleted = |next, counters: OperationCounters| {
        if resume.is_none() {
            tracing::info!(
                operation_id = %step.operation.operation_id().as_uuid(),
                attempts = stored.attempts.get(),
                "deleting a partially written bulk vector graph"
            );
        }
        VectorStepResult {
            committed: Some(CommittedStepState::VectorBulkBuild(
                BulkBuildCommit::Discarded {
                    resume: next,
                    deleted: counters.output_operations,
                },
            )),
            // The rows the stored counters stood for are going.
            counters: StepCounters::Restarted,
            ..VectorStepResult::ordinary(progressed_build(VectorBuildStage::BulkBuild(
                BulkBuildProgress {
                    scan: scan_from_start(&stored.scan),
                    attempts: stored.attempts,
                },
            )))
        }
    };
    let nothing = OperationCounters::default();
    let (applied_resume, physical_resume) = match resume {
        None => (None, None),
        Some(DiscardResume::AppliedState(key)) => {
            (Some(VectorCleanupResume::Work(key.clone())), None)
        }
        Some(DiscardResume::Physical(row)) => {
            (None, Some(VectorCleanupResume::Physical(row.clone())))
        }
    };
    // A physical position follows a scan of the applied state from its start
    // that found nothing, and no later step writes applied state.
    if physical_resume.is_none() {
        match delete_delta_and_applied_rows(
            step.transaction,
            step.scope,
            step.operation,
            &[RecordKind::AppliedState],
            applied_resume.as_ref(),
            nothing,
            step.limits,
        )
        .await?
        {
            CleanupWorkOutcome::Blocked(blocker) => return Ok(Some(blocked(blocker))),
            CleanupWorkOutcome::Progress {
                counters,
                exhausted: true,
                resume: _,
            } if counters == nothing => {}
            CleanupWorkOutcome::Progress {
                counters, resume, ..
            } => {
                return Ok(Some(deleted(
                    resume.map(DiscardResume::AppliedState),
                    counters,
                )));
            }
        }
    }
    let handle = step.generation::<D>(physical_index_id)?;
    match delete_physical_namespace(
        step.transaction,
        handle.generation(),
        None,
        physical_resume.as_ref(),
        // No dropped-generation entry names a generation that is still
        // building, so no compaction discards any of these rows.
        PhysicalRows::All,
        step.definition.element_kind(),
        nothing,
        step.limits,
    )
    .await?
    {
        PhysicalCleanupOutcome::Blocked(blocker) => Ok(Some(blocked(blocker))),
        PhysicalCleanupOutcome::Progress {
            counters,
            namespace_empty: true,
            ..
        } if counters == nothing => Ok(None),
        PhysicalCleanupOutcome::Progress {
            counters, resume, ..
        } => Ok(Some(deleted(resume.map(DiscardResume::Physical), counters))),
    }
}
