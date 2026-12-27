//! Bounded outbox driver for hidden vector construction.
//!
//! Each source step plans deterministic HNSW writes in a disposable
//! transaction, admits the complete last-write-wins vector write set, and then
//! applies those captured writes in the outbox transaction. The outbox
//! transaction also owns tenant mappings, builder-applied state, and the next
//! durable checkpoint. Writes made during a build are queued for the hidden
//! generation and published only after activation, by the same planner
//! ([`planner::plan_and_apply`], see [`super::publication`]).
//!
//! The decoded rows planning reads are kept in one bounded session per build,
//! and one per queue publication target, under one budget
//! ([`planning_cache`]).
//!
//! The source scan of an unpartitioned generation that fits the bulk-build
//! memory budget links its whole graph in memory and stores each row once
//! instead ([`bulk`]); every other scan plans entity by entity as above.
//!
//! No vector row codec is defined here. Physical reads and writes remain behind
//! [`crate::search::vector::VectorIndex`] and the typed `encoding/v2` boundary.
//!
//! ```text
//! driver.rs       the driver, its outbox contract, and one step's result
//! activate        stage dispatch of a build step, and activation
//! scan            the serial source scan
//! bulk            the bulk source scan, linked in memory
//! validate        descriptor validation after the scan
//! cleanup         drop and build-abort cleanup
//! legacy          legacy adoption, the only production importer of
//!                 `crate::migrations`
//! planner         per-entity planning shared with queue publication
//! planning_cache  planning sessions shared with queue publication
//! source_row      the rules each source row and planned entity follow
//! rows            typed lifecycle rows and error adapters
//! ```

use std::collections::HashMap;
use std::num::NonZeroU64;
use std::sync::Arc;

use async_trait::async_trait;
use parking_lot::Mutex;
use slatedb::{Db, DbTransaction};

use crate::config::{
    IndexLifecycleScanTuning, SearchIndexBackfillLimits, SearchIndexBatchLimits,
    VectorBulkBuildTuning,
};
use crate::encoding::v2::keys::scope::DataScope;
use crate::encoding::v2::keys::RecordKind;
use crate::error::Result;
use crate::search::vector::{self, Distance, ValidatedVectorCleanupAuthority};
use crate::transaction::recording;

use crate::index_lifecycle::outbox::{
    CleanupEnd, CommittedOperationStep, CommittedStepState, DriverPreparation,
    IndexOperationDriver, IndexOperationStepExecution, IndexOperationStepPermit,
    IndexOperationStepResult, PreparedIndexOperationStep, StepCounters, StepResourceUsage,
    VectorPlanningUsage,
};
use crate::index_lifecycle::queue::QueueTarget;
use crate::index_lifecycle::vector::seam::VectorDriverSeam;
use crate::index_lifecycle::{
    IndexOperationFamily, IndexOperationId, IndexOperationProgress, IndexOperationRecord,
    IndexRecordV2, StepGate, ValidatedDynamicIndexDefinition, VectorBuildProgress,
    VectorBuildStage, VectorCleanupProgress,
};

use self::activate::{step_build, AppliedStateCheck};
use self::cleanup::{cleanup_scan_start, step_cleanup};
use self::planning_cache::{
    CheckedOutSession, VectorBuildCache, VectorBuildCheckpoint, VectorPlanningCheckpoint,
};
use self::rows::{corruption, generation_has_rows, load_operation_index};

mod activate;
mod bulk;
mod cleanup;
mod legacy;
pub(super) mod planner;
pub(super) mod planning_cache;
mod rows;
mod scan;
mod source_row;
mod validate;
pub(crate) use bulk::{BulkBuildCommit, VectorBuildReports};
pub(crate) use cleanup::VectorCleanupResume;

/// Vector lifecycle driver sharing scope gates and the bounded SimHash owner.
pub(crate) struct VectorIndexDriver {
    scope_gates: Arc<crate::index_lifecycle::IndexScopeGates>,
    cache_registry: Arc<vector::VectorCacheRegistry>,
    simhasher_registry: Arc<vector::SimHasherRegistry>,
    scan_tuning: IndexLifecycleScanTuning,
    /// How build handles fetch HNSW row batches, fixed by the database's cache mode.
    batch_reads: crate::batch_reads::BatchReads,
    /// What tests change or watch in this driver, its cache and its builds.
    seam: VectorDriverSeam,
    /// Planning budget shared with queue publication.
    build_cache: Arc<VectorBuildCache>,
    /// In-memory graphs of the source scans that build in bulk.
    bulk: bulk::BulkBuilds,
    /// Where each cleanup or abort operation's next delete step scans, which
    /// the next [`IndexOperationDriver::prepare_step`] reads.
    ///
    /// A preparation replaces an operation's entry with the start it hands
    /// its step ([`PreparedVectorStep::CleanupFrom`]), and
    /// [`IndexOperationDriver::after_commit`] with the position the committed
    /// step hands on; a committed step that hands on none, blocks, or
    /// completes the operation removes it. The map therefore holds at most
    /// one key per cleanup this writer has not finished.
    cleanup_resume: Mutex<HashMap<IndexOperationId, VectorCleanupResume>>,
}

/// What a vector step's [`IndexOperationDriver::prepare_step`] read before
/// the step's transaction opened. The outbox hands it to that step alone
/// ([`DriverPreparation::Vector`]); a step prepared with neither reads
/// everything in its transaction.
#[derive(Debug, Clone)]
pub(crate) enum PreparedVectorStep {
    /// The build's activation found no applied state left.
    ActivationWithoutAppliedState,
    /// Where the delete step's scan starts.
    CleanupFrom(VectorCleanupResume),
}

/// A vector operation's progress, as this driver runs it.
#[derive(Debug, Clone, Copy)]
enum VectorProgress<'a> {
    /// A build constructing its generation.
    Build(&'a VectorBuildStage),
    /// The cleanup of a drop, or of a build's abort.
    Cleanup {
        progress: &'a VectorCleanupProgress,
        ends: CleanupEnd,
    },
}

impl<'a> VectorProgress<'a> {
    /// The vector progress `progress` holds, or `None` for another family's.
    fn of(progress: &'a IndexOperationProgress) -> Option<Self> {
        match progress {
            IndexOperationProgress::VectorBuild(VectorBuildProgress::Constructing(stage)) => {
                Some(Self::Build(stage))
            }
            IndexOperationProgress::VectorBuild(VectorBuildProgress::Aborting(progress)) => {
                Some(Self::Cleanup {
                    progress,
                    ends: CleanupEnd::BuildAbort,
                })
            }
            IndexOperationProgress::VectorCleanup(progress) => Some(Self::Cleanup {
                progress,
                ends: CleanupEnd::Drop,
            }),
            IndexOperationProgress::SecondaryBuild(_)
            | IndexOperationProgress::TextBuild(_)
            | IndexOperationProgress::SecondaryCleanup(_)
            | IndexOperationProgress::TextCleanup(_) => None,
        }
    }

    /// The vector progress of `operation`, which only another family's
    /// operation does not hold.
    fn of_operation(operation: &'a IndexOperationRecord) -> Result<Self> {
        Self::of(operation.progress())
            .ok_or_else(|| corruption("vector driver received another family progress"))
    }
}

impl core::fmt::Debug for VectorIndexDriver {
    fn fmt(&self, formatter: &mut core::fmt::Formatter<'_>) -> core::fmt::Result {
        formatter
            .debug_struct("VectorIndexDriver")
            .finish_non_exhaustive()
    }
}

impl VectorIndexDriver {
    /// Installs vector work against mutation and cache authorities.
    pub(crate) fn new(
        scope_gates: Arc<crate::index_lifecycle::IndexScopeGates>,
        cache_registry: Arc<vector::VectorCacheRegistry>,
        simhasher_registry: Arc<vector::SimHasherRegistry>,
    ) -> Self {
        let seam = VectorDriverSeam::default();
        Self {
            scope_gates,
            cache_registry,
            simhasher_registry,
            scan_tuning: IndexLifecycleScanTuning::default(),
            batch_reads: crate::batch_reads::BatchReads::Single,
            build_cache: Arc::new(VectorBuildCache::with_seam(
                SearchIndexBackfillLimits::default().vector_build_cache_bytes(),
                seam.clone(),
            )),
            bulk: bulk::BulkBuilds::new(
                VectorBulkBuildTuning::disabled(),
                0,
                0,
                crate::index_lifecycle::worker::IndexWorkerWakeHandle::default(),
                seam.clone(),
            ),
            seam,
            cleanup_resume: Mutex::default(),
        }
    }

    /// Lets source scans that fit `tuning` build their graph in memory.
    /// `configured_memory_bytes` is what the configuration lets the rest of
    /// the process hold, which an automatic budget leaves to it, and
    /// `write_buffer_bytes` the part of it that is SlateDB's
    /// `max_unflushed_bytes`. `worker` wakes the lifecycle worker when a
    /// build that waited can step again.
    ///
    /// Without this every scan is serial, except that a graph an earlier
    /// process left partially written is still discarded first.
    pub(crate) fn with_bulk_builds(
        mut self,
        tuning: VectorBulkBuildTuning,
        configured_memory_bytes: u64,
        write_buffer_bytes: u64,
        worker: crate::index_lifecycle::worker::IndexWorkerWakeHandle,
    ) -> Self {
        self.bulk = bulk::BulkBuilds::new(
            tuning,
            configured_memory_bytes,
            write_buffer_bytes,
            worker,
            self.seam.clone(),
        );
        self
    }

    /// Returns what this driver's builds report beside their stored progress.
    pub(crate) fn build_reports(&self) -> Arc<VectorBuildReports> {
        self.bulk.reports()
    }

    /// Applies runtime source-scan prefetching without admitting blocks to cache.
    pub(crate) const fn with_scan_tuning(mut self, scan_tuning: IndexLifecycleScanTuning) -> Self {
        self.scan_tuning = scan_tuning;
        self
    }

    /// Applies the database's row-batch fetch policy to build handles.
    ///
    /// Builds issue one `multi_get` per batch until the database opts into
    /// concurrent chunks, which it does only when a SlateDB block cache
    /// deduplicates their SST filter and index reads.
    pub(crate) const fn with_batch_reads(
        mut self,
        batch_reads: crate::batch_reads::BatchReads,
    ) -> Self {
        self.batch_reads = batch_reads;
        self
    }

    /// Bounds the planning sessions of builds and of queue publication
    /// through [`Self::build_cache`] together.
    pub(crate) fn with_build_cache_bytes(mut self, budget: NonZeroU64) -> Self {
        self.build_cache = Arc::new(VectorBuildCache::with_seam(budget, self.seam.clone()));
        self
    }

    /// Returns the planning budget builds share with queue publication.
    pub(crate) fn build_cache(&self) -> Arc<VectorBuildCache> {
        Arc::clone(&self.build_cache)
    }

    /// Drops what builds and publication hold in memory between steps:
    /// every bulk build, cancelling its passes 1 and 2 and releasing its
    /// graph and memory reservation, and every retained planning session.
    ///
    /// For a handle whose lifecycle worker stopped for good, on close or
    /// once storage closed under it. Nothing stored changes: a later step,
    /// in this process or the next writer's, starts from the stored rows as
    /// it would after a crash.
    pub(crate) async fn release_held_work(&self) {
        self.bulk.release();
        self.build_cache.forget_all().await;
    }

    #[cfg(test)]
    pub(crate) fn bulk_reserved_bytes(&self) -> u64 {
        self.bulk.reserved_bytes()
    }

    /// Holds the construction thread of every later bulk build's pass 2
    /// until the build is cancelled.
    #[cfg(test)]
    pub(crate) fn hold_bulk_linking_until_cancelled(&self) {
        self.seam.hold_bulk_linking();
    }
}

#[async_trait]
impl IndexOperationDriver for VectorIndexDriver {
    fn family(&self) -> IndexOperationFamily {
        IndexOperationFamily::Vector
    }

    async fn acquire_generation_ownership(
        &self,
        scope: DataScope,
        operation: &IndexOperationRecord,
    ) -> Box<dyn IndexOperationStepPermit> {
        Box::new(
            self.scope_gates
                .publication_permit(QueueTarget::new(
                    scope,
                    operation.index_id(),
                    operation.generation(),
                ))
                .await,
        )
    }

    async fn acquire_step_permit(
        &self,
        db: &Db,
        scope: DataScope,
        operation: &IndexOperationRecord,
    ) -> Result<Box<dyn IndexOperationStepPermit>> {
        let gate = match VectorProgress::of_operation(operation)? {
            VectorProgress::Build(stage) => match stage {
                VectorBuildStage::Scan(_)
                | VectorBuildStage::BulkBuild(_)
                | VectorBuildStage::CatchUp(_) => StepGate::None,
                // Adoption and validation keep the generation Building, so
                // they fence writers without blocking planning.
                VectorBuildStage::AdoptLegacy(_)
                | VectorBuildStage::ValidateAdoptedDirectory(_)
                | VectorBuildStage::ValidateDescriptor(_) => StepGate::WriteFence,
                VectorBuildStage::Activate(_) => StepGate::Lifecycle,
            },
            // Abort deletes rows of a generation that is not Active.
            VectorProgress::Cleanup {
                ends: CleanupEnd::BuildAbort,
                ..
            } => StepGate::WriteFence,
            // A drop deletes the rows of a Dropping generation, which nothing
            // else writes, so its delete steps hold no scope gate and graph
            // writes run through them:
            //
            // - A graph transaction scans the scope's index records inside
            //   its own serializable transaction and routes only to Building
            //   and Active generations (`MutationIndexCatalog::load`). One
            //   that read the generation as Active conflicts with the commit
            //   that made it Dropping; a later one stages nothing for it.
            // - Queue publication writes physical rows only after reading
            //   the record as Active in its own serializable transaction
            //   (`publish_vector`), and it holds the generation's publication
            //   permit, which every step here also holds. For a retired
            //   generation it only acknowledges queue rows, which cleanup
            //   never reads.
            // - Dropping is left only by this operation's own completion,
            //   and the index is recreated, as a new generation with new
            //   physical ids, only once it is Dropped.
            VectorProgress::Cleanup {
                progress:
                    VectorCleanupProgress::RetireCache(_)
                    | VectorCleanupProgress::DeletePhysical(_)
                    | VectorCleanupProgress::DeleteDeltas(_),
                ends: CleanupEnd::Drop,
            } => StepGate::None,
            // Completion rewrites the index record every graph transaction
            // reads: fencing waits out the ones in flight instead of failing
            // them with a conflict.
            VectorProgress::Cleanup {
                progress: VectorCleanupProgress::Finalize(_),
                ends: CleanupEnd::Drop,
            } => StepGate::WriteFence,
        };
        self.scope_gates.step_permit(db, scope, gate).await
    }

    async fn prepare_step(
        &self,
        db: &Db,
        scope: DataScope,
        operation: &IndexOperationRecord,
        _limits: SearchIndexBatchLimits,
    ) -> Result<PreparedIndexOperationStep> {
        let progress = VectorProgress::of_operation(operation)?;
        // Activation goes back to validation if the generation still holds
        // applied state. A scan of that prefix steps over every row
        // validation deleted, one per indexed entity, so it runs here,
        // before the permit stops planning and every writer for that long.
        // Only this build's own steps write the prefix. `stage_applied` is
        // its one writer, called where a build step applies an entity it
        // planned, whether the step read its sources through the label's
        // bitmap or a delta; catch-up and validation delete from it; and
        // publication stages none (see `AppliedStateTransition`). Those
        // steps hold the generation's ownership one at a time, so a prefix
        // empty now is still empty when the step commits.
        let activation_without_applied_state = matches!(
            progress,
            VectorProgress::Build(VectorBuildStage::Activate(_))
        ) && !generation_has_rows(
            db,
            scope,
            RecordKind::AppliedState,
            operation.index_id(),
            operation.generation(),
        )
        .await?;
        let permit = self.acquire_step_permit(db, scope, operation).await?;
        // A delete step's scan starts where `VectorCleanupResume` says. With
        // no committed position to start past, the target is read from its
        // start here, before the step's transaction opens, and under the
        // permit, so an abort still reads with its writers fenced.
        let VectorProgress::Cleanup { progress, .. } = progress else {
            return Ok(match activation_without_applied_state {
                true => PreparedIndexOperationStep::vector(
                    permit,
                    PreparedVectorStep::ActivationWithoutAppliedState,
                ),
                false => PreparedIndexOperationStep::driver_owned(self.family(), permit),
            });
        };
        let committed = self
            .cleanup_resume
            .lock()
            .get(&operation.operation_id())
            .cloned();
        let start = cleanup_scan_start(db, scope, operation, progress, committed).await?;
        let mut positions = self.cleanup_resume.lock();
        Ok(match start {
            Some(start) => {
                positions.insert(operation.operation_id(), start.clone());
                PreparedIndexOperationStep::vector(permit, PreparedVectorStep::CleanupFrom(start))
            }
            None => {
                positions.remove(&operation.operation_id());
                PreparedIndexOperationStep::driver_owned(self.family(), permit)
            }
        })
    }

    async fn step(
        &self,
        db: &Db,
        transaction: &DbTransaction,
        scope: DataScope,
        operation: &IndexOperationRecord,
        preparation: DriverPreparation<'_>,
        limits: SearchIndexBatchLimits,
    ) -> Result<IndexOperationStepExecution> {
        let (applied_state, start) = match preparation {
            DriverPreparation::Nothing => (AppliedStateCheck::InTransaction, None),
            DriverPreparation::Vector(PreparedVectorStep::ActivationWithoutAppliedState) => {
                (AppliedStateCheck::EmptyAtPreparation, None)
            }
            DriverPreparation::Vector(PreparedVectorStep::CleanupFrom(start)) => {
                (AppliedStateCheck::InTransaction, Some(start))
            }
        };
        let record = load_operation_index(transaction, scope, operation).await?;
        let ValidatedDynamicIndexDefinition::Vector(definition) = record.definition() else {
            return Err(corruption("vector operation loaded another family"));
        };
        let progress = VectorProgress::of_operation(operation)?;
        // Only the two scan stages hold anything of a bulk build in memory.
        if !matches!(
            progress,
            VectorProgress::Build(VectorBuildStage::Scan(_) | VectorBuildStage::BulkBuild(_))
        ) {
            self.bulk.forget(operation.operation_id());
        }
        let step = match progress {
            VectorProgress::Build(stage) => {
                vector::distance::with_distance!(
                    definition.metric(),
                    D => step_build::<D>(
                        db,
                        transaction,
                        scope,
                        operation,
                        &record,
                        definition,
                        stage,
                        applied_state,
                        limits,
                        self.scan_tuning,
                        Arc::clone(&self.simhasher_registry),
                        self.batch_reads,
                        &self.build_cache,
                        &self.bulk,
                    )
                    .await?
                )
            }
            VectorProgress::Cleanup { progress, ends } => {
                vector::distance::with_distance!(
                    definition.metric(),
                    D => step_cleanup::<D>(
                        transaction,
                        scope,
                        operation,
                        &record,
                        definition,
                        progress,
                        start,
                        ends,
                        limits,
                        &self.cache_registry,
                    )
                    .await?
                )
            }
        };
        Ok(step.into_execution())
    }

    fn parked_until(&self, operation: &IndexOperationRecord) -> Option<std::time::Instant> {
        // Only a scan stage waits, and an abort moves the record off it.
        match VectorProgress::of(operation.progress())? {
            VectorProgress::Build(VectorBuildStage::Scan(_) | VectorBuildStage::BulkBuild(_)) => {
                self.bulk.parked_until(operation.operation_id())
            }
            VectorProgress::Build(_) | VectorProgress::Cleanup { .. } => None,
        }
    }

    async fn after_commit(
        &self,
        scope: DataScope,
        index: &IndexRecordV2,
        operation: &IndexOperationRecord,
        committed: CommittedOperationStep,
        state: Option<CommittedStepState>,
    ) {
        let (state, resume) = match state {
            Some(CommittedStepState::VectorBulkBuild(commit)) => {
                self.bulk.confirm(operation.operation_id(), commit).await;
                (None, None)
            }
            Some(CommittedStepState::VectorCleanup(resume)) => (None, Some(resume)),
            Some(state @ CommittedStepState::VectorBuild(_)) => (Some(state), None),
            None => (None, None),
        };
        // A retry starts from the stored rows, which a blocked bulk build
        // must delete before it can link them again.
        if committed == CommittedOperationStep::Blocked {
            self.bulk.forget(operation.operation_id());
        }
        self.build_cache
            .after_commit(operation.operation_id(), committed, state)
            .await;
        {
            let mut positions = self.cleanup_resume.lock();
            match (committed, resume) {
                (CommittedOperationStep::Progressed, Some(resume)) => {
                    positions.insert(operation.operation_id(), resume);
                }
                // The step left no position, or the operation left its queue.
                (CommittedOperationStep::Progressed, None)
                | (
                    CommittedOperationStep::TransientFailure
                    | CommittedOperationStep::Blocked
                    | CommittedOperationStep::Completed,
                    _,
                ) => {
                    positions.remove(&operation.operation_id());
                }
            }
        }
        let progress = VectorProgress::of(operation.progress());
        // Cleanup runs only on a retired generation, which publication never
        // writes again.
        if matches!(
            progress,
            Some(VectorProgress::Cleanup {
                ends: CleanupEnd::Drop,
                ..
            })
        ) {
            self.build_cache
                .forget_publication(QueueTarget::new(
                    scope,
                    operation.index_id(),
                    operation.generation(),
                ))
                .await;
        }
        if committed != CommittedOperationStep::Completed
            || !matches!(
                progress,
                Some(VectorProgress::Cleanup {
                    progress: VectorCleanupProgress::Finalize(_),
                    ..
                })
            )
        {
            return;
        }
        let ValidatedDynamicIndexDefinition::Vector(definition) = index.definition() else {
            return;
        };
        let authority = vector::distance::with_distance!(
            definition.metric(),
            D => ValidatedVectorCleanupAuthority::try_from_cleaning::<D>(
                scope,
                index,
                operation.operation_id(),
            )
        );
        let Ok(authority) = authority else {
            tracing::error!(
                operation_id = %operation.operation_id().as_uuid(),
                "committed vector cleanup could not reconstruct its cache authority"
            );
            return;
        };
        if !self.cache_registry.forget_cleanup_generation(&authority) {
            tracing::error!(
                operation_id = %operation.operation_id().as_uuid(),
                "committed vector cleanup retained a non-closed cache generation"
            );
        }
    }
}

struct VectorStepResult {
    result: IndexOperationStepResult,
    single_vector_output_bytes: u64,
    physical_operations: u64,
    output_bytes: u64,
    vector_planning: VectorPlanningUsage,
    /// How the counters of a progressed result follow the stored ones.
    counters: StepCounters,
    /// In-memory state the step's commit makes true of the stored rows.
    committed: Option<CommittedStepState>,
}

impl VectorStepResult {
    fn ordinary(result: IndexOperationStepResult) -> Self {
        Self {
            result,
            single_vector_output_bytes: 0,
            physical_operations: 0,
            output_bytes: 0,
            vector_planning: VectorPlanningUsage::default(),
            counters: StepCounters::Continued,
            committed: None,
        }
    }

    /// Declares how the step's counters follow the stored ones.
    fn with_counters(mut self, counters: StepCounters) -> Self {
        self.counters = counters;
        self
    }

    /// Offers `session` for reuse once this step commits its progress.
    ///
    /// Only a step that progressed to another Scan step, the only stage that
    /// checks a session out, and whose session holds no unflushed rows can
    /// hand committed state to a later step; every other outcome drops the
    /// session and its lease here.
    fn retaining<D: Distance>(
        mut self,
        operation: &IndexOperationRecord,
        record: &IndexRecordV2,
        session: CheckedOutSession<D>,
    ) -> Self {
        let IndexOperationStepResult::Progressed(
            next @ IndexOperationProgress::VectorBuild(VectorBuildProgress::Constructing(
                VectorBuildStage::Scan(_),
            )),
        ) = &self.result
        else {
            return self;
        };
        self.committed = session
            .into_offer(VectorPlanningCheckpoint::Build(VectorBuildCheckpoint::new(
                operation,
                record,
                next.clone(),
            )))
            .map(|offered| CommittedStepState::VectorBuild(Box::new(offered)));
        self
    }

    fn vector_writes(
        result: IndexOperationStepResult,
        measurement: recording::WriteMeasurement,
    ) -> Self {
        Self {
            result,
            single_vector_output_bytes: 0,
            physical_operations: measurement.operations(),
            output_bytes: measurement.encoded_bytes(),
            vector_planning: VectorPlanningUsage::default(),
            counters: StepCounters::Continued,
            committed: None,
        }
    }

    fn with_vector_planning(mut self, vector_planning: VectorPlanningUsage) -> Self {
        self.vector_planning = vector_planning;
        self
    }

    fn into_execution(self) -> IndexOperationStepExecution {
        IndexOperationStepExecution::new(self.result)
            .with_resources(StepResourceUsage {
                physical_operations: self.physical_operations,
                output_bytes: self.output_bytes,
                single_vector_output_bytes: self.single_vector_output_bytes,
                vector_planning: self.vector_planning,
                ..StepResourceUsage::default()
            })
            .with_counters(self.counters)
            .with_committed_state(self.committed)
    }
}

fn progressed_build(stage: VectorBuildStage) -> IndexOperationStepResult {
    IndexOperationStepResult::Progressed(IndexOperationProgress::VectorBuild(
        VectorBuildProgress::Constructing(stage),
    ))
}

#[cfg(test)]
#[path = "../../../tests/unit/vector_driver/test_support.rs"]
mod test_support;
#[cfg(test)]
#[path = "../../../tests/unit/vector_driver/driver.rs"]
mod tests;
