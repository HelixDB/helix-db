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
//! The decoded rows planning reads are kept in one bounded
//! [`VectorBuildSession`] per build, and one per queue publication target,
//! that outlives its step or attempt only after that commits: see
//! [`planning_cache::RetainedVectorBuild`] and
//! [`planning_cache::VectorPublicationCheckpoint`] for why a
//! matching checkpoint proves the cached rows still equal the committed rows
//! of a generation its owner writes exclusively. Every retained and
//! checked-out session shares one budget
//! ([`planning_cache::VectorBuildCache`]).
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
//! legacy          legacy adoption, the only importer of `crate::migrations`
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

    /// Bytes the bulk builds of this driver reserve together.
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
#[path = "../../../tests/unit/vector_driver_contracts.rs"]
pub(super) mod driver_contracts;

#[cfg(test)]
mod tests {
    use std::num::{NonZeroU64, NonZeroUsize};

    use bytes::Bytes;
    use slatedb::object_store::memory::InMemory;
    use slatedb::IsolationLevel;

    use super::cleanup::{delete_physical_namespace, PhysicalCleanupOutcome, PhysicalRows};
    use super::driver_contracts::{
        create_build, definition, drive_one, drive_to_terminal, driver, properties, put_source,
        read_index, read_operation, source_cursor, source_key, test_db, NOW_MILLIS,
    };
    use super::*;
    use crate::config::{SearchIndexBackfillLimits, VectorIndexDefinition};
    use crate::encoding::property::property_value::PropertyValue;
    use crate::encoding::property::Property;
    use crate::encoding::v2::values::property::encode_properties;
    use crate::index_lifecycle::lifecycle::drop_index_operation;
    use crate::index_lifecycle::outbox::{
        claim_operation, execute_claimed_step, observe_operation_pointer, ClaimPermission,
        CommittedOperationStep, OperationPointerObservation, WriteDuringStepDriver,
    };
    use crate::index_lifecycle::{
        ActiveIndexHandle, ClaimSequence, IndexDdlReceipt, IndexElementKind, IndexEntityId,
        IndexOperationBlocker, IndexStateV2, OperationCounters, PhysicalGeneration,
        ValidatedVectorIndexDefinition, VectorPhysicalLayout, WriterEpoch,
    };
    use crate::migrations::startup::bootstrap_writer;
    use crate::search::vector::{
        DistanceScore, SearchParams, SimHashMode, ValidatedVectorGenerationHandle,
        VectorCleanupFrom, VectorDistanceMetric, VectorIndex,
    };

    /// A build reads only its label's rows: among 3,000 rows of another
    /// label, an empty label finishes its scan in one step, and ten rows of
    /// the label take one step, which indexes those ten and no other row.
    #[tokio::test]
    async fn builds_scan_only_their_label() {
        let scope = DataScope::LegacyUnscoped;
        for (members, name) in [(0_u64, "vector-label-empty"), (10, "vector-label-small")] {
            let db = test_db(name).await;
            let rows: Vec<(u64, Vec<Property>)> = (0..3_000_u64)
                .map(|id| {
                    let mut row = properties([id as f32, 1.0, 0.0], None);
                    if !(members > 0 && id % 300 == 7) {
                        row[0] = Property::new("$label", PropertyValue::String("Other".into()));
                    }
                    (id, row)
                })
                .collect();
            crate::index_lifecycle::label_source::testing::put_source_rows(
                &db,
                scope,
                IndexElementKind::Node,
                rows.iter().map(|(id, row)| (*id, row.as_slice())),
            )
            .await;
            let definition = definition(None);
            let (build_id, _, _) = create_build(&db, scope, &definition, 2_999).await;
            let mut claim_sequence = 1;
            assert_eq!(
                drive_one(
                    &db,
                    &driver(),
                    build_id,
                    &mut claim_sequence,
                    SearchIndexBackfillLimits::default().batch(),
                )
                .await,
                CommittedOperationStep::Progressed
            );
            let IndexOperationProgress::VectorBuild(VectorBuildProgress::Constructing(
                VectorBuildStage::ValidateDescriptor(progress),
            )) = read_operation(&db, scope, build_id)
                .await
                .progress()
                .clone()
            else {
                panic!("one step ends the scan of {members} rows");
            };
            assert_eq!(progress.counters.entities, members);
            assert_eq!(
                drive_to_terminal(&db, &driver(), build_id, &mut claim_sequence).await,
                CommittedOperationStep::Completed
            );
            let active = read_index(&db, scope, &definition).await;
            let IndexStateV2::Active {
                physical:
                    PhysicalGeneration::Vector {
                        layout: VectorPhysicalLayout::Unpartitioned { physical_index_id },
                        ..
                    },
                ..
            } = active.state()
            else {
                panic!("completed vector build is active and unpartitioned");
            };
            let active_handle = ActiveIndexHandle::try_from_record(scope, &active)
                .expect("active vector record projects a handle");
            let generation = ValidatedVectorGenerationHandle::try_from_active::<
                vector::distance::Euclidean,
            >(&active_handle, *physical_index_id)
            .expect("active physical generation validates");
            let index = VectorIndex::<vector::distance::Euclidean>::from_generation(
                &generation,
                Arc::default(),
            );
            for id in 0..3_000_u64 {
                assert_eq!(
                    index.get_item(&db, id).await.unwrap().is_some(),
                    members > 0 && id % 300 == 7,
                    "row {id}"
                );
            }
            db.close().await.expect("database closes");
        }
    }

    /// Builds of several labels each index only their own rows, over many
    /// steps on a database reopened between steps, and a last step that
    /// takes exactly a batch ends the scan without another.
    #[tokio::test]
    async fn builds_of_many_labels_scan_their_own_rows_across_reopens() {
        let scope = DataScope::LegacyUnscoped;
        let store = Arc::new(InMemory::new());
        let open = || {
            Db::builder("vector-label-many-reopened", store.clone())
                .with_merge_operator(Arc::new(crate::merge_operator::HelixMergeOperator::new()))
                .build()
        };
        let mut db = open().await.expect("database opens");
        bootstrap_writer(&db).await.expect("database bootstraps");
        let labels = ["Document", "Note", "Image"];
        let label_of = |id: u64| labels[usize::try_from(id % 3).expect("label index fits")];
        let transaction = db.begin(IsolationLevel::Snapshot).expect("sources begin");
        for id in 0..192_u64 {
            let mut row = properties([id as f32, 1.0, 0.0], None);
            row[0] = Property::new("$label", PropertyValue::String(label_of(id).into()));
            transaction
                .put(source_key(scope, id), encode_properties(&row))
                .expect("source stages");
            crate::index_lifecycle::label_source::testing::stage_member(
                &transaction,
                scope,
                IndexElementKind::Node,
                label_of(id),
                id,
            )
            .await;
        }
        transaction.commit().await.expect("sources commit");
        let sixteen = SearchIndexBatchLimits::try_new(
            NonZeroUsize::new(16).expect("entity limit is positive"),
            NonZeroU64::new(1 << 20).expect("input limit is positive"),
            NonZeroU64::new(1 << 20).expect("operation limit is positive"),
            NonZeroU64::new(1 << 30).expect("output limit is positive"),
            NonZeroU64::new(16 << 20).expect("entity output is positive"),
        )
        .expect("step limits validate");
        for label in labels {
            let runtime = VectorIndexDefinition::new_node(
                label,
                "embedding",
                3,
                VectorDistanceMetric::Euclidean,
            )
            .expect("vector definition validates");
            let definition = ValidatedDynamicIndexDefinition::Vector(
                ValidatedVectorIndexDefinition::try_from_runtime(&runtime)
                    .expect("V2 vector definition validates"),
            );
            let (build_id, _, _) = create_build(&db, scope, &definition, 191).await;
            let mut claim_sequence = 1;
            let mut scan_steps = 0;
            while matches!(
                read_operation(&db, scope, build_id).await.progress(),
                IndexOperationProgress::VectorBuild(VectorBuildProgress::Constructing(
                    VectorBuildStage::Scan(_)
                ))
            ) {
                assert_eq!(
                    drive_one(&db, &driver(), build_id, &mut claim_sequence, sixteen).await,
                    CommittedOperationStep::Progressed
                );
                scan_steps += 1;
                db.close().await.expect("database closes");
                db = open().await.expect("database reopens");
            }
            // Sixty-four rows of the label at sixteen a step.
            assert_eq!(scan_steps, 4, "{label}");
            assert_eq!(
                drive_to_terminal(&db, &driver(), build_id, &mut claim_sequence).await,
                CommittedOperationStep::Completed
            );
            let active = read_index(&db, scope, &definition).await;
            let IndexStateV2::Active {
                physical:
                    PhysicalGeneration::Vector {
                        layout: VectorPhysicalLayout::Unpartitioned { physical_index_id },
                        ..
                    },
                ..
            } = active.state()
            else {
                panic!("completed vector build is active and unpartitioned");
            };
            let active_handle = ActiveIndexHandle::try_from_record(scope, &active)
                .expect("active vector record projects a handle");
            let generation = ValidatedVectorGenerationHandle::try_from_active::<
                vector::distance::Euclidean,
            >(&active_handle, *physical_index_id)
            .expect("active physical generation validates");
            let index = VectorIndex::<vector::distance::Euclidean>::from_generation(
                &generation,
                Arc::default(),
            );
            for id in 0..192_u64 {
                assert_eq!(
                    index.get_item(&db, id).await.unwrap().is_some(),
                    label_of(id) == label,
                    "{label} row {id}"
                );
            }
        }
        db.close().await.expect("database closes");
    }

    /// At every stage of the label identity migration a build indexes its
    /// label's rows, written before the stage and after it, and no other:
    /// its steps read the label rows in the layout their snapshot names, so
    /// a build while the copy runs reads the complete hash rows rather than
    /// the incomplete exact ones, and a build the copy publishes under
    /// reads the hash rows before the publication and the exact rows after.
    #[tokio::test]
    async fn builds_index_their_label_at_every_label_identity_stage() {
        let scope = DataScope::LegacyUnscoped;
        let node = IndexElementKind::Node;
        let label_of = |id: u64| {
            if id.is_multiple_of(2) {
                "Document"
            } else {
                "Other"
            }
        };
        let row = |id: u64, label: &str| {
            let mut row = properties([id as f32, 1.0, 0.0], None);
            row[0] = Property::new("$label", PropertyValue::String(label.into()));
            row
        };
        let one_entity = SearchIndexBatchLimits::try_new(
            NonZeroUsize::MIN,
            NonZeroU64::new(1024 * 1024).expect("one MiB is positive"),
            NonZeroU64::new(1024).expect("operation limit is positive"),
            NonZeroU64::new(16 * 1024 * 1024).expect("output limit is positive"),
            NonZeroU64::new(16 * 1024 * 1024).expect("entity output is positive"),
        )
        .expect("one-entity limits validate");
        for timeline in crate::migrations::LabelTimeline::ALL {
            let db = test_db(&format!("vector-label-stage-{timeline:?}")).await;
            crate::migrations::LabelStage::rewind(&db).await;
            for id in 0..40_u64 {
                put_source(&db, scope, id, &row(id, label_of(id))).await;
            }
            timeline.start().reach(&db).await;
            for id in 40..80_u64 {
                put_source(&db, scope, id, &row(id, label_of(id))).await;
            }
            // After the stage, Document 2 becomes Other and Document 4 is
            // deleted.
            let transaction = db.begin(IsolationLevel::Snapshot).expect("write begins");
            crate::index_lifecycle::label_source::testing::stage_labels(
                &transaction,
                scope,
                node,
                2,
                &row(2, "Document"),
                &row(2, "Other"),
            )
            .await;
            transaction
                .put(source_key(scope, 2), encode_properties(&row(2, "Other")))
                .expect("relabel stages");
            crate::index_lifecycle::label_source::testing::stage_labels(
                &transaction,
                scope,
                node,
                4,
                &row(4, "Document"),
                &[],
            )
            .await;
            transaction
                .delete(source_key(scope, 4))
                .expect("delete stages");
            transaction.commit().await.expect("writes commit");

            let definition = definition(None);
            let (build_id, _, _) = create_build(&db, scope, &definition, 79).await;
            let mut claim_sequence = 1;
            // Three steps of at most one entity each, then the rest of the
            // build: most of the 38 Documents are read after the publication.
            for _ in 0..3 {
                assert_eq!(
                    drive_one(&db, &driver(), build_id, &mut claim_sequence, one_entity).await,
                    CommittedOperationStep::Progressed,
                    "{timeline:?}"
                );
            }
            timeline.between_steps(&db).await;
            assert_eq!(
                drive_to_terminal(&db, &driver(), build_id, &mut claim_sequence).await,
                CommittedOperationStep::Completed,
                "{timeline:?}"
            );
            let active = read_index(&db, scope, &definition).await;
            let IndexStateV2::Active {
                physical:
                    PhysicalGeneration::Vector {
                        layout: VectorPhysicalLayout::Unpartitioned { physical_index_id },
                        ..
                    },
                ..
            } = active.state()
            else {
                panic!("completed vector build is active and unpartitioned");
            };
            let active_handle = ActiveIndexHandle::try_from_record(scope, &active)
                .expect("active vector record projects a handle");
            let generation = ValidatedVectorGenerationHandle::try_from_active::<
                vector::distance::Euclidean,
            >(&active_handle, *physical_index_id)
            .expect("active physical generation validates");
            let index = VectorIndex::<vector::distance::Euclidean>::from_generation(
                &generation,
                Arc::default(),
            );
            for id in 0..80_u64 {
                assert_eq!(
                    index.get_item(&db, id).await.unwrap().is_some(),
                    label_of(id) == "Document" && id != 2 && id != 4,
                    "{timeline:?} row {id}"
                );
            }
            db.close().await.expect("database closes");
        }
    }

    #[tokio::test]
    async fn unpartitioned_build_restarts_activates_and_drop_removes_physical_rows() {
        let db = test_db("vector-driver-unpartitioned-build-drop").await;
        let scope = DataScope::LegacyUnscoped;
        let definition = definition(None);
        put_source(&db, scope, 0, &properties([1.0, 2.0, 3.0], None)).await;
        put_source(&db, scope, 1, &properties([3.0, 2.0, 1.0], None)).await;
        let (build_id, _, _) = create_build(&db, scope, &definition, 1).await;
        let one_entity = SearchIndexBatchLimits::try_new(
            NonZeroUsize::MIN,
            NonZeroU64::new(1024 * 1024).expect("one MiB is positive"),
            NonZeroU64::new(1024).expect("operation limit is positive"),
            NonZeroU64::new(16 * 1024 * 1024).expect("output limit is positive"),
            NonZeroU64::new(16 * 1024 * 1024).expect("entity output is positive"),
        )
        .expect("restart limits validate");
        let mut claim_sequence = 1;
        assert_eq!(
            drive_one(&db, &driver(), build_id, &mut claim_sequence, one_entity,).await,
            CommittedOperationStep::Progressed
        );
        let restarted = driver();
        assert_eq!(
            drive_to_terminal(&db, &restarted, build_id, &mut claim_sequence).await,
            CommittedOperationStep::Completed
        );
        let active = read_index(&db, scope, &definition).await;
        let IndexStateV2::Active {
            physical:
                PhysicalGeneration::Vector {
                    layout: VectorPhysicalLayout::Unpartitioned { physical_index_id },
                    ..
                },
            ..
        } = active.state()
        else {
            panic!("completed vector build is active and unpartitioned");
        };
        let active_handle = ActiveIndexHandle::try_from_record(scope, &active)
            .expect("active vector record projects a handle");
        let generation = ValidatedVectorGenerationHandle::try_from_active::<
            vector::distance::Euclidean,
        >(&active_handle, *physical_index_id)
        .expect("active physical generation validates");
        let index = VectorIndex::<vector::distance::Euclidean>::from_generation(
            &generation,
            Arc::default(),
        );
        assert!(index.get_item(&db, 0).await.unwrap().is_some());
        assert!(index.get_item(&db, 1).await.unwrap().is_some());

        let one_cleanup_operation = SearchIndexBatchLimits::try_new(
            NonZeroUsize::new(1024).expect("source-entity limit is positive"),
            NonZeroU64::new(1024 * 1024).expect("one MiB is positive"),
            NonZeroU64::MIN,
            NonZeroU64::new(16 * 1024 * 1024).expect("output limit is positive"),
            NonZeroU64::new(16 * 1024 * 1024).expect("entity output is positive"),
        )
        .expect("single-operation cleanup limits validate");
        let limited_cleanup_transaction = db
            .begin(IsolationLevel::SerializableSnapshot)
            .expect("limited vector cleanup transaction opens");
        let PhysicalCleanupOutcome::Progress {
            counters,
            namespace_empty,
            resume: Some(first_row),
        } = delete_physical_namespace(
            &limited_cleanup_transaction,
            &generation,
            None,
            None,
            PhysicalRows::All,
            IndexElementKind::Node,
            OperationCounters::default(),
            one_cleanup_operation,
        )
        .await
        .expect("limited physical cleanup batch plans")
        else {
            panic!("one physical delete fits the cleanup transaction budgets");
        };
        assert_eq!(counters.entities, 1);
        assert_eq!(counters.output_operations, 1);
        assert!(!namespace_empty);
        assert!(
            first_row.belongs_to(&generation.row_keyspace()),
            "a batch that stops early hands on the row it deleted last"
        );
        drop(limited_cleanup_transaction);

        // A scan resumed behind that row deletes every row after it and has
        // not read the one before its position, which is still stored here.
        let resumed_cleanup_transaction = db
            .begin(IsolationLevel::SerializableSnapshot)
            .expect("resumed vector cleanup transaction opens");
        let PhysicalCleanupOutcome::Progress {
            counters: resumed,
            namespace_empty: false,
            resume: None,
        } = delete_physical_namespace(
            &resumed_cleanup_transaction,
            &generation,
            None,
            Some(&VectorCleanupResume::Physical(first_row)),
            PhysicalRows::All,
            IndexElementKind::Node,
            OperationCounters::default(),
            one_entity,
        )
        .await
        .expect("resumed physical cleanup batch plans")
        else {
            panic!("a resumed scan that reaches the end proves nothing empty");
        };
        drop(resumed_cleanup_transaction);

        let cleanup_transaction = db
            .begin(IsolationLevel::SerializableSnapshot)
            .expect("vector cleanup transaction opens");
        let PhysicalCleanupOutcome::Progress {
            counters,
            namespace_empty,
            resume,
        } = delete_physical_namespace(
            &cleanup_transaction,
            &generation,
            None,
            None,
            PhysicalRows::All,
            IndexElementKind::Node,
            OperationCounters::default(),
            one_entity,
        )
        .await
        .expect("physical cleanup batch plans")
        else {
            panic!("complete physical namespace fits the cleanup transaction budgets");
        };
        assert!(namespace_empty);
        assert!(
            resume.is_none(),
            "an emptied namespace hands on no position"
        );
        assert!(
            counters.entities
                > u64::try_from(one_entity.max_entities().get())
                    .expect("source-entity limit fits u64"),
            "physical cleanup rows must not consume the decoded source-entity limit"
        );
        assert_eq!(counters.output_operations, counters.entities);
        assert_eq!(resumed.entities + 1, counters.entities);
        drop(cleanup_transaction);

        let IndexDdlReceipt::Accepted {
            operation_id: drop_id,
            ..
        } = drop_index_operation(&db, scope, &definition)
            .await
            .expect("active vector drop is enqueued")
        else {
            panic!("active vector drop creates a new operation");
        };
        assert_eq!(
            drive_one(
                &db,
                &restarted,
                drop_id,
                &mut claim_sequence,
                SearchIndexBackfillLimits::default().batch(),
            )
            .await,
            CommittedOperationStep::Progressed
        );
        assert_eq!(
            drive_one(
                &db,
                &restarted,
                drop_id,
                &mut claim_sequence,
                SearchIndexBackfillLimits::default().batch(),
            )
            .await,
            CommittedOperationStep::Progressed
        );
        let cleanup_restart = driver();
        assert_eq!(
            drive_to_terminal(&db, &cleanup_restart, drop_id, &mut claim_sequence).await,
            CommittedOperationStep::Completed
        );
        assert!(matches!(
            read_index(&db, scope, &definition).await.state(),
            IndexStateV2::Dropped { .. }
        ));
        assert!(index.get_metadata(&db).await.unwrap().is_none());
        assert!(vector::VectorRows::new(&db, &generation.row_keyspace())
            .cleanup_scan(VectorCleanupFrom::Start)
            .await
            .unwrap()
            .next()
            .await
            .unwrap()
            .is_none());
        db.close().await.expect("vector test database closes");
    }

    /// Writes to a source row the step already read (1) and to one ahead of
    /// its batch (6) commit between the step's reads and its commit. Source
    /// rows are read from the planning snapshot, so the step still commits;
    /// a serializable scan of the range fails that commit with a conflict.
    /// The step indexes its snapshot, and the next step reads the new row.
    #[tokio::test]
    async fn scan_step_commits_through_writes_to_its_source_range() {
        let db = test_db("vector-driver-scan-concurrent-source-writes").await;
        let scope = DataScope::LegacyUnscoped;
        let definition = definition(None);
        for entity_id in 0..8_u8 {
            let vector = [f32::from(entity_id), 1.0, 2.0];
            put_source(&db, scope, u64::from(entity_id), &properties(vector, None)).await;
        }
        let (build_id, _, _) = create_build(&db, scope, &definition, 7).await;
        let inner = driver();
        let rewritten = encode_properties(&properties([9.0, 9.0, 9.0], None));
        let racing = WriteDuringStepDriver {
            inner: &inner,
            writes: vec![
                (source_key(scope, 1), rewritten.clone()),
                (source_key(scope, 6), rewritten),
            ],
        };
        let defaults = SearchIndexBackfillLimits::default().batch();
        let four_entities = SearchIndexBatchLimits::try_new(
            NonZeroUsize::new(4).expect("four is positive"),
            defaults.max_input_bytes(),
            defaults.max_output_operations(),
            defaults.max_output_bytes(),
            defaults.max_single_vector_output_bytes(),
        )
        .expect("four-entity limits validate");
        let mut claim_sequence = 1;
        assert_eq!(
            drive_one(&db, &racing, build_id, &mut claim_sequence, four_entities).await,
            CommittedOperationStep::Progressed
        );
        let IndexOperationProgress::VectorBuild(VectorBuildProgress::Constructing(
            VectorBuildStage::Scan(progress),
        )) = read_operation(&db, scope, build_id)
            .await
            .progress()
            .clone()
        else {
            panic!("the racing step stays in the source scan");
        };
        assert_eq!(progress.cursor, Some(source_cursor(scope, 3)));
        assert_eq!(progress.counters.entities, 4);

        assert_eq!(
            drive_to_terminal(&db, &inner, build_id, &mut claim_sequence).await,
            CommittedOperationStep::Completed
        );
        let active = read_index(&db, scope, &definition).await;
        let IndexStateV2::Active {
            physical:
                PhysicalGeneration::Vector {
                    layout: VectorPhysicalLayout::Unpartitioned { physical_index_id },
                    ..
                },
            ..
        } = active.state()
        else {
            panic!("completed vector build is active and unpartitioned");
        };
        let active_handle = ActiveIndexHandle::try_from_record(scope, &active)
            .expect("active vector record projects a handle");
        let generation = ValidatedVectorGenerationHandle::try_from_active::<
            vector::distance::Euclidean,
        >(&active_handle, *physical_index_id)
        .expect("active physical generation validates");
        let index = VectorIndex::<vector::distance::Euclidean>::from_generation(
            &generation,
            Arc::default(),
        );
        for (entity_id, vector) in [(1, [1.0, 1.0, 2.0]), (6, [9.0, 9.0, 9.0])] {
            let item = index
                .get_item(&db, entity_id)
                .await
                .unwrap()
                .expect("scanned entity is indexed");
            assert_eq!(item.vector.to_vec(), vector, "entity {entity_id}");
        }
        db.close().await.expect("vector test database closes");
    }

    /// A write repairs the invalid source row 0 after the Scan step reads it
    /// and before the step commits. The step reads its blocker's row through
    /// the serializable transaction, so the commit fails instead of blocking
    /// the build durably: the claim returns to the queue after a delay, and
    /// the retried step indexes the repaired row.
    #[tokio::test]
    async fn scan_step_does_not_commit_a_blocker_repaired_in_its_window() {
        let db = test_db("vector-driver-scan-repaired-blocker").await;
        let scope = DataScope::LegacyUnscoped;
        let definition = definition(None);
        crate::index_lifecycle::label_source::testing::put_raw_source_row(
            &db,
            scope,
            IndexElementKind::Node,
            0,
            "Document",
            Bytes::from_static(b"malformed"),
        )
        .await;
        for entity_id in 1..4_u8 {
            let vector = [f32::from(entity_id), 1.0, 2.0];
            put_source(&db, scope, u64::from(entity_id), &properties(vector, None)).await;
        }
        let (build_id, _, _) = create_build(&db, scope, &definition, 3).await;
        let inner = driver();
        let repaired = [7.0, 1.0, 2.0];
        let racing = WriteDuringStepDriver {
            inner: &inner,
            writes: vec![(
                source_key(scope, 0),
                encode_properties(&properties(repaired, None)),
            )],
        };
        let writer_epoch = WriterEpoch::from_bytes([0x6B; 16]).expect("writer epoch is non-nil");
        let limits = SearchIndexBackfillLimits::default().batch();
        let OperationPointerObservation::Eligible(eligible) =
            observe_operation_pointer(&db, build_id, writer_epoch, NOW_MILLIS)
                .await
                .expect("vector operation pointer is readable")
        else {
            panic!("the queued vector build is eligible");
        };
        let claimed = claim_operation(
            &db,
            &eligible,
            writer_epoch,
            ClaimSequence::new(1).expect("claim sequence is non-zero"),
            NOW_MILLIS,
            ClaimPermission::Normal,
        )
        .await
        .expect("vector claim succeeds")
        .expect("vector revision is claimable");
        assert_eq!(
            execute_claimed_step(&db, &claimed, &racing, limits, NOW_MILLIS)
                .await
                .expect("a lost commit conflict releases the claim"),
            CommittedOperationStep::TransientFailure,
            "a blocker whose row was repaired does not commit"
        );

        // The same step is queued again once its delay elapses.
        let OperationPointerObservation::Delayed { delay_millis } =
            observe_operation_pointer(&db, build_id, writer_epoch, NOW_MILLIS)
                .await
                .expect("vector operation pointer is readable")
        else {
            panic!("the conflicting step is requeued after a delay");
        };
        let retry_at = NOW_MILLIS + delay_millis;
        let OperationPointerObservation::Eligible(eligible) =
            observe_operation_pointer(&db, build_id, writer_epoch, retry_at)
                .await
                .expect("vector operation pointer is readable")
        else {
            panic!("the requeued step is eligible after its delay");
        };
        let claimed = claim_operation(
            &db,
            &eligible,
            writer_epoch,
            ClaimSequence::new(2).expect("claim sequence is non-zero"),
            retry_at,
            ClaimPermission::Normal,
        )
        .await
        .expect("vector retry claim succeeds")
        .expect("vector revision is claimable");
        assert_eq!(
            execute_claimed_step(&db, &claimed, &inner, limits, retry_at)
                .await
                .expect("the retried vector step commits"),
            CommittedOperationStep::Progressed
        );
        let mut claim_sequence = 3;
        assert_eq!(
            drive_to_terminal(&db, &inner, build_id, &mut claim_sequence).await,
            CommittedOperationStep::Completed
        );
        let active = read_index(&db, scope, &definition).await;
        let IndexStateV2::Active {
            physical:
                PhysicalGeneration::Vector {
                    layout: VectorPhysicalLayout::Unpartitioned { physical_index_id },
                    ..
                },
            ..
        } = active.state()
        else {
            panic!("completed vector build is active and unpartitioned");
        };
        let active_handle = ActiveIndexHandle::try_from_record(scope, &active)
            .expect("active vector record projects a handle");
        let generation = ValidatedVectorGenerationHandle::try_from_active::<
            vector::distance::Euclidean,
        >(&active_handle, *physical_index_id)
        .expect("active physical generation validates");
        let item = VectorIndex::<vector::distance::Euclidean>::from_generation(
            &generation,
            Arc::default(),
        )
        .get_item(&db, 0)
        .await
        .unwrap()
        .expect("the repaired entity is indexed");
        assert_eq!(item.vector.to_vec(), repaired);
        db.close().await.expect("vector test database closes");
    }

    #[tokio::test]
    async fn source_scan_attributes_out_of_domain_finite_vector_to_exact_entity() {
        let db = test_db("vector-driver-magnitude-source-attribution").await;
        let scope = DataScope::LegacyUnscoped;
        let definition = definition(None);
        let limit = crate::search::vector::magnitude_oracle::inclusive_limit(
            VectorDistanceMetric::Euclidean,
            3,
        )
        .unwrap();
        let outside = crate::search::vector::magnitude_oracle::next_up(limit);
        let entity_id = 7;
        put_source(
            &db,
            scope,
            entity_id,
            &properties([outside, 0.0, 0.0], None),
        )
        .await;
        let (operation_id, _, _) = create_build(&db, scope, &definition, entity_id).await;
        let mut claim_sequence = 1;
        let outcome = drive_to_terminal(&db, &driver(), operation_id, &mut claim_sequence).await;
        let operation = read_operation(&db, scope, operation_id).await;
        db.close().await.expect("vector test database closes");

        assert_eq!(outcome, CommittedOperationStep::Blocked);
        assert!(matches!(
            operation.execution_state(),
            crate::index_lifecycle::IndexOperationExecutionState::Blocked(
                IndexOperationBlocker::InvalidSourceData {
                    entity_kind: IndexElementKind::Node,
                    entity_id: blocked_entity_id,
                }
            ) if *blocked_entity_id == IndexEntityId::new(entity_id)
        ));
    }

    #[tokio::test]
    async fn active_unpartitioned_search_matches_deterministic_brute_force_oracle() {
        const VECTORS: [[f32; 3]; 8] = [
            [0.0, 0.0, 0.0],
            [1.0, 0.0, 0.0],
            [0.0, 2.0, 0.0],
            [0.0, 0.0, 3.0],
            [4.0, 0.0, 0.0],
            [0.0, 5.0, 0.0],
            [0.0, 0.0, 6.0],
            [7.0, 7.0, 7.0],
        ];
        const QUERY: [f32; 3] = [0.25, 0.5, 0.75];

        let db = test_db("vector-driver-brute-force-oracle").await;
        let scope = DataScope::LegacyUnscoped;
        let definition = definition(None);
        for (entity_id, vector) in VECTORS.iter().enumerate() {
            put_source(&db, scope, entity_id as u64, &properties(*vector, None)).await;
        }
        let (build_id, _, _) =
            create_build(&db, scope, &definition, VECTORS.len() as u64 - 1).await;
        let driver = driver();
        let mut claim_sequence = 1;
        assert_eq!(
            drive_to_terminal(&db, &driver, build_id, &mut claim_sequence).await,
            CommittedOperationStep::Completed
        );
        let active = read_index(&db, scope, &definition).await;
        let IndexStateV2::Active {
            physical:
                PhysicalGeneration::Vector {
                    layout: VectorPhysicalLayout::Unpartitioned { physical_index_id },
                    ..
                },
            ..
        } = active.state()
        else {
            panic!("completed vector build is active and unpartitioned");
        };
        let active_handle = ActiveIndexHandle::try_from_record(scope, &active)
            .expect("active vector record projects a handle");
        let generation = ValidatedVectorGenerationHandle::try_from_active::<
            vector::distance::Euclidean,
        >(&active_handle, *physical_index_id)
        .expect("active physical generation validates");
        let index =
            vector::test_support::TestVectorIndex::<vector::distance::Euclidean>::new(generation);
        let params = SearchParams::new(VECTORS.len())
            .unwrap()
            .with_ef(VECTORS.len())
            .unwrap()
            .with_simhash_mode(SimHashMode::Off)
            .with_pre_simhash_sampling_ratio(1.0)
            .unwrap();
        let actual = index.search(&db, &QUERY, &params).await.unwrap();

        let mut expected = VECTORS
            .iter()
            .enumerate()
            .map(|(entity_id, vector)| {
                let score = vector
                    .iter()
                    .zip(QUERY)
                    .map(|(component, query)| {
                        let difference = *component - query;
                        difference * difference
                    })
                    .sum::<f32>();
                (
                    entity_id as u64,
                    DistanceScore::try_new(score).expect("oracle score is finite"),
                )
            })
            .collect::<Vec<_>>();
        expected.sort_by(|left, right| left.1.cmp(&right.1).then(left.0.cmp(&right.0)));
        assert_eq!(
            actual
                .into_iter()
                .map(|result| (result.entity_id(), result.score()))
                .collect::<Vec<_>>(),
            expected
        );
        db.close().await.expect("vector test database closes");
    }
}
