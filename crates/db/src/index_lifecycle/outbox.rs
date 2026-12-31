//! Transactional repository and driver boundary for the durable index outbox.
//!
//! The scoped operation row is authoritative. Its global row contains only the
//! scope and exact operation revision needed for tenant-independent discovery.
//! Every mutation reads the canonical record, operation, and pointer in a
//! serializable transaction before staging an exact next revision.
//!
//! Family drivers receive both the database used for disposable planning reads
//! and the [`DbTransaction`] that persists their next checkpoint. Only writes
//! staged in that repository-owned transaction can commit with recoverable
//! operation progress.

use std::collections::VecDeque;
use std::num::NonZeroUsize;
use std::ops::Bound;
use std::time::Instant;

use async_trait::async_trait;
use bytes::Bytes;
use slatedb::{Db, DbReadOps, DbTransaction, IsolationLevel};

use crate::config::SearchIndexBatchLimits;
use crate::encoding::v2::keys::scope::DataScope;
use crate::encoding::v2::keys::ManagedIndexKey;
use crate::encoding::v2::keys::{GlobalKey, GlobalKind, RecordKind, ScopedKey};
use crate::encoding::v2::values::{
    decode_index_record, decode_metadata_value, decode_operation_record,
    decode_operation_record_with_compatibility, encode_index_record, encode_metadata_value,
    encode_operation_record,
};
use crate::error::{HelixDbError, Result};
use crate::execution_control;
use crate::transaction::{CommitDurability, Mutation};

mod failure;
#[cfg(test)]
pub(crate) mod step_pause;

use super::failpoints::{self, IndexOutboxFailpoint};
use super::{
    dropped, BuildOperationOutcome, ClaimContinuation, ClaimSequence, DroppedGenerationRows,
    DroppedGenerationValue, IndexOperationBlocker, IndexOperationExecutionState,
    IndexOperationFamily, IndexOperationId, IndexOperationOutcome, IndexOperationProgress,
    IndexOperationPublicProgress, IndexOperationRecord, IndexOperationRevision,
    IndexOperationStage, IndexOperationStageMetrics, IndexOperationStatus, IndexRecordV2,
    IndexRevision, IndexStateTransition, IndexStateV2, IndexV2MetadataValue, OperationClaim,
    OperationQueuePointerValue, WriterEpoch,
};

/// Maximum scheduling delay used for one observation of a persisted deadline.
pub(crate) const MAX_OPERATION_BACKOFF_MILLIS: u64 = 30_000;
const BASE_OPERATION_BACKOFF_MILLIS: u64 = 1_000;

/// Checked bounded page size for fair global-pointer scans.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) struct OperationQueuePageSize(NonZeroUsize);

impl OperationQueuePageSize {
    /// Builds a non-zero page size.
    pub(crate) fn new(value: usize) -> Result<Self> {
        NonZeroUsize::new(value).map(Self).ok_or_else(|| {
            HelixDbError::InvariantViolation(
                "index operation queue page size must be non-zero".to_string(),
            )
        })
    }

    pub(crate) const fn get(self) -> usize {
        self.0.get()
    }
}

/// What a lifecycle request leaves to commit.
///
/// Dropping it writes nothing, so a request cancelled before
/// [`Self::commit`] leaves storage as it was. Once the commit starts, storage
/// may apply it even if its caller stops waiting.
pub(crate) enum LifecycleChange<T> {
    /// Storage already holds the requested state.
    Settled(T),
    /// The change is staged; `outcome` holds once `transaction` commits.
    Staged {
        /// Owns every row of the change.
        transaction: DbTransaction,
        /// What the request reports after the commit.
        outcome: T,
    },
}

impl<T> LifecycleChange<T> {
    /// Commits a staged change, returning once it is as durable as
    /// `durability` asks.
    pub(crate) async fn commit(self, durability: CommitDurability) -> Result<T> {
        match self {
            Self::Settled(outcome) => Ok(outcome),
            Self::Staged {
                transaction,
                outcome,
            } => {
                transaction
                    .commit_with_options(&durability.write_options())
                    .await
                    .map_err(HelixDbError::from_storage_commit)?;
                Ok(outcome)
            }
        }
    }
}

/// Exact canonical precondition for atomically beginning a later operation.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) enum ExpectedCanonicalRevision {
    /// No logical index owns this identity yet.
    Absent,
    /// The existing canonical row must have this revision.
    Exact(IndexRevision),
}

/// One bounded page and the cursor needed to continue its cyclic scan.
#[derive(Debug)]
pub(crate) struct OperationQueuePage {
    pub(crate) operation_ids: Vec<IndexOperationId>,
    pub(crate) resume_after: Option<IndexOperationId>,
    pub(crate) prefix_exhausted: bool,
}

/// Exact operation observation safe to pass to the claim repository method.
#[derive(Debug, Clone)]
pub(crate) struct EligibleOperation {
    pub(crate) scope: DataScope,
    pub(crate) record: IndexOperationRecord,
}

/// Result of resolving one global pointer without claiming it.
#[derive(Debug, Clone)]
pub(crate) enum OperationPointerObservation {
    /// Queued work or a claim owned by a fenced prior writer.
    Eligible(EligibleOperation),
    /// Work is queued but its bounded scheduling delay has not elapsed.
    Delayed {
        /// Monotonic sleep duration derived for this observation only.
        delay_millis: u64,
    },
    /// This writer already owns the claim; only supervised restart may replace it.
    ClaimedByCurrentWriter(EligibleOperation),
    /// The pointer disappeared or an orphan pointer was removed idempotently.
    StalePointerRemoved,
}

/// Proof that a supervisor joined the previous task in the same writer epoch.
///
/// Construction is private to the worker supervisor. Persisted data can never
/// manufacture this authority.
#[derive(Debug, Clone, Copy)]
pub(crate) struct SameEpochRecoveryProof {
    writer_epoch: WriterEpoch,
}

impl SameEpochRecoveryProof {
    pub(crate) const fn after_join(writer_epoch: WriterEpoch) -> Self {
        Self { writer_epoch }
    }
}

/// Repository authorization for replacing a durable claim.
#[derive(Debug, Clone, Copy)]
pub(crate) enum ClaimPermission {
    /// Queued work or a claim belonging to a fenced prior writer.
    Normal,
    /// Same-writer recovery after the prior task has been joined.
    SameEpochRecovery(SameEpochRecoveryProof),
}

/// Exact claimed operation returned after its claim transaction commits, or
/// after a step that kept its claim committed.
#[derive(Debug, Clone)]
pub(crate) struct ClaimedOperation {
    pub(crate) scope: DataScope,
    pub(crate) record: IndexOperationRecord,
}

/// Closed family-driver result for one bounded claimed step.
#[derive(Debug, Clone)]
pub(crate) enum IndexOperationStepResult {
    /// Physical work and the supplied next checkpoint commit together,
    /// without waiting for the WAL upload (see [`execute_claimed_step_with_evidence`]).
    Progressed(IndexOperationProgress),
    /// No physical work commits; the exact checkpoint is durably backed off.
    TransientFailure,
    /// No further automatic retry is legal until an explicit retry/abort.
    ///
    /// The step's transaction commits the blocker beside the operation's
    /// unchanged checkpoint, so anything the driver staged commits too and a
    /// retry rescans it: a driver stages before blocking only work that a
    /// rescan from that checkpoint reconciles. The commit is durable.
    Blocked(IndexOperationBlocker),
    /// The canonical lifecycle state and terminal operation commit together,
    /// durably.
    Completed(IndexOperationOutcome),
    /// The cleanup `ends` as [`Self::Completed`] does, and the same commit
    /// stores the generation's dropped-generation entry for `rows`: what is
    /// left of the generation is for compactions to discard (see
    /// [`dropped`]).
    ///
    /// This is the only way an entry is written, and the function that
    /// commits it, [`execute_claimed_step_with_evidence`], is the one that
    /// tells the writer's registry: no path that ends a drop can store an
    /// entry and leave the registry untold.
    LeftToCompactions {
        ends: CleanupEnd,
        rows: DroppedGenerationRows,
    },
}

/// Which operation a cleanup that leaves its rows to compactions ends.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) enum CleanupEnd {
    /// The drop of an index.
    Drop,
    /// The abort of a build.
    BuildAbort,
}

impl CleanupEnd {
    /// Every end a cleanup has.
    #[cfg(test)]
    pub(crate) const ALL: [Self; 2] = [Self::Drop, Self::BuildAbort];

    /// The end of a cleanup that runs for a drop, or with `aborting` for the
    /// abort of a build, as the drivers' cleanup steps are told.
    pub(crate) const fn of(aborting: bool) -> Self {
        match aborting {
            true => Self::BuildAbort,
            false => Self::Drop,
        }
    }

    /// The outcome the operation completes with.
    pub(crate) const fn outcome(self) -> IndexOperationOutcome {
        match self {
            Self::Drop => IndexOperationOutcome::DropSucceeded,
            Self::BuildAbort => IndexOperationOutcome::Build(BuildOperationOutcome::Aborted),
        }
    }
}

/// Non-persisted vector planner/cache measurements from one bounded step.
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq)]
pub(crate) struct VectorPlanningUsage {
    pub(crate) planning_executions: u64,
    pub(crate) planned_writes: u64,
    pub(crate) replay_executions: u64,
    pub(crate) item_hits: u64,
    pub(crate) item_misses: u64,
    pub(crate) neighbor_hits: u64,
    pub(crate) neighbor_misses: u64,
    pub(crate) simhash_hits: u64,
    pub(crate) simhash_misses: u64,
    pub(crate) item_evictions: u64,
    pub(crate) neighbor_evictions: u64,
    pub(crate) simhash_evictions: u64,
    pub(crate) dirty_neighbor_flushes: u64,
    pub(crate) retained_payload_bytes: u64,
}

impl VectorPlanningUsage {
    fn saturating_add(self, other: Self) -> Self {
        Self {
            planning_executions: self
                .planning_executions
                .saturating_add(other.planning_executions),
            planned_writes: self.planned_writes.saturating_add(other.planned_writes),
            replay_executions: self
                .replay_executions
                .saturating_add(other.replay_executions),
            item_hits: self.item_hits.saturating_add(other.item_hits),
            item_misses: self.item_misses.saturating_add(other.item_misses),
            neighbor_hits: self.neighbor_hits.saturating_add(other.neighbor_hits),
            neighbor_misses: self.neighbor_misses.saturating_add(other.neighbor_misses),
            simhash_hits: self.simhash_hits.saturating_add(other.simhash_hits),
            simhash_misses: self.simhash_misses.saturating_add(other.simhash_misses),
            item_evictions: self.item_evictions.saturating_add(other.item_evictions),
            neighbor_evictions: self
                .neighbor_evictions
                .saturating_add(other.neighbor_evictions),
            simhash_evictions: self
                .simhash_evictions
                .saturating_add(other.simhash_evictions),
            dirty_neighbor_flushes: self
                .dirty_neighbor_flushes
                .saturating_add(other.dirty_neighbor_flushes),
            retained_payload_bytes: self
                .retained_payload_bytes
                .max(other.retained_payload_bytes),
        }
    }
}

/// Non-persisted resources consumed by one bounded family-driver step.
///
/// These measurements travel beside the durable result and are deliberately
/// absent from operation encoding. They let lifecycle tests and automatic
/// worker telemetry prove configured bounds without changing database bytes.
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq)]
pub(crate) struct StepResourceUsage {
    pub(crate) source_entities: u64,
    pub(crate) source_bytes_read: u64,
    pub(crate) input_bytes: u64,
    pub(crate) physical_operations: u64,
    pub(crate) output_bytes: u64,
    pub(crate) single_vector_output_bytes: u64,
    pub(crate) text_artifact_bytes: u64,
    pub(crate) text_upload_bytes: u64,
    pub(crate) compaction_fan_in: u64,
    pub(crate) compaction_input_bytes: u64,
    pub(crate) temporary_bytes: u64,
    pub(crate) manifest_page_bytes: u64,
    pub(crate) manifest_root_bytes: u64,
    pub(crate) vector_planning: VectorPlanningUsage,
}

impl StepResourceUsage {
    /// Adds independent measurements from repository and prepared-I/O work.
    pub(crate) fn saturating_add(self, other: Self) -> Self {
        Self {
            source_entities: self.source_entities.saturating_add(other.source_entities),
            source_bytes_read: self
                .source_bytes_read
                .saturating_add(other.source_bytes_read),
            input_bytes: self.input_bytes.saturating_add(other.input_bytes),
            physical_operations: self
                .physical_operations
                .saturating_add(other.physical_operations),
            output_bytes: self.output_bytes.saturating_add(other.output_bytes),
            single_vector_output_bytes: self
                .single_vector_output_bytes
                .max(other.single_vector_output_bytes),
            text_artifact_bytes: self
                .text_artifact_bytes
                .saturating_add(other.text_artifact_bytes),
            text_upload_bytes: self
                .text_upload_bytes
                .saturating_add(other.text_upload_bytes),
            compaction_fan_in: self
                .compaction_fan_in
                .saturating_add(other.compaction_fan_in),
            compaction_input_bytes: self
                .compaction_input_bytes
                .saturating_add(other.compaction_input_bytes),
            temporary_bytes: self.temporary_bytes.max(other.temporary_bytes),
            manifest_page_bytes: self
                .manifest_page_bytes
                .saturating_add(other.manifest_page_bytes),
            manifest_root_bytes: self
                .manifest_root_bytes
                .saturating_add(other.manifest_root_bytes),
            vector_planning: self.vector_planning.saturating_add(other.vector_planning),
        }
    }
}

/// Process-local driver state released only after its step transaction commits.
///
/// The outbox hands this value to [`IndexOperationDriver::after_commit`] only
/// when the repository transaction that staged the step committed. Every
/// failure, conflict, or transient release drops it with the step, so a driver
/// can never observe state derived from uncommitted writes.
#[allow(
    clippy::enum_variant_names,
    reason = "a variant names the family whose driver keeps the state, and only the vector driver keeps any so far"
)]
pub(crate) enum CommittedStepState {
    /// Vector planning cache that mirrors the physical rows this step commits.
    VectorBuild(Box<super::vector::OfferedVectorBuild>),
    /// Progress of an in-memory bulk vector graph that this step's commit
    /// makes true of the stored rows.
    VectorBulkBuild(super::vector::BulkBuildCommit),
    /// Where a vector cleanup resumes once the deletes this step staged are
    /// committed.
    VectorCleanup(super::vector::VectorCleanupResume),
}

impl core::fmt::Debug for CommittedStepState {
    fn fmt(&self, formatter: &mut core::fmt::Formatter<'_>) -> core::fmt::Result {
        match self {
            Self::VectorBuild(_) => formatter.write_str("CommittedStepState::VectorBuild"),
            Self::VectorBulkBuild(_) => formatter.write_str("CommittedStepState::VectorBulkBuild"),
            Self::VectorCleanup(_) => formatter.write_str("CommittedStepState::VectorCleanup"),
        }
    }
}

/// How the counters a progressed step stores follow the ones stored before
/// it.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) enum StepCounters {
    /// They continue the stored counters, and none is below its stored value:
    /// the step used the difference.
    Continued,
    /// The step begins the operation's counted work again, so its counters
    /// start from zero: the step used all they hold.
    Restarted,
}

/// One driver result plus disposable measurements from the same bounded turn.
#[derive(Debug)]
pub(crate) struct IndexOperationStepExecution {
    result: IndexOperationStepResult,
    resources: StepResourceUsage,
    counters: StepCounters,
    committed_state: Option<CommittedStepState>,
}

impl IndexOperationStepExecution {
    /// Wraps an ordinary repository result with no family-specific resources.
    pub(crate) const fn new(result: IndexOperationStepResult) -> Self {
        Self {
            result,
            resources: StepResourceUsage {
                source_entities: 0,
                source_bytes_read: 0,
                input_bytes: 0,
                physical_operations: 0,
                output_bytes: 0,
                single_vector_output_bytes: 0,
                text_artifact_bytes: 0,
                text_upload_bytes: 0,
                compaction_fan_in: 0,
                compaction_input_bytes: 0,
                temporary_bytes: 0,
                manifest_page_bytes: 0,
                manifest_root_bytes: 0,
                vector_planning: VectorPlanningUsage {
                    planning_executions: 0,
                    planned_writes: 0,
                    replay_executions: 0,
                    item_hits: 0,
                    item_misses: 0,
                    neighbor_hits: 0,
                    neighbor_misses: 0,
                    simhash_hits: 0,
                    simhash_misses: 0,
                    item_evictions: 0,
                    neighbor_evictions: 0,
                    simhash_evictions: 0,
                    dirty_neighbor_flushes: 0,
                    retained_payload_bytes: 0,
                },
            },
            counters: StepCounters::Continued,
            committed_state: None,
        }
    }

    /// Declares how the step's counters follow the stored ones. A step that
    /// stores counters below the stored ones without declaring them
    /// [`StepCounters::Restarted`] fails as corruption.
    pub(crate) const fn with_counters(mut self, counters: StepCounters) -> Self {
        self.counters = counters;
        self
    }

    /// Attaches family-specific measurements made while preparing the step.
    pub(crate) const fn with_resources(mut self, resources: StepResourceUsage) -> Self {
        self.resources = resources;
        self
    }

    /// Attaches driver state that becomes reusable only once this step commits.
    pub(crate) fn with_committed_state(mut self, state: Option<CommittedStepState>) -> Self {
        self.committed_state = state;
        self
    }

    /// Borrows the driver state released to `after_commit` on commit.
    #[cfg(test)]
    pub(crate) const fn committed_state(&self) -> Option<&CommittedStepState> {
        self.committed_state.as_ref()
    }

    /// Borrows the step result the repository would commit.
    #[cfg(test)]
    pub(crate) const fn result(&self) -> &IndexOperationStepResult {
        &self.result
    }
}

/// Family-specific physical work contract.
pub(crate) trait IndexOperationStepPermit: Send + Sync {}

impl<T: Send + Sync> IndexOperationStepPermit for T {}

/// What a driver's own [`IndexOperationDriver::prepare_step`] read before
/// the step's transaction opened, handed to [`IndexOperationDriver::step`]
/// for that step alone.
#[derive(Clone, Copy)]
pub(crate) enum DriverPreparation<'a> {
    /// Nothing: the step reads what it needs in its transaction.
    Nothing,
    /// What a vector step's preparation read.
    Vector(&'a super::vector::PreparedVectorStep),
}

/// Complete runtime preparation retained across one operation commit.
///
/// Ordinary family work carries only its execution permit. Text partition
/// construction instead carries a closed prepared upload value whose split was
/// built and uploaded before the repository transaction. Keeping this
/// distinction in an enum prevents a text upload from being mistaken for
/// ordinary work that does not require transactional attachment.
pub(crate) enum PreparedIndexOperationStep {
    DriverOwned {
        family: IndexOperationFamily,
        _permit: Box<dyn IndexOperationStepPermit>,
    },
    /// A vector step and what its preparation read, which its driver's
    /// [`IndexOperationDriver::step`] receives.
    Vector {
        _permit: Box<dyn IndexOperationStepPermit>,
        prepared: super::vector::PreparedVectorStep,
    },
    Secondary {
        _permit: Box<dyn IndexOperationStepPermit>,
        prepared: Box<super::secondary::PreparedSecondaryOperationStep>,
    },
    Text(Box<super::text::driver::PreparedTextOperationStep>),
}

impl PreparedIndexOperationStep {
    /// Wraps the existing permit-only family path.
    pub(crate) fn driver_owned(
        family: IndexOperationFamily,
        permit: Box<dyn IndexOperationStepPermit>,
    ) -> Self {
        Self::DriverOwned {
            family,
            _permit: permit,
        }
    }

    /// Retains what a vector step's preparation read through its transaction.
    pub(crate) fn vector(
        permit: Box<dyn IndexOperationStepPermit>,
        prepared: super::vector::PreparedVectorStep,
    ) -> Self {
        Self::Vector {
            _permit: permit,
            prepared,
        }
    }

    /// Wraps one prepared text operation step.
    pub(crate) fn text(step: super::text::driver::PreparedTextOperationStep) -> Self {
        Self::Text(Box::new(step))
    }

    /// Retains a bounded exact-key secondary batch through its transaction.
    pub(crate) fn secondary(
        permit: Box<dyn IndexOperationStepPermit>,
        step: super::secondary::PreparedSecondaryOperationStep,
    ) -> Self {
        Self::Secondary {
            _permit: permit,
            prepared: Box::new(step),
        }
    }

    /// Returns the only family authorized to consume this preparation.
    pub(crate) fn family(&self) -> IndexOperationFamily {
        match self {
            Self::DriverOwned { family, .. } => *family,
            Self::Vector { .. } => IndexOperationFamily::Vector,
            Self::Secondary { .. } => IndexOperationFamily::Secondary,
            Self::Text(_) => IndexOperationFamily::Text,
        }
    }

    /// Stages the prepared family step into the repository-owned transaction.
    pub(crate) async fn stage(
        &self,
        driver: &dyn IndexOperationDriver,
        db: &Db,
        transaction: &DbTransaction,
        scope: DataScope,
        operation: &IndexOperationRecord,
        limits: SearchIndexBatchLimits,
    ) -> Result<IndexOperationStepExecution> {
        match self {
            Self::DriverOwned { .. } => {
                driver
                    .step(
                        db,
                        transaction,
                        scope,
                        operation,
                        DriverPreparation::Nothing,
                        limits,
                    )
                    .await
            }
            Self::Vector { prepared, .. } => {
                driver
                    .step(
                        db,
                        transaction,
                        scope,
                        operation,
                        DriverPreparation::Vector(prepared),
                        limits,
                    )
                    .await
            }
            Self::Secondary { prepared, .. } => {
                prepared.stage(transaction, scope, operation, limits).await
            }
            Self::Text(step) => {
                let resources = step.resource_usage();
                Ok(IndexOperationStepExecution::new(
                    step.stage(db, transaction, scope, operation).await?,
                )
                .with_resources(resources))
            }
        }
    }

    /// Releases external preparation after proving no operation commit occurred.
    async fn discard(self) -> Result<()> {
        match self {
            Self::DriverOwned { .. } | Self::Vector { .. } | Self::Secondary { .. } => Ok(()),
            Self::Text(step) => (*step).discard().await,
        }
    }

    /// Performs post-commit external work once the step's commit is applied.
    ///
    /// A progressed step's commit is not yet durable here, so this work must
    /// stay sound if a crash loses that commit.
    async fn after_commit(
        self,
        commit_seq: Option<u64>,
        next_revision: Option<IndexOperationRevision>,
    ) {
        if let Self::Text(step) = self {
            (*step).after_commit(commit_seq, next_revision).await;
        }
    }
}

/// Family-specific physical work contract.
#[async_trait]
pub(crate) trait IndexOperationDriver: Send + Sync {
    /// Family this driver is authorized to mutate.
    fn family(&self) -> IndexOperationFamily;

    /// Acquires exclusive ownership of the operation's physical generation.
    ///
    /// The outbox holds it from before preparation through commit, so family
    /// steps (build, activation, abort, cleanup) and queued publication of the
    /// same generation never interleave. It is taken before any scope permit;
    /// holders of this permit never wait for another generation's. Families
    /// without queued publication use this unit default.
    async fn acquire_generation_ownership(
        &self,
        _scope: DataScope,
        _operation: &IndexOperationRecord,
    ) -> Box<dyn IndexOperationStepPermit> {
        Box::new(())
    }

    /// Acquires any family-owned coordination required before the step snapshot.
    ///
    /// The returned permit is retained through the repository transaction and
    /// commit. Drivers whose steps need no external coordination use the unit
    /// permit supplied by this default implementation.
    async fn acquire_step_permit(
        &self,
        _db: &Db,
        _scope: DataScope,
        _operation: &IndexOperationRecord,
    ) -> Result<Box<dyn IndexOperationStepPermit>> {
        Ok(Box::new(()))
    }

    /// Prepares work that must happen before the repository transaction opens.
    ///
    /// The default retains the existing coordination permit. Text overrides
    /// this for split construction and publication reservation while keeping
    /// all other stages on the ordinary path.
    async fn prepare_step(
        &self,
        db: &Db,
        scope: DataScope,
        operation: &IndexOperationRecord,
        _limits: SearchIndexBatchLimits,
    ) -> Result<PreparedIndexOperationStep> {
        let permit = self.acquire_step_permit(db, scope, operation).await?;
        Ok(PreparedIndexOperationStep::driver_owned(
            self.family(),
            permit,
        ))
    }

    /// Stages at most one bounded step into the repository-owned transaction.
    ///
    /// `preparation` is what this driver's [`Self::prepare_step`] read for
    /// this step, or [`DriverPreparation::Nothing`] for a step prepared with
    /// its permit alone.
    async fn step(
        &self,
        db: &Db,
        transaction: &DbTransaction,
        scope: DataScope,
        operation: &IndexOperationRecord,
        preparation: DriverPreparation<'_>,
        limits: SearchIndexBatchLimits,
    ) -> Result<IndexOperationStepExecution>;

    /// When the worker offers `operation` a step again at the latest, if a
    /// step now could only wait for something this process will signal.
    ///
    /// The step that parks an operation releases its claim with its own
    /// commit, so the family's lane goes to other operations, and the worker
    /// passes over a parked operation until the driver stops reporting it or
    /// the returned time passes. The driver wakes the worker when the wait
    /// ends. The default never parks.
    fn parked_until(&self, _operation: &IndexOperationRecord) -> Option<Instant> {
        None
    }

    /// Applies disposable runtime cleanup once the staged step committed.
    ///
    /// It runs after every progressed, blocked or completed step, including a
    /// driver failure recorded as a blocker; a progressed step's commit is
    /// applied but may not be durable yet. This hook must not write database
    /// state. Its default is intentionally a
    /// no-op; vector cleanup uses it to forget a process-local retirement fence
    /// only after the canonical `Dropped` transition has committed, and vector
    /// builds use it to retain planning state the committed step returned.
    /// `operation` is the claimed record the step started from.
    async fn after_commit(
        &self,
        _scope: DataScope,
        _index: &IndexRecordV2,
        _operation: &IndexOperationRecord,
        _committed: CommittedOperationStep,
        _state: Option<CommittedStepState>,
    ) {
    }
}

/// Durable outcome of dispatching one claimed family step.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) enum CommittedOperationStep {
    Progressed,
    TransientFailure,
    Blocked,
    Completed,
}

/// Non-persisted evidence for one committed or durably released operation step.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) struct CommittedOperationStepEvidence {
    pub(crate) outcome: CommittedOperationStep,
    pub(crate) before_stage: IndexOperationStage,
    pub(crate) after_stage: IndexOperationStage,
    pub(crate) resources: StepResourceUsage,
    pub(crate) elapsed_micros: u64,
}

const REMEMBERED_OPERATION_STAGE_REPORTS: usize = 128;

#[derive(Debug, Default)]
struct OperationStageReportEntry {
    stages: Vec<IndexOperationStageMetrics>,
    in_flight: Option<(IndexOperationStage, Instant)>,
}

/// Bounded process-local accumulator of non-overlapping per-stage durations and
/// byte counters for operations executed by this writer process.
#[derive(Debug, Default)]
pub(crate) struct OperationStageReports {
    entries: parking_lot::Mutex<VecDeque<(IndexOperationId, OperationStageReportEntry)>>,
}

impl OperationStageReports {
    pub(crate) fn begin_step(&self, operation_id: IndexOperationId, stage: IndexOperationStage) {
        let mut entries = self.entries.lock();
        let entry = Self::entry_mut(&mut entries, operation_id);
        entry.in_flight = Some((stage, Instant::now()));
    }

    pub(crate) fn cancel_step(&self, operation_id: IndexOperationId) {
        let mut entries = self.entries.lock();
        if let Some((_, entry)) = entries.iter_mut().find(|(id, _)| *id == operation_id) {
            entry.in_flight = None;
        }
    }

    pub(crate) fn observe_step(
        &self,
        operation_id: IndexOperationId,
        evidence: CommittedOperationStepEvidence,
    ) {
        let mut entries = self.entries.lock();
        let entry = Self::entry_mut(&mut entries, operation_id);
        entry.in_flight = None;
        let metrics = Self::stage_mut(&mut entry.stages, evidence.before_stage);
        metrics.steps = metrics.steps.saturating_add(1);
        metrics.duration_micros = metrics
            .duration_micros
            .saturating_add(evidence.elapsed_micros);
        metrics.source_bytes_read = metrics
            .source_bytes_read
            .saturating_add(evidence.resources.source_bytes_read);
        metrics.input_bytes = metrics
            .input_bytes
            .saturating_add(evidence.resources.input_bytes);
        metrics.output_operations = metrics
            .output_operations
            .saturating_add(evidence.resources.physical_operations);
        metrics.output_bytes = metrics
            .output_bytes
            .saturating_add(evidence.resources.output_bytes);
        metrics.upload_bytes = metrics
            .upload_bytes
            .saturating_add(evidence.resources.text_upload_bytes);
    }

    pub(crate) fn observe_slice_flush(
        &self,
        operation_id: IndexOperationId,
        stage: IndexOperationStage,
        elapsed_micros: u64,
    ) {
        let mut entries = self.entries.lock();
        let entry = Self::entry_mut(&mut entries, operation_id);
        let metrics = Self::stage_mut(&mut entry.stages, stage);
        metrics.duration_micros = metrics.duration_micros.saturating_add(elapsed_micros);
    }

    pub(crate) fn snapshot(
        &self,
        operation_id: IndexOperationId,
    ) -> Option<Vec<IndexOperationStageMetrics>> {
        let entries = self.entries.lock();
        let (_, entry) = entries.iter().find(|(id, _)| *id == operation_id)?;
        let mut stages = entry.stages.clone();
        if let Some((stage, started)) = entry.in_flight {
            let live_micros = u64::try_from(started.elapsed().as_micros()).unwrap_or(u64::MAX);
            let metrics = Self::stage_mut(&mut stages, stage);
            metrics.steps = metrics.steps.saturating_add(1);
            metrics.duration_micros = metrics.duration_micros.saturating_add(live_micros);
        }
        (!stages.is_empty()).then_some(stages)
    }

    pub(crate) fn log_terminal(
        &self,
        operation: &IndexOperationRecord,
        outcome: CommittedOperationStep,
    ) {
        let Some(stages) = self.snapshot(operation.operation_id()) else {
            return;
        };
        let total_duration_micros = stages
            .iter()
            .fold(0_u64, |acc, s| acc.saturating_add(s.duration_micros));
        let total_source_bytes_read = stages
            .iter()
            .fold(0_u64, |acc, s| acc.saturating_add(s.source_bytes_read));
        let total_output_bytes = stages
            .iter()
            .fold(0_u64, |acc, s| acc.saturating_add(s.output_bytes));
        let total_upload_bytes = stages
            .iter()
            .fold(0_u64, |acc, s| acc.saturating_add(s.upload_bytes));
        let breakdown = stages
            .iter()
            .map(|s| {
                format!(
                    "{:?}:steps={},dur_us={},src_b={},in_b={},out_ops={},out_b={},up_b={}",
                    s.stage,
                    s.steps,
                    s.duration_micros,
                    s.source_bytes_read,
                    s.input_bytes,
                    s.output_operations,
                    s.output_bytes,
                    s.upload_bytes
                )
            })
            .collect::<Vec<_>>()
            .join(" ");
        tracing::info!(
            operation_id = %operation.operation_id().as_uuid(),
            index_id = operation.index_id().get(),
            generation = operation.generation().get(),
            family = ?operation.family(),
            ?outcome,
            total_duration_micros,
            total_source_bytes_read,
            total_output_bytes,
            total_upload_bytes,
            stage_breakdown = %breakdown,
            "index operation stage metrics summary"
        );
    }

    fn entry_mut(
        entries: &mut VecDeque<(IndexOperationId, OperationStageReportEntry)>,
        operation_id: IndexOperationId,
    ) -> &mut OperationStageReportEntry {
        if let Some(position) = entries.iter().position(|(id, _)| *id == operation_id) {
            return &mut entries[position].1;
        }
        if entries.len() == REMEMBERED_OPERATION_STAGE_REPORTS {
            entries.pop_front();
        }
        entries.push_back((operation_id, OperationStageReportEntry::default()));
        &mut entries
            .back_mut()
            .expect("pushed operation stage report exists")
            .1
    }

    fn stage_mut(
        stages: &mut Vec<IndexOperationStageMetrics>,
        stage: IndexOperationStage,
    ) -> &mut IndexOperationStageMetrics {
        if let Some(position) = stages.iter().position(|entry| entry.stage == stage) {
            return &mut stages[position];
        }
        stages.push(IndexOperationStageMetrics {
            stage,
            steps: 0,
            duration_micros: 0,
            source_bytes_read: 0,
            input_bytes: 0,
            output_operations: 0,
            output_bytes: 0,
            upload_bytes: 0,
        });
        stages
            .last_mut()
            .expect("pushed stage metrics entry exists")
    }
}

/// One executed step and the claim it left for its worker.
#[derive(Debug)]
pub(crate) struct ExecutedOperationStep {
    pub(crate) evidence: CommittedOperationStepEvidence,
    /// The committed record, still claimed, when the step ran with
    /// [`ClaimContinuation::Retain`] and progressed. Its holder runs the next
    /// step from it without claiming again. `None` after every other step.
    pub(crate) retained: Option<ClaimedOperation>,
}

impl ExecutedOperationStep {
    /// A step that left no claim behind for its worker.
    const fn released(evidence: CommittedOperationStepEvidence) -> Self {
        Self {
            evidence,
            retained: None,
        }
    }
}

struct StagedOperationStep {
    transaction: DbTransaction,
    index: IndexRecordV2,
    operation: IndexOperationRecord,
    /// The next record when it keeps the step's claim.
    retained: Option<IndexOperationRecord>,
    next_revision: Option<IndexOperationRevision>,
    committed: CommittedOperationStep,
    before_stage: IndexOperationStage,
    after_stage: IndexOperationStage,
    resources: StepResourceUsage,
    committed_state: Option<CommittedStepState>,
}

/// Atomically stores the next canonical state, operation, and runnable pointer.
///
/// Starting a later operation deletes the exact prior terminal operation in
/// the same transaction, retaining at most one operation per logical index.
#[cfg(test)]
pub(crate) async fn enqueue_operation(
    db: &Db,
    scope: DataScope,
    expected: ExpectedCanonicalRevision,
    next_index: &IndexRecordV2,
    operation: &IndexOperationRecord,
) -> Result<()> {
    let transaction = db.begin(IsolationLevel::SerializableSnapshot)?;
    stage_operation(&transaction, scope, expected, next_index, operation).await?;
    transaction.commit().await?;
    Ok(())
}

/// Stages a new operation into a caller-owned serializable transaction.
///
/// ID watermark allocation and duplicate classification can therefore commit
/// atomically with the canonical record, operation, and runnable pointer.
pub(super) async fn stage_operation(
    transaction: &DbTransaction,
    scope: DataScope,
    expected: ExpectedCanonicalRevision,
    next_index: &IndexRecordV2,
    operation: &IndexOperationRecord,
) -> Result<()> {
    if !matches!(
        operation.execution_state(),
        IndexOperationExecutionState::Queued {
            not_before_unix_millis: None
        }
    ) || operation.attempt() != 0
        || operation.operation_revision() != IndexOperationRevision::initial()
    {
        return Err(corruption(
            "new index operation must begin at queued revision one with attempt zero",
        ));
    }

    let pointer = pointer_for(scope, operation);
    validate_link(scope, next_index, operation, Some(&pointer))?;
    let index_key = scoped_index_key(scope, next_index);
    let current_value = transaction.get(&index_key).await?;
    let previous_operation = match (expected, current_value) {
        (ExpectedCanonicalRevision::Absent, None) => None,
        (ExpectedCanonicalRevision::Absent, Some(_)) => {
            return Err(corruption("canonical index unexpectedly exists"));
        }
        (ExpectedCanonicalRevision::Exact(_), None) => {
            return Err(corruption("expected canonical index is missing"));
        }
        (ExpectedCanonicalRevision::Exact(expected_revision), Some(value)) => {
            let current = decode_index_record(&value)?;
            if current.revision() != expected_revision {
                return Err(corruption("canonical index revision changed"));
            }
            if current.identity() != next_index.identity()
                || current.index_id() != next_index.index_id()
            {
                return Err(corruption(
                    "later operation does not preserve canonical index identity",
                ));
            }
            if next_index.revision() != current.revision().checked_next()? {
                return Err(corruption(
                    "later operation must checked-increment the canonical revision",
                ));
            }
            let previous_id = terminal_operation_id(current.state()).ok_or_else(|| {
                corruption("a later operation may replace only a terminal retained operation")
            })?;
            let previous_key = scoped_operation_key(scope, previous_id);
            let Some(previous_value) = transaction.get(&previous_key).await? else {
                return Err(corruption("prior terminal operation is missing"));
            };
            let previous = decode_operation_record(&previous_value)?;
            validate_link(scope, &current, &previous, None)?;
            Some(previous_key)
        }
    };
    if matches!(expected, ExpectedCanonicalRevision::Absent)
        && next_index.revision() != IndexRevision::initial()
    {
        return Err(corruption("new canonical index must begin at revision one"));
    }

    if let Some(previous_operation) = previous_operation {
        transaction.delete(previous_operation)?;
    }
    Mutation::put(transaction, index_key, encode_index_record(next_index))?;
    Mutation::put(
        transaction,
        scoped_operation_key(scope, operation.operation_id()),
        encode_operation_record(operation),
    )?;
    Mutation::put(
        transaction,
        global_operation_key(operation.operation_id()),
        encode_metadata_value(&IndexV2MetadataValue::OperationQueuePointer(pointer)),
    )?;
    Ok(())
}

/// Reads at most one bounded lexicographic page after the supplied cursor.
pub(crate) async fn scan_operation_queue_page(
    db: &Db,
    resume_after: Option<IndexOperationId>,
    page_size: OperationQueuePageSize,
) -> Result<OperationQueuePage> {
    let prefix = GlobalKey::logical_prefix(GlobalKind::OperationPointer);
    let start = resume_after.map_or(Bound::Unbounded, |operation_id| {
        Bound::Excluded(Bytes::copy_from_slice(operation_id.as_bytes()))
    });
    let mut rows = db
        .scan_prefix(&prefix, (start, Bound::<Bytes>::Unbounded))
        .await?;
    let mut operation_ids = Vec::with_capacity(page_size.get());
    while operation_ids.len() < page_size.get() {
        let Some(row) = rows.next().await? else {
            break;
        };
        let GlobalKey::OperationPointer(operation_id) = GlobalKey::parse_from_slice(&row.key)?
        else {
            return Err(corruption(
                "operation-pointer prefix yielded a different global key",
            ));
        };
        operation_ids.push(operation_id);
    }
    let prefix_exhausted = operation_ids.len() < page_size.get();
    let resume_after = operation_ids.last().copied();
    Ok(OperationQueuePage {
        operation_ids,
        resume_after,
        prefix_exhausted,
    })
}

/// Resolves one exact global pointer to its validated scoped operation.
pub(crate) async fn read_queued_operation(
    db: &Db,
    operation_id: IndexOperationId,
) -> Result<Option<(DataScope, IndexOperationRecord)>> {
    let pointer_key = global_operation_key(operation_id);
    let Some(pointer_value) = db.get(pointer_key).await? else {
        return Ok(None);
    };
    let pointer = decode_pointer(&pointer_value)?;
    let transaction = db.begin(IsolationLevel::Snapshot)?;
    let Some((_index, operation, _pointer)) =
        load_exact_link(&transaction, pointer.scope, operation_id).await?
    else {
        return Ok(None);
    };
    Ok(Some((pointer.scope, operation)))
}

/// Completes a bounded-page integrity pass over every global operation pointer.
///
/// Writer open runs this after SlateDB fencing and before returning a public
/// handle. Valid tenant work is discovered without a tenant registry; orphan
/// pointers are removed, while any present-but-disagreeing authoritative rows
/// fail the open.
pub(crate) async fn reconcile_operation_queue(db: &Db) -> Result<()> {
    let page_size = OperationQueuePageSize::new(64)?;
    let writer_epoch = WriterEpoch::new_v4();
    let mut resume_after = None;
    loop {
        let page = scan_operation_queue_page(db, resume_after, page_size).await?;
        for operation_id in page.operation_ids {
            let _ = observe_operation_pointer(db, operation_id, writer_epoch, 0).await?;
        }
        if page.prefix_exhausted {
            return Ok(());
        }
        let Some(next) = page.resume_after else {
            return Err(corruption(
                "non-exhausted operation reconciliation page has no cursor",
            ));
        };
        resume_after = Some(next);
    }
}

/// Requeues obsolete reader-coordination blockers within one exact data scope.
///
/// Startup reads at most one bounded page before releasing the scan view.
/// Every matching operation is repaired in its own serializable transaction.
/// A crash can therefore only leave a prefix of operations repaired; replay
/// skips current records and converges.
pub(crate) async fn reconcile_legacy_reader_coordination_operations(
    db: &Db,
    scope: DataScope,
) -> Result<u64> {
    const RECONCILIATION_PAGE_SIZE: usize = 64;
    let prefix =
        ManagedIndexKey::data_prefix(scope, ScopedKey::logical_prefix(RecordKind::Operation));
    let mut repaired = 0_u64;
    let mut resume_after = None;
    loop {
        let start = resume_after.map_or(Bound::Unbounded, |operation_id: IndexOperationId| {
            Bound::Excluded(Bytes::copy_from_slice(operation_id.as_bytes()))
        });
        let mut rows = db
            .scan_prefix(&prefix, (start, Bound::<Bytes>::Unbounded))
            .await?;
        let mut operation_ids = Vec::with_capacity(RECONCILIATION_PAGE_SIZE);
        while operation_ids.len() < RECONCILIATION_PAGE_SIZE {
            let Some(row) = rows.next().await? else {
                break;
            };
            let ManagedIndexKey::Data {
                scope: row_scope,
                kind: ScopedKey::Operation(operation_key),
            } = ManagedIndexKey::parse_from_slice(scope, &row.key)?
            else {
                return Err(corruption(
                    "operation-prefix scan returned another typed key",
                ));
            };
            if row_scope != scope {
                return Err(corruption("operation-prefix scan changed data scope"));
            }
            operation_ids.push(operation_key.operation_id);
        }
        let prefix_exhausted = operation_ids.len() < RECONCILIATION_PAGE_SIZE;
        if operation_ids.is_empty() {
            return Ok(repaired);
        }
        resume_after = operation_ids.last().copied();
        drop(rows);

        for operation_id in operation_ids {
            let operation_key = scoped_operation_key(scope, operation_id);
            loop {
                let transaction = db.begin(IsolationLevel::SerializableSnapshot)?;
                let Some(value) = transaction.get(&operation_key).await? else {
                    break;
                };
                let (operation, has_legacy_reader_coordination_blocker) =
                    decode_operation_record_with_compatibility(&value)?;
                if !has_legacy_reader_coordination_blocker {
                    break;
                }
                let IndexOperationExecutionState::Blocked(_) = operation.execution_state() else {
                    return Err(corruption(
                        "legacy reader blocker decoded outside Blocked execution state",
                    ));
                };
                if operation.operation_id() != operation_id {
                    return Err(corruption(
                        "operation key disagrees with legacy blocked operation",
                    ));
                }
                let index_key = scoped_index_key_for_identity(scope, operation.identity());
                let Some(index_value) = transaction.get(&index_key).await? else {
                    return Err(corruption(
                        "legacy reader-blocked operation has no canonical index",
                    ));
                };
                let index = decode_index_record(&index_value)?;
                validate_link(scope, &index, &operation, None)?;
                let next = operation.retry().map_err(operation_model_error)?;
                let pointer = pointer_for(scope, &next);
                validate_link(scope, &index, &next, Some(&pointer))?;
                Mutation::put(
                    &transaction,
                    operation_key.clone(),
                    encode_operation_record(&next),
                )?;
                Mutation::put(
                    &transaction,
                    global_operation_key(next.operation_id()),
                    encode_metadata_value(&IndexV2MetadataValue::OperationQueuePointer(pointer)),
                )?;
                match transaction.commit().await {
                    Ok(_) => {
                        repaired = repaired.checked_add(1).ok_or_else(|| {
                            corruption("legacy reader-blocker repair count overflowed")
                        })?;
                        break;
                    }
                    Err(error) if error.kind() == slatedb::ErrorKind::Transaction => continue,
                    Err(error) => return Err(error.into()),
                }
            }
        }
        if prefix_exhausted {
            return Ok(repaired);
        }
    }
}

/// Resolves and cross-validates one pointer, cleaning an orphan idempotently.
pub(crate) async fn observe_operation_pointer(
    db: &Db,
    operation_id: IndexOperationId,
    writer_epoch: WriterEpoch,
    now_unix_millis: u64,
) -> Result<OperationPointerObservation> {
    let transaction = db.begin(IsolationLevel::SerializableSnapshot)?;
    let pointer_key = global_operation_key(operation_id);
    let Some(pointer_value) = transaction.get(&pointer_key).await? else {
        return Ok(OperationPointerObservation::StalePointerRemoved);
    };
    let pointer = decode_pointer(&pointer_value)?;
    let operation_key = scoped_operation_key(pointer.scope, operation_id);
    let Some(operation_value) = transaction.get(&operation_key).await? else {
        transaction.delete(pointer_key)?;
        transaction.commit().await?;
        return Ok(OperationPointerObservation::StalePointerRemoved);
    };
    let operation = decode_operation_record(&operation_value)?;
    #[cfg(test)]
    crate::migrations::observe_legacy_text_migration_operation(&operation)?;
    let index_key = scoped_index_key_for_identity(pointer.scope, operation.identity());
    let Some(index_value) = transaction.get(index_key).await? else {
        return Err(corruption(
            "operation pointer resolves to an operation without a canonical index",
        ));
    };
    let index = decode_index_record(&index_value)?;
    validate_link(pointer.scope, &index, &operation, Some(&pointer))?;

    let eligible = EligibleOperation {
        scope: pointer.scope,
        record: operation.clone(),
    };
    match operation.execution_state() {
        IndexOperationExecutionState::Queued { .. } => {
            let schedule = operation
                .queue_schedule()
                .expect("validated queued operation has one schedule");
            if schedule.is_eligible_for(writer_epoch, now_unix_millis) {
                Ok(OperationPointerObservation::Eligible(eligible))
            } else {
                Ok(OperationPointerObservation::Delayed {
                    delay_millis: observed_delay(
                        now_unix_millis,
                        schedule
                            .not_before_unix_millis()
                            .expect("an ineligible queue schedule has one deadline"),
                    ),
                })
            }
        }
        IndexOperationExecutionState::Claimed(claim) if claim.writer_epoch == writer_epoch => Ok(
            OperationPointerObservation::ClaimedByCurrentWriter(eligible),
        ),
        IndexOperationExecutionState::Claimed(_) => {
            Ok(OperationPointerObservation::Eligible(eligible))
        }
        IndexOperationExecutionState::Blocked(_) | IndexOperationExecutionState::Completed(_) => {
            Err(corruption(
                "blocked or completed operation retained a runnable pointer",
            ))
        }
    }
}

/// Claims one exact observed operation or reports that another delivery won.
pub(crate) async fn claim_operation(
    db: &Db,
    eligible: &EligibleOperation,
    writer_epoch: WriterEpoch,
    sequence: ClaimSequence,
    now_unix_millis: u64,
    permission: ClaimPermission,
) -> Result<Option<ClaimedOperation>> {
    failpoints::trip(IndexOutboxFailpoint::ClaimBefore)?;
    let transaction = db.begin(IsolationLevel::SerializableSnapshot)?;
    let pointer_key = global_operation_key(eligible.record.operation_id());
    let Some(pointer_value) = transaction.get(&pointer_key).await? else {
        return Ok(None);
    };
    let pointer = decode_pointer(&pointer_value)?;
    if pointer.scope != eligible.scope
        || pointer.record_revision != eligible.record.operation_revision()
    {
        return Ok(None);
    }
    let operation_key = scoped_operation_key(pointer.scope, eligible.record.operation_id());
    let Some(operation_value) = transaction.get(&operation_key).await? else {
        transaction.delete(pointer_key)?;
        transaction.commit().await?;
        return Ok(None);
    };
    let operation = decode_operation_record(&operation_value)?;
    if operation.operation_revision() != eligible.record.operation_revision() {
        return Ok(None);
    }
    let authorized = match (operation.execution_state(), permission) {
        (IndexOperationExecutionState::Queued { .. }, ClaimPermission::Normal) => operation
            .queue_schedule()
            .is_some_and(|schedule| schedule.is_eligible_for(writer_epoch, now_unix_millis)),
        (IndexOperationExecutionState::Claimed(claim), ClaimPermission::Normal) => {
            claim.writer_epoch != writer_epoch
        }
        (
            IndexOperationExecutionState::Claimed(claim),
            ClaimPermission::SameEpochRecovery(proof),
        ) => claim.writer_epoch == writer_epoch && proof.writer_epoch == writer_epoch,
        (
            IndexOperationExecutionState::Queued { .. },
            ClaimPermission::SameEpochRecovery(proof),
        ) => {
            proof.writer_epoch == writer_epoch
                && operation
                    .queue_schedule()
                    .is_some_and(|schedule| schedule.is_eligible_for(writer_epoch, now_unix_millis))
        }
        (IndexOperationExecutionState::Blocked(_), _)
        | (IndexOperationExecutionState::Completed(_), _) => false,
    };
    if !authorized {
        return Ok(None);
    }

    let index_key = scoped_index_key_for_identity(pointer.scope, operation.identity());
    let Some(index_value) = transaction.get(index_key).await? else {
        return Err(corruption("claim operation has no canonical index"));
    };
    let index = decode_index_record(&index_value)?;
    validate_link(pointer.scope, &index, &operation, Some(&pointer))?;
    let claimed = operation
        .claim(OperationClaim {
            writer_epoch,
            sequence,
        })
        .map_err(operation_model_error)?;
    let next_pointer = pointer_for(pointer.scope, &claimed);
    validate_link(pointer.scope, &index, &claimed, Some(&next_pointer))?;
    Mutation::put(
        &transaction,
        operation_key,
        encode_operation_record(&claimed),
    )?;
    Mutation::put(
        &transaction,
        pointer_key,
        encode_metadata_value(&IndexV2MetadataValue::OperationQueuePointer(next_pointer)),
    )?;
    // A claim settles nothing: the WAL uploads in sequence order, so a crash
    // that loses it loses every step that ran under it too, and the operation
    // is claimed again from its last durable record.
    transaction
        .commit_with_options(&CommitDurability::Applied.write_options())
        .await?;
    failpoints::trip(IndexOutboxFailpoint::ClaimAfter)?;
    Ok(Some(ClaimedOperation {
        scope: pointer.scope,
        record: claimed,
    }))
}

/// Runs one claimed physical step and commits its checkpoint atomically.
#[cfg_attr(
    feature = "index-lifecycle-testing",
    allow(
        dead_code,
        reason = "feature builds use the evidence-returning wrapper in automatic and explicit harnesses"
    )
)]
#[cfg(test)]
pub(crate) async fn execute_claimed_step(
    db: &Db,
    claimed: &ClaimedOperation,
    driver: &dyn IndexOperationDriver,
    limits: SearchIndexBatchLimits,
    now_unix_millis: u64,
) -> Result<CommittedOperationStep> {
    Ok(execute_claimed_step_with_evidence(
        db,
        claimed,
        driver,
        limits,
        now_unix_millis,
        ClaimContinuation::Release,
        // A fixture that steps by hand has no retirer to tell.
        &dropped::Registry::default(),
    )
    .await?
    .evidence
    .outcome)
}

/// Runs one claimed step and returns disposable resource and stage evidence.
///
/// # Durability
///
/// A progressed step commits without waiting for the WAL upload. Its
/// physical writes and checkpoint commit in one transaction, and the WAL
/// uploads in sequence order, so a crash loses a suffix of steps whole, and
/// the operation resumes from its last durable checkpoint and redoes them.
/// Any later durable commit, such as a user write or this operation's own
/// blocker or completion, makes every earlier step durable first. Blocked and
/// completed steps decide the operation's fate, so they wait for the upload:
/// an activation is never acknowledged before it is durable. They force that
/// upload instead of waiting for the next WAL flush tick, because a gated
/// step holds its permit until then.
///
/// # Claims
///
/// With [`ClaimContinuation::Retain`], a progressed step keeps its claim and
/// returns the committed record as [`ExecutedOperationStep::retained`], so the
/// worker runs the next step without a claim transaction. Every step,
/// including a retained one, first rereads the operation in its own
/// serializable transaction and runs only while the persisted record is the
/// exact claimed revision. An abort, a retry, or another writer's claim
/// advances the revision, so the holder's next step finds it superseded,
/// commits nothing, and reports a transient failure.
pub(crate) async fn execute_claimed_step_with_evidence(
    db: &Db,
    claimed: &ClaimedOperation,
    driver: &dyn IndexOperationDriver,
    limits: SearchIndexBatchLimits,
    now_unix_millis: u64,
    claim: ClaimContinuation,
    dropped: &dropped::Registry,
) -> Result<ExecutedOperationStep> {
    let started = Instant::now();
    if driver.family() != claimed.record.family() {
        return Err(corruption(
            "family capability selected a driver for a different operation family",
        ));
    }

    let _ownership = driver
        .acquire_generation_ownership(claimed.scope, &claimed.record)
        .await;
    // A retained claim reaches its next step without a claim transaction,
    // so an abort, a retry or another writer's claim that landed during its
    // slice is caught here, before a preparation that may scan the whole
    // generation or fence writers. The step transaction below still checks
    // the exact revision; this read only skips work that cannot commit.
    let current = db
        .get(scoped_operation_key(
            claimed.scope,
            claimed.record.operation_id(),
        ))
        .await?
        .map(|value| decode_operation_record(&value))
        .transpose()?;
    if current
        .is_some_and(|current| current.operation_revision() != claimed.record.operation_revision())
    {
        let stage = IndexOperationStatus::from_record(&claimed.record)
            .common()
            .stage;
        return Ok(ExecutedOperationStep::released(
            CommittedOperationStepEvidence {
                outcome: CommittedOperationStep::TransientFailure,
                before_stage: stage,
                after_stage: stage,
                resources: StepResourceUsage::default(),
                elapsed_micros: elapsed_micros(started),
            },
        ));
    }
    let prepared = match driver
        .prepare_step(db, claimed.scope, &claimed.record, limits)
        .await
    {
        Ok(prepared) => prepared,
        Err(error) => {
            return record_driver_failure(db, claimed, driver, error, now_unix_millis, started)
                .await
                .map(ExecutedOperationStep::released);
        }
    };
    if prepared.family() != driver.family() {
        prepared.discard().await?;
        return Err(corruption(
            "family driver prepared work for a different operation family",
        ));
    }

    let mut driver_failed = false;
    let staged: Result<Option<StagedOperationStep>> = async {
        let transaction = db.begin(IsolationLevel::SerializableSnapshot)?;
        failpoints::trip(IndexOutboxFailpoint::BatchReadBefore)?;
        let Some((index, operation, _pointer)) =
            load_exact_link(&transaction, claimed.scope, claimed.record.operation_id()).await?
        else {
            return Err(corruption("claimed operation disappeared before dispatch"));
        };
        if operation.operation_revision() != claimed.record.operation_revision() {
            // An abort, a retry, or another writer's claim superseded this
            // claim after it was taken: nothing runs, and the transient
            // release below finds the newer revision and writes nothing.
            return Ok(None);
        }
        if operation.execution_state() != claimed.record.execution_state() {
            return Err(corruption(
                "one operation revision holds two execution states",
            ));
        }
        failpoints::trip(IndexOutboxFailpoint::BatchReadAfter)?;
        failpoints::trip(IndexOutboxFailpoint::PhysicalStagingBefore)?;
        let step = prepared
            .stage(driver, db, &transaction, claimed.scope, &operation, limits)
            .await;
        failpoints::trip(IndexOutboxFailpoint::PhysicalStagingAfter)?;
        #[cfg(test)]
        step_pause::hold(db, &operation).await;
        // An error can follow staged physical writes. Drop this transaction before
        // recording a blocker or releasing the claim; never commit a partial step.
        let execution = step.inspect_err(|_| {
            driver_failed = true;
        })?;
        let IndexOperationStepExecution {
            result: step,
            resources,
            counters,
            committed_state,
        } = execution;
        // A step that leaves rows to compactions completes as any other
        // does; its commit also stores the generation's entry.
        let (step, left) = match step {
            IndexOperationStepResult::TransientFailure => return Ok(None),
            IndexOperationStepResult::LeftToCompactions { ends, rows } => (
                IndexOperationStepResult::Completed(ends.outcome()),
                Some(rows),
            ),
            step @ (IndexOperationStepResult::Progressed(_)
            | IndexOperationStepResult::Blocked(_)
            | IndexOperationStepResult::Completed(_)) => (step, None),
        };

        failpoints::trip(IndexOutboxFailpoint::CheckpointStagingBefore)?;
        // A step that parked its operation releases the claim with its own
        // commit: the next step could only wait.
        let claim = match parked(driver, &operation) {
            Some(_) => ClaimContinuation::Release,
            None => claim,
        };
        let operation_key = scoped_operation_key(claimed.scope, operation.operation_id());
        let pointer_key = global_operation_key(operation.operation_id());
        let before_status = IndexOperationStatus::from_record(&operation);
        let before_stage = before_status.common().stage;
        let (committed, after_stage, counter_resources, retained, next_revision) = match step {
            IndexOperationStepResult::Progressed(progress) => {
                let next = operation
                    .progressed(progress, claim)
                    .map_err(operation_model_error)?;
                let next_pointer = pointer_for(claimed.scope, &next);
                validate_link(claimed.scope, &index, &next, Some(&next_pointer))?;
                Mutation::put(&transaction, operation_key, encode_operation_record(&next))?;
                Mutation::put(
                    &transaction,
                    pointer_key,
                    encode_metadata_value(&IndexV2MetadataValue::OperationQueuePointer(
                        next_pointer,
                    )),
                )?;
                let after_status = IndexOperationStatus::from_record(&next);
                let next_revision = Some(next.operation_revision());
                (
                    CommittedOperationStep::Progressed,
                    after_status.common().stage,
                    step_counter_resources(
                        match counters {
                            StepCounters::Continued => before_status.common().progress,
                            StepCounters::Restarted => IndexOperationPublicProgress::default(),
                        },
                        after_status.common().progress,
                    )?,
                    (claim == ClaimContinuation::Retain).then_some(next),
                    next_revision,
                )
            }
            IndexOperationStepResult::Blocked(blocker) => {
                let next = operation.block(blocker).map_err(operation_model_error)?;
                validate_link(claimed.scope, &index, &next, None)?;
                Mutation::put(&transaction, operation_key, encode_operation_record(&next))?;
                failpoints::trip(IndexOutboxFailpoint::QueueRemovalBefore)?;
                transaction.delete(pointer_key)?;
                failpoints::trip(IndexOutboxFailpoint::QueueRemovalAfter)?;
                (
                    CommittedOperationStep::Blocked,
                    IndexOperationStatus::from_record(&next).common().stage,
                    StepResourceUsage::default(),
                    None,
                    None,
                )
            }
            IndexOperationStepResult::Completed(outcome) => {
                let transition = match outcome {
                    IndexOperationOutcome::Build(BuildOperationOutcome::Succeeded) => {
                        failpoints::trip(IndexOutboxFailpoint::ActivationBefore)?;
                        IndexStateTransition::Activate
                    }
                    IndexOperationOutcome::Build(BuildOperationOutcome::Aborted) => {
                        IndexStateTransition::CompleteAbort
                    }
                    IndexOperationOutcome::DropSucceeded => IndexStateTransition::CompleteDrop,
                };
                // Staged here, the entry commits in the transaction that
                // moves the record to `Dropped`, or neither does: a failure
                // is the step's, and blocks the operation like any other.
                stage_dropped_entry(&transaction, claimed.scope, &operation, left)
                    .await
                    .inspect_err(|_| {
                        driver_failed = true;
                    })?;
                let next_index = index.transition(transition)?;
                let next = operation
                    .complete(outcome, next_index.revision())
                    .map_err(operation_model_error)?;
                validate_link(claimed.scope, &next_index, &next, None)?;
                Mutation::put(
                    &transaction,
                    scoped_index_key(claimed.scope, &next_index),
                    encode_index_record(&next_index),
                )?;
                Mutation::put(&transaction, operation_key, encode_operation_record(&next))?;
                if matches!(
                    outcome,
                    IndexOperationOutcome::Build(BuildOperationOutcome::Succeeded)
                ) {
                    failpoints::trip(IndexOutboxFailpoint::ActivationAfter)?;
                }
                failpoints::trip(IndexOutboxFailpoint::QueueRemovalBefore)?;
                transaction.delete(pointer_key)?;
                failpoints::trip(IndexOutboxFailpoint::QueueRemovalAfter)?;
                (
                    CommittedOperationStep::Completed,
                    IndexOperationStatus::from_record(&next).common().stage,
                    step_counter_resources(
                        before_status.common().progress,
                        IndexOperationStatus::from_record(&next).common().progress,
                    )?,
                    None,
                    None,
                )
            }
            IndexOperationStepResult::TransientFailure
            | IndexOperationStepResult::LeftToCompactions { .. } => {
                return Err(corruption(
                    "a step result reached its checkpoint in a form resolved before it",
                ));
            }
        };
        failpoints::trip(IndexOutboxFailpoint::CheckpointStagingAfter)?;
        failpoints::trip_for_operation(
            IndexOutboxFailpoint::CommitBefore,
            operation.operation_id(),
        )?;
        Ok(Some(StagedOperationStep {
            transaction,
            index,
            operation,
            retained,
            next_revision,
            committed,
            before_stage,
            after_stage,
            resources: classify_stage_resources(
                before_stage,
                counter_resources.saturating_add(resources),
            ),
            committed_state,
        }))
    }
    .await;

    let Some(StagedOperationStep {
        transaction,
        index,
        operation,
        retained,
        next_revision,
        committed,
        before_stage,
        after_stage,
        resources,
        committed_state,
    }) = (match staged {
        Ok(staged) => staged,
        Err(error) => {
            prepared.discard().await?;
            if driver_failed {
                return record_driver_failure(db, claimed, driver, error, now_unix_millis, started)
                    .await
                    .map(ExecutedOperationStep::released);
            }
            return Err(error);
        }
    })
    else {
        prepared.discard().await?;
        release_transient_claim(db, claimed, now_unix_millis, TransientRetry::Backoff).await?;
        let stage = IndexOperationStatus::from_record(&claimed.record)
            .common()
            .stage;
        return Ok(ExecutedOperationStep::released(
            CommittedOperationStepEvidence {
                outcome: CommittedOperationStep::TransientFailure,
                before_stage: stage,
                after_stage: stage,
                resources: StepResourceUsage::default(),
                elapsed_micros: elapsed_micros(started),
            },
        ));
    };

    let durability = match committed {
        CommittedOperationStep::Progressed => CommitDurability::Applied,
        CommittedOperationStep::TransientFailure
        | CommittedOperationStep::Blocked
        | CommittedOperationStep::Completed => CommitDurability::Durable,
    };
    // A durable outcome forces its upload below rather than waiting for the
    // next WAL flush tick: a gated step holds writers, and an activation
    // planning too, until it is durable.
    let commit_seq = match transaction
        .commit_with_options(&CommitDurability::Applied.write_options())
        .await
    {
        Ok(handle) => handle.map(|handle| handle.seqnum()),
        Err(commit) => {
            prepared.discard().await?;
            let error = HelixDbError::from(commit);
            if !error.is_transaction_conflict() {
                return Err(error);
            }
            // A step that lost a serializable conflict wrote nothing. Its
            // claim goes back to the queue after a delay instead of failing
            // the whole worker cycle.
            release_transient_claim(db, claimed, now_unix_millis, TransientRetry::Conflict).await?;
            let stage = IndexOperationStatus::from_record(&claimed.record)
                .common()
                .stage;
            return Ok(ExecutedOperationStep::released(
                CommittedOperationStepEvidence {
                    outcome: CommittedOperationStep::TransientFailure,
                    before_stage: stage,
                    after_stage: stage,
                    resources: StepResourceUsage::default(),
                    elapsed_micros: elapsed_micros(started),
                },
            ));
        }
    };
    if durability == CommitDurability::Durable {
        // A failed upload closes the database, like a failed durable commit.
        db.flush().await?;
    }
    // Every step commits here and nowhere else. One that completed an
    // operation may have stored a dropped-generation entry, or moved the
    // catalog a quarantined entry is checked against: the writer's registry
    // is told, whichever family, driver or caller the step came from.
    if committed == CommittedOperationStep::Completed {
        dropped.operation_committed();
    }
    prepared.after_commit(commit_seq, next_revision).await;
    driver
        .after_commit(
            claimed.scope,
            &index,
            &operation,
            committed,
            committed_state,
        )
        .await;
    failpoints::trip_for_operation(IndexOutboxFailpoint::CommitAfter, operation.operation_id())?;
    Ok(ExecutedOperationStep {
        evidence: CommittedOperationStepEvidence {
            outcome: committed,
            before_stage,
            after_stage,
            resources,
            elapsed_micros: elapsed_micros(started),
        },
        retained: retained.map(|record| ClaimedOperation {
            scope: claimed.scope,
            record,
        }),
    })
}

/// Until when `driver` parks `operation`, if that time is still ahead: a
/// parked operation whose time has passed is offered a step like any other.
pub(crate) fn parked(
    driver: &dyn IndexOperationDriver,
    operation: &IndexOperationRecord,
) -> Option<Instant> {
    driver
        .parked_until(operation)
        .filter(|until| *until > Instant::now())
}

/// What the outbox does with an error a driver's preparation or step
/// returned.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) enum DriverFailure {
    /// The process no longer holds the database (it is closed, or another
    /// writer fenced it): the worker cycle ends with the error and nothing
    /// is recorded.
    Stops,
    /// The same step is offered again after a delay: a commit conflict, or
    /// storage that is unavailable for now.
    Retried(TransientRetry),
    /// The operation blocks with
    /// [`IndexOperationBlocker::InvariantViolation`] beside its unchanged
    /// checkpoint until it is retried or aborted.
    Blocks,
}

impl DriverFailure {
    /// Classifies `error`.
    pub(crate) fn of(error: &HelixDbError) -> Self {
        if matches!(
            error,
            HelixDbError::DatabaseClosed | HelixDbError::WriterFencedCommitOutcomeUnknown
        ) || matches!(error, HelixDbError::Storage(storage) if matches!(storage.kind(), slatedb::ErrorKind::Closed(_)))
        {
            return Self::Stops;
        }
        if error.is_transaction_conflict() {
            return Self::Retried(TransientRetry::Conflict);
        }
        if matches!(error, HelixDbError::Storage(storage) if storage.kind() == slatedb::ErrorKind::Unavailable)
            || matches!(error, HelixDbError::ObjectStore(error) if failure::is_retryable_object_store(error))
        {
            return Self::Retried(TransientRetry::Backoff);
        }
        Self::Blocks
    }
}

/// Stages the dropped-generation entry of the generation `operation` gives
/// up, whose rows its cleanup `left` to compactions; nothing when it left
/// none.
///
/// This is the only place an entry is written, and its one caller is the
/// function that commits the step and then tells the writer's registry.
async fn stage_dropped_entry(
    transaction: &DbTransaction,
    scope: DataScope,
    operation: &IndexOperationRecord,
    left: Option<DroppedGenerationRows>,
) -> Result<()> {
    let Some(rows) = left else {
        return Ok(());
    };
    if !dropped::admitted(transaction).await? {
        return Err(corruption(
            "a step left rows to compactions on a store that admits no dropped-generation entry",
        ));
    }
    dropped::stage_entry(
        transaction,
        dropped::DroppedGeneration {
            index_id: operation.index_id(),
            generation: operation.generation(),
        },
        DroppedGenerationValue { scope, rows },
    )
}

/// Records failures only after failed preparation and staging have been discarded.
/// The exact claim is rechecked in a fresh serializable transaction so a stale
/// worker cannot block an operation that another writer or an abort has advanced.
/// A failure recorded as a blocker reaches the driver's
/// [`IndexOperationDriver::after_commit`] like any other blocked step.
async fn record_driver_failure(
    db: &Db,
    claimed: &ClaimedOperation,
    driver: &dyn IndexOperationDriver,
    error: HelixDbError,
    now_unix_millis: u64,
    started: Instant,
) -> Result<CommittedOperationStepEvidence> {
    let failure = DriverFailure::of(&error);
    let retry = match failure {
        DriverFailure::Stops => return Err(error),
        DriverFailure::Retried(retry) => Some(retry),
        DriverFailure::Blocks => None,
    };
    let retryable = retry.is_some();
    let status = IndexOperationStatus::from_record(&claimed.record);
    tracing::warn!(
        operation_id = %claimed.record.operation_id().as_uuid(),
        index_id = claimed.record.index_id().get(),
        generation = claimed.record.generation().get(),
        stage = ?status.common().stage,
        error = %error,
        retryable,
        "index operation driver failed"
    );
    let outcome = match retry {
        Some(retry) => {
            release_transient_claim(db, claimed, now_unix_millis, retry).await?;
            CommittedOperationStep::TransientFailure
        }
        None => {
            let transaction = db.begin(IsolationLevel::SerializableSnapshot)?;
            let Some((index, operation, _)) =
                load_exact_link(&transaction, claimed.scope, claimed.record.operation_id()).await?
            else {
                return Err(corruption("failed operation disappeared before blocking"));
            };
            if operation.operation_revision() != claimed.record.operation_revision()
                || operation.execution_state() != claimed.record.execution_state()
            {
                return Err(HelixDbError::TransactionConflict(
                    "failed index claim has advanced".into(),
                ));
            }
            let next = operation
                .block(IndexOperationBlocker::InvariantViolation)
                .map_err(operation_model_error)?;
            validate_link(claimed.scope, &index, &next, None)?;
            Mutation::put(
                &transaction,
                scoped_operation_key(claimed.scope, next.operation_id()),
                encode_operation_record(&next),
            )?;
            transaction.delete(global_operation_key(next.operation_id()))?;
            transaction.commit().await?;
            driver
                .after_commit(
                    claimed.scope,
                    &index,
                    &claimed.record,
                    CommittedOperationStep::Blocked,
                    None,
                )
                .await;
            CommittedOperationStep::Blocked
        }
    };
    Ok(CommittedOperationStepEvidence {
        outcome,
        before_stage: status.common().stage,
        after_stage: status.common().stage,
        resources: StepResourceUsage::default(),
        elapsed_micros: elapsed_micros(started),
    })
}

/// What a step used, as the counters it stores exceed `before`: the stored
/// counters, or zero for a step that restarts them.
fn step_counter_resources(
    before: IndexOperationPublicProgress,
    after: IndexOperationPublicProgress,
) -> Result<StepResourceUsage> {
    Ok(StepResourceUsage {
        source_entities: after.entities.checked_sub(before.entities).ok_or_else(|| {
            corruption("operation entity counter regressed across one committed step")
        })?,
        input_bytes: after
            .input_bytes
            .checked_sub(before.input_bytes)
            .ok_or_else(|| {
                corruption("operation input-byte counter regressed across one committed step")
            })?,
        physical_operations: after
            .output_operations
            .checked_sub(before.output_operations)
            .ok_or_else(|| {
                corruption("operation output-operation counter regressed across one committed step")
            })?,
        output_bytes: after
            .output_bytes
            .checked_sub(before.output_bytes)
            .ok_or_else(|| {
                corruption("operation output-byte counter regressed across one committed step")
            })?,
        ..StepResourceUsage::default()
    })
}

fn elapsed_micros(started: Instant) -> u64 {
    u64::try_from(started.elapsed().as_micros()).unwrap_or(u64::MAX)
}

fn classify_stage_resources(
    stage: IndexOperationStage,
    resources: StepResourceUsage,
) -> StepResourceUsage {
    match stage {
        IndexOperationStage::Scan
        | IndexOperationStage::ScanPartitions
        | IndexOperationStage::CatchUp
        | IndexOperationStage::Validate
        | IndexOperationStage::ValidateDescriptor
        | IndexOperationStage::ValidateLegacyPhysical
        | IndexOperationStage::Compact
        | IndexOperationStage::PrepareManifests
        | IndexOperationStage::ValidateManifests
        | IndexOperationStage::Activate
        | IndexOperationStage::DeleteEntries
        | IndexOperationStage::RetireCache
        | IndexOperationStage::DeletePhysical
        | IndexOperationStage::DeleteDeltas
        | IndexOperationStage::DeleteMetadata
        | IndexOperationStage::Finalize
        | IndexOperationStage::AbortingDeleteEntries
        | IndexOperationStage::AbortingRetireCache
        | IndexOperationStage::AbortingDeletePhysical
        | IndexOperationStage::AbortingDeleteDeltas
        | IndexOperationStage::AbortingDeleteMetadata
        | IndexOperationStage::AbortingFinalize => {}
    }
    resources
}

/// Stages a blocked operation's requeue at its exact checkpoint, with its
/// recreated pointer. `None` means the operation left `expected_revision`.
async fn stage_blocked_operation_retry(
    db: &Db,
    scope: DataScope,
    operation_id: IndexOperationId,
    expected_revision: IndexOperationRevision,
    execution_control: &execution_control::ExecutionControl,
) -> Result<Option<LifecycleChange<IndexOperationRecord>>> {
    execution_control.check()?;
    let transaction = db.begin(IsolationLevel::SerializableSnapshot)?;
    let operation_key = scoped_operation_key(scope, operation_id);
    let Some(value) = transaction.get(&operation_key).await? else {
        return Ok(None);
    };
    let operation = decode_operation_record(&value)?;
    if operation.operation_revision() != expected_revision {
        return Ok(None);
    }
    let index_key = scoped_index_key_for_identity(scope, operation.identity());
    let Some(index_value) = transaction.get(index_key).await? else {
        return Err(corruption("blocked operation has no canonical index"));
    };
    let index = decode_index_record(&index_value)?;
    match operation.execution_state() {
        IndexOperationExecutionState::Blocked(blocker) => {
            let next = operation.retry().map_err(operation_model_error)?;
            match blocker {
                IndexOperationBlocker::InvalidSourceData { .. }
                | IndexOperationBlocker::UniquenessViolation { .. }
                | IndexOperationBlocker::OversizedEntity { .. }
                | IndexOperationBlocker::ManifestLimit { .. }
                | IndexOperationBlocker::ObjectStoreConfigurationUnavailable
                | IndexOperationBlocker::InvariantViolation
                | IndexOperationBlocker::InvalidLegacyPhysical => {}
            }
            let pointer = pointer_for(scope, &next);
            validate_link(scope, &index, &next, Some(&pointer))?;
            Mutation::put(&transaction, operation_key, encode_operation_record(&next))?;
            Mutation::put(
                &transaction,
                global_operation_key(operation_id),
                encode_metadata_value(&IndexV2MetadataValue::OperationQueuePointer(pointer)),
            )?;
            #[cfg(test)]
            step_pause::hold(db, &next).await;
            Ok(Some(LifecycleChange::Staged {
                transaction,
                outcome: next,
            }))
        }
        IndexOperationExecutionState::Queued { .. } | IndexOperationExecutionState::Claimed(_) => {
            let Some(pointer_value) = transaction.get(global_operation_key(operation_id)).await?
            else {
                return Err(corruption("runnable operation is missing its pointer"));
            };
            let pointer = decode_pointer(&pointer_value)?;
            validate_link(scope, &index, &operation, Some(&pointer))?;
            Ok(Some(LifecycleChange::Settled(operation)))
        }
        IndexOperationExecutionState::Completed(_) => {
            validate_link(scope, &index, &operation, None)?;
            Ok(Some(LifecycleChange::Settled(operation)))
        }
    }
}

/// The record of `operation_id` as a restart would find it: what object
/// storage holds, without the writes this process has applied and not yet
/// uploaded. `None` while the operation's creation is one of those.
pub(crate) async fn read_durable_operation_record(
    db: &Db,
    scope: DataScope,
    operation_id: IndexOperationId,
) -> Result<Option<IndexOperationRecord>> {
    db.get_with_options(
        scoped_operation_key(scope, operation_id),
        &slatedb::config::ReadOptions::new()
            .with_durability_filter(slatedb::config::DurabilityLevel::Remote),
    )
    .await?
    .map(|value| decode_operation_record(&value).map_err(HelixDbError::from))
    .transpose()
}

/// Point-reads one operation in exactly the caller-provided scope.
///
/// The lookup never consults another scope or scans global pointers. Runnable
/// state is still cross-checked against its exact global discovery pointer.
/// Callers that own writable [`Db`] storage must pass a snapshot or transaction
/// so the canonical, operation, and pointer rows come from one committed view.
pub(crate) async fn read_operation(
    db: &(impl DbReadOps + Sync),
    scope: DataScope,
    operation_id: IndexOperationId,
) -> Result<Option<IndexOperationRecord>> {
    let operation_key = scoped_operation_key(scope, operation_id);
    let Some(operation_value) = db.get(operation_key).await? else {
        return Ok(None);
    };
    let operation = decode_operation_record(&operation_value)?;
    let index_key = scoped_index_key_for_identity(scope, operation.identity());
    let Some(index_value) = db.get(index_key).await? else {
        return Err(corruption("operation has no canonical index"));
    };
    let index = decode_index_record(&index_value)?;
    let pointer = if matches!(
        operation.execution_state(),
        IndexOperationExecutionState::Queued { .. } | IndexOperationExecutionState::Claimed(_)
    ) {
        let Some(pointer_value) = db.get(global_operation_key(operation_id)).await? else {
            return Err(corruption("runnable operation is missing its pointer"));
        };
        Some(decode_pointer(&pointer_value)?)
    } else {
        None
    };
    validate_link(scope, &index, &operation, pointer.as_ref())?;
    Ok(Some(operation))
}

/// Convergently ensures a retained operation is runnable and returns its
/// resulting public status source record.
#[cfg(test)]
pub(crate) async fn retry_operation(
    db: &Db,
    scope: DataScope,
    operation_id: IndexOperationId,
) -> Result<IndexOperationRecord> {
    let execution_control = execution_control::ExecutionControl::unlimited();
    stage_operation_retry(db, scope, operation_id, &execution_control)
        .await?
        .commit(CommitDurability::Durable)
        .await
}

/// Stages the requeue of one blocked operation, or settles on an operation
/// that is not blocked.
pub(crate) async fn stage_operation_retry(
    db: &Db,
    scope: DataScope,
    operation_id: IndexOperationId,
    execution_control: &execution_control::ExecutionControl,
) -> Result<LifecycleChange<IndexOperationRecord>> {
    loop {
        let snapshot = db.snapshot()?;
        let Some(current) = read_operation(snapshot.as_ref(), scope, operation_id).await? else {
            return Err(operation_not_found(operation_id));
        };
        drop(snapshot);
        if !matches!(
            current.execution_state(),
            IndexOperationExecutionState::Blocked(_)
        ) {
            return Ok(LifecycleChange::Settled(current));
        }
        let Some(change) = stage_blocked_operation_retry(
            db,
            scope,
            operation_id,
            current.operation_revision(),
            execution_control,
        )
        .await?
        else {
            continue;
        };
        return Ok(change);
    }
}

/// Converts a constructing BUILD into abort cleanup, or converges on an
/// already-aborting/aborted BUILD with the same operation ID.
#[cfg(test)]
pub(crate) async fn abort_operation(
    db: &Db,
    scope: DataScope,
    operation_id: IndexOperationId,
) -> Result<IndexOperationRecord> {
    let execution_control = execution_control::ExecutionControl::unlimited();
    stage_operation_abort(db, scope, operation_id, &execution_control)
        .await?
        .commit(CommitDurability::Durable)
        .await
}

/// Stages the abort of one constructing BUILD, or settles on a BUILD that is
/// already aborting or aborted.
pub(crate) async fn stage_operation_abort(
    db: &Db,
    scope: DataScope,
    operation_id: IndexOperationId,
    execution_control: &execution_control::ExecutionControl,
) -> Result<LifecycleChange<IndexOperationRecord>> {
    execution_control.check()?;
    let transaction = db.begin(IsolationLevel::SerializableSnapshot)?;
    let operation_key = scoped_operation_key(scope, operation_id);
    let Some(operation_value) = transaction.get(&operation_key).await? else {
        return Err(operation_not_found(operation_id));
    };
    let operation = decode_operation_record(&operation_value)?;
    let index_key = scoped_index_key_for_identity(scope, operation.identity());
    let Some(index_value) = transaction.get(&index_key).await? else {
        return Err(corruption("operation has no canonical index"));
    };
    let index = decode_index_record(&index_value)?;
    let pointer_key = global_operation_key(operation_id);
    let pointer = transaction
        .get(&pointer_key)
        .await?
        .map(|value| decode_pointer(&value))
        .transpose()?;
    validate_link(scope, &index, &operation, pointer.as_ref())?;

    match (index.state(), operation.kind(), operation.execution_state()) {
        (
            IndexStateV2::Building { .. },
            super::IndexOperationKind::Build,
            IndexOperationExecutionState::Queued { .. }
            | IndexOperationExecutionState::Claimed(_)
            | IndexOperationExecutionState::Blocked(_),
        ) if operation.progress().is_constructing_build() => {
            let next_index = index.transition(IndexStateTransition::BeginAbort)?;
            let next_operation = operation
                .begin_abort(next_index.revision())
                .map_err(operation_model_error)?;
            let next_pointer = pointer_for(scope, &next_operation);
            validate_link(scope, &next_index, &next_operation, Some(&next_pointer))?;
            Mutation::put(&transaction, index_key, encode_index_record(&next_index))?;
            Mutation::put(
                &transaction,
                operation_key,
                encode_operation_record(&next_operation),
            )?;
            Mutation::put(
                &transaction,
                pointer_key,
                encode_metadata_value(&IndexV2MetadataValue::OperationQueuePointer(next_pointer)),
            )?;
            #[cfg(test)]
            step_pause::hold(db, &next_operation).await;
            Ok(LifecycleChange::Staged {
                transaction,
                outcome: next_operation,
            })
        }
        (IndexStateV2::Aborting { .. }, super::IndexOperationKind::Build, _)
            if operation.progress().is_aborting_build() =>
        {
            Ok(LifecycleChange::Settled(operation))
        }
        (
            IndexStateV2::Dropped { .. },
            super::IndexOperationKind::Build,
            IndexOperationExecutionState::Completed(IndexOperationOutcome::Build(
                BuildOperationOutcome::Aborted,
            )),
        ) => Ok(LifecycleChange::Settled(operation)),
        (_, super::IndexOperationKind::Build, _) => Err(HelixDbError::IndexOperationNotAbortable {
            operation_id: operation_id.as_uuid().to_string(),
            reason: "successful or terminal build",
        }),
        (_, super::IndexOperationKind::Drop, _) => Err(HelixDbError::IndexOperationNotAbortable {
            operation_id: operation_id.as_uuid().to_string(),
            reason: "drop operations cannot be aborted",
        }),
    }
}

fn operation_not_found(operation_id: IndexOperationId) -> HelixDbError {
    HelixDbError::IndexOperationNotFound {
        operation_id: operation_id.as_uuid().to_string(),
    }
}

/// How long a released claim waits before it is runnable again.
///
/// Both delays read the same attempt counter, which counts consecutive claims
/// at the current checkpoint and resets whenever a step makes progress (see
/// [`IndexOperationRecord::attempt`]). A lost conflict is one of those
/// attempts, so it also grows the backoff of a later failure at the same
/// checkpoint.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) enum TransientRetry {
    /// Exponential in the attempts since the last progress: the first
    /// failure after progress waits the base delay however long the
    /// operation has run, and only repeated failures at one checkpoint grow
    /// towards the maximum.
    Backoff,
    /// The base delay: a commit lost a serializable conflict to a concurrent
    /// writer. Waiting longer does not make writers conflict less, and the
    /// secondary driver bounds a run of conflicts itself by fencing writers
    /// after `PREPARATIONS_BEFORE_FENCE` stalled preparations, so a growing
    /// delay would only stretch that bounded wait.
    Conflict,
}

async fn release_transient_claim(
    db: &Db,
    claimed: &ClaimedOperation,
    now_unix_millis: u64,
    retry: TransientRetry,
) -> Result<()> {
    let transaction = db.begin(IsolationLevel::SerializableSnapshot)?;
    let Some((index, operation, _)) =
        load_exact_link(&transaction, claimed.scope, claimed.record.operation_id()).await?
    else {
        return Ok(());
    };
    if operation.operation_revision() != claimed.record.operation_revision() {
        return Ok(());
    }
    let delay_millis = match retry {
        TransientRetry::Backoff => backoff_millis(operation.attempt()),
        TransientRetry::Conflict => BASE_OPERATION_BACKOFF_MILLIS,
    };
    let deadline = now_unix_millis.saturating_add(delay_millis);
    let next = operation
        .transient_failure(deadline)
        .map_err(operation_model_error)?;
    let pointer = pointer_for(claimed.scope, &next);
    validate_link(claimed.scope, &index, &next, Some(&pointer))?;
    failpoints::trip(IndexOutboxFailpoint::CheckpointStagingBefore)?;
    Mutation::put(
        &transaction,
        scoped_operation_key(claimed.scope, next.operation_id()),
        encode_operation_record(&next),
    )?;
    Mutation::put(
        &transaction,
        global_operation_key(next.operation_id()),
        encode_metadata_value(&IndexV2MetadataValue::OperationQueuePointer(pointer)),
    )?;
    failpoints::trip(IndexOutboxFailpoint::CheckpointStagingAfter)?;
    failpoints::trip_for_operation(IndexOutboxFailpoint::CommitBefore, operation.operation_id())?;
    transaction.commit().await?;
    failpoints::trip_for_operation(IndexOutboxFailpoint::CommitAfter, operation.operation_id())?;
    Ok(())
}

/// Loads one canonical record, runnable operation, and pointer as a checked link.
///
/// `None` means either half of the discoverable operation link is absent. A
/// present result has already passed the repository's scope, identity,
/// revision, family, state, and pointer cross-checks.
pub(super) async fn load_exact_link(
    transaction: &DbTransaction,
    scope: DataScope,
    operation_id: IndexOperationId,
) -> Result<
    Option<(
        IndexRecordV2,
        IndexOperationRecord,
        OperationQueuePointerValue,
    )>,
> {
    let pointer_key = global_operation_key(operation_id);
    let Some(pointer_value) = transaction.get(pointer_key).await? else {
        return Ok(None);
    };
    let pointer = decode_pointer(&pointer_value)?;
    if pointer.scope != scope {
        return Err(corruption("operation pointer changed scope"));
    }
    let operation_key = scoped_operation_key(scope, operation_id);
    let Some(operation_value) = transaction.get(operation_key).await? else {
        return Ok(None);
    };
    let operation = decode_operation_record(&operation_value)?;
    let index_key = scoped_index_key_for_identity(scope, operation.identity());
    let Some(index_value) = transaction.get(index_key).await? else {
        return Err(corruption("operation has no canonical index"));
    };
    let index = decode_index_record(&index_value)?;
    validate_link(scope, &index, &operation, Some(&pointer))?;
    Ok(Some((index, operation, pointer)))
}

pub(super) fn validate_link(
    scope: DataScope,
    index: &IndexRecordV2,
    operation: &IndexOperationRecord,
    pointer: Option<&OperationQueuePointerValue>,
) -> Result<()> {
    if !super::repository::operation_record_cursors_are_valid(scope, operation) {
        return Err(corruption(
            "operation contains a cursor or artifact key outside its exact typed V2 ownership",
        ));
    }
    if index.index_id() != operation.index_id()
        || index.identity() != operation.identity()
        || index.state().generation() != operation.generation()
        || index.revision() != operation.index_record_revision()
    {
        return Err(corruption(
            "canonical index and operation identity/revision fields disagree",
        ));
    }

    let state_matches = match index.state() {
        IndexStateV2::Building {
            build_operation_id, ..
        } => {
            *build_operation_id == operation.operation_id()
                && operation.progress().is_constructing_build()
                && !matches!(
                    operation.execution_state(),
                    IndexOperationExecutionState::Completed(_)
                )
        }
        IndexStateV2::Active {
            completed_build_operation_id,
            ..
        } => {
            *completed_build_operation_id == operation.operation_id()
                && operation.progress().is_constructing_build()
                && matches!(
                    operation.execution_state(),
                    IndexOperationExecutionState::Completed(IndexOperationOutcome::Build(
                        BuildOperationOutcome::Succeeded
                    ))
                )
        }
        IndexStateV2::Aborting {
            build_operation_id, ..
        } => {
            *build_operation_id == operation.operation_id()
                && operation.progress().is_aborting_build()
                && !matches!(
                    operation.execution_state(),
                    IndexOperationExecutionState::Completed(_)
                )
        }
        IndexStateV2::Dropping {
            drop_operation_id, ..
        } => {
            *drop_operation_id == operation.operation_id()
                && operation.kind() == super::IndexOperationKind::Drop
                && !matches!(
                    operation.execution_state(),
                    IndexOperationExecutionState::Completed(_)
                )
        }
        IndexStateV2::Dropped {
            completed_operation_id,
            ..
        } => {
            *completed_operation_id == operation.operation_id()
                && matches!(
                    (operation.kind(), operation.execution_state()),
                    (
                        super::IndexOperationKind::Build,
                        IndexOperationExecutionState::Completed(IndexOperationOutcome::Build(
                            BuildOperationOutcome::Aborted
                        ))
                    ) | (
                        super::IndexOperationKind::Drop,
                        IndexOperationExecutionState::Completed(
                            IndexOperationOutcome::DropSucceeded
                        )
                    )
                )
        }
    };
    if !state_matches {
        return Err(corruption(
            "canonical lifecycle state and retained operation disagree",
        ));
    }

    let pointer_required = matches!(
        operation.execution_state(),
        IndexOperationExecutionState::Queued { .. } | IndexOperationExecutionState::Claimed(_)
    );
    match (pointer_required, pointer) {
        (true, Some(pointer))
            if pointer.scope == scope
                && pointer.index_id == operation.index_id()
                && pointer.generation == operation.generation()
                && pointer.record_revision == operation.operation_revision() =>
        {
            Ok(())
        }
        (false, None) => Ok(()),
        (true, Some(_)) => Err(corruption(
            "runnable pointer disagrees with its authoritative operation",
        )),
        (true, None) => Err(corruption("runnable operation is missing its pointer")),
        (false, Some(_)) => Err(corruption(
            "non-runnable operation unexpectedly retains a pointer",
        )),
    }
}

fn terminal_operation_id(state: &IndexStateV2) -> Option<IndexOperationId> {
    match state {
        IndexStateV2::Active {
            completed_build_operation_id,
            ..
        } => Some(*completed_build_operation_id),
        IndexStateV2::Dropped {
            completed_operation_id,
            ..
        } => Some(*completed_operation_id),
        IndexStateV2::Building { .. }
        | IndexStateV2::Aborting { .. }
        | IndexStateV2::Dropping { .. } => None,
    }
}

pub(super) fn pointer_for(
    scope: DataScope,
    operation: &IndexOperationRecord,
) -> OperationQueuePointerValue {
    OperationQueuePointerValue {
        scope,
        index_id: operation.index_id(),
        generation: operation.generation(),
        record_revision: operation.operation_revision(),
    }
}

fn decode_pointer(value: &[u8]) -> Result<OperationQueuePointerValue> {
    let IndexV2MetadataValue::OperationQueuePointer(pointer) = decode_metadata_value(value)? else {
        return Err(corruption(
            "operation pointer key contains a different metadata value kind",
        ));
    };
    Ok(pointer)
}

fn scoped_index_key(scope: DataScope, index: &IndexRecordV2) -> Bytes {
    scoped_index_key_for_identity(scope, index.identity())
}

pub(super) fn scoped_index_key_for_identity(
    scope: DataScope,
    identity: &super::IndexIdentity,
) -> Bytes {
    ManagedIndexKey::Data {
        scope,
        kind: ScopedKey::index_record(identity.clone()),
    }
    .to_bytes()
}

pub(super) fn scoped_operation_key(scope: DataScope, operation_id: IndexOperationId) -> Bytes {
    ManagedIndexKey::Data {
        scope,
        kind: ScopedKey::operation(operation_id),
    }
    .to_bytes()
}

pub(super) fn global_operation_key(operation_id: IndexOperationId) -> Bytes {
    ManagedIndexKey::Global {
        kind: GlobalKey::OperationPointer(operation_id),
    }
    .to_bytes()
}

fn backoff_millis(attempt: u32) -> u64 {
    let exponent = attempt.saturating_sub(1).min(63);
    BASE_OPERATION_BACKOFF_MILLIS
        .saturating_mul(1_u64.checked_shl(exponent).unwrap_or(u64::MAX))
        .min(MAX_OPERATION_BACKOFF_MILLIS)
}

fn observed_delay(now_unix_millis: u64, not_before_unix_millis: u64) -> u64 {
    not_before_unix_millis
        .saturating_sub(now_unix_millis)
        .min(MAX_OPERATION_BACKOFF_MILLIS)
}

fn operation_model_error(error: super::IndexOperationModelError) -> HelixDbError {
    HelixDbError::IndexCatalogCorruption(error.to_string())
}

fn corruption(reason: impl Into<String>) -> HelixDbError {
    HelixDbError::IndexCatalogCorruption(reason.into())
}

/// Test driver that commits `writes` after `inner` stages a step and before
/// the outbox commits it, as a foreground write inside the step's window.
#[cfg(test)]
pub(crate) struct WriteDuringStepDriver<'a> {
    pub(crate) inner: &'a dyn IndexOperationDriver,
    pub(crate) writes: Vec<(Bytes, Bytes)>,
}

#[cfg(test)]
#[async_trait]
impl IndexOperationDriver for WriteDuringStepDriver<'_> {
    fn family(&self) -> IndexOperationFamily {
        self.inner.family()
    }

    async fn acquire_generation_ownership(
        &self,
        scope: DataScope,
        operation: &IndexOperationRecord,
    ) -> Box<dyn IndexOperationStepPermit> {
        self.inner
            .acquire_generation_ownership(scope, operation)
            .await
    }

    async fn prepare_step(
        &self,
        db: &Db,
        scope: DataScope,
        operation: &IndexOperationRecord,
        limits: SearchIndexBatchLimits,
    ) -> Result<PreparedIndexOperationStep> {
        self.inner.prepare_step(db, scope, operation, limits).await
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
        let execution = self
            .inner
            .step(db, transaction, scope, operation, preparation, limits)
            .await?;
        for (key, value) in &self.writes {
            db.put(key, value).await?;
        }
        Ok(execution)
    }

    async fn after_commit(
        &self,
        scope: DataScope,
        index: &IndexRecordV2,
        operation: &IndexOperationRecord,
        committed: CommittedOperationStep,
        state: Option<CommittedStepState>,
    ) {
        self.inner
            .after_commit(scope, index, operation, committed, state)
            .await;
    }
}

#[cfg(test)]
mod tests {
    use std::sync::Arc;

    use slatedb::object_store::memory::InMemory;

    use super::*;
    use crate::config::{SearchIndexBackfillLimits, SecondaryIndexDefinition};
    use crate::index_lifecycle::{
        IndexGenerationId, IndexId, NoCursorProgress, OperationCounters, PhysicalGeneration,
        SecondaryBuildProgress, SecondaryBuildStage, SecondaryCleanupProgress,
        ValidatedDynamicIndexDefinition,
    };

    struct StaticDriver(IndexOperationStepResult);

    #[async_trait]
    impl IndexOperationDriver for StaticDriver {
        fn family(&self) -> IndexOperationFamily {
            IndexOperationFamily::Secondary
        }

        async fn step(
            &self,
            _db: &Db,
            _transaction: &DbTransaction,
            _scope: DataScope,
            _operation: &IndexOperationRecord,
            _preparation: DriverPreparation<'_>,
            _limits: SearchIndexBatchLimits,
        ) -> Result<IndexOperationStepExecution> {
            Ok(IndexOperationStepExecution::new(self.0.clone()))
        }
    }

    /// Fails the test if a step reaches preparation or staging.
    struct UnpreparedDriver;

    #[async_trait]
    impl IndexOperationDriver for UnpreparedDriver {
        fn family(&self) -> IndexOperationFamily {
            IndexOperationFamily::Secondary
        }

        async fn acquire_step_permit(
            &self,
            _db: &Db,
            _scope: DataScope,
            _operation: &IndexOperationRecord,
        ) -> Result<Box<dyn IndexOperationStepPermit>> {
            panic!("a superseded claim must not prepare a step");
        }

        async fn step(
            &self,
            _db: &Db,
            _transaction: &DbTransaction,
            _scope: DataScope,
            _operation: &IndexOperationRecord,
            _preparation: DriverPreparation<'_>,
            _limits: SearchIndexBatchLimits,
        ) -> Result<IndexOperationStepExecution> {
            panic!("a superseded claim must not stage a step");
        }
    }

    #[derive(Clone, Copy)]
    enum FailureMode {
        PrepareCorruption,
        PrepareObjectStore,
        PrepareObjectStoreDenied,
        StorageUnavailable,
        StorageCorruption,
        StageCorruption,
        StageInvariant,
        StageConfig,
        StageInvalidObjectRequest,
        Conflict,
        ObjectStore,
    }

    struct FailingDriver {
        mode: FailureMode,
        probe_key: Bytes,
        /// Outcomes [`IndexOperationDriver::after_commit`] saw.
        committed: std::sync::Mutex<Vec<CommittedOperationStep>>,
    }

    #[async_trait]
    impl IndexOperationDriver for FailingDriver {
        fn family(&self) -> IndexOperationFamily {
            IndexOperationFamily::Secondary
        }

        async fn acquire_step_permit(
            &self,
            _db: &Db,
            _scope: DataScope,
            _operation: &IndexOperationRecord,
        ) -> Result<Box<dyn IndexOperationStepPermit>> {
            if matches!(self.mode, FailureMode::PrepareCorruption) {
                return Err(corruption("prepare fixture"));
            }
            if matches!(self.mode, FailureMode::PrepareObjectStore) {
                return Err(HelixDbError::ObjectStore(
                    slatedb::object_store::Error::Generic {
                        store: "fixture",
                        source: std::io::Error::other("temporarily unavailable").into(),
                    },
                ));
            }
            if matches!(self.mode, FailureMode::PrepareObjectStoreDenied) {
                return Err(HelixDbError::ObjectStore(
                    slatedb::object_store::Error::PermissionDenied {
                        path: "fixture".into(),
                        source: std::io::Error::other("access denied").into(),
                    },
                ));
            }
            Ok(Box::new(()))
        }

        async fn after_commit(
            &self,
            _scope: DataScope,
            _index: &IndexRecordV2,
            _operation: &IndexOperationRecord,
            committed: CommittedOperationStep,
            _state: Option<CommittedStepState>,
        ) {
            self.committed.lock().unwrap().push(committed);
        }

        async fn step(
            &self,
            _db: &Db,
            transaction: &DbTransaction,
            _scope: DataScope,
            _operation: &IndexOperationRecord,
            _preparation: DriverPreparation<'_>,
            _limits: SearchIndexBatchLimits,
        ) -> Result<IndexOperationStepExecution> {
            transaction.delete(self.probe_key.clone())?;
            Err(match self.mode {
                FailureMode::PrepareCorruption | FailureMode::StageCorruption => {
                    corruption("stage fixture")
                }
                FailureMode::StageInvariant => {
                    HelixDbError::InvariantViolation("stage fixture".into())
                }
                FailureMode::StageConfig => HelixDbError::Config("invalid configuration".into()),
                FailureMode::PrepareObjectStoreDenied => {
                    unreachable!("permission failure occurs during preparation")
                }
                FailureMode::StageInvalidObjectRequest => {
                    HelixDbError::ObjectStore(slatedb::object_store::Error::Generic {
                        store: "fixture",
                        source: std::io::Error::new(
                            std::io::ErrorKind::InvalidInput,
                            "invalid object request",
                        )
                        .into(),
                    })
                }
                FailureMode::Conflict => HelixDbError::TransactionConflict("stage fixture".into()),
                FailureMode::StorageUnavailable => {
                    HelixDbError::Storage(slatedb::Error::unavailable("fixture".into()))
                }
                FailureMode::StorageCorruption => {
                    HelixDbError::Storage(slatedb::Error::data("fixture".into()))
                }
                FailureMode::PrepareObjectStore | FailureMode::ObjectStore => {
                    HelixDbError::ObjectStore(slatedb::object_store::Error::Generic {
                        store: "fixture",
                        source: std::io::Error::other("temporarily unavailable").into(),
                    })
                }
            })
        }
    }

    #[tokio::test]
    async fn driver_errors_discard_partial_writes_and_preserve_retry_classification() {
        for (aborting, mode, expected) in [false, true].into_iter().flat_map(|aborting| {
            [
                (
                    FailureMode::PrepareObjectStore,
                    CommittedOperationStep::TransientFailure,
                ),
                (
                    FailureMode::StorageUnavailable,
                    CommittedOperationStep::TransientFailure,
                ),
                (
                    FailureMode::StorageCorruption,
                    CommittedOperationStep::Blocked,
                ),
                (
                    FailureMode::PrepareCorruption,
                    CommittedOperationStep::Blocked,
                ),
                (
                    FailureMode::StageCorruption,
                    CommittedOperationStep::Blocked,
                ),
                (FailureMode::StageInvariant, CommittedOperationStep::Blocked),
                (FailureMode::StageConfig, CommittedOperationStep::Blocked),
                (
                    FailureMode::PrepareObjectStoreDenied,
                    CommittedOperationStep::Blocked,
                ),
                (
                    FailureMode::StageInvalidObjectRequest,
                    CommittedOperationStep::Blocked,
                ),
                (
                    FailureMode::Conflict,
                    CommittedOperationStep::TransientFailure,
                ),
                (
                    FailureMode::ObjectStore,
                    CommittedOperationStep::TransientFailure,
                ),
            ]
            .map(|(mode, expected)| (aborting, mode, expected))
        }) {
            let db = db("outbox-driver-error").await;
            let (index, operation) = fixture(70);
            let scope = DataScope::LegacyUnscoped;
            enqueue_operation(
                &db,
                scope,
                ExpectedCanonicalRevision::Absent,
                &index,
                &operation,
            )
            .await
            .unwrap();
            if aborting {
                abort_operation(&db, scope, operation.operation_id())
                    .await
                    .unwrap();
            }
            let epoch = WriterEpoch::from_bytes([71; 16]).unwrap();
            let OperationPointerObservation::Eligible(eligible) =
                observe_operation_pointer(&db, operation.operation_id(), epoch, 0)
                    .await
                    .unwrap()
            else {
                panic!("queued operation is eligible");
            };
            let claimed = claim_operation(
                &db,
                &eligible,
                epoch,
                ClaimSequence::new(1).unwrap(),
                0,
                ClaimPermission::Normal,
            )
            .await
            .unwrap()
            .unwrap();
            let probe_key = scoped_index_key(scope, &index);
            let before = db.get(&probe_key).await.unwrap();
            let driver = FailingDriver {
                mode,
                probe_key: probe_key.clone(),
                committed: std::sync::Mutex::default(),
            };
            let result = execute_claimed_step(
                &db,
                &claimed,
                &driver,
                SearchIndexBackfillLimits::default().batch(),
                0,
            )
            .await
            .unwrap();
            assert_eq!(result, expected);
            assert_eq!(
                *driver.committed.lock().unwrap(),
                match expected {
                    CommittedOperationStep::Blocked => vec![CommittedOperationStep::Blocked],
                    CommittedOperationStep::Progressed
                    | CommittedOperationStep::TransientFailure
                    | CommittedOperationStep::Completed => Vec::new(),
                },
                "a failure recorded as a blocker reaches the driver like a blocked step"
            );
            assert_eq!(
                db.get(probe_key).await.unwrap(),
                before,
                "failed physical staging must roll back"
            );
            let value = db
                .get(scoped_operation_key(scope, operation.operation_id()))
                .await
                .unwrap()
                .unwrap();
            let retained = decode_operation_record(&value).unwrap();
            assert_eq!(retained.progress(), claimed.record.progress());
            assert_eq!(retained.attempt(), claimed.record.attempt());
            let pointer = db
                .get(global_operation_key(operation.operation_id()))
                .await
                .unwrap();
            match expected {
                CommittedOperationStep::Blocked => {
                    assert!(matches!(
                        retained.execution_state(),
                        IndexOperationExecutionState::Blocked(
                            IndexOperationBlocker::InvariantViolation
                        )
                    ));
                    assert!(pointer.is_none());
                    let retried = retry_operation(&db, scope, operation.operation_id())
                        .await
                        .unwrap();
                    assert_eq!(retried.progress(), retained.progress());
                    assert!(
                        db.get(global_operation_key(operation.operation_id()))
                            .await
                            .unwrap()
                            .is_some(),
                        "explicit retry must recreate the queue pointer"
                    );
                }
                CommittedOperationStep::TransientFailure => {
                    assert!(
                        matches!(retained.execution_state(), IndexOperationExecutionState::Queued { not_before_unix_millis: Some(deadline) } if *deadline > 0)
                    );
                    assert!(pointer.is_some());
                }
                CommittedOperationStep::Progressed | CommittedOperationStep::Completed => {
                    unreachable!()
                }
            }
            db.close().await.unwrap();
        }
    }

    #[tokio::test]
    async fn stale_and_unknown_claims_cannot_become_durable_blockers() {
        let db = db("outbox-stale-failure").await;
        let (index, operation) = fixture(72);
        let scope = DataScope::LegacyUnscoped;
        enqueue_operation(
            &db,
            scope,
            ExpectedCanonicalRevision::Absent,
            &index,
            &operation,
        )
        .await
        .unwrap();
        let epoch = WriterEpoch::from_bytes([73; 16]).unwrap();
        let OperationPointerObservation::Eligible(eligible) =
            observe_operation_pointer(&db, operation.operation_id(), epoch, 0)
                .await
                .unwrap()
        else {
            panic!("queued operation is eligible");
        };
        let claimed = claim_operation(
            &db,
            &eligible,
            epoch,
            ClaimSequence::new(1).unwrap(),
            0,
            ClaimPermission::Normal,
        )
        .await
        .unwrap()
        .unwrap();
        let before = db
            .get(scoped_operation_key(scope, operation.operation_id()))
            .await
            .unwrap();
        for error in [
            HelixDbError::WriterFencedCommitOutcomeUnknown,
            HelixDbError::DatabaseClosed,
            HelixDbError::Storage(slatedb::Error::closed(
                "fixture".into(),
                slatedb::CloseReason::Fenced,
            )),
        ] {
            assert!(record_driver_failure(
                &db,
                &claimed,
                &StaticDriver(IndexOperationStepResult::TransientFailure),
                error,
                0,
                Instant::now()
            )
            .await
            .is_err());
            assert_eq!(
                db.get(scoped_operation_key(scope, operation.operation_id()))
                    .await
                    .unwrap(),
                before
            );
        }
        release_transient_claim(&db, &claimed, 0, TransientRetry::Backoff)
            .await
            .unwrap();
        let advanced = db
            .get(scoped_operation_key(scope, operation.operation_id()))
            .await
            .unwrap();
        assert!(matches!(
            record_driver_failure(
                &db,
                &claimed,
                &StaticDriver(IndexOperationStepResult::TransientFailure),
                corruption("stale failure"),
                0,
                Instant::now()
            )
            .await,
            Err(HelixDbError::TransactionConflict(_))
        ));
        assert_eq!(
            db.get(scoped_operation_key(scope, operation.operation_id()))
                .await
                .unwrap(),
            advanced
        );
        assert!(db
            .get(global_operation_key(operation.operation_id()))
            .await
            .unwrap()
            .is_some());
        db.close().await.unwrap();
    }

    fn fixture(id_byte: u8) -> (IndexRecordV2, IndexOperationRecord) {
        let definition = ValidatedDynamicIndexDefinition::try_from(
            SecondaryIndexDefinition::node_equality("User", "email").unwrap(),
        )
        .unwrap();
        let operation_id = IndexOperationId::from_bytes([id_byte; 16]).unwrap();
        let index = IndexRecordV2::building(
            IndexId::initial(),
            definition,
            IndexRevision::initial(),
            PhysicalGeneration::Secondary {
                generation: IndexGenerationId::initial(),
            },
            operation_id,
        )
        .unwrap();
        let operation = IndexOperationRecord::try_new(
            operation_id,
            index.index_id(),
            index.identity().clone(),
            index.state().generation(),
            index.revision(),
            IndexOperationRevision::initial(),
            super::super::IndexOperationKind::Build,
            IndexOperationFamily::Secondary,
            IndexOperationProgress::SecondaryBuild(SecondaryBuildProgress::Constructing(
                SecondaryBuildStage::Activate(NoCursorProgress {
                    counters: OperationCounters::default(),
                }),
            )),
            0,
            IndexOperationExecutionState::Queued {
                not_before_unix_millis: None,
            },
        )
        .unwrap();
        (index, operation)
    }

    async fn db(name: &str) -> Db {
        Db::builder(name, Arc::new(InMemory::new()))
            .build()
            .await
            .unwrap()
    }

    #[tokio::test]
    async fn stable_read_view_keeps_operation_and_pointer_revision_atomic() {
        let db = db("outbox-stable-operation-view").await;
        let (index, operation) = fixture(41);
        enqueue_operation(
            &db,
            DataScope::LegacyUnscoped,
            ExpectedCanonicalRevision::Absent,
            &index,
            &operation,
        )
        .await
        .unwrap();
        let snapshot = db.snapshot().unwrap();

        let epoch = WriterEpoch::from_bytes([42; 16]).unwrap();
        let OperationPointerObservation::Eligible(eligible) =
            observe_operation_pointer(&db, operation.operation_id(), epoch, 0)
                .await
                .unwrap()
        else {
            panic!("fresh operation must be eligible");
        };
        let claimed = claim_operation(
            &db,
            &eligible,
            epoch,
            ClaimSequence::new(1).unwrap(),
            0,
            ClaimPermission::Normal,
        )
        .await
        .unwrap()
        .unwrap();

        assert_eq!(
            read_operation(
                snapshot.as_ref(),
                DataScope::LegacyUnscoped,
                operation.operation_id(),
            )
            .await
            .unwrap(),
            Some(operation)
        );
        assert_eq!(
            read_operation(
                &db,
                DataScope::LegacyUnscoped,
                claimed.record.operation_id()
            )
            .await
            .unwrap(),
            Some(claimed.record)
        );
    }

    #[test]
    fn backoff_and_observation_delay_are_saturating_and_bounded() {
        assert_eq!(backoff_millis(1), 1_000);
        assert_eq!(backoff_millis(2), 2_000);
        assert_eq!(backoff_millis(u32::MAX), MAX_OPERATION_BACKOFF_MILLIS);
        assert_eq!(observed_delay(100, 99), 0);
        assert_eq!(observed_delay(0, u64::MAX), MAX_OPERATION_BACKOFF_MILLIS);
    }

    /// Covers queue-page validation and error adapters independently from one
    /// durable delivery path.
    #[tokio::test]
    async fn typed_outbox_helper_boundaries_fail_closed() {
        assert!(matches!(
            OperationQueuePageSize::new(0),
            Err(HelixDbError::InvariantViolation(message))
                if message.contains("page size must be non-zero")
        ));
        assert_eq!(OperationQueuePageSize::new(1).unwrap().get(), 1);

        let db = db("outbox-helper-boundaries").await;
        let prepared =
            PreparedIndexOperationStep::driver_owned(IndexOperationFamily::Secondary, Box::new(()));
        assert_eq!(prepared.family(), IndexOperationFamily::Secondary);
        prepared.after_commit(None, None).await;
        PreparedIndexOperationStep::driver_owned(IndexOperationFamily::Vector, Box::new(()))
            .discard()
            .await
            .unwrap();

        assert!(matches!(
            operation_model_error(super::super::IndexOperationModelError::ZeroClaimSequence),
            HelixDbError::IndexCatalogCorruption(message)
                if message.contains("claim sequence must be non-zero")
        ));
        assert!(matches!(
            corruption("fixture"),
            HelixDbError::IndexCatalogCorruption(message) if message == "fixture"
        ));
        assert!(matches!(
            decode_pointer(&encode_metadata_value(&IndexV2MetadataValue::StorageVersion(
                super::super::IndexStorageVersion::CURRENT,
            ))),
            Err(HelixDbError::IndexCatalogCorruption(message))
                if message.contains("different metadata value kind")
        ));
        db.close().await.unwrap();
    }

    /// Proves a new operation cannot evict a nonterminal retained operation,
    /// even when its proposed canonical row and pointer are internally valid.
    #[tokio::test]
    async fn later_operation_rejects_nonterminal_retained_history() {
        let db = db("outbox-nonterminal-retention").await;
        let (building, build) = fixture(61);
        enqueue_operation(
            &db,
            DataScope::LegacyUnscoped,
            ExpectedCanonicalRevision::Absent,
            &building,
            &build,
        )
        .await
        .unwrap();

        let later_id = IndexOperationId::from_bytes([62; 16]).unwrap();
        let later_revision = building.revision().checked_next().unwrap();
        let later = IndexRecordV2::building(
            building.index_id(),
            building.definition().clone(),
            later_revision,
            PhysicalGeneration::Secondary {
                generation: building.state().generation(),
            },
            later_id,
        )
        .unwrap();
        let later_operation = IndexOperationRecord::try_new(
            later_id,
            later.index_id(),
            later.identity().clone(),
            later.state().generation(),
            later.revision(),
            IndexOperationRevision::initial(),
            super::super::IndexOperationKind::Build,
            IndexOperationFamily::Secondary,
            build.progress().clone(),
            0,
            IndexOperationExecutionState::Queued {
                not_before_unix_millis: None,
            },
        )
        .unwrap();
        assert!(matches!(
            enqueue_operation(
                &db,
                DataScope::LegacyUnscoped,
                ExpectedCanonicalRevision::Exact(building.revision()),
                &later,
                &later_operation,
            )
            .await,
            Err(HelixDbError::IndexCatalogCorruption(message))
                if message.contains("replace only a terminal retained operation")
        ));
        db.close().await.unwrap();
    }

    #[tokio::test]
    async fn enqueue_claim_and_activation_are_one_exact_revision_chain() {
        struct CompleteDriver;

        #[async_trait]
        impl IndexOperationDriver for CompleteDriver {
            fn family(&self) -> IndexOperationFamily {
                IndexOperationFamily::Secondary
            }

            async fn step(
                &self,
                _db: &Db,
                _transaction: &DbTransaction,
                _scope: DataScope,
                _operation: &IndexOperationRecord,
                _preparation: DriverPreparation<'_>,
                _limits: SearchIndexBatchLimits,
            ) -> Result<IndexOperationStepExecution> {
                Ok(IndexOperationStepExecution::new(
                    IndexOperationStepResult::Completed(IndexOperationOutcome::Build(
                        BuildOperationOutcome::Succeeded,
                    )),
                ))
            }
        }

        let db = db("outbox-claim-activate").await;
        let (index, operation) = fixture(1);
        enqueue_operation(
            &db,
            DataScope::LegacyUnscoped,
            ExpectedCanonicalRevision::Absent,
            &index,
            &operation,
        )
        .await
        .unwrap();
        let observation = observe_operation_pointer(
            &db,
            operation.operation_id(),
            WriterEpoch::from_bytes([2; 16]).unwrap(),
            0,
        )
        .await
        .unwrap();
        let OperationPointerObservation::Eligible(eligible) = observation else {
            panic!("queued operation must be eligible");
        };
        let epoch = WriterEpoch::from_bytes([2; 16]).unwrap();
        let claimed = claim_operation(
            &db,
            &eligible,
            epoch,
            ClaimSequence::new(1).unwrap(),
            0,
            ClaimPermission::Normal,
        )
        .await
        .unwrap()
        .unwrap();
        assert_eq!(claimed.record.attempt(), 1);
        assert!(matches!(
            claimed.record.execution_state(),
            IndexOperationExecutionState::Claimed(_)
        ));
        assert_eq!(
            execute_claimed_step(
                &db,
                &claimed,
                &CompleteDriver,
                SearchIndexBackfillLimits::default().batch(),
                0,
            )
            .await
            .unwrap(),
            CommittedOperationStep::Completed
        );
        assert!(matches!(
            observe_operation_pointer(&db, operation.operation_id(), epoch, 0)
                .await
                .unwrap(),
            OperationPointerObservation::StalePointerRemoved
        ));
    }

    #[tokio::test]
    async fn prior_epoch_takeover_is_allowed_but_same_epoch_needs_join_proof() {
        let db = db("outbox-claim-recovery").await;
        let (index, operation) = fixture(3);
        enqueue_operation(
            &db,
            DataScope::LegacyUnscoped,
            ExpectedCanonicalRevision::Absent,
            &index,
            &operation,
        )
        .await
        .unwrap();
        let first_epoch = WriterEpoch::from_bytes([4; 16]).unwrap();
        let OperationPointerObservation::Eligible(eligible) =
            observe_operation_pointer(&db, operation.operation_id(), first_epoch, 0)
                .await
                .unwrap()
        else {
            panic!("queued operation must be eligible");
        };
        let first = claim_operation(
            &db,
            &eligible,
            first_epoch,
            ClaimSequence::new(1).unwrap(),
            0,
            ClaimPermission::Normal,
        )
        .await
        .unwrap()
        .unwrap();
        assert!(
            claim_operation(
                &db,
                &eligible,
                first_epoch,
                ClaimSequence::new(2).unwrap(),
                0,
                ClaimPermission::Normal,
            )
            .await
            .unwrap()
            .is_none(),
            "duplicate delivery cannot claim a stale exact revision"
        );
        let OperationPointerObservation::ClaimedByCurrentWriter(same) =
            observe_operation_pointer(&db, operation.operation_id(), first_epoch, 0)
                .await
                .unwrap()
        else {
            panic!("same writer claim must be supervised");
        };
        assert!(claim_operation(
            &db,
            &same,
            first_epoch,
            ClaimSequence::new(2).unwrap(),
            0,
            ClaimPermission::Normal,
        )
        .await
        .unwrap()
        .is_none());
        assert!(claim_operation(
            &db,
            &same,
            first_epoch,
            ClaimSequence::new(2).unwrap(),
            0,
            ClaimPermission::SameEpochRecovery(SameEpochRecoveryProof::after_join(first_epoch)),
        )
        .await
        .unwrap()
        .is_some());

        let second_epoch = WriterEpoch::from_bytes([5; 16]).unwrap();
        let OperationPointerObservation::Eligible(prior) =
            observe_operation_pointer(&db, operation.operation_id(), second_epoch, 0)
                .await
                .unwrap()
        else {
            panic!("new fenced writer may recover prior epoch");
        };
        assert!(claim_operation(
            &db,
            &prior,
            second_epoch,
            ClaimSequence::new(1).unwrap(),
            0,
            ClaimPermission::Normal,
        )
        .await
        .unwrap()
        .is_some());
        let _ = first;
    }

    #[tokio::test]
    async fn stale_pointer_is_removed_and_queue_scan_is_bounded() {
        let db = db("outbox-stale-pointer").await;
        let operation_id = IndexOperationId::from_bytes([6; 16]).unwrap();
        db.put(
            global_operation_key(operation_id),
            encode_metadata_value(&IndexV2MetadataValue::OperationQueuePointer(
                OperationQueuePointerValue {
                    scope: DataScope::LegacyUnscoped,
                    index_id: IndexId::initial(),
                    generation: IndexGenerationId::initial(),
                    record_revision: IndexOperationRevision::initial(),
                },
            )),
        )
        .await
        .unwrap();
        let page = scan_operation_queue_page(&db, None, OperationQueuePageSize::new(1).unwrap())
            .await
            .unwrap();
        assert_eq!(page.operation_ids, vec![operation_id]);
        assert!(matches!(
            observe_operation_pointer(
                &db,
                operation_id,
                WriterEpoch::from_bytes([7; 16]).unwrap(),
                0,
            )
            .await
            .unwrap(),
            OperationPointerObservation::StalePointerRemoved
        ));
        assert!(
            scan_operation_queue_page(&db, None, OperationQueuePageSize::new(1).unwrap())
                .await
                .unwrap()
                .operation_ids
                .is_empty()
        );
    }

    #[tokio::test]
    async fn queue_pages_advance_in_lexicographic_order_and_wrap_explicitly() {
        let db = db("outbox-fair-pages").await;
        let ids = [
            IndexOperationId::from_bytes([3; 16]).unwrap(),
            IndexOperationId::from_bytes([1; 16]).unwrap(),
            IndexOperationId::from_bytes([2; 16]).unwrap(),
        ];
        for operation_id in ids {
            db.put(
                global_operation_key(operation_id),
                encode_metadata_value(&IndexV2MetadataValue::OperationQueuePointer(
                    OperationQueuePointerValue {
                        scope: DataScope::LegacyUnscoped,
                        index_id: IndexId::initial(),
                        generation: IndexGenerationId::initial(),
                        record_revision: IndexOperationRevision::initial(),
                    },
                )),
            )
            .await
            .unwrap();
        }

        let first = scan_operation_queue_page(&db, None, OperationQueuePageSize::new(2).unwrap())
            .await
            .unwrap();
        assert_eq!(
            first.operation_ids,
            vec![
                IndexOperationId::from_bytes([1; 16]).unwrap(),
                IndexOperationId::from_bytes([2; 16]).unwrap()
            ]
        );
        assert!(!first.prefix_exhausted);
        let second = scan_operation_queue_page(
            &db,
            first.resume_after,
            OperationQueuePageSize::new(2).unwrap(),
        )
        .await
        .unwrap();
        assert_eq!(
            second.operation_ids,
            vec![IndexOperationId::from_bytes([3; 16]).unwrap()]
        );
        assert!(second.prefix_exhausted);
        let wrapped = scan_operation_queue_page(&db, None, OperationQueuePageSize::new(1).unwrap())
            .await
            .unwrap();
        assert_eq!(
            wrapped.operation_ids,
            vec![IndexOperationId::from_bytes([1; 16]).unwrap()]
        );
        db.close().await.unwrap();
    }

    #[tokio::test]
    async fn blocked_pointer_is_removed_and_retry_is_convergent() {
        let db = db("outbox-blocked-retry").await;
        let (index, operation) = fixture(10);
        enqueue_operation(
            &db,
            DataScope::LegacyUnscoped,
            ExpectedCanonicalRevision::Absent,
            &index,
            &operation,
        )
        .await
        .unwrap();
        let epoch = WriterEpoch::from_bytes([11; 16]).unwrap();
        let OperationPointerObservation::Eligible(eligible) =
            observe_operation_pointer(&db, operation.operation_id(), epoch, 0)
                .await
                .unwrap()
        else {
            panic!("queued operation must be eligible");
        };
        let claimed = claim_operation(
            &db,
            &eligible,
            epoch,
            ClaimSequence::new(1).unwrap(),
            0,
            ClaimPermission::Normal,
        )
        .await
        .unwrap()
        .unwrap();
        assert_eq!(
            execute_claimed_step(
                &db,
                &claimed,
                &StaticDriver(IndexOperationStepResult::Blocked(
                    IndexOperationBlocker::InvariantViolation,
                )),
                SearchIndexBackfillLimits::default().batch(),
                0,
            )
            .await
            .unwrap(),
            CommittedOperationStep::Blocked
        );
        assert!(db
            .get(global_operation_key(operation.operation_id()))
            .await
            .unwrap()
            .is_none());
        let blocked_value = db
            .get(scoped_operation_key(
                DataScope::LegacyUnscoped,
                operation.operation_id(),
            ))
            .await
            .unwrap()
            .unwrap();
        let blocked = decode_operation_record(&blocked_value).unwrap();
        assert!(matches!(
            blocked.execution_state(),
            IndexOperationExecutionState::Blocked(_)
        ));

        let queued = retry_operation(&db, DataScope::LegacyUnscoped, operation.operation_id())
            .await
            .unwrap();
        assert_eq!(queued.progress(), blocked.progress());
        assert_eq!(queued.attempt(), blocked.attempt());
        assert_eq!(
            queued.operation_revision().get(),
            blocked.operation_revision().get() + 1
        );
        assert!(matches!(
            queued.execution_state(),
            IndexOperationExecutionState::Queued {
                not_before_unix_millis: None
            }
        ));
        let duplicate = retry_operation(&db, DataScope::LegacyUnscoped, operation.operation_id())
            .await
            .unwrap();
        assert_eq!(duplicate, queued);
        db.close().await.unwrap();
    }

    #[tokio::test]
    async fn obsolete_reader_blocker_reconciliation_is_exactly_once() {
        let store = Arc::new(InMemory::new());
        let db = Db::builder(
            "outbox-obsolete-reader-blocker-reconciliation",
            store.clone(),
        )
        .build()
        .await
        .unwrap();
        let scope = DataScope::LegacyUnscoped;
        let (index, operation) = fixture(70);
        let claimed = operation
            .claim(OperationClaim {
                writer_epoch: WriterEpoch::from_bytes([71; 16]).unwrap(),
                sequence: ClaimSequence::new(1).unwrap(),
            })
            .unwrap();
        let blocked = claimed
            .block(IndexOperationBlocker::InvariantViolation)
            .unwrap();
        let mut legacy_bytes = encode_operation_record(&blocked).to_vec();
        const CURRENT_INVARIANT_BLOCKER_TAG: u8 = 0x07;
        const LEGACY_READER_BLOCKER_TAG: u8 = 0x05;
        assert_eq!(
            legacy_bytes.last(),
            Some(&CURRENT_INVARIANT_BLOCKER_TAG),
            "blocker tag must remain the terminal field before constructing a legacy fixture"
        );
        let blocker_tag = legacy_bytes
            .last_mut()
            .expect("encoded blocked operation has a blocker tag");
        *blocker_tag = LEGACY_READER_BLOCKER_TAG;
        db.put(
            scoped_index_key_for_identity(scope, index.identity()),
            encode_index_record(&index),
        )
        .await
        .unwrap();
        db.put(
            scoped_operation_key(scope, blocked.operation_id()),
            Bytes::from(legacy_bytes),
        )
        .await
        .unwrap();

        assert_eq!(
            reconcile_legacy_reader_coordination_operations(&db, scope)
                .await
                .unwrap(),
            1
        );
        let repaired = read_operation(&db, scope, blocked.operation_id())
            .await
            .unwrap()
            .unwrap();
        assert!(matches!(
            repaired.execution_state(),
            IndexOperationExecutionState::Queued {
                not_before_unix_millis: None
            }
        ));
        assert_eq!(
            repaired.operation_revision().get(),
            blocked.operation_revision().get() + 1
        );
        db.close().await.unwrap();
        let reopened = Db::builder("outbox-obsolete-reader-blocker-reconciliation", store)
            .build()
            .await
            .unwrap();
        assert_eq!(
            reconcile_legacy_reader_coordination_operations(&reopened, scope)
                .await
                .unwrap(),
            0,
            "restart replay must not revise or repoint an already repaired operation"
        );
        assert_eq!(
            read_operation(&reopened, scope, blocked.operation_id())
                .await
                .unwrap()
                .unwrap(),
            repaired
        );
        reopened.close().await.unwrap();
    }

    #[tokio::test]
    async fn obsolete_reader_blocker_reconciliation_preserves_current_blockers() {
        let db = db("outbox-current-blocker-reconciliation").await;
        let scope = DataScope::LegacyUnscoped;
        let (index, operation) = fixture(72);
        let blocked = operation
            .claim(OperationClaim {
                writer_epoch: WriterEpoch::from_bytes([73; 16]).unwrap(),
                sequence: ClaimSequence::new(1).unwrap(),
            })
            .unwrap()
            .block(IndexOperationBlocker::InvariantViolation)
            .unwrap();
        db.put(
            scoped_index_key_for_identity(scope, index.identity()),
            encode_index_record(&index),
        )
        .await
        .unwrap();
        db.put(
            scoped_operation_key(scope, blocked.operation_id()),
            encode_operation_record(&blocked),
        )
        .await
        .unwrap();

        assert_eq!(
            reconcile_legacy_reader_coordination_operations(&db, scope)
                .await
                .unwrap(),
            0
        );
        assert_eq!(
            read_operation(&db, scope, blocked.operation_id())
                .await
                .unwrap()
                .unwrap(),
            blocked
        );
        assert!(db
            .get(global_operation_key(blocked.operation_id()))
            .await
            .unwrap()
            .is_none());
        db.close().await.unwrap();
    }

    #[tokio::test]
    async fn obsolete_reader_blocker_reconciliation_scans_beyond_the_first_page() {
        let db = db("outbox-paged-obsolete-reader-blocker-reconciliation").await;
        let scope = DataScope::LegacyUnscoped;
        for id_byte in 1..=64 {
            let (_, operation) = fixture(id_byte);
            let blocked = operation
                .claim(OperationClaim {
                    writer_epoch: WriterEpoch::from_bytes([id_byte; 16]).unwrap(),
                    sequence: ClaimSequence::new(1).unwrap(),
                })
                .unwrap()
                .block(IndexOperationBlocker::InvariantViolation)
                .unwrap();
            db.put(
                scoped_operation_key(scope, blocked.operation_id()),
                encode_operation_record(&blocked),
            )
            .await
            .unwrap();
        }

        let (index, operation) = fixture(65);
        let blocked = operation
            .claim(OperationClaim {
                writer_epoch: WriterEpoch::from_bytes([65; 16]).unwrap(),
                sequence: ClaimSequence::new(1).unwrap(),
            })
            .unwrap()
            .block(IndexOperationBlocker::InvariantViolation)
            .unwrap();
        let mut legacy_bytes = encode_operation_record(&blocked).to_vec();
        const CURRENT_INVARIANT_BLOCKER_TAG: u8 = 0x07;
        const LEGACY_READER_BLOCKER_TAG: u8 = 0x05;
        assert_eq!(legacy_bytes.last(), Some(&CURRENT_INVARIANT_BLOCKER_TAG));
        *legacy_bytes
            .last_mut()
            .expect("encoded blocked operation has a blocker tag") = LEGACY_READER_BLOCKER_TAG;
        db.put(
            scoped_index_key_for_identity(scope, index.identity()),
            encode_index_record(&index),
        )
        .await
        .unwrap();
        db.put(
            scoped_operation_key(scope, blocked.operation_id()),
            Bytes::from(legacy_bytes),
        )
        .await
        .unwrap();

        assert_eq!(
            reconcile_legacy_reader_coordination_operations(&db, scope)
                .await
                .unwrap(),
            1
        );
        let repaired = read_operation(&db, scope, blocked.operation_id())
            .await
            .unwrap()
            .unwrap();
        assert!(matches!(
            repaired.execution_state(),
            IndexOperationExecutionState::Queued {
                not_before_unix_millis: None
            }
        ));
        assert!(db
            .get(global_operation_key(blocked.operation_id()))
            .await
            .unwrap()
            .is_some());
        db.close().await.unwrap();
    }

    #[tokio::test]
    async fn abort_reuses_the_build_operation_from_queued_claimed_and_blocked_states() {
        #[derive(Clone, Copy)]
        enum StartingState {
            Queued,
            Claimed,
            Blocked,
        }

        for (name, id_byte, starting_state) in [
            ("outbox-abort-queued", 20, StartingState::Queued),
            ("outbox-abort-claimed", 21, StartingState::Claimed),
            ("outbox-abort-blocked", 22, StartingState::Blocked),
        ] {
            let db = db(name).await;
            let (index, operation) = fixture(id_byte);
            enqueue_operation(
                &db,
                DataScope::LegacyUnscoped,
                ExpectedCanonicalRevision::Absent,
                &index,
                &operation,
            )
            .await
            .unwrap();

            let before_abort = match starting_state {
                StartingState::Queued => operation.clone(),
                StartingState::Claimed | StartingState::Blocked => {
                    let epoch = WriterEpoch::from_bytes([id_byte + 1; 16]).unwrap();
                    let OperationPointerObservation::Eligible(eligible) =
                        observe_operation_pointer(&db, operation.operation_id(), epoch, 0)
                            .await
                            .unwrap()
                    else {
                        panic!("queued operation must be eligible");
                    };
                    let claimed = claim_operation(
                        &db,
                        &eligible,
                        epoch,
                        ClaimSequence::new(1).unwrap(),
                        0,
                        ClaimPermission::Normal,
                    )
                    .await
                    .unwrap()
                    .unwrap();
                    match starting_state {
                        StartingState::Claimed => claimed.record,
                        StartingState::Blocked => {
                            assert_eq!(
                                execute_claimed_step(
                                    &db,
                                    &claimed,
                                    &StaticDriver(IndexOperationStepResult::Blocked(
                                        IndexOperationBlocker::InvariantViolation,
                                    )),
                                    SearchIndexBackfillLimits::default().batch(),
                                    0,
                                )
                                .await
                                .unwrap(),
                                CommittedOperationStep::Blocked
                            );
                            read_operation(&db, DataScope::LegacyUnscoped, operation.operation_id())
                                .await
                                .unwrap()
                                .unwrap()
                        }
                        StartingState::Queued => unreachable!("matched above"),
                    }
                }
            };

            let aborted = abort_operation(&db, DataScope::LegacyUnscoped, operation.operation_id())
                .await
                .unwrap();
            assert_eq!(aborted.operation_id(), operation.operation_id());
            assert_eq!(aborted.attempt(), 0, "cleanup starts a new checkpoint");
            assert_eq!(
                aborted.operation_revision().get(),
                before_abort.operation_revision().get() + 1
            );
            assert!(matches!(
                aborted.execution_state(),
                IndexOperationExecutionState::Queued {
                    not_before_unix_millis: None
                }
            ));
            assert!(matches!(
                aborted.progress(),
                IndexOperationProgress::SecondaryBuild(SecondaryBuildProgress::Aborting(
                    SecondaryCleanupProgress::DeleteEntries(_)
                ))
            ));
            assert_eq!(
                abort_operation(&db, DataScope::LegacyUnscoped, operation.operation_id())
                    .await
                    .unwrap(),
                aborted
            );
            let canonical = decode_index_record(
                &db.get(scoped_index_key(DataScope::LegacyUnscoped, &index))
                    .await
                    .unwrap()
                    .unwrap(),
            )
            .unwrap();
            assert!(matches!(canonical.state(), IndexStateV2::Aborting { .. }));
            db.close().await.unwrap();
        }
    }

    #[tokio::test]
    async fn transient_failure_persists_bounded_delay_without_busy_looping() {
        let db = db("outbox-transient-delay").await;
        let (index, operation) = fixture(12);
        enqueue_operation(
            &db,
            DataScope::LegacyUnscoped,
            ExpectedCanonicalRevision::Absent,
            &index,
            &operation,
        )
        .await
        .unwrap();
        let epoch = WriterEpoch::from_bytes([13; 16]).unwrap();
        let OperationPointerObservation::Eligible(eligible) =
            observe_operation_pointer(&db, operation.operation_id(), epoch, 100)
                .await
                .unwrap()
        else {
            panic!("queued operation must be eligible");
        };
        let claimed = claim_operation(
            &db,
            &eligible,
            epoch,
            ClaimSequence::new(1).unwrap(),
            100,
            ClaimPermission::Normal,
        )
        .await
        .unwrap()
        .unwrap();
        assert_eq!(
            execute_claimed_step(
                &db,
                &claimed,
                &StaticDriver(IndexOperationStepResult::TransientFailure),
                SearchIndexBackfillLimits::default().batch(),
                100,
            )
            .await
            .unwrap(),
            CommittedOperationStep::TransientFailure
        );
        assert!(matches!(
            observe_operation_pointer(&db, operation.operation_id(), epoch, 100)
                .await
                .unwrap(),
            OperationPointerObservation::Delayed {
                delay_millis: 1_000
            }
        ));
        let OperationPointerObservation::Eligible(eligible) =
            observe_operation_pointer(&db, operation.operation_id(), epoch, 1_100)
                .await
                .unwrap()
        else {
            panic!("elapsed delayed work must be eligible");
        };
        assert!(claim_operation(
            &db,
            &eligible,
            epoch,
            ClaimSequence::new(2).unwrap(),
            1_100,
            ClaimPermission::SameEpochRecovery(SameEpochRecoveryProof::after_join(epoch)),
        )
        .await
        .unwrap()
        .is_some());
        db.close().await.unwrap();
    }

    /// Reads `probe` in its step transaction, then commits a write to it
    /// outside, so the step's commit loses a serializable conflict.
    struct ConflictingDriver {
        probe: Bytes,
    }

    #[async_trait]
    impl IndexOperationDriver for ConflictingDriver {
        fn family(&self) -> IndexOperationFamily {
            IndexOperationFamily::Secondary
        }

        async fn step(
            &self,
            db: &Db,
            transaction: &DbTransaction,
            _scope: DataScope,
            operation: &IndexOperationRecord,
            _preparation: DriverPreparation<'_>,
            _limits: SearchIndexBatchLimits,
        ) -> Result<IndexOperationStepExecution> {
            transaction.get(&self.probe).await?;
            db.put(&self.probe, b"raced").await?;
            Ok(IndexOperationStepExecution::new(
                IndexOperationStepResult::Progressed(operation.progress().clone()),
            ))
        }
    }

    /// A step whose commit loses a serializable conflict requeues its claim
    /// after the base delay instead of failing the worker cycle. Transient
    /// failures back off exponentially in the attempts since the last
    /// progress, conflicts included: a long build waits the base delay after
    /// its first failure however many steps and claims it has run.
    #[tokio::test]
    async fn transient_backoff_counts_failures_since_the_last_progress() {
        /// Observes `operation` at `now` and claims it for `epoch`.
        async fn claim_at(
            db: &Db,
            operation: IndexOperationId,
            epoch: WriterEpoch,
            sequence: u64,
            now: u64,
        ) -> ClaimedOperation {
            let OperationPointerObservation::Eligible(eligible) =
                observe_operation_pointer(db, operation, epoch, now)
                    .await
                    .unwrap()
            else {
                panic!("the operation is eligible at {now}");
            };
            claim_operation(
                db,
                &eligible,
                epoch,
                ClaimSequence::new(sequence).unwrap(),
                now,
                ClaimPermission::Normal,
            )
            .await
            .unwrap()
            .expect("the observed revision is claimable")
        }

        /// The delay a failed claim of `operation` still waits at `now`.
        async fn delay_at(
            db: &Db,
            operation: IndexOperationId,
            epoch: WriterEpoch,
            now: u64,
        ) -> u64 {
            match observe_operation_pointer(db, operation, epoch, now)
                .await
                .unwrap()
            {
                OperationPointerObservation::Delayed { delay_millis } => delay_millis,
                observation @ (OperationPointerObservation::Eligible(_)
                | OperationPointerObservation::ClaimedByCurrentWriter(_)
                | OperationPointerObservation::StalePointerRemoved) => {
                    panic!("a failed claim waits: {observation:?}")
                }
            }
        }

        let db = db("outbox-commit-conflict").await;
        let (index, operation) = fixture(15);
        let operation_id = operation.operation_id();
        enqueue_operation(
            &db,
            DataScope::LegacyUnscoped,
            ExpectedCanonicalRevision::Absent,
            &index,
            &operation,
        )
        .await
        .unwrap();
        let epoch = WriterEpoch::from_bytes([16; 16]).unwrap();
        let conflicting = ConflictingDriver {
            probe: Bytes::from_static(b"outbox-commit-conflict-probe"),
        };
        let limits = SearchIndexBackfillLimits::default().batch();

        // A long build: many slices, each claimed once and progressed under
        // a kept claim before releasing it.
        let mut sequence = 0;
        let mut entities = 0;
        for _ in 0..6 {
            sequence += 1;
            let mut claimed = claim_at(&db, operation_id, epoch, sequence, 0).await;
            for continuation in [ClaimContinuation::Retain, ClaimContinuation::Release] {
                entities += 1;
                let executed = step(
                    &db,
                    &claimed,
                    IndexOperationStepResult::Progressed(activate_progress(entities)),
                    continuation,
                )
                .await;
                let Some(retained) = executed.retained else {
                    break;
                };
                assert_eq!(retained.record.attempt(), 1);
                claimed = retained;
            }
            let released = read_operation(&db, DataScope::LegacyUnscoped, operation_id)
                .await
                .unwrap()
                .unwrap();
            assert_eq!(released.attempt(), 0, "progress resets the attempts");
        }

        // The first failure after progress waits the base delay; repeated
        // failures at one checkpoint double it, counting lost conflicts,
        // which themselves always wait the base delay.
        let failures: [(u32, bool, &dyn IndexOperationDriver); 5] = [
            (1, true, &conflicting),
            (
                2,
                false,
                &StaticDriver(IndexOperationStepResult::TransientFailure),
            ),
            (3, true, &conflicting),
            (
                4,
                false,
                &FailingDriver {
                    mode: FailureMode::StorageUnavailable,
                    probe_key: Bytes::from_static(b"outbox-commit-conflict-probe"),
                    committed: std::sync::Mutex::default(),
                },
            ),
            (
                5,
                true,
                &FailingDriver {
                    mode: FailureMode::Conflict,
                    probe_key: Bytes::from_static(b"outbox-commit-conflict-probe"),
                    committed: std::sync::Mutex::default(),
                },
            ),
        ];
        let mut now = 0;
        for (attempt, conflict, driver) in failures {
            sequence += 1;
            let claimed = claim_at(&db, operation_id, epoch, sequence, now).await;
            assert_eq!(claimed.record.attempt(), attempt);
            assert_eq!(
                execute_claimed_step(&db, &claimed, driver, limits, now)
                    .await
                    .expect("a transient failure is not a worker failure"),
                CommittedOperationStep::TransientFailure
            );
            let retained = read_operation(&db, DataScope::LegacyUnscoped, operation_id)
                .await
                .unwrap()
                .unwrap();
            assert_eq!(retained.progress(), &activate_progress(entities));
            assert_eq!(retained.attempt(), attempt, "failures accumulate");
            let expected = if conflict {
                BASE_OPERATION_BACKOFF_MILLIS
            } else {
                BASE_OPERATION_BACKOFF_MILLIS << (attempt - 1)
            };
            assert_eq!(delay_at(&db, operation_id, epoch, now).await, expected);
            now += expected;
        }

        // Progress resets the backoff: the next transient failure waits the
        // base delay again.
        sequence += 1;
        let claimed = claim_at(&db, operation_id, epoch, sequence, now).await;
        assert_eq!(claimed.record.attempt(), 6);
        assert!(step(
            &db,
            &claimed,
            IndexOperationStepResult::Progressed(activate_progress(entities + 1)),
            ClaimContinuation::Release,
        )
        .await
        .retained
        .is_none());
        sequence += 1;
        let claimed = claim_at(&db, operation_id, epoch, sequence, now).await;
        assert_eq!(claimed.record.attempt(), 1);
        assert_eq!(
            execute_claimed_step(
                &db,
                &claimed,
                &StaticDriver(IndexOperationStepResult::TransientFailure),
                limits,
                now
            )
            .await
            .unwrap(),
            CommittedOperationStep::TransientFailure
        );
        assert_eq!(
            delay_at(&db, operation_id, epoch, now).await,
            BASE_OPERATION_BACKOFF_MILLIS
        );
        assert!(matches!(
            observe_operation_pointer(
                &db,
                operation_id,
                epoch,
                now + BASE_OPERATION_BACKOFF_MILLIS
            )
            .await
            .unwrap(),
            OperationPointerObservation::Eligible(_)
        ));
        db.close().await.unwrap();
    }

    /// Releases before this one could persist a successful step with a
    /// reclaim deadline. Such a record still decodes, and its deadline holds.
    #[tokio::test]
    async fn a_persisted_delay_after_progress_is_honored() {
        let db = db("outbox-persisted-progress-delay").await;
        let scope = DataScope::LegacyUnscoped;
        let (index, operation) = fixture(17);
        enqueue_operation(
            &db,
            scope,
            ExpectedCanonicalRevision::Absent,
            &index,
            &operation,
        )
        .await
        .unwrap();
        let delayed = IndexOperationRecord::try_new(
            operation.operation_id(),
            operation.index_id(),
            operation.identity().clone(),
            operation.generation(),
            operation.index_record_revision(),
            operation.operation_revision(),
            operation.kind(),
            operation.family(),
            operation.progress().clone(),
            operation.attempt(),
            IndexOperationExecutionState::Queued {
                not_before_unix_millis: Some(107),
            },
        )
        .unwrap();
        let transaction = db.begin(IsolationLevel::SerializableSnapshot).unwrap();
        transaction
            .put(
                scoped_operation_key(scope, delayed.operation_id()),
                encode_operation_record(&delayed),
            )
            .unwrap();
        transaction
            .put(
                global_operation_key(delayed.operation_id()),
                encode_metadata_value(&IndexV2MetadataValue::OperationQueuePointer(pointer_for(
                    scope, &delayed,
                ))),
            )
            .unwrap();
        transaction.commit().await.unwrap();

        let decoded = read_operation(&db, scope, delayed.operation_id())
            .await
            .unwrap()
            .unwrap();
        assert_eq!(
            decoded.queue_schedule(),
            Some(
                crate::index_lifecycle::IndexOperationQueueSchedule::DelayedAfterProgress {
                    not_before_unix_millis: 107
                }
            )
        );
        let epoch = WriterEpoch::from_bytes([18; 16]).unwrap();
        assert!(matches!(
            observe_operation_pointer(&db, delayed.operation_id(), epoch, 100)
                .await
                .unwrap(),
            OperationPointerObservation::Delayed { delay_millis: 7 }
        ));
        assert!(matches!(
            observe_operation_pointer(&db, delayed.operation_id(), epoch, 107)
                .await
                .unwrap(),
            OperationPointerObservation::Eligible(_)
        ));
        db.close().await.unwrap();
    }

    #[tokio::test]
    async fn later_operation_atomically_evicts_the_prior_terminal_record() {
        let db = db("outbox-terminal-retention").await;
        let (building, build) = fixture(14);
        enqueue_operation(
            &db,
            DataScope::LegacyUnscoped,
            ExpectedCanonicalRevision::Absent,
            &building,
            &build,
        )
        .await
        .unwrap();
        let epoch = WriterEpoch::from_bytes([15; 16]).unwrap();
        let OperationPointerObservation::Eligible(eligible) =
            observe_operation_pointer(&db, build.operation_id(), epoch, 0)
                .await
                .unwrap()
        else {
            panic!("queued build must be eligible");
        };
        let claimed = claim_operation(
            &db,
            &eligible,
            epoch,
            ClaimSequence::new(1).unwrap(),
            0,
            ClaimPermission::Normal,
        )
        .await
        .unwrap()
        .unwrap();
        execute_claimed_step(
            &db,
            &claimed,
            &StaticDriver(IndexOperationStepResult::Completed(
                IndexOperationOutcome::Build(BuildOperationOutcome::Succeeded),
            )),
            SearchIndexBackfillLimits::default().batch(),
            0,
        )
        .await
        .unwrap();
        let active_value = db
            .get(scoped_index_key(DataScope::LegacyUnscoped, &building))
            .await
            .unwrap()
            .unwrap();
        let active = decode_index_record(&active_value).unwrap();
        assert!(matches!(
            abort_operation(&db, DataScope::LegacyUnscoped, build.operation_id(),).await,
            Err(HelixDbError::IndexOperationNotAbortable { .. })
        ));
        let drop_id = IndexOperationId::from_bytes([16; 16]).unwrap();
        let dropping = active
            .transition(IndexStateTransition::BeginDrop {
                drop_operation_id: drop_id,
            })
            .unwrap();
        let drop_operation = IndexOperationRecord::try_new(
            drop_id,
            dropping.index_id(),
            dropping.identity().clone(),
            dropping.state().generation(),
            dropping.revision(),
            IndexOperationRevision::initial(),
            super::super::IndexOperationKind::Drop,
            IndexOperationFamily::Secondary,
            IndexOperationProgress::SecondaryCleanup(SecondaryCleanupProgress::Finalize(
                NoCursorProgress::default(),
            )),
            0,
            IndexOperationExecutionState::Queued {
                not_before_unix_millis: None,
            },
        )
        .unwrap();
        enqueue_operation(
            &db,
            DataScope::LegacyUnscoped,
            ExpectedCanonicalRevision::Exact(active.revision()),
            &dropping,
            &drop_operation,
        )
        .await
        .unwrap();

        assert!(matches!(
            abort_operation(
                &db,
                DataScope::LegacyUnscoped,
                drop_operation.operation_id(),
            )
            .await,
            Err(HelixDbError::IndexOperationNotAbortable { .. })
        ));

        assert!(db
            .get(scoped_operation_key(
                DataScope::LegacyUnscoped,
                build.operation_id(),
            ))
            .await
            .unwrap()
            .is_none());
        assert!(db
            .get(scoped_operation_key(
                DataScope::LegacyUnscoped,
                drop_operation.operation_id(),
            ))
            .await
            .unwrap()
            .is_some());
        db.close().await.unwrap();
    }

    /// Activation progress whose entity counter is `entities`.
    fn activate_progress(entities: u64) -> IndexOperationProgress {
        IndexOperationProgress::SecondaryBuild(SecondaryBuildProgress::Constructing(
            SecondaryBuildStage::Activate(NoCursorProgress {
                counters: OperationCounters {
                    entities,
                    ..OperationCounters::default()
                },
            }),
        ))
    }

    async fn gated_db(name: &str, store: &Arc<helix_db_testkit::gated_wal::GatedWalStore>) -> Db {
        Db::builder(
            name,
            Arc::clone(store) as Arc<dyn slatedb::object_store::ObjectStore>,
        )
        .build()
        .await
        .unwrap()
    }

    /// Claims the enqueued `operation` for `epoch` with its next sequence.
    async fn claim(
        db: &Db,
        operation: &IndexOperationRecord,
        epoch: WriterEpoch,
        sequence: u64,
    ) -> ClaimedOperation {
        let OperationPointerObservation::Eligible(eligible) =
            observe_operation_pointer(db, operation.operation_id(), epoch, 0)
                .await
                .unwrap()
        else {
            panic!("the operation is eligible for {epoch:?}");
        };
        claim_operation(
            db,
            &eligible,
            epoch,
            ClaimSequence::new(sequence).unwrap(),
            0,
            ClaimPermission::Normal,
        )
        .await
        .unwrap()
        .expect("the observed revision is claimable")
    }

    async fn step(
        db: &Db,
        claimed: &ClaimedOperation,
        result: IndexOperationStepResult,
        claim: ClaimContinuation,
    ) -> ExecutedOperationStep {
        execute_claimed_step_with_evidence(
            db,
            claimed,
            &StaticDriver(result),
            SearchIndexBackfillLimits::default().batch(),
            0,
            claim,
            &dropped::Registry::default(),
        )
        .await
        .unwrap()
    }

    /// Claims and progressed steps return while WAL uploads are held;
    /// blocked and completed steps return only once their commit is durable.
    #[tokio::test]
    async fn progress_skips_the_wal_wait_and_fate_waits_for_it() {
        use helix_db_testkit::gated_wal::GatedWalStore;
        const RETURNS: std::time::Duration = std::time::Duration::from_secs(10);
        const WAITS: std::time::Duration = std::time::Duration::from_millis(300);

        for (name, id_byte, fate) in [
            (
                "outbox-durability-complete",
                90,
                IndexOperationStepResult::Completed(IndexOperationOutcome::Build(
                    BuildOperationOutcome::Succeeded,
                )),
            ),
            (
                "outbox-durability-block",
                91,
                IndexOperationStepResult::Blocked(IndexOperationBlocker::InvariantViolation),
            ),
        ] {
            let store = Arc::new(GatedWalStore::default());
            let db = gated_db(name, &store).await;
            let (index, operation) = fixture(id_byte);
            enqueue_operation(
                &db,
                DataScope::LegacyUnscoped,
                ExpectedCanonicalRevision::Absent,
                &index,
                &operation,
            )
            .await
            .unwrap();
            store.hold();
            let epoch = WriterEpoch::from_bytes([id_byte; 16]).unwrap();

            let claimed = tokio::time::timeout(RETURNS, claim(&db, &operation, epoch, 1))
                .await
                .expect("a claim does not wait for the WAL upload");
            let first = tokio::time::timeout(
                RETURNS,
                step(
                    &db,
                    &claimed,
                    IndexOperationStepResult::Progressed(activate_progress(1)),
                    ClaimContinuation::Retain,
                ),
            )
            .await
            .expect("a progressed step does not wait for the WAL upload");
            let retained = first.retained.expect("a retained claim continues");
            let second = tokio::time::timeout(
                RETURNS,
                step(
                    &db,
                    &retained,
                    IndexOperationStepResult::Progressed(activate_progress(2)),
                    ClaimContinuation::Retain,
                ),
            )
            .await
            .expect("a step under a retained claim does not wait either");
            let retained = second.retained.expect("the claim is still retained");

            let deciding = step(&db, &retained, fate.clone(), ClaimContinuation::Retain);
            tokio::pin!(deciding);
            assert!(
                tokio::time::timeout(WAITS, &mut deciding).await.is_err(),
                "a step that decides the operation's fate waits for its WAL upload"
            );
            store.release();
            let decided = tokio::time::timeout(RETURNS, deciding)
                .await
                .expect("the step returns once its upload lands");
            assert!(
                decided.retained.is_none(),
                "a decided operation holds no claim"
            );
            assert_eq!(
                decided.evidence.outcome,
                match fate {
                    IndexOperationStepResult::Completed(_)
                    | IndexOperationStepResult::LeftToCompactions { .. } => {
                        CommittedOperationStep::Completed
                    }
                    IndexOperationStepResult::Progressed(_)
                    | IndexOperationStepResult::TransientFailure
                    | IndexOperationStepResult::Blocked(_) => CommittedOperationStep::Blocked,
                }
            );
            db.close().await.unwrap();
        }
    }

    /// A cleanup ends a drop or, when its driver is told it is aborting, the
    /// abort of a build, and the operation completes with the outcome of
    /// that end.
    #[test]
    fn a_cleanup_ends_a_drop_or_the_abort_of_a_build() {
        assert_eq!(
            [false, true].map(CleanupEnd::of),
            [CleanupEnd::Drop, CleanupEnd::BuildAbort]
        );
        assert_eq!(
            CleanupEnd::ALL.map(CleanupEnd::outcome),
            [
                IndexOperationOutcome::DropSucceeded,
                IndexOperationOutcome::Build(BuildOperationOutcome::Aborted),
            ]
        );
    }

    /// A step that leaves a generation's rows to compactions has the
    /// generation's entry stored by the commit that ends the operation, and
    /// that commit tells the writer's registry: this function is the one
    /// place either happens, whatever driver or caller the step came from.
    /// A step that ends an operation without an entry tells the registry
    /// too, since the catalog moved; one that ends none tells it nothing;
    /// and a store that admits no entry is given none.
    #[tokio::test]
    async fn the_commit_that_ends_an_operation_stores_its_entry_and_tells_the_registry() {
        use crate::index_lifecycle::IndexStorageVersion;

        async fn told(registry: &dropped::Registry) -> bool {
            tokio::time::timeout(std::time::Duration::ZERO, registry.changed())
                .await
                .is_ok()
        }
        let scope = DataScope::LegacyUnscoped;
        let limits = SearchIndexBackfillLimits::default().batch();
        let left = IndexOperationStepResult::LeftToCompactions {
            ends: CleanupEnd::BuildAbort,
            rows: DroppedGenerationRows::Secondary,
        };
        let marker = |version| {
            (
                ManagedIndexKey::Global {
                    kind: GlobalKey::StorageVersion,
                }
                .to_bytes(),
                encode_metadata_value(&IndexV2MetadataValue::StorageVersion(version)),
            )
        };

        // A store that admits entries.
        let db = db("outbox-dropped-entry").await;
        let (key, value) = marker(IndexStorageVersion::DROPPED_GENERATIONS);
        db.put(key, value).await.unwrap();
        let (index, operation) = fixture(97);
        enqueue_operation(
            &db,
            scope,
            ExpectedCanonicalRevision::Absent,
            &index,
            &operation,
        )
        .await
        .unwrap();
        let epoch = WriterEpoch::from_bytes([97; 16]).unwrap();
        let registry = dropped::Registry::default();
        let claimed = claim(&db, &operation, epoch, 1).await;
        let progressed = execute_claimed_step_with_evidence(
            &db,
            &claimed,
            &StaticDriver(IndexOperationStepResult::Progressed(activate_progress(1))),
            limits,
            0,
            ClaimContinuation::Release,
            &registry,
        )
        .await
        .unwrap();
        assert_eq!(
            progressed.evidence.outcome,
            CommittedOperationStep::Progressed
        );
        assert!(!told(&registry).await);
        assert_eq!(dropped::load_entries(&db).await.unwrap(), vec![]);

        abort_operation(&db, scope, operation.operation_id())
            .await
            .unwrap();
        let claimed = claim(&db, &operation, epoch, 2).await;
        let ended = execute_claimed_step_with_evidence(
            &db,
            &claimed,
            &StaticDriver(left.clone()),
            limits,
            0,
            ClaimContinuation::Release,
            &registry,
        )
        .await
        .unwrap();
        assert_eq!(ended.evidence.outcome, CommittedOperationStep::Completed);
        assert_eq!(
            dropped::load_entries(&db).await.unwrap(),
            vec![(
                dropped::DroppedGeneration {
                    index_id: operation.index_id(),
                    generation: operation.generation(),
                },
                DroppedGenerationValue {
                    scope,
                    rows: DroppedGenerationRows::Secondary,
                },
            )]
        );
        assert!(told(&registry).await);
        assert!(!told(&registry).await);
        db.close().await.unwrap();

        // A store that admits none: the step fails whole and blocks the
        // operation, which then ends without an entry.
        let unadmitted = Db::builder("outbox-dropped-entry-unadmitted", Arc::new(InMemory::new()))
            .build()
            .await
            .unwrap();
        let db = unadmitted;
        let (key, value) = marker(IndexStorageVersion::LABEL_IDENTITY);
        db.put(key, value).await.unwrap();
        let (index, operation) = fixture(98);
        enqueue_operation(
            &db,
            scope,
            ExpectedCanonicalRevision::Absent,
            &index,
            &operation,
        )
        .await
        .unwrap();
        abort_operation(&db, scope, operation.operation_id())
            .await
            .unwrap();
        let epoch = WriterEpoch::from_bytes([98; 16]).unwrap();
        let registry = dropped::Registry::default();
        let claimed = claim(&db, &operation, epoch, 1).await;
        let refused = execute_claimed_step_with_evidence(
            &db,
            &claimed,
            &StaticDriver(left),
            limits,
            0,
            ClaimContinuation::Release,
            &registry,
        )
        .await
        .unwrap();
        assert_eq!(refused.evidence.outcome, CommittedOperationStep::Blocked);
        assert_eq!(dropped::load_entries(&db).await.unwrap(), vec![]);
        assert!(!told(&registry).await);
        retry_operation(&db, scope, operation.operation_id())
            .await
            .unwrap();
        let claimed = claim(&db, &operation, epoch, 2).await;
        let ended = execute_claimed_step_with_evidence(
            &db,
            &claimed,
            &StaticDriver(IndexOperationStepResult::Completed(
                IndexOperationOutcome::Build(BuildOperationOutcome::Aborted),
            )),
            limits,
            0,
            ClaimContinuation::Release,
            &registry,
        )
        .await
        .unwrap();
        assert_eq!(ended.evidence.outcome, CommittedOperationStep::Completed);
        assert_eq!(dropped::load_entries(&db).await.unwrap(), vec![]);
        assert!(told(&registry).await);
        db.close().await.unwrap();
    }

    /// A crash loses exactly the steps after the last durable commit, and a
    /// new writer resumes from the last durable checkpoint.
    #[tokio::test]
    async fn a_crash_loses_only_the_steps_after_the_last_durable_commit() {
        use helix_db_testkit::gated_wal::GatedWalStore;

        let name = "outbox-durability-crash";
        let store = Arc::new(GatedWalStore::default());
        let db = gated_db(name, &store).await;
        let scope = DataScope::LegacyUnscoped;
        let (index, operation) = fixture(92);
        enqueue_operation(
            &db,
            scope,
            ExpectedCanonicalRevision::Absent,
            &index,
            &operation,
        )
        .await
        .unwrap();
        let crashed = WriterEpoch::from_bytes([92; 16]).unwrap();
        let claimed = claim(&db, &operation, crashed, 1).await;
        let retained = step(
            &db,
            &claimed,
            IndexOperationStepResult::Progressed(activate_progress(1)),
            ClaimContinuation::Retain,
        )
        .await
        .retained
        .unwrap();
        let released = step(
            &db,
            &retained,
            IndexOperationStepResult::Progressed(activate_progress(2)),
            ClaimContinuation::Release,
        )
        .await;
        assert!(released.retained.is_none());
        // A durable commit of anything makes every earlier step durable.
        db.put(b"unrelated durable write", b"x").await.unwrap();
        let durable = read_operation(&db, scope, operation.operation_id())
            .await
            .unwrap()
            .unwrap();
        assert_eq!(durable.progress(), &activate_progress(2));

        store.hold();
        let lost = claim(&db, &durable, crashed, 2).await;
        let lost = step(
            &db,
            &lost,
            IndexOperationStepResult::Progressed(activate_progress(3)),
            ClaimContinuation::Retain,
        )
        .await
        .retained
        .unwrap();
        assert_eq!(lost.record.progress(), &activate_progress(3));
        drop(lost);
        drop(db);

        let restarted = Arc::new(store.restarted());
        let db = gated_db(name, &restarted).await;
        let recovered = read_operation(&db, scope, operation.operation_id())
            .await
            .unwrap()
            .unwrap();
        assert_eq!(
            recovered, durable,
            "the newest claim and step are lost whole"
        );
        let recovering = WriterEpoch::from_bytes([93; 16]).unwrap();
        let resumed = claim(&db, &recovered, recovering, 1).await;
        assert_eq!(resumed.record.progress(), &activate_progress(2));
        let completed = step(
            &db,
            &resumed,
            IndexOperationStepResult::Completed(IndexOperationOutcome::Build(
                BuildOperationOutcome::Succeeded,
            )),
            ClaimContinuation::Retain,
        )
        .await;
        assert_eq!(
            completed.evidence.outcome,
            CommittedOperationStep::Completed
        );
        db.close().await.unwrap();
    }

    /// A retained claim keeps its exact claim and attempt; it is runnable
    /// only by its holder, and an abort or another writer's claim supersedes
    /// it without a write, an error, or a preparation.
    #[tokio::test]
    async fn a_retained_claim_is_exclusive_and_superseded_cleanly() {
        let scope = DataScope::LegacyUnscoped;
        let db = db("outbox-retained-claim").await;
        let (index, operation) = fixture(94);
        enqueue_operation(
            &db,
            scope,
            ExpectedCanonicalRevision::Absent,
            &index,
            &operation,
        )
        .await
        .unwrap();
        let holder = WriterEpoch::from_bytes([94; 16]).unwrap();
        let claimed = claim(&db, &operation, holder, 1).await;
        let retained = step(
            &db,
            &claimed,
            IndexOperationStepResult::Progressed(activate_progress(1)),
            ClaimContinuation::Retain,
        )
        .await
        .retained
        .unwrap();
        assert_eq!(
            retained.record.execution_state(),
            claimed.record.execution_state()
        );
        assert_eq!(retained.record.attempt(), claimed.record.attempt());
        assert_eq!(
            read_operation(&db, scope, operation.operation_id())
                .await
                .unwrap()
                .as_ref(),
            Some(&retained.record)
        );
        // The holder's own writer needs a supervised restart to take it.
        let OperationPointerObservation::ClaimedByCurrentWriter(same) =
            observe_operation_pointer(&db, operation.operation_id(), holder, 0)
                .await
                .unwrap()
        else {
            panic!("the retained claim belongs to its writer");
        };
        assert!(claim_operation(
            &db,
            &same,
            holder,
            ClaimSequence::new(2).unwrap(),
            0,
            ClaimPermission::Normal,
        )
        .await
        .unwrap()
        .is_none());

        // Another writer takes the operation over; the holder's next step
        // finds its claim superseded before it prepares and writes nothing.
        let taker = WriterEpoch::from_bytes([95; 16]).unwrap();
        let taken = claim(&db, &retained.record, taker, 1).await;
        let superseded = execute_claimed_step_with_evidence(
            &db,
            &retained,
            &UnpreparedDriver,
            SearchIndexBackfillLimits::default().batch(),
            0,
            ClaimContinuation::Retain,
            &dropped::Registry::default(),
        )
        .await
        .unwrap();
        assert_eq!(
            superseded.evidence.outcome,
            CommittedOperationStep::TransientFailure
        );
        assert!(superseded.retained.is_none());
        assert_eq!(
            read_operation(&db, scope, operation.operation_id())
                .await
                .unwrap()
                .as_ref(),
            Some(&taken.record)
        );

        // An abort supersedes the new holder's retained claim the same way.
        let retained = step(
            &db,
            &taken,
            IndexOperationStepResult::Progressed(activate_progress(2)),
            ClaimContinuation::Retain,
        )
        .await
        .retained
        .unwrap();
        let aborted = abort_operation(&db, scope, operation.operation_id())
            .await
            .unwrap();
        let superseded = execute_claimed_step_with_evidence(
            &db,
            &retained,
            &UnpreparedDriver,
            SearchIndexBackfillLimits::default().batch(),
            0,
            ClaimContinuation::Retain,
            &dropped::Registry::default(),
        )
        .await
        .unwrap();
        assert_eq!(
            superseded.evidence.outcome,
            CommittedOperationStep::TransientFailure
        );
        assert_eq!(
            read_operation(&db, scope, operation.operation_id())
                .await
                .unwrap()
                .as_ref(),
            Some(&aborted),
            "an aborted build never activates from a stale claim"
        );
        db.close().await.unwrap();
    }

    /// An abort that commits while a step prepares, after the early revision
    /// check, is caught by the step transaction: nothing is staged, nothing
    /// commits, and the build never activates.
    #[tokio::test]
    async fn an_abort_during_preparation_supersedes_the_step() {
        struct AbortingDriver;

        #[async_trait]
        impl IndexOperationDriver for AbortingDriver {
            fn family(&self) -> IndexOperationFamily {
                IndexOperationFamily::Secondary
            }

            async fn prepare_step(
                &self,
                db: &Db,
                scope: DataScope,
                operation: &IndexOperationRecord,
                _limits: SearchIndexBatchLimits,
            ) -> Result<PreparedIndexOperationStep> {
                abort_operation(db, scope, operation.operation_id()).await?;
                Ok(PreparedIndexOperationStep::driver_owned(
                    self.family(),
                    Box::new(()),
                ))
            }

            async fn step(
                &self,
                _db: &Db,
                _transaction: &DbTransaction,
                _scope: DataScope,
                _operation: &IndexOperationRecord,
                _preparation: DriverPreparation<'_>,
                _limits: SearchIndexBatchLimits,
            ) -> Result<IndexOperationStepExecution> {
                panic!("a superseded claim must not stage a step");
            }
        }

        let scope = DataScope::LegacyUnscoped;
        let db = db("outbox-abort-during-prepare").await;
        let (index, operation) = fixture(96);
        enqueue_operation(
            &db,
            scope,
            ExpectedCanonicalRevision::Absent,
            &index,
            &operation,
        )
        .await
        .unwrap();
        let claimed = claim(
            &db,
            &operation,
            WriterEpoch::from_bytes([96; 16]).unwrap(),
            1,
        )
        .await;
        let executed = execute_claimed_step_with_evidence(
            &db,
            &claimed,
            &AbortingDriver,
            SearchIndexBackfillLimits::default().batch(),
            0,
            ClaimContinuation::Retain,
            &dropped::Registry::default(),
        )
        .await
        .unwrap();
        assert_eq!(
            executed.evidence.outcome,
            CommittedOperationStep::TransientFailure
        );
        assert!(executed.retained.is_none());
        let current = read_operation(&db, scope, operation.operation_id())
            .await
            .unwrap()
            .unwrap();
        assert!(
            matches!(
                current.progress(),
                IndexOperationProgress::SecondaryBuild(SecondaryBuildProgress::Aborting(_))
            ),
            "the abort stands and the build never activates"
        );
        db.close().await.unwrap();
    }
}
