//! Feature-gated control and evidence contracts for Index V2 lifecycle testing.
//!
//! The production worker remains the only lifecycle implementation. This module
//! can open the same drivers with background discovery disabled, then advance
//! one exact durable operation. The controller is deliberately stateless and
//! borrows [`HelixDB`] for every call.
//!
//! ```
//! use db::index_lifecycle_testing::{
//!     LifecycleTestController, LifecycleTestScheduling,
//! };
//!
//! let controller = LifecycleTestController::new();
//! assert_ne!(LifecycleTestScheduling::Explicit, LifecycleTestScheduling::Automatic);
//! let _ = controller;
//! ```

use std::num::{NonZeroU64, NonZeroUsize};
use std::ops::Range;
use std::sync::atomic::{AtomicBool, AtomicU64, Ordering};
use std::sync::{Arc, Weak};
use std::time::Instant;

use slatedb::object_store::ObjectStoreExt;

use crate::encoding::keys::scope::DataScope;
use crate::encoding::property::{encode_properties, Property};
use crate::encoding::v2::keys::ManagedIndexKey as IndexKey;
use crate::encoding::v2::keys::{DataKey, DataKeyKind, NodePropertyKey};
use crate::error::{HelixDbError, Result};
use crate::index_lifecycle::outbox::{self, ClaimPermission, OperationPointerObservation};
use crate::index_lifecycle::work;
use crate::index_lifecycle::{
    IndexDdlReceipt, IndexOperationExecutionState, IndexOperationId, IndexOperationPublicProgress,
    IndexOperationStage, IndexOperationStatus, TextBuildProgress, TextBuildStage,
    TextManifestValidationProgress, ValidatedDynamicIndexDefinition,
};
use crate::{
    DbConfig, HelixDB, HelixDbMode, HelixDbSource, HelixStorage, IndexLifecycleScheduling,
    WriterOpenMode,
};

mod contracts;
mod substring_rows;
mod text_generation_rows;

pub(crate) use substring_rows::{expected_substring_documents, substring_index_documents};
pub use text_generation_rows::{
    damage_text_build, damage_text_split_object, restore_text_split_object,
    text_compaction_pointer_count, text_manifest_row_counts, text_manifest_split_counts,
    TextBuildDamage, TextSplitObjectDamage,
};

/// Current managed-index storage version, for contracts that assert what a
/// build or migration publishes.
pub const CURRENT_INDEX_STORAGE_VERSION: u16 =
    crate::index_lifecycle::CURRENT_INDEX_STORAGE_VERSION;

/// Serializes acceptance contracts that share the process-global failpoint slot.
static LIFECYCLE_CONTRACT_LOCK: tokio::sync::Mutex<()> = tokio::sync::Mutex::const_new(());

static TEXT_SEARCH_PAGE_BARRIER: std::sync::Mutex<Option<Weak<TextSearchPageBarrierState>>> =
    std::sync::Mutex::new(None);

#[derive(Debug)]
struct TextSearchPageBarrierState {
    page: u32,
    entered: AtomicBool,
    released: AtomicBool,
    changed: tokio::sync::Notify,
}

/// One feature-gated pause immediately before a selected text manifest page is loaded.
///
/// The hook is absent from ordinary builds and is inert until a lifecycle test
/// owns this handle. Dropping the handle releases every paused search.
#[derive(Debug)]
pub struct TextSearchPageBarrier {
    state: Arc<TextSearchPageBarrierState>,
}

impl TextSearchPageBarrier {
    /// Waits until a search has reached the selected page boundary.
    pub async fn wait_until_entered(&self) {
        loop {
            let notified = self.state.changed.notified();
            if self.state.entered.load(Ordering::Acquire) {
                return;
            }
            notified.await;
        }
    }

    /// Allows paused searches to continue.
    pub fn release(&self) {
        self.state.released.store(true, Ordering::Release);
        self.state.changed.notify_waiters();
    }
}

impl Drop for TextSearchPageBarrier {
    fn drop(&mut self) {
        self.release();
        let mut armed = TEXT_SEARCH_PAGE_BARRIER
            .lock()
            .expect("text search page barrier mutex is healthy");
        if armed
            .as_ref()
            .is_some_and(|state| Weak::ptr_eq(state, &Arc::downgrade(&self.state)))
        {
            *armed = None;
        }
    }
}

/// Arms one process-local pause before a selected manifest page is loaded.
pub fn arm_text_search_page_barrier(page: u32) -> TextSearchPageBarrier {
    let state = Arc::new(TextSearchPageBarrierState {
        page,
        entered: AtomicBool::new(false),
        released: AtomicBool::new(false),
        changed: tokio::sync::Notify::new(),
    });
    let mut armed = TEXT_SEARCH_PAGE_BARRIER
        .lock()
        .expect("text search page barrier mutex is healthy");
    assert!(
        armed.as_ref().and_then(Weak::upgrade).is_none(),
        "only one text search page barrier may be armed"
    );
    *armed = Some(Arc::downgrade(&state));
    TextSearchPageBarrier { state }
}

pub(crate) async fn pause_text_search_before_manifest_page(page: u32) {
    let state = TEXT_SEARCH_PAGE_BARRIER
        .lock()
        .expect("text search page barrier mutex is healthy")
        .as_ref()
        .and_then(Weak::upgrade);
    let Some(state) = state else {
        return;
    };
    if state.page != page || state.released.load(Ordering::Acquire) {
        return;
    }
    state.entered.store(true, Ordering::Release);
    state.changed.notify_waiters();
    loop {
        let notified = state.changed.notified();
        if state.released.load(Ordering::Acquire) {
            return;
        }
        notified.await;
    }
}

/// Runs the small deterministic lifecycle matrix through explicit production drivers.
///
/// This entry point exists for the dedicated integration-test target. It is
/// feature-gated with the rest of this module and is not part of normal builds.
pub async fn run_deterministic_lifecycle_contracts() {
    let _guard = LIFECYCLE_CONTRACT_LOCK.lock().await;
    contracts::run().await;
}

/// Runs deterministic secondary backfill/mutation and unique-retry contracts.
pub async fn run_deterministic_lifecycle_mutation_contracts() {
    let _guard = LIFECYCLE_CONTRACT_LOCK.lock().await;
    contracts::run_mutations().await;
}

/// Runs late-mutation convergence for every supported managed index shape.
pub async fn run_deterministic_all_index_validation_contracts() {
    let _guard = LIFECYCLE_CONTRACT_LOCK.lock().await;
    contracts::run_all_index_validation_mutations().await;
}

/// Runs text builds whose scanned entities change before partition construction.
pub async fn run_deterministic_text_build_reconciliation_contracts() {
    let _guard = LIFECYCLE_CONTRACT_LOCK.lock().await;
    contracts::run_text_build_reconciliation().await;
}

/// Runs substring builds, publication, compaction, reopen and drop for node
/// and edge indexes, checking the generation's exact documents after each.
pub async fn run_deterministic_substring_lifecycle_contracts() {
    let _guard = LIFECYCLE_CONTRACT_LOCK.lock().await;
    contracts::run_substring_lifecycle().await;
}

/// Runs secondary builds that must activate under uninterrupted public writes.
pub async fn run_secondary_sustained_write_contracts() {
    let _guard = LIFECYCLE_CONTRACT_LOCK.lock().await;
    contracts::run_secondary_sustained_writes().await;
}

/// Runs public secondary/vector writes at every exact build boundary.
pub async fn run_secondary_vector_public_boundary_contracts() {
    let _guard = LIFECYCLE_CONTRACT_LOCK.lock().await;
    contracts::run_secondary_vector_public_boundaries().await;
}

/// Runs retry-safe concurrent CREATE convergence for every family.
pub async fn run_deterministic_lifecycle_race_contracts() {
    let _guard = LIFECYCLE_CONTRACT_LOCK.lock().await;
    contracts::run_races().await;
}

/// Runs repeated same-checkpoint failure and recovery contracts for every family.
pub async fn run_deterministic_lifecycle_fault_contracts() {
    let _guard = LIFECYCLE_CONTRACT_LOCK.lock().await;
    contracts::run_repeated_faults().await;
}

/// Runs tenant build, drop, and abort recovery through a cold reopen after
/// every persisted checkpoint.
pub async fn run_deterministic_lifecycle_reopen_contracts() {
    let _guard = LIFECYCLE_CONTRACT_LOCK.lock().await;
    contracts::run_tenant_reopen_recovery().await;
}

/// Injects one recoverable process-local error at a stable outbox boundary.
pub(crate) fn inject_index_outbox_error_once(name: &str) -> Result<()> {
    let Some(failpoint) = crate::index_lifecycle::failpoints::IndexOutboxFailpoint::parse(name)
    else {
        return Err(HelixDbError::Config(format!(
            "unknown Index V2 outbox failpoint {name}"
        )));
    };
    crate::index_lifecycle::failpoints::inject_once(failpoint)
}

/// Injects one recoverable error that only the named operation can consume.
pub fn inject_index_outbox_error_once_for_operation(
    name: &str,
    operation_id: IndexOperationId,
) -> Result<()> {
    let Some(failpoint) = crate::index_lifecycle::failpoints::IndexOutboxFailpoint::parse(name)
    else {
        return Err(HelixDbError::Config(format!(
            "unknown Index V2 outbox failpoint {name}"
        )));
    };
    crate::index_lifecycle::failpoints::inject_for_operation_once(failpoint, operation_id)
}

/// Reports whether the most recently injected one-shot error fired.
pub(crate) fn index_outbox_error_was_triggered() -> bool {
    crate::index_lifecycle::failpoints::was_triggered()
}

/// Runtime scheduling used by lifecycle test handles.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum LifecycleTestScheduling {
    /// Preserve the ordinary configured background worker behavior.
    Automatic,
    /// Install every driver but require explicit single-step dispatch.
    Explicit,
}

impl LifecycleTestScheduling {
    const fn internal(self) -> IndexLifecycleScheduling {
        match self {
            Self::Automatic => IndexLifecycleScheduling::Configured,
            Self::Explicit => IndexLifecycleScheduling::ExplicitOnly,
        }
    }
}

/// Exact durable work item selected for one explicit turn.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum LifecycleWorkTarget {
    /// One canonical build, drop, or abort operation.
    Operation {
        /// Namespace containing the canonical operation.
        scope: DataScope,
        /// Stable operation identity.
        operation_id: IndexOperationId,
    },
}

/// Internal text-manifest validation lane exposed only to lifecycle tests.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum TextManifestValidationLane {
    /// Page, split-count, and blob validation.
    Pages,
    /// Root validation, including empty partitions.
    Roots,
    /// Entity-state ownership and root-revision validation.
    EntityStates,
}

/// Closed lifecycle stage family used by the harness crash matrix.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum LifecycleStage {
    /// Build, drop, or abort operation stage.
    Operation(IndexOperationStage),
}

/// Presence of one exact durable checkpoint before or after a step.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum LifecycleCheckpoint {
    /// The target still has durable work state.
    Present {
        /// Typed lifecycle stage.
        stage: LifecycleStage,
        /// Monotonic revision of the exact durable operation, intent, or root.
        durable_revision: u64,
        /// Cumulative operation counters; non-operation lanes retain zeroes.
        progress: IndexOperationPublicProgress,
    },
    /// The target has no remaining durable runnable record.
    Absent,
}

/// Closed outcome of one controller turn.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum LifecycleStepOutcome {
    /// A durable checkpoint advanced.
    Progressed,
    /// The exact work item was released with retry backoff.
    TransientFailure,
    /// The operation or owning build became explicitly blocked.
    Blocked,
    /// The canonical operation completed.
    Completed,
    /// The target is already terminal and no dispatch was attempted.
    AlreadyTerminal,
    /// The persisted retry deadline has not elapsed.
    Delayed {
        /// Remaining persisted delay.
        delay_millis: u64,
    },
    /// A stale discovery pointer was removed.
    StalePointerRemoved,
    /// A GC root disappeared or has no runnable phase.
    Idle,
}

/// Actual bounded resources consumed by one committed controller turn.
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq)]
pub struct LifecycleStepResourceUsage {
    /// Authoritative source entities admitted by the step.
    pub entities: u64,
    /// Source bytes admitted by the step.
    pub input_bytes: u64,
    /// Physical write/delete operations staged by the step.
    pub output_operations: u64,
    /// Physical output bytes staged by the step.
    pub output_bytes: u64,
    /// Bytes in one indivisible vector output, when applicable.
    pub vector_output_bytes: u64,
    /// Bytes in one text artifact/upload, when applicable.
    pub text_artifact_bytes: u64,
    /// Content-addressed text bytes submitted to object storage.
    pub text_upload_bytes: u64,
    /// Number of immutable text artifacts selected by one compaction.
    pub text_compaction_fan_in: u64,
    /// Text compaction input bytes, when applicable.
    pub text_compaction_input_bytes: u64,
    /// Peak temporary bytes required by one text compaction.
    pub text_temporary_bytes: u64,
    /// Encoded text manifest page bytes, when applicable.
    pub text_manifest_page_bytes: u64,
    /// Encoded text manifest root bytes, when applicable.
    pub text_manifest_root_bytes: u64,
}

/// Evidence returned after one exact explicit lifecycle turn.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct LifecycleStepEvidence {
    /// Exact requested work item.
    pub target: LifecycleWorkTarget,
    /// Durable checkpoint observed before dispatch.
    pub before: LifecycleCheckpoint,
    /// Closed result of dispatch.
    pub outcome: LifecycleStepOutcome,
    /// Durable checkpoint observed after dispatch.
    pub after: LifecycleCheckpoint,
    /// Actual bounded resource delta for this turn.
    pub resources: LifecycleStepResourceUsage,
    /// End-to-end controller latency in microseconds.
    pub elapsed_micros: u64,
}

const OPERATION_STAGE_COUNT: usize = 22;
const LIFECYCLE_STAGE_COUNT: usize = OPERATION_STAGE_COUNT;
const WORKER_TASK_KIND_COUNT: usize = 3;

/// One non-empty automatic-worker stage-transition counter.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct LifecycleStageTransitionCount {
    /// Stage observed before the committed turn.
    pub before: LifecycleStage,
    /// Stage observed after the committed turn.
    pub after: LifecycleStage,
    /// Number of turns with this transition.
    pub count: u64,
}

/// Bounded aggregate metrics from an automatically scheduled writer.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct AutomaticLifecycleMetricsSnapshot {
    /// Total operation turns observed by the automatic worker.
    pub operation_steps: u64,
    /// Non-zero cells from the fixed stage-transition matrix.
    pub stage_transitions: Vec<LifecycleStageTransitionCount>,
    /// Bounded dispatcher concurrency and recovery counters.
    pub worker: LifecycleWorkerMetrics,
}

/// Dispatcher concurrency and recovery evidence from one writer runtime.
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq)]
pub struct LifecycleWorkerMetrics {
    /// Highest total number of concurrently executing lifecycle tasks.
    pub max_in_flight: u64,
    /// Highest concurrently executing secondary operation count.
    pub max_secondary_in_flight: u64,
    /// Highest concurrently executing vector operation count.
    pub max_vector_in_flight: u64,
    /// Highest concurrently executing text operation count.
    pub max_text_in_flight: u64,
    /// Claims lost to a concurrent durable state change.
    pub claim_conflicts: u64,
    /// Worker cycles terminated by a task or dispatcher failure.
    pub failures: u64,
    /// Spawned tasks that panicked or were cancelled unexpectedly.
    pub panics: u64,
    /// Supervised same-epoch worker restarts.
    pub restarts: u64,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) enum AutomaticLifecycleTaskKind {
    Secondary,
    Vector,
    Text,
}

impl AutomaticLifecycleTaskKind {
    const fn index(self) -> usize {
        match self {
            Self::Secondary => 0,
            Self::Vector => 1,
            Self::Text => 2,
        }
    }
}

/// Atomic, fixed-capacity accumulator owned by one writer runtime.
pub(crate) struct AutomaticLifecycleMetrics {
    operation_steps: AtomicU64,
    stage_transitions: [AtomicU64; LIFECYCLE_STAGE_COUNT * LIFECYCLE_STAGE_COUNT],
    worker_in_flight: [AtomicU64; WORKER_TASK_KIND_COUNT],
    worker_in_flight_maxima: [AtomicU64; WORKER_TASK_KIND_COUNT],
    worker_total_in_flight: AtomicU64,
    worker_max_in_flight: AtomicU64,
    worker_claim_conflicts: AtomicU64,
    worker_failures: AtomicU64,
    worker_panics: AtomicU64,
    worker_restarts: AtomicU64,
}

pub(crate) struct AutomaticLifecycleTaskGuard {
    metrics: Arc<AutomaticLifecycleMetrics>,
    kind: AutomaticLifecycleTaskKind,
}

impl Drop for AutomaticLifecycleTaskGuard {
    fn drop(&mut self) {
        self.metrics.worker_in_flight[self.kind.index()].fetch_sub(1, Ordering::Relaxed);
        self.metrics
            .worker_total_in_flight
            .fetch_sub(1, Ordering::Relaxed);
    }
}

impl AutomaticLifecycleMetrics {
    pub(crate) fn new() -> Self {
        Self {
            operation_steps: AtomicU64::new(0),
            stage_transitions: std::array::from_fn(|_| AtomicU64::new(0)),
            worker_in_flight: std::array::from_fn(|_| AtomicU64::new(0)),
            worker_in_flight_maxima: std::array::from_fn(|_| AtomicU64::new(0)),
            worker_total_in_flight: AtomicU64::new(0),
            worker_max_in_flight: AtomicU64::new(0),
            worker_claim_conflicts: AtomicU64::new(0),
            worker_failures: AtomicU64::new(0),
            worker_panics: AtomicU64::new(0),
            worker_restarts: AtomicU64::new(0),
        }
    }

    pub(crate) fn begin_worker_task(
        self: &Arc<Self>,
        kind: AutomaticLifecycleTaskKind,
    ) -> AutomaticLifecycleTaskGuard {
        let kind_in_flight = self.worker_in_flight[kind.index()]
            .fetch_add(1, Ordering::Relaxed)
            .saturating_add(1);
        self.worker_in_flight_maxima[kind.index()].fetch_max(kind_in_flight, Ordering::Relaxed);
        let total = self
            .worker_total_in_flight
            .fetch_add(1, Ordering::Relaxed)
            .saturating_add(1);
        self.worker_max_in_flight
            .fetch_max(total, Ordering::Relaxed);
        AutomaticLifecycleTaskGuard {
            metrics: Arc::clone(self),
            kind,
        }
    }

    pub(crate) fn observe_worker_claim_conflict(&self) {
        saturating_atomic_add(&self.worker_claim_conflicts, 1);
    }

    pub(crate) fn observe_worker_failure(&self) {
        saturating_atomic_add(&self.worker_failures, 1);
    }

    pub(crate) fn observe_worker_panic(&self) {
        saturating_atomic_add(&self.worker_panics, 1);
    }

    pub(crate) fn observe_worker_restart(&self) {
        saturating_atomic_add(&self.worker_restarts, 1);
    }

    pub(crate) fn observe_operation(&self, evidence: outbox::CommittedOperationStepEvidence) {
        saturating_atomic_add(&self.operation_steps, 1);
        self.observe(
            LifecycleStage::Operation(evidence.before_stage),
            LifecycleStage::Operation(evidence.after_stage),
        );
    }

    fn observe(&self, before: LifecycleStage, after: LifecycleStage) {
        let before = lifecycle_stage_index(before);
        let after = lifecycle_stage_index(after);
        saturating_atomic_add(
            &self.stage_transitions[before * LIFECYCLE_STAGE_COUNT + after],
            1,
        );
    }

    pub(crate) fn snapshot(&self) -> AutomaticLifecycleMetricsSnapshot {
        let mut stage_transitions = Vec::new();
        for before in 0..LIFECYCLE_STAGE_COUNT {
            for after in 0..LIFECYCLE_STAGE_COUNT {
                let count = self.stage_transitions[before * LIFECYCLE_STAGE_COUNT + after]
                    .load(Ordering::Relaxed);
                if count > 0 {
                    stage_transitions.push(LifecycleStageTransitionCount {
                        before: lifecycle_stage_from_index(before),
                        after: lifecycle_stage_from_index(after),
                        count,
                    });
                }
            }
        }
        AutomaticLifecycleMetricsSnapshot {
            operation_steps: self.operation_steps.load(Ordering::Relaxed),
            stage_transitions,
            worker: LifecycleWorkerMetrics {
                max_in_flight: self.worker_max_in_flight.load(Ordering::Relaxed),
                max_secondary_in_flight: self.worker_in_flight_maxima[0].load(Ordering::Relaxed),
                max_vector_in_flight: self.worker_in_flight_maxima[1].load(Ordering::Relaxed),
                max_text_in_flight: self.worker_in_flight_maxima[2].load(Ordering::Relaxed),
                claim_conflicts: self.worker_claim_conflicts.load(Ordering::Relaxed),
                failures: self.worker_failures.load(Ordering::Relaxed),
                panics: self.worker_panics.load(Ordering::Relaxed),
                restarts: self.worker_restarts.load(Ordering::Relaxed),
            },
        }
    }
}

fn saturating_atomic_add(value: &AtomicU64, increment: u64) {
    let _ = value.fetch_update(Ordering::Relaxed, Ordering::Relaxed, |current| {
        Some(current.saturating_add(increment))
    });
}

fn lifecycle_stage_index(stage: LifecycleStage) -> usize {
    match stage {
        LifecycleStage::Operation(stage) => operation_stage_index(stage),
    }
}

fn lifecycle_stage_from_index(index: usize) -> LifecycleStage {
    match index {
        0..OPERATION_STAGE_COUNT => LifecycleStage::Operation(operation_stage_from_index(index)),
        _ => unreachable!("fixed lifecycle stage matrix index is in range"),
    }
}

fn operation_stage_index(stage: IndexOperationStage) -> usize {
    operation_stages()
        .into_iter()
        .position(|candidate| candidate == stage)
        .expect("every typed operation stage belongs to the fixed metrics matrix")
}

fn operation_stage_from_index(index: usize) -> IndexOperationStage {
    operation_stages()[index]
}

const fn operation_stages() -> [IndexOperationStage; OPERATION_STAGE_COUNT] {
    [
        IndexOperationStage::Scan,
        IndexOperationStage::ScanPartitions,
        IndexOperationStage::CatchUp,
        IndexOperationStage::Validate,
        IndexOperationStage::ValidateDescriptor,
        IndexOperationStage::ValidateLegacyPhysical,
        IndexOperationStage::Compact,
        IndexOperationStage::PrepareManifests,
        IndexOperationStage::ValidateManifests,
        IndexOperationStage::Activate,
        IndexOperationStage::DeleteEntries,
        IndexOperationStage::RetireCache,
        IndexOperationStage::DeletePhysical,
        IndexOperationStage::DeleteDeltas,
        IndexOperationStage::DeleteMetadata,
        IndexOperationStage::Finalize,
        IndexOperationStage::AbortingDeleteEntries,
        IndexOperationStage::AbortingRetireCache,
        IndexOperationStage::AbortingDeletePhysical,
        IndexOperationStage::AbortingDeleteDeltas,
        IndexOperationStage::AbortingDeleteMetadata,
        IndexOperationStage::AbortingFinalize,
    ]
}

/// Bounded discovery result for each independently scheduled lifecycle lane.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct LifecycleWorkPage {
    /// Exact runnable operation identities found in this page.
    pub targets: Vec<LifecycleWorkTarget>,
    /// Whether every lane was exhausted within the requested per-lane bound.
    pub exhausted: bool,
}

/// Stateless explicit controller; every operation borrows its database owner.
#[derive(Debug, Clone, Copy, Default)]
pub struct LifecycleTestController;

impl LifecycleTestController {
    /// Constructs a stateless controller.
    pub const fn new() -> Self {
        Self
    }

    /// Seeds authoritative node-property rows in bounded setup transactions.
    ///
    /// This test-only setup boundary reserves IDs through the production
    /// allocator and serializes rows through the canonical typed codecs. It
    /// keeps each row's label bitmap, as a graph write does, since builds read
    /// their label's rows through it, but deliberately maintains no index, so
    /// callers must invoke it only before accepting the index build whose
    /// source snapshot they are testing.
    pub async fn seed_node_property_rows<F>(
        &self,
        db: &HelixDB,
        scope: DataScope,
        row_count: NonZeroU64,
        batch_rows: NonZeroUsize,
        properties: F,
    ) -> Result<Range<u64>>
    where
        F: Fn(u64) -> Vec<Property>,
    {
        let HelixStorage::Writer(writer) = db.storage() else {
            return Err(HelixDbError::WriterModeRequired {
                actual: db.mode().as_str(),
            });
        };
        let ids = writer.node_ids().allocate_batch(row_count.get()).await?;
        let batch_rows = u64::try_from(batch_rows.get()).map_err(|_| {
            HelixDbError::Config("lifecycle seed batch rows exceed u64".to_string())
        })?;
        let mut batch_start = ids.start;
        while batch_start < ids.end {
            let batch_end = ids.end.min(batch_start.saturating_add(batch_rows));
            let transaction = writer.db().begin(slatedb::IsolationLevel::Snapshot)?;
            for entity_id in batch_start..batch_end {
                let properties = properties(entity_id);
                transaction.put(
                    DataKey::Data {
                        scope,
                        kind: DataKeyKind::NodeProperty(NodePropertyKey::new(entity_id)),
                    }
                    .to_bytes(),
                    encode_properties(&properties),
                )?;
                crate::index_lifecycle::label_source::testing::stage_labels(
                    &transaction,
                    scope,
                    crate::index_lifecycle::IndexElementKind::Node,
                    entity_id,
                    &[],
                    &properties,
                )
                .await;
            }
            transaction.commit().await?;
            batch_start = batch_end;
        }
        Ok(ids)
    }

    /// Advances exactly one selected work item through the production driver.
    pub async fn advance(
        &self,
        db: &HelixDB,
        target: LifecycleWorkTarget,
    ) -> Result<LifecycleStepEvidence> {
        db.advance_index_lifecycle_lifecycle_test_work(target, None)
            .await
    }

    /// Advances one item using a caller-owned logical wall-clock observation.
    ///
    /// Subprocess recovery matrices use monotonically increasing values to
    /// cross persisted retry deadlines without making exhaustive crash tests
    /// sleep. The production driver still derives and commits every deadline.
    pub async fn advance_at_unix_millis(
        &self,
        db: &HelixDB,
        target: LifecycleWorkTarget,
        now_unix_millis: u64,
    ) -> Result<LifecycleStepEvidence> {
        db.advance_index_lifecycle_lifecycle_test_work(target, Some(now_unix_millis))
            .await
    }

    /// Discovers a bounded page from every durable lifecycle work lane.
    ///
    /// The limit applies independently to operations, uploads, and GC roots so
    /// one busy lane cannot starve another lane from a deterministic turn.
    pub async fn discover(
        &self,
        db: &HelixDB,
        per_lane_limit: NonZeroUsize,
    ) -> Result<LifecycleWorkPage> {
        db.discover_index_lifecycle_lifecycle_test_work(per_lane_limit)
            .await
    }

    /// Point-reads one exact target without claiming or advancing it.
    pub async fn inspect(
        &self,
        db: &HelixDB,
        target: LifecycleWorkTarget,
    ) -> Result<LifecycleCheckpoint> {
        db.inspect_index_lifecycle_lifecycle_test_work(target).await
    }

    /// Returns the exact internal text-manifest validation lane, when present.
    pub async fn text_manifest_validation_lane(
        &self,
        db: &HelixDB,
        scope: DataScope,
        operation_id: IndexOperationId,
    ) -> Result<Option<TextManifestValidationLane>> {
        let writer = db.lifecycle_test_writer_db()?;
        let Some((actual_scope, operation)) =
            outbox::read_queued_operation(writer, operation_id).await?
        else {
            return Ok(None);
        };
        if actual_scope != scope {
            return Err(HelixDbError::InvariantViolation(
                "text validation lane observer names the wrong scope".to_string(),
            ));
        }
        Ok(match operation.progress() {
            crate::index_lifecycle::IndexOperationProgress::TextBuild(
                TextBuildProgress::Constructing(TextBuildStage::ValidateManifests(progress)),
            ) => Some(match progress {
                TextManifestValidationProgress::Pages(_) => TextManifestValidationLane::Pages,
                TextManifestValidationProgress::Roots(_) => TextManifestValidationLane::Roots,
                TextManifestValidationProgress::EntityStates(_) => {
                    TextManifestValidationLane::EntityStates
                }
            }),
            crate::index_lifecycle::IndexOperationProgress::SecondaryBuild(_)
            | crate::index_lifecycle::IndexOperationProgress::VectorBuild(_)
            | crate::index_lifecycle::IndexOperationProgress::TextBuild(_)
            | crate::index_lifecycle::IndexOperationProgress::SecondaryCleanup(_)
            | crate::index_lifecycle::IndexOperationProgress::VectorCleanup(_)
            | crate::index_lifecycle::IndexOperationProgress::TextCleanup(_) => None,
        })
    }

    /// Snapshots fixed-capacity metrics recorded by the automatic worker.
    ///
    /// The accumulator stores only atomic counters, maxima, and a fixed
    /// stage-transition matrix; its memory use does not grow with entity or
    /// step count.
    pub fn automatic_metrics(&self, db: &HelixDB) -> Result<AutomaticLifecycleMetricsSnapshot> {
        if db.inner.lifecycle_test_scheduling == IndexLifecycleScheduling::ExplicitOnly {
            return Err(HelixDbError::Config(
                "automatic lifecycle metrics require automatic test scheduling".to_string(),
            ));
        }
        Ok(db.inner.lifecycle_metrics.snapshot())
    }

    /// Rewrites one multi-split Active text manifest into two valid pages.
    ///
    /// Existing split bytes and live entity state are preserved exactly.
    pub async fn repage_active_text_manifest_for_testing(
        &self,
        db: &HelixDB,
        scope: DataScope,
        definition: &ValidatedDynamicIndexDefinition,
    ) -> Result<()> {
        let handles = db.active_index_handles_loaded(scope);
        let identity = definition.identity();
        let active = handles
            .iter()
            .find(|handle| handle.identity() == &identity)
            .ok_or_else(|| {
                HelixDbError::IndexNotFound(format!(
                    "active lifecycle test definition {:?}",
                    identity
                ))
            })?;
        let authority =
            crate::index_lifecycle::text::serving::ActiveTextServingAuthority::try_from_active(
                active,
            )?;
        let partition = work::TextPartition::Unpartitioned;
        let writer = db.lifecycle_test_writer_db()?;
        let root = crate::index_lifecycle::text::serving::load_active_manifest_root(
            writer, &authority, &partition,
        )
        .await?
        .ok_or_else(|| {
            HelixDbError::IndexCatalogCorruption(
                "unpartitioned re-page fixture has no manifest root".to_string(),
            )
        })?;
        if root.page_count() != 1 {
            return Err(HelixDbError::IndexCatalogCorruption(format!(
                "re-page fixture expected one source page, found {}",
                root.page_count()
            )));
        }
        let entries =
            crate::index_lifecycle::text::serving::load_active_manifest_page(writer, &root, 0)
                .await?;
        if entries.len() < 2 {
            return Err(HelixDbError::IndexCatalogCorruption(format!(
                "re-page fixture needs at least two splits, found {}",
                entries.len()
            )));
        }
        let root_typed = crate::encoding::v2::keys::TextManifestRootKey {
            index_id: authority.index_id(),
            generation: authority.generation(),
            partition: partition.fingerprint(),
        };
        let root_key = IndexKey::Data {
            scope,
            kind: crate::encoding::v2::keys::ScopedKey::TextManifestRoot(root_typed),
        }
        .to_bytes();
        let root_bytes = writer.get(&root_key).await?.ok_or_else(|| {
            HelixDbError::IndexCatalogCorruption(
                "re-page fixture lost its manifest root".to_string(),
            )
        })?;
        let root_value = crate::encoding::v2::values::decode_manifest_root(&root_bytes)?;
        let first_page = work::TextManifestPageValue::try_new(
            authority.index_id(),
            authority.generation(),
            partition.clone(),
            0,
            vec![entries[0]],
        )
        .expect("one existing split forms a valid first page");
        let second_page = work::TextManifestPageValue::try_new(
            authority.index_id(),
            authority.generation(),
            partition.clone(),
            1,
            entries[1..].to_vec(),
        )
        .expect("remaining existing splits form a valid second page");
        let next_root = work::TextManifestRootValue::try_new(
            authority.index_id(),
            authority.generation(),
            partition,
            root_value.revision().checked_next().map_err(|_| {
                HelixDbError::IndexCatalogCorruption(
                    "re-page fixture manifest revision is exhausted".to_string(),
                )
            })?,
            2,
            u64::try_from(entries.len()).expect("bounded split count fits u64"),
        )
        .expect("two non-empty fixture pages form a valid manifest root");

        let transaction = writer.begin(slatedb::IsolationLevel::SerializableSnapshot)?;
        for (page, value) in [(0, first_page), (1, second_page)] {
            transaction.put(
                IndexKey::Data {
                    scope,
                    kind: crate::encoding::v2::keys::ScopedKey::TextManifestPage(
                        crate::encoding::v2::keys::TextManifestPageKey {
                            root: root_typed,
                            page,
                        },
                    ),
                }
                .to_bytes(),
                crate::encoding::v2::values::encode_manifest_page(&value),
            )?;
        }
        transaction.put(
            root_key,
            crate::encoding::v2::values::encode_manifest_root(&next_root),
        )?;
        transaction.commit().await?;
        Ok(())
    }

    /// Installs one independently built donor split as a second Active manifest page.
    ///
    /// Production uses the full encoded page capacity. This test-only observer
    /// copies the donor's content-addressed object into the target namespace,
    /// then preserves both live split entries behind deterministic page
    /// boundaries for the otherwise enormous cross-page search/DROP race.
    pub async fn install_donor_split_for_search_race(
        &self,
        db: &HelixDB,
        donor: &HelixDB,
        scope: DataScope,
        definition: &ValidatedDynamicIndexDefinition,
    ) -> Result<Vec<[u8; 32]>> {
        let handles = db.active_index_handles_loaded(scope);
        let identity = definition.identity();
        let active = handles
            .iter()
            .find(|handle| handle.identity() == &identity)
            .ok_or_else(|| {
                HelixDbError::IndexNotFound(format!(
                    "active lifecycle test definition {:?}",
                    identity
                ))
            })?;
        let authority =
            crate::index_lifecycle::text::serving::ActiveTextServingAuthority::try_from_active(
                active,
            )?;
        let partition = work::TextPartition::Unpartitioned;
        let writer = db.lifecycle_test_writer_db()?;
        let root = crate::index_lifecycle::text::serving::load_active_manifest_root(
            writer, &authority, &partition,
        )
        .await?
        .ok_or_else(|| {
            HelixDbError::IndexCatalogCorruption(
                "unpartitioned search-race fixture has no manifest root".to_string(),
            )
        })?;
        if root.page_count() != 1 {
            return Err(HelixDbError::IndexCatalogCorruption(format!(
                "search-race fixture expected one source page, found {}",
                root.page_count()
            )));
        }
        let entries =
            crate::index_lifecycle::text::serving::load_active_manifest_page(writer, &root, 0)
                .await?;
        if entries.len() != 1 {
            return Err(HelixDbError::IndexCatalogCorruption(format!(
                "search-race target fixture needs exactly one split, found {}",
                entries.len()
            )));
        }
        let donor_handles = donor.active_index_handles_loaded(scope);
        let donor_active = donor_handles
            .iter()
            .find(|handle| handle.identity() == &identity)
            .ok_or_else(|| {
                HelixDbError::IndexNotFound(format!(
                    "active donor lifecycle test definition {:?}",
                    identity
                ))
            })?;
        let donor_authority =
            crate::index_lifecycle::text::serving::ActiveTextServingAuthority::try_from_active(
                donor_active,
            )?;
        let donor_writer = donor.lifecycle_test_writer_db()?;
        let donor_root = crate::index_lifecycle::text::serving::load_active_manifest_root(
            donor_writer,
            &donor_authority,
            &work::TextPartition::Unpartitioned,
        )
        .await?
        .ok_or_else(|| {
            HelixDbError::IndexCatalogCorruption(
                "unpartitioned donor search-race fixture has no manifest root".to_string(),
            )
        })?;
        if donor_root.page_count() != 1 {
            return Err(HelixDbError::IndexCatalogCorruption(format!(
                "search-race donor fixture expected one page, found {}",
                donor_root.page_count()
            )));
        }
        let donor_entries = crate::index_lifecycle::text::serving::load_active_manifest_page(
            donor_writer,
            &donor_root,
            0,
        )
        .await?;
        let [donor_entry] = donor_entries.as_slice() else {
            return Err(HelixDbError::IndexCatalogCorruption(format!(
                "search-race donor fixture needs exactly one split, found {}",
                donor_entries.len()
            )));
        };
        let donor_entry = *donor_entry;
        if donor_entry.blob() == entries[0].blob() {
            return Err(HelixDbError::IndexCatalogCorruption(
                "search-race donor and target unexpectedly produced the same blob".to_string(),
            ));
        }
        let donor_blob_path =
            crate::search::text::blob_object_store_path(donor.path(), *donor_entry.blob().hash());
        let target_blob_path =
            crate::search::text::blob_object_store_path(db.path(), *donor_entry.blob().hash());
        db.object_store()
            .copy(&donor_blob_path, &target_blob_path)
            .await?;

        let root_typed = crate::encoding::v2::keys::TextManifestRootKey {
            index_id: authority.index_id(),
            generation: authority.generation(),
            partition: partition.fingerprint(),
        };
        let root_key = IndexKey::Data {
            scope,
            kind: crate::encoding::v2::keys::ScopedKey::TextManifestRoot(root_typed),
        }
        .to_bytes();
        let root_bytes = writer.get(&root_key).await?.ok_or_else(|| {
            HelixDbError::IndexCatalogCorruption(
                "search-race fixture lost its manifest root".to_string(),
            )
        })?;
        let root_value = crate::encoding::v2::values::decode_manifest_root(&root_bytes)?;
        let first_page = work::TextManifestPageValue::try_new(
            authority.index_id(),
            authority.generation(),
            partition.clone(),
            0,
            vec![entries[0]],
        )
        .expect("one existing split forms a valid first page");
        let second_page = work::TextManifestPageValue::try_new(
            authority.index_id(),
            authority.generation(),
            partition.clone(),
            1,
            vec![donor_entry],
        )
        .expect("the donor split forms a valid second page");
        let next_root = work::TextManifestRootValue::try_new(
            authority.index_id(),
            authority.generation(),
            partition,
            root_value.revision().checked_next().map_err(|_| {
                HelixDbError::IndexCatalogCorruption(
                    "search-race fixture manifest revision is exhausted".to_string(),
                )
            })?,
            2,
            2,
        )
        .expect("two non-empty fixture pages form a valid manifest root");

        let transaction = writer.begin(slatedb::IsolationLevel::SerializableSnapshot)?;
        for (page, value) in [(0, first_page), (1, second_page)] {
            let key = IndexKey::Data {
                scope,
                kind: crate::encoding::v2::keys::ScopedKey::TextManifestPage(
                    crate::encoding::v2::keys::TextManifestPageKey {
                        root: root_typed,
                        page,
                    },
                ),
            }
            .to_bytes();
            transaction.put(
                key,
                crate::encoding::v2::values::encode_manifest_page(&value),
            )?;
        }
        transaction.put(
            root_key,
            crate::encoding::v2::values::encode_manifest_root(&next_root),
        )?;
        transaction.commit().await?;
        Ok(vec![*donor_entry.blob().hash()])
    }

    /// Atomically enqueues one definition against the current graph watermark.
    pub async fn create_index(
        &self,
        db: &HelixDB,
        scope: DataScope,
        definition: ValidatedDynamicIndexDefinition,
        mode: helix_planner::ir::IndexCreateMode,
    ) -> Result<IndexDdlReceipt> {
        let writer = db.lifecycle_test_writer_db()?;
        let receipt =
            crate::index_lifecycle::lifecycle::create_index_operation_from_current_source(
                writer, scope, definition, mode,
            )
            .await?;
        if db.inner.lifecycle_test_scheduling != IndexLifecycleScheduling::ExplicitOnly {
            db.notify_index_worker();
        }
        Ok(receipt)
    }

    /// Atomically starts active cleanup or converts a build into abort cleanup.
    pub async fn drop_index(
        &self,
        db: &HelixDB,
        scope: DataScope,
        definition: &ValidatedDynamicIndexDefinition,
    ) -> Result<IndexDdlReceipt> {
        let _catalog_permit = db
            .inner
            .index_scope_gates
            .catalog_change_permit(scope)
            .await;
        let receipt = crate::index_lifecycle::lifecycle::drop_index_operation(
            db.lifecycle_test_writer_db()?,
            scope,
            definition,
        )
        .await?;
        if db.inner.lifecycle_test_scheduling != IndexLifecycleScheduling::ExplicitOnly {
            db.notify_index_worker();
        }
        Ok(receipt)
    }
}

impl HelixDB {
    /// Opens a writer with lifecycle scheduling controls.
    ///
    /// `Explicit` changes only runtime scheduling. It does not change or write a
    /// scheduling marker into the database.
    pub async fn open_for_index_lifecycle_testing(
        source: HelixDbSource,
        config: DbConfig,
        scheduling: LifecycleTestScheduling,
    ) -> Result<Self> {
        let (path, object_store, gc_boundary_files) = source.into_parts()?;
        Self::open_writer_inner_with_index_scheduling(
            path,
            object_store,
            gc_boundary_files,
            config,
            WriterOpenMode::Embedded,
            scheduling.internal(),
        )
        .await
    }

    /// Opens a lifecycle writer over a caller-provided fault-injectable store.
    ///
    /// The supplied object store remains the only persistence backend. This
    /// entry point adds explicit scheduling authority but no alternate
    /// database encoding.
    pub async fn open_with_object_store_for_index_lifecycle_testing(
        database: impl Into<String>,
        object_store: Arc<dyn slatedb::object_store::ObjectStore>,
        config: DbConfig,
        scheduling: LifecycleTestScheduling,
    ) -> Result<Self> {
        Self::open_writer_inner_with_index_scheduling(
            database.into(),
            object_store,
            crate::GcBoundaryFiles::AsConfigured,
            config,
            WriterOpenMode::Embedded,
            scheduling.internal(),
        )
        .await
    }

    async fn advance_index_lifecycle_lifecycle_test_work(
        &self,
        target: LifecycleWorkTarget,
        now_unix_millis: Option<u64>,
    ) -> Result<LifecycleStepEvidence> {
        if self.mode() != HelixDbMode::Writer {
            return Err(HelixDbError::WriterModeRequired {
                actual: self.mode().as_str(),
            });
        }
        if self.inner.lifecycle_test_scheduling != IndexLifecycleScheduling::ExplicitOnly {
            return Err(HelixDbError::Config(
                "explicit lifecycle stepping requires explicit test scheduling".to_string(),
            ));
        }
        match target {
            LifecycleWorkTarget::Operation {
                scope,
                operation_id,
            } => {
                self.advance_lifecycle_operation(target, scope, operation_id, now_unix_millis)
                    .await
            }
        }
    }

    async fn discover_index_lifecycle_lifecycle_test_work(
        &self,
        per_lane_limit: NonZeroUsize,
    ) -> Result<LifecycleWorkPage> {
        if self.mode() != HelixDbMode::Writer {
            return Err(HelixDbError::WriterModeRequired {
                actual: self.mode().as_str(),
            });
        }
        if self.inner.lifecycle_test_scheduling != IndexLifecycleScheduling::ExplicitOnly {
            return Err(HelixDbError::Config(
                "explicit lifecycle discovery requires explicit test scheduling".to_string(),
            ));
        }
        let db = self.lifecycle_test_writer_db()?;
        let operation_page = outbox::scan_operation_queue_page(
            db,
            None,
            outbox::OperationQueuePageSize::new(per_lane_limit.get())?,
        )
        .await?;
        let mut targets = Vec::with_capacity(operation_page.operation_ids.len());
        for operation_id in operation_page.operation_ids {
            let Some((scope, _operation)) = outbox::read_queued_operation(db, operation_id).await?
            else {
                continue;
            };
            targets.push(LifecycleWorkTarget::Operation {
                scope,
                operation_id,
            });
        }
        Ok(LifecycleWorkPage {
            targets,
            exhausted: operation_page.prefix_exhausted,
        })
    }

    async fn inspect_index_lifecycle_lifecycle_test_work(
        &self,
        target: LifecycleWorkTarget,
    ) -> Result<LifecycleCheckpoint> {
        if self.inner.lifecycle_test_scheduling != IndexLifecycleScheduling::ExplicitOnly {
            return Err(HelixDbError::Config(
                "explicit lifecycle inspection requires explicit test scheduling".to_string(),
            ));
        }
        let db = self.lifecycle_test_writer_db()?;
        match target {
            LifecycleWorkTarget::Operation {
                scope,
                operation_id,
            } => {
                self.operation_checkpoint_or_absent(db, scope, operation_id)
                    .await
            }
        }
    }

    async fn advance_lifecycle_operation(
        &self,
        target: LifecycleWorkTarget,
        scope: DataScope,
        operation_id: IndexOperationId,
        logical_now_unix_millis: Option<u64>,
    ) -> Result<LifecycleStepEvidence> {
        let started = Instant::now();
        let db = self.lifecycle_test_writer_db()?;
        let Some(before_record) = outbox::read_operation(db, scope, operation_id).await? else {
            return Err(HelixDbError::IndexOperationNotFound {
                operation_id: operation_id.as_uuid().to_string(),
            });
        };
        let before = operation_checkpoint(&before_record);
        if matches!(
            before_record.execution_state(),
            IndexOperationExecutionState::Blocked(_)
        ) {
            return Ok(step_evidence(
                target,
                before,
                LifecycleStepOutcome::Blocked,
                before,
                started,
                LifecycleStepResourceUsage::default(),
            ));
        }
        if matches!(
            before_record.execution_state(),
            IndexOperationExecutionState::Completed(_)
        ) {
            return Ok(step_evidence(
                target,
                before,
                LifecycleStepOutcome::AlreadyTerminal,
                before,
                started,
                LifecycleStepResourceUsage::default(),
            ));
        }

        let writer_epoch = self.lifecycle_test_writer_epoch().await?;
        let now_unix_millis = logical_now_unix_millis.unwrap_or_else(now_unix_millis);
        let observation =
            outbox::observe_operation_pointer(db, operation_id, writer_epoch, now_unix_millis)
                .await?;
        let (eligible, permission) = match observation {
            OperationPointerObservation::Eligible(eligible) => (eligible, ClaimPermission::Normal),
            OperationPointerObservation::ClaimedByCurrentWriter(eligible) => (
                eligible,
                ClaimPermission::SameEpochRecovery(outbox::SameEpochRecoveryProof::after_join(
                    writer_epoch,
                )),
            ),
            OperationPointerObservation::Delayed { delay_millis } => {
                return Ok(step_evidence(
                    target,
                    before,
                    LifecycleStepOutcome::Delayed { delay_millis },
                    before,
                    started,
                    LifecycleStepResourceUsage::default(),
                ));
            }
            OperationPointerObservation::StalePointerRemoved => {
                return Ok(step_evidence(
                    target,
                    before,
                    LifecycleStepOutcome::StalePointerRemoved,
                    LifecycleCheckpoint::Absent,
                    started,
                    LifecycleStepResourceUsage::default(),
                ));
            }
        };
        let Some((driver, limits)) = self
            .inner
            .index_capabilities
            .explicit_driver(eligible.record.family())
        else {
            return Err(HelixDbError::InvariantViolation(
                "explicit lifecycle operation has no installed family driver".to_string(),
            ));
        };
        let Some(claimed) = outbox::claim_operation(
            db,
            &eligible,
            writer_epoch,
            self.inner.index_claim_sequences.next()?,
            now_unix_millis,
            permission,
        )
        .await?
        else {
            let after = self
                .operation_checkpoint_or_absent(db, scope, operation_id)
                .await?;
            return Ok(step_evidence(
                target,
                before,
                LifecycleStepOutcome::Idle,
                after,
                started,
                resource_delta(before, after)?,
            ));
        };
        let committed = outbox::execute_claimed_step_with_evidence(
            db,
            &claimed,
            driver.as_ref(),
            limits,
            now_unix_millis,
            crate::index_lifecycle::ClaimContinuation::Release,
            self.lifecycle_test_writer()?.dropped(),
        )
        .await?
        .evidence;
        let outcome = match committed.outcome {
            outbox::CommittedOperationStep::Progressed => LifecycleStepOutcome::Progressed,
            outbox::CommittedOperationStep::TransientFailure => {
                LifecycleStepOutcome::TransientFailure
            }
            outbox::CommittedOperationStep::Blocked => LifecycleStepOutcome::Blocked,
            outbox::CommittedOperationStep::Completed => LifecycleStepOutcome::Completed,
        };
        let after = self
            .operation_checkpoint_or_absent(db, scope, operation_id)
            .await?;
        Ok(step_evidence(
            target,
            before,
            outcome,
            after,
            started,
            committed.resources.into(),
        ))
    }

    /// Puts the store back at the storage version before dropped-generation
    /// entries, as a store that has only been served by writers that do not
    /// move it: its drops and aborts then delete their rows one by one. An
    /// open with leave to migrate admits the store again, so a fixture
    /// calls this after each open.
    ///
    /// # Errors
    ///
    /// A read-only handle, a store that already holds an entry, or a failed
    /// read or write.
    pub async fn lifecycle_test_refuse_dropped_generation_entries(&self) -> Result<()> {
        crate::index_lifecycle::dropped::unadmit_fixture(self.lifecycle_test_writer_db()?).await
    }

    fn lifecycle_test_writer(&self) -> Result<&crate::HelixWriter> {
        let HelixStorage::Writer(writer) = self.storage() else {
            return Err(HelixDbError::WriterModeRequired {
                actual: self.mode().as_str(),
            });
        };
        Ok(writer)
    }

    fn lifecycle_test_writer_db(&self) -> Result<&slatedb::Db> {
        Ok(self.lifecycle_test_writer()?.db())
    }

    async fn lifecycle_test_writer_epoch(&self) -> Result<crate::index_lifecycle::WriterEpoch> {
        let worker = self.inner.index_worker.lock().await;
        let Some(worker) = worker.as_ref() else {
            return Err(
                self.background_task_missing(HelixDbError::InvariantViolation(
                    "explicit lifecycle controller has no worker epoch".to_string(),
                )),
            );
        };
        Ok(worker.writer_epoch())
    }

    async fn operation_checkpoint_or_absent(
        &self,
        db: &slatedb::Db,
        scope: DataScope,
        operation_id: IndexOperationId,
    ) -> Result<LifecycleCheckpoint> {
        Ok(
            match outbox::read_operation(db, scope, operation_id).await? {
                Some(record) => operation_checkpoint(&record),
                None => LifecycleCheckpoint::Absent,
            },
        )
    }
}

fn operation_checkpoint(
    record: &crate::index_lifecycle::IndexOperationRecord,
) -> LifecycleCheckpoint {
    let status = IndexOperationStatus::from_record(record);
    LifecycleCheckpoint::Present {
        stage: LifecycleStage::Operation(status.common().stage),
        durable_revision: record.operation_revision().get(),
        progress: status.common().progress,
    }
}

fn resource_delta(
    before: LifecycleCheckpoint,
    after: LifecycleCheckpoint,
) -> Result<LifecycleStepResourceUsage> {
    let (
        LifecycleCheckpoint::Present {
            progress: before, ..
        },
        LifecycleCheckpoint::Present {
            progress: after, ..
        },
    ) = (before, after)
    else {
        return Ok(LifecycleStepResourceUsage::default());
    };
    Ok(LifecycleStepResourceUsage {
        entities: after.entities.checked_sub(before.entities).ok_or_else(|| {
            HelixDbError::InvariantViolation(
                "lifecycle entity counter regressed across one step".to_string(),
            )
        })?,
        input_bytes: after
            .input_bytes
            .checked_sub(before.input_bytes)
            .ok_or_else(|| {
                HelixDbError::InvariantViolation(
                    "lifecycle input-byte counter regressed across one step".to_string(),
                )
            })?,
        output_operations: after
            .output_operations
            .checked_sub(before.output_operations)
            .ok_or_else(|| {
                HelixDbError::InvariantViolation(
                    "lifecycle output-operation counter regressed across one step".to_string(),
                )
            })?,
        output_bytes: after
            .output_bytes
            .checked_sub(before.output_bytes)
            .ok_or_else(|| {
                HelixDbError::InvariantViolation(
                    "lifecycle output-byte counter regressed across one step".to_string(),
                )
            })?,
        ..LifecycleStepResourceUsage::default()
    })
}

impl From<outbox::StepResourceUsage> for LifecycleStepResourceUsage {
    fn from(value: outbox::StepResourceUsage) -> Self {
        Self {
            entities: value.source_entities,
            input_bytes: value.input_bytes,
            output_operations: value.physical_operations,
            output_bytes: value.output_bytes,
            vector_output_bytes: value.single_vector_output_bytes,
            text_artifact_bytes: value.text_artifact_bytes,
            text_upload_bytes: value.text_upload_bytes,
            text_compaction_fan_in: value.compaction_fan_in,
            text_compaction_input_bytes: value.compaction_input_bytes,
            text_temporary_bytes: value.temporary_bytes,
            text_manifest_page_bytes: value.manifest_page_bytes,
            text_manifest_root_bytes: value.manifest_root_bytes,
        }
    }
}

fn step_evidence(
    target: LifecycleWorkTarget,
    before: LifecycleCheckpoint,
    outcome: LifecycleStepOutcome,
    after: LifecycleCheckpoint,
    started: Instant,
    resources: LifecycleStepResourceUsage,
) -> LifecycleStepEvidence {
    LifecycleStepEvidence {
        target,
        before,
        outcome,
        after,
        resources,
        elapsed_micros: u64::try_from(started.elapsed().as_micros()).unwrap_or(u64::MAX),
    }
}

fn now_unix_millis() -> u64 {
    u64::try_from(chrono::Utc::now().timestamp_millis()).unwrap_or(0)
}
