use std::sync::Arc;

use async_trait::async_trait;
use slatedb::object_store::memory::InMemory;
use slatedb::{Db, DbTransaction};

use super::*;
use crate::config::{SearchIndexBackfillLimits, SecondaryIndexDefinition};
use crate::encoding::v2::keys::scope::DataScope;
use crate::index_lifecycle::{
    BuildOperationOutcome, IndexGenerationId, IndexId, IndexOperationExecutionState,
    IndexOperationKind, IndexOperationOutcome, IndexOperationProgress, IndexOperationRecord,
    IndexOperationRevision, IndexOperationStatus, IndexRecordV2, IndexRevision, NoCursorProgress,
    OperationCounters, PhysicalGeneration, SecondaryBuildProgress, SecondaryBuildStage,
    ValidatedDynamicIndexDefinition,
};
use crate::search::vector::gated_wal::{GatedWalStore, WalUploads};

/// A driver for a task whose claim is lost before any step.
struct NeverSteps;

#[async_trait]
impl IndexOperationDriver for NeverSteps {
    fn family(&self) -> IndexOperationFamily {
        IndexOperationFamily::Secondary
    }

    async fn step(
        &self,
        _db: &Db,
        _transaction: &DbTransaction,
        _scope: DataScope,
        _operation: &IndexOperationRecord,
        _limits: SearchIndexBatchLimits,
    ) -> Result<outbox::IndexOperationStepExecution> {
        unreachable!("a lost claim never steps")
    }
}

/// An active-text compactor that never has work.
struct NoCompaction;

#[async_trait]
impl ActiveTextCompactionDriver for NoCompaction {
    async fn may_compact_active_text(&self, _db: &Db, _lane: CompactionLane) -> Result<bool> {
        Ok(false)
    }

    async fn compact_active_text_once(&self, _db: &Db, _lane: CompactionLane) -> Result<bool> {
        Ok(false)
    }
}

fn fixture(ordinal: u8) -> (IndexRecordV2, IndexOperationRecord) {
    let definition = ValidatedDynamicIndexDefinition::try_from(
        SecondaryIndexDefinition::node_equality(format!("User{ordinal}"), "email").unwrap(),
    )
    .unwrap();
    let operation_id = IndexOperationId::from_bytes([ordinal; 16]).unwrap();
    let index = IndexRecordV2::building(
        IndexId::new(u64::from(ordinal)).unwrap(),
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
        IndexOperationKind::Build,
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

/// A task whose claim finds the operation already moved commits nothing
/// and still reports work, so the dispatcher scans the queue again
/// instead of counting it as an idle lane and sleeping for `IDLE_DELAY`.
#[tokio::test]
async fn a_lost_claim_counts_as_work() {
    let db = Arc::new(
        Db::builder("worker-lost-claim", Arc::new(InMemory::new()))
            .build()
            .await
            .unwrap(),
    );
    let (index, operation) = fixture(7);
    let operation_id = operation.operation_id();
    outbox::enqueue_operation(
        &db,
        DataScope::LegacyUnscoped,
        outbox::ExpectedCanonicalRevision::Absent,
        &index,
        &operation,
    )
    .await
    .unwrap();
    let epoch = WriterEpoch::from_bytes([4; 16]).unwrap();
    let OperationPointerObservation::Eligible(eligible) =
        outbox::observe_operation_pointer(&db, operation_id, epoch, 0)
            .await
            .unwrap()
    else {
        panic!("a queued operation is eligible");
    };
    // Another claim moves the operation after the dispatcher observed it.
    outbox::claim_operation(
        &db,
        &eligible,
        epoch,
        ClaimSequence::new(1).unwrap(),
        0,
        ClaimPermission::Normal,
    )
    .await
    .unwrap()
    .expect("the first claim wins");
    let permits = WorkerPermits::new(IndexLifecycleConcurrency::default());
    let task = InFlightTask::Operation {
        target: operation_id,
        claim: Box::new(PendingClaim {
            eligible,
            writer_epoch: epoch,
            sequence: ClaimSequence::new(2).unwrap(),
            permission: ClaimPermission::Normal,
        }),
        driver: Arc::new(NeverSteps),
        limits: SearchIndexBackfillLimits::default().batch(),
        dropped: Arc::default(),
        shutdown: watch::channel(false).1,
        _permits: permits
            .try_operation(IndexOperationFamily::Secondary)
            .expect("a secondary slot is free"),
        #[cfg(feature = "index-lifecycle-testing")]
        lifecycle_metrics: Arc::new(
            crate::index_lifecycle_testing::AutomaticLifecycleMetrics::new(),
        ),
    };
    let completion = task.execute(db).await.unwrap();
    assert!(completion.did_work);
}

#[tokio::test]
async fn delayed_pages_finish_a_sweep() {
    for count in [64, 65] {
        let db = Db::builder("worker-delayed-pages", Arc::new(InMemory::new()))
            .with_settings(slatedb::Settings {
                flush_interval: Some(Duration::from_millis(1)),
                ..Default::default()
            })
            .build()
            .await
            .unwrap();
        let epoch = WriterEpoch::new_v4();
        for ordinal in 1..=count {
            let (index, operation) = fixture(ordinal);
            let delayed = operation
                .claim(super::super::OperationClaim {
                    writer_epoch: epoch,
                    sequence: ClaimSequence::new(u64::from(ordinal)).unwrap(),
                })
                .unwrap()
                .transient_failure(now_unix_millis() + 30_000)
                .unwrap();
            let transaction = db
                .begin(slatedb::IsolationLevel::SerializableSnapshot)
                .unwrap();
            use crate::encoding::v2::values;
            let scope = DataScope::LegacyUnscoped;
            transaction
                .put(
                    outbox::scoped_index_key_for_identity(scope, index.identity()),
                    values::encode_index_record(&index),
                )
                .unwrap();
            transaction
                .put(
                    outbox::scoped_operation_key(scope, delayed.operation_id()),
                    values::encode_operation_record(&delayed),
                )
                .unwrap();
            transaction
                .put(
                    outbox::global_operation_key(delayed.operation_id()),
                    values::encode_metadata_value(
                        &super::super::IndexV2MetadataValue::OperationQueuePointer(
                            outbox::pointer_for(scope, &delayed),
                        ),
                    ),
                )
                .unwrap();
            transaction.commit().await.unwrap();
        }
        let capabilities = test_capabilities();
        let permits = WorkerPermits::new(IndexLifecycleConcurrency::default());
        let mut cursor = Default::default();
        let mut delay = None;
        for attempt in 0..2 {
            let result = schedule_operation_task(
                &db,
                &capabilities,
                &permits,
                &HashSet::new(),
                IndexOperationFamily::Secondary,
                &mut cursor,
                OperationQueuePageSize::new(64).unwrap(),
                epoch,
                None,
                &ClaimSequenceAllocator::new(),
                &watch::channel(false).1,
                &mut delay,
                #[cfg(feature = "index-lifecycle-testing")]
                &Arc::new(crate::index_lifecycle_testing::AutomaticLifecycleMetrics::new()),
            )
            .await
            .unwrap();
            assert!(
                if attempt == 0 {
                    matches!(result, DispatchAttempt::Continue)
                } else {
                    matches!(result, DispatchAttempt::Idle)
                },
                "a delayed full page continues, but its exhausted suffix is idle"
            );
        }
        assert!(delay.is_some_and(|deadline| {
            let remaining = deadline.saturating_duration_since(tokio::time::Instant::now());
            !remaining.is_zero() && remaining <= Duration::from_secs(30)
        }));
        db.close().await.unwrap();
    }
}

#[tokio::test]
async fn a_partial_sweep_wraps_to_ready_work_before_idling() {
    let db = Db::open("worker-wrap", Arc::new(InMemory::new()))
        .await
        .unwrap();
    let epoch = WriterEpoch::new_v4();
    let capabilities = test_capabilities();
    let permits = WorkerPermits::new(IndexLifecycleConcurrency::default());
    let sequences = ClaimSequenceAllocator::new();
    let mut cursor = Default::default();
    let mut delay = None;
    let mut targets = HashSet::new();
    // Scheduling the later key leaves a partial scan. A new key can then
    // arrive behind it, and must be found before this lane reports idle.
    for ordinal in [100, 1] {
        let (index, operation) = fixture(ordinal);
        outbox::enqueue_operation(
            &db,
            DataScope::LegacyUnscoped,
            outbox::ExpectedCanonicalRevision::Absent,
            &index,
            &operation,
        )
        .await
        .unwrap();
        if ordinal == 1 {
            let result = schedule_operation_task(
                &db,
                &capabilities,
                &permits,
                &targets,
                IndexOperationFamily::Secondary,
                &mut cursor,
                OperationQueuePageSize::new(64).unwrap(),
                epoch,
                None,
                &sequences,
                &watch::channel(false).1,
                &mut delay,
                #[cfg(feature = "index-lifecycle-testing")]
                &Arc::new(crate::index_lifecycle_testing::AutomaticLifecycleMetrics::new()),
            )
            .await
            .unwrap();
            assert!(matches!(result, DispatchAttempt::Continue));
        }
        let result = schedule_operation_task(
            &db,
            &capabilities,
            &permits,
            &targets,
            IndexOperationFamily::Secondary,
            &mut cursor,
            OperationQueuePageSize::new(64).unwrap(),
            epoch,
            None,
            &sequences,
            &watch::channel(false).1,
            &mut delay,
            #[cfg(feature = "index-lifecycle-testing")]
            &Arc::new(crate::index_lifecycle_testing::AutomaticLifecycleMetrics::new()),
        )
        .await
        .unwrap();
        let DispatchAttempt::Scheduled(task) = result else {
            panic!("ready work behind the cursor must be scheduled before idling");
        };
        assert_eq!(
            task.target(),
            InFlightTarget::Operation(operation.operation_id())
        );
        targets.insert(task.target());
    }
    db.close().await.unwrap();
}

#[tokio::test(start_paused = true)]
async fn scan_time_does_not_restart_a_retry_delay() {
    for elapsed in [1, 4] {
        for in_flight in [false, true] {
            let (_shutdown, mut shutdown) = watch::channel(false);
            let mut tasks = JoinSet::new();
            if in_flight {
                tasks.spawn(std::future::pending());
            }
            let mut targets = HashSet::new();
            let wake = Notify::new();
            let deadline = tokio::time::Instant::now() + Duration::from_secs(3);
            let mut delay = Some(deadline);
            tokio::time::advance(Duration::from_secs(elapsed)).await;
            let before_wait = tokio::time::Instant::now();
            assert!(!wait_for_work(
                &mut shutdown,
                &mut tasks,
                &mut targets,
                &wake,
                &mut delay,
                false,
                Duration::from_secs(1),
                #[cfg(feature = "index-lifecycle-testing")]
                &Arc::new(crate::index_lifecycle_testing::AutomaticLifecycleMetrics::new()),
            )
            .await
            .unwrap());
            assert_eq!(tokio::time::Instant::now(), deadline.max(before_wait));
            assert!(delay.is_none());
            tasks.shutdown().await;
        }
    }
}

fn test_capabilities() -> IndexFamilyCapabilities {
    let capability = IndexFamilyCapability::new(
        Arc::new(NeverSteps),
        SearchIndexBackfillLimits::default().batch(),
        IndexDriverScheduling::Automatic,
    );
    IndexFamilyCapabilities::new(
        capability.clone(),
        capability.clone(),
        capability,
        Arc::new(NoCompaction),
        Arc::default(),
    )
}

/// Progresses one entity per step, sleeping `delay` first, and completes
/// once `completes_at` entities are counted.
struct CountingDriver {
    completes_at: u64,
    delay: Duration,
}

#[async_trait]
impl IndexOperationDriver for CountingDriver {
    fn family(&self) -> IndexOperationFamily {
        IndexOperationFamily::Secondary
    }

    async fn step(
        &self,
        _db: &Db,
        _transaction: &DbTransaction,
        _scope: DataScope,
        operation: &IndexOperationRecord,
        _limits: SearchIndexBatchLimits,
    ) -> Result<outbox::IndexOperationStepExecution> {
        let entities = IndexOperationStatus::from_record(operation)
            .common()
            .progress
            .entities;
        if entities >= self.completes_at {
            return Ok(outbox::IndexOperationStepExecution::new(
                outbox::IndexOperationStepResult::Completed(IndexOperationOutcome::Build(
                    BuildOperationOutcome::Succeeded,
                )),
            ));
        }
        tokio::time::sleep(self.delay).await;
        Ok(outbox::IndexOperationStepExecution::new(
            outbox::IndexOperationStepResult::Progressed(activate_progress(entities + 1)),
        ))
    }
}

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

/// Enqueues one secondary build at activation with no counted entities.
async fn enqueue(db: &Db, id_byte: u8) -> IndexOperationRecord {
    enqueue_index(db, id_byte, IndexId::initial(), "email").await
}

/// [`enqueue`] for the index `index_id` over `property`, so one database
/// holds several builds.
async fn enqueue_index(
    db: &Db,
    id_byte: u8,
    index_id: IndexId,
    property: &str,
) -> IndexOperationRecord {
    let definition = ValidatedDynamicIndexDefinition::try_from(
        SecondaryIndexDefinition::node_equality("User", property).unwrap(),
    )
    .unwrap();
    let operation_id = IndexOperationId::from_bytes([id_byte; 16]).unwrap();
    let index = IndexRecordV2::building(
        index_id,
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
        IndexOperationKind::Build,
        IndexOperationFamily::Secondary,
        activate_progress(0),
        0,
        IndexOperationExecutionState::Queued {
            not_before_unix_millis: None,
        },
    )
    .unwrap();
    outbox::enqueue_operation(
        db,
        DataScope::LegacyUnscoped,
        outbox::ExpectedCanonicalRevision::Absent,
        &index,
        &operation,
    )
    .await
    .unwrap();
    operation
}

/// Runs one operation task for `operation` to its end and returns the
/// operation's record afterwards.
async fn run_task(
    db: &Arc<Db>,
    operation: &IndexOperationRecord,
    driver: impl IndexOperationDriver + 'static,
    shutdown: watch::Receiver<bool>,
) -> IndexOperationRecord {
    let epoch = WriterEpoch::from_bytes([5; 16]).unwrap();
    let OperationPointerObservation::Eligible(eligible) =
        outbox::observe_operation_pointer(db, operation.operation_id(), epoch, 0)
            .await
            .unwrap()
    else {
        panic!("a queued operation is eligible");
    };
    let permits = WorkerPermits::new(IndexLifecycleConcurrency::default());
    let task = InFlightTask::Operation {
        target: operation.operation_id(),
        claim: Box::new(PendingClaim {
            eligible,
            writer_epoch: epoch,
            sequence: ClaimSequence::new(1).unwrap(),
            permission: ClaimPermission::Normal,
        }),
        driver: Arc::new(driver),
        limits: SearchIndexBackfillLimits::default().batch(),
        dropped: Arc::default(),
        shutdown,
        _permits: permits
            .try_operation(IndexOperationFamily::Secondary)
            .expect("a secondary slot is free"),
        #[cfg(feature = "index-lifecycle-testing")]
        lifecycle_metrics: Arc::new(
            crate::index_lifecycle_testing::AutomaticLifecycleMetrics::new(),
        ),
    };
    let completion = task.execute(Arc::clone(db)).await.unwrap();
    assert!(completion.did_work);
    outbox::read_operation(
        db.as_ref(),
        DataScope::LegacyUnscoped,
        operation.operation_id(),
    )
    .await
    .unwrap()
    .expect("the operation is retained")
}

/// Progresses like [`CountingDriver`], and once `superseded_at` entities
/// are counted holds WAL uploads and advances the operation's revision
/// without waiting for its upload, as a concurrent abort or claim does,
/// so the slice's next step finds its claim superseded.
struct SupersedingDriver {
    counting: CountingDriver,
    superseded_at: u64,
    db: Arc<Db>,
    store: Arc<GatedWalStore>,
}

#[async_trait]
impl IndexOperationDriver for SupersedingDriver {
    fn family(&self) -> IndexOperationFamily {
        IndexOperationFamily::Secondary
    }

    async fn step(
        &self,
        db: &Db,
        transaction: &DbTransaction,
        scope: DataScope,
        operation: &IndexOperationRecord,
        limits: SearchIndexBatchLimits,
    ) -> Result<outbox::IndexOperationStepExecution> {
        self.counting
            .step(db, transaction, scope, operation, limits)
            .await
    }

    async fn after_commit(
        &self,
        scope: DataScope,
        _index: &IndexRecordV2,
        operation: &IndexOperationRecord,
        committed: outbox::CommittedOperationStep,
        _state: Option<outbox::CommittedStepState>,
    ) {
        let entities = IndexOperationStatus::from_record(operation)
            .common()
            .progress
            .entities
            + 1;
        if committed != outbox::CommittedOperationStep::Progressed || entities != self.superseded_at
        {
            return;
        }
        self.store.uploads.send_replace(WalUploads::Held);
        let current = outbox::read_operation(self.db.as_ref(), scope, operation.operation_id())
            .await
            .unwrap()
            .expect("the operation is retained");
        let superseding = current
            .progressed(activate_progress(entities), ClaimContinuation::Retain)
            .unwrap();
        // The record and its queue pointer, as the superseding write
        // leaves them.
        let mut batch = slatedb::WriteBatch::new();
        batch.put(
            outbox::scoped_operation_key(scope, operation.operation_id()),
            crate::encoding::v2::values::encode_operation_record(&superseding),
        );
        batch.put(
            outbox::global_operation_key(operation.operation_id()),
            crate::encoding::v2::values::encode_metadata_value(
                &crate::index_lifecycle::IndexV2MetadataValue::OperationQueuePointer(
                    outbox::pointer_for(scope, &superseding),
                ),
            ),
        );
        self.db
            .write_with_options(
                batch,
                &slatedb::config::WriteOptions {
                    await_durable: false,
                    ..slatedb::config::WriteOptions::default()
                },
            )
            .await
            .unwrap();
    }
}

/// A slice whose retained step finds its claim superseded commits
/// nothing more, yet still ends by uploading the steps it progressed:
/// the task waits for that upload instead of letting the build run more
/// than one slice ahead of it.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_superseded_slice_still_uploads_its_progressed_steps() {
    let store = Arc::new(GatedWalStore::new());
    let db = Arc::new(
        Db::builder(
            "worker-superseded-slice",
            Arc::clone(&store) as Arc<dyn slatedb::object_store::ObjectStore>,
        )
        .build()
        .await
        .unwrap(),
    );
    let operation = enqueue(&db, 12).await;
    let task = tokio::spawn({
        let db = Arc::clone(&db);
        let driver = SupersedingDriver {
            counting: CountingDriver {
                completes_at: 1_000,
                delay: Duration::ZERO,
            },
            superseded_at: 5,
            db: Arc::clone(&db),
            store: Arc::clone(&store),
        };
        async move { run_task(&db, &operation, driver, watch::channel(false).1).await }
    });
    tokio::time::timeout(
        Duration::from_secs(10),
        store
            .uploads
            .subscribe()
            .wait_for(|uploads| *uploads == WalUploads::Held),
    )
    .await
    .expect("the build reaches the superseding step")
    .expect("the gate outlives its store");
    tokio::time::sleep(Duration::from_millis(300)).await;
    assert!(
        !task.is_finished(),
        "the superseded slice waits for the upload of its progressed steps"
    );
    store.uploads.send_replace(WalUploads::Open);
    let superseded = tokio::time::timeout(Duration::from_secs(10), task)
        .await
        .expect("the slice ends once its upload lands")
        .unwrap();
    assert_eq!(
        IndexOperationStatus::from_record(&superseded)
            .common()
            .progress
            .entities,
        5,
        "no step ran after the claim was superseded"
    );
}

/// One task runs every step of a short build under its single claim:
/// the claim attempt counts one claim, not one per step.
#[tokio::test]
async fn a_task_runs_consecutive_steps_under_one_claim() {
    let db = Arc::new(
        Db::builder("worker-claim-slice", Arc::new(InMemory::new()))
            .build()
            .await
            .unwrap(),
    );
    let operation = enqueue(&db, 8).await;
    let finished = run_task(
        &db,
        &operation,
        CountingDriver {
            completes_at: 50,
            delay: Duration::ZERO,
        },
        watch::channel(false).1,
    )
    .await;
    assert!(matches!(
        finished.execution_state(),
        IndexOperationExecutionState::Completed(IndexOperationOutcome::Build(
            BuildOperationOutcome::Succeeded
        ))
    ));
    assert_eq!(finished.attempt(), 1, "fifty steps ran under one claim");
    // Fifty progressed steps and the completion, plus the claim.
    assert_eq!(finished.operation_revision().get(), 1 + 1 + 50 + 1);
}

/// The public status reports a build as running from its claim until
/// it completes: the steps of one slice keep the claim, so the status
/// never falls back to queued between them.
#[tokio::test]
async fn status_stays_running_across_the_steps_of_a_slice() {
    let db = Arc::new(
        Db::builder("worker-claim-slice-status", Arc::new(InMemory::new()))
            .build()
            .await
            .unwrap(),
    );
    let operation = enqueue(&db, 11).await;
    let operation_id = operation.operation_id();
    let poller = tokio::spawn({
        let db = Arc::clone(&db);
        async move {
            let mut observed = Vec::new();
            loop {
                // What `get_index_operation` projects for a writer.
                let status = IndexOperationStatus::from_record(
                    &outbox::read_operation(db.as_ref(), DataScope::LegacyUnscoped, operation_id)
                        .await
                        .unwrap()
                        .expect("the operation is retained"),
                );
                assert!(
                    !matches!(&status, IndexOperationStatus::Running { common } if common.attempt != 1),
                    "a running build reports one attempt: {status:?}"
                );
                let terminal = matches!(status, IndexOperationStatus::Succeeded { .. });
                if observed.last().is_none_or(|last| {
                    std::mem::discriminant(last) != std::mem::discriminant(&status)
                }) {
                    observed.push(status);
                }
                if terminal {
                    return observed;
                }
                tokio::task::yield_now().await;
            }
        }
    });
    let finished = run_task(
        &db,
        &operation,
        CountingDriver {
            completes_at: 40,
            delay: Duration::from_millis(2),
        },
        watch::channel(false).1,
    )
    .await;
    let observed = poller.await.unwrap();
    let kinds = observed
        .iter()
        .map(|status| match status {
            IndexOperationStatus::Queued { .. } => "queued",
            IndexOperationStatus::Running { .. } => "running",
            IndexOperationStatus::Succeeded { .. } => "succeeded",
            IndexOperationStatus::Blocked { .. } | IndexOperationStatus::Aborted { .. } => "other",
        })
        .collect::<Vec<_>>();
    assert!(
        matches!(
            kinds.as_slice(),
            ["running", "succeeded"] | ["queued", "running", "succeeded"]
        ),
        "the status went {kinds:?}"
    );
    assert_eq!(finished.attempt(), 1);
}

/// A slice ends by releasing its claim, so the dispatcher can schedule
/// other queued work; shutdown ends it after one step.
#[tokio::test]
async fn a_claim_slice_releases_after_its_time_or_on_shutdown() {
    let db = Arc::new(
        Db::builder("worker-claim-slice-release", Arc::new(InMemory::new()))
            .build()
            .await
            .unwrap(),
    );
    let slow = enqueue(&db, 9).await;
    let started = std::time::Instant::now();
    let released = run_task(
        &db,
        &slow,
        CountingDriver {
            completes_at: 1_000,
            delay: CLAIM_SLICE / 3,
        },
        watch::channel(false).1,
    )
    .await;
    assert!(started.elapsed() >= CLAIM_SLICE);
    assert!(matches!(
        released.execution_state(),
        IndexOperationExecutionState::Queued {
            not_before_unix_millis: None
        }
    ));
    let entities = IndexOperationStatus::from_record(&released)
        .common()
        .progress
        .entities;
    assert!(
        (2..1_000).contains(&entities),
        "several steps ran under the claim before the slice released it: {entities}"
    );
    assert_eq!(released.attempt(), 0, "progress resets the attempts");

    // One index per database: the fixture always uses the first index ID.
    let db = Arc::new(
        Db::builder("worker-claim-slice-stop", Arc::new(InMemory::new()))
            .build()
            .await
            .unwrap(),
    );
    let stopping = enqueue(&db, 10).await;
    let (stop, shutdown) = watch::channel(false);
    stop.send_replace(true);
    let stopped = run_task(
        &db,
        &stopping,
        CountingDriver {
            completes_at: 1_000,
            delay: Duration::ZERO,
        },
        shutdown,
    )
    .await;
    assert!(matches!(
        stopped.execution_state(),
        IndexOperationExecutionState::Queued { .. }
    ));
    assert_eq!(
        IndexOperationStatus::from_record(&stopped)
            .common()
            .progress
            .entities,
        1,
        "a stopping worker releases its claim with its first step"
    );
}

/// Counts a step for each operation it progresses, and parks the
/// operations a test names: [`CountingDriver`] with
/// [`IndexOperationDriver::parked_until`].
#[derive(Default)]
struct ParkingDriver {
    /// Operations a step parks, until when.
    parks: parking_lot::Mutex<std::collections::HashMap<IndexOperationId, std::time::Instant>>,
    /// Operations whose steps found them parked.
    parked: parking_lot::Mutex<std::collections::HashMap<IndexOperationId, std::time::Instant>>,
    steps: parking_lot::Mutex<std::collections::HashMap<IndexOperationId, u64>>,
}

impl ParkingDriver {
    fn steps(&self, operation: &IndexOperationRecord) -> u64 {
        self.steps
            .lock()
            .get(&operation.operation_id())
            .copied()
            .unwrap_or(0)
    }
}

#[async_trait]
impl IndexOperationDriver for Arc<ParkingDriver> {
    fn family(&self) -> IndexOperationFamily {
        IndexOperationFamily::Secondary
    }

    async fn step(
        &self,
        _db: &Db,
        _transaction: &DbTransaction,
        _scope: DataScope,
        operation: &IndexOperationRecord,
        _limits: SearchIndexBatchLimits,
    ) -> Result<outbox::IndexOperationStepExecution> {
        let operation_id = operation.operation_id();
        *self.steps.lock().entry(operation_id).or_default() += 1;
        // A step that finds its operation waiting parks it, as a build
        // that waits does, and commits the progress as it is.
        let park = self.parks.lock().get(&operation_id).copied();
        let entities = IndexOperationStatus::from_record(operation)
            .common()
            .progress
            .entities;
        let Some(until) = park else {
            return Ok(outbox::IndexOperationStepExecution::new(
                outbox::IndexOperationStepResult::Progressed(activate_progress(entities + 1)),
            ));
        };
        self.parked.lock().insert(operation_id, until);
        Ok(outbox::IndexOperationStepExecution::new(
            outbox::IndexOperationStepResult::Progressed(activate_progress(entities)),
        ))
    }

    fn parked_until(&self, operation: &IndexOperationRecord) -> Option<std::time::Instant> {
        self.parked.lock().get(&operation.operation_id()).copied()
    }
}

/// The step that parks its operation releases the claim with its own
/// commit: a slice that would run for its whole second ends after it.
#[tokio::test]
async fn a_parked_operation_ends_its_claim_slice() {
    let db = Arc::new(
        Db::builder("worker-parked-slice", Arc::new(InMemory::new()))
            .build()
            .await
            .unwrap(),
    );
    let waiting = enqueue(&db, 12).await;
    let driver = Arc::new(ParkingDriver::default());
    driver.parks.lock().insert(
        waiting.operation_id(),
        std::time::Instant::now() + Duration::from_secs(3_600),
    );
    let released = run_task(&db, &waiting, Arc::clone(&driver), watch::channel(false).1).await;
    assert_eq!(
        driver.steps(&waiting),
        1,
        "the step that parked the operation released its claim"
    );
    assert!(matches!(
        released.execution_state(),
        IndexOperationExecutionState::Queued {
            not_before_unix_millis: None
        }
    ));
    assert_eq!(released.progress(), waiting.progress());
}

/// Fenced storage fails every cycle the supervisor could start, so its
/// first failed cycle ends it rather than a restart every 10 ms.
#[tokio::test(flavor = "multi_thread")]
async fn the_supervisor_ends_once_storage_is_fenced() {
    let store: Arc<dyn slatedb::object_store::ObjectStore> = Arc::new(InMemory::new());
    let db = Arc::new(
        Db::builder("worker-fenced-supervisor", Arc::clone(&store))
            .build()
            .await
            .unwrap(),
    );
    let newer = Db::builder("worker-fenced-supervisor", store)
        .build()
        .await
        .unwrap();
    tokio::time::timeout(
        Duration::from_secs(10),
        db.subscribe()
            .wait_for(|status| status.close_reason == Some(slatedb::CloseReason::Fenced)),
    )
    .await
    .expect("the older writer sees the fence within a manifest poll")
    .unwrap();

    let capability = IndexFamilyCapability::new(
        Arc::new(Arc::new(ParkingDriver::default())),
        SearchIndexBackfillLimits::default().batch(),
        IndexDriverScheduling::Automatic,
    );
    let supervisor = IndexWorkerSupervisor::start(
        Arc::clone(&db),
        IndexFamilyCapabilities::new(
            capability.clone(),
            capability.clone(),
            capability,
            Arc::new(NoCompaction),
            Arc::default(),
        ),
        None,
        Duration::from_secs(3_600),
        IndexLifecycleConcurrency::try_new(1, 1, 1, 1).unwrap(),
        Arc::new(ClaimSequenceAllocator::new()),
        IndexWorkerWakeHandle::default(),
        #[cfg(feature = "index-lifecycle-testing")]
        Arc::new(crate::index_lifecycle_testing::AutomaticLifecycleMetrics::new()),
    );
    tokio::time::timeout(Duration::from_secs(10), async {
        while !supervisor.handle.is_finished() {
            tokio::time::sleep(Duration::from_millis(5)).await;
        }
    })
    .await
    .expect("the supervisor ends without being stopped");
    supervisor.stop().await;
    newer.close().await.unwrap();
}

/// A parked operation takes no step, and so none of its lane's time,
/// while another operation of the lane runs: the running one is given
/// every slice. The driver's wake gives the parked one steps again, and
/// so does its time passing without one.
#[tokio::test(flavor = "multi_thread")]
async fn a_parked_operation_leaves_its_lane_to_the_others() {
    let db = Arc::new(
        Db::builder("worker-parked-lane", Arc::new(InMemory::new()))
            .build()
            .await
            .unwrap(),
    );
    let running = enqueue_index(&db, 13, IndexId::initial(), "email").await;
    let waiting = enqueue_index(&db, 14, IndexId::new(2).unwrap(), "name").await;
    let driver = Arc::new(ParkingDriver::default());
    let far = std::time::Instant::now() + Duration::from_secs(3_600);
    driver.parks.lock().insert(waiting.operation_id(), far);
    let capability = IndexFamilyCapability::new(
        Arc::new(Arc::clone(&driver)),
        SearchIndexBackfillLimits::default().batch(),
        IndexDriverScheduling::Automatic,
    );
    let wake = IndexWorkerWakeHandle::default();
    // One task at a time in the lane, as the vector lane has.
    let supervisor = IndexWorkerSupervisor::start(
        Arc::clone(&db),
        IndexFamilyCapabilities::new(
            capability.clone(),
            capability.clone(),
            capability,
            Arc::new(NoCompaction),
            Arc::default(),
        ),
        None,
        Duration::from_secs(3_600),
        IndexLifecycleConcurrency::try_new(1, 1, 1, 1).unwrap(),
        Arc::new(ClaimSequenceAllocator::new()),
        wake.clone(),
        #[cfg(feature = "index-lifecycle-testing")]
        Arc::new(crate::index_lifecycle_testing::AutomaticLifecycleMetrics::new()),
    );
    let until = async |reached: &dyn Fn() -> bool| {
        tokio::time::timeout(Duration::from_secs(60), async {
            while !reached() {
                tokio::time::sleep(Duration::from_millis(5)).await;
            }
        })
        .await
        .expect("the worker runs its operations");
    };
    // The waiting operation parks in its first step, which ends its
    // slice.
    until(&|| driver.steps(&waiting) == 1 && driver.steps(&running) >= 1).await;
    // Hundreds of steps of the running one later it has taken no other,
    // nor when the running one's claim slices end and the dispatcher
    // gives the lane out again: it passes over the parked one.
    let before = driver.steps(&running);
    until(&|| driver.steps(&running) >= before + 500).await;
    tokio::time::sleep(2 * CLAIM_SLICE + CLAIM_SLICE / 2).await;
    assert_eq!(driver.steps(&waiting), 1);

    // What it waited for is there: the driver unparks it and wakes the
    // worker.
    driver.parks.lock().clear();
    driver.parked.lock().clear();
    wake.wake();
    until(&|| driver.steps(&waiting) >= 10).await;

    // Parked again, until a moment from now and with no wake: its time
    // passing gives it the next step.
    let soon = std::time::Instant::now() + Duration::from_millis(300);
    driver.parks.lock().insert(waiting.operation_id(), far);
    until(&|| driver.parked.lock().contains_key(&waiting.operation_id())).await;
    tokio::time::sleep(Duration::from_millis(50)).await;
    let parked_at = driver.steps(&waiting);
    let before = driver.steps(&running);
    until(&|| driver.steps(&running) >= before + 100).await;
    assert_eq!(driver.steps(&waiting), parked_at);
    driver.parks.lock().clear();
    driver.parked.lock().insert(waiting.operation_id(), soon);
    until(&|| driver.steps(&waiting) > parked_at).await;
    assert!(std::time::Instant::now() >= soon);
    supervisor.stop().await;
}

/// A turn of the large compaction lane, which takes seconds, never holds
/// the small lane back: work the small lane gets while one is in progress
/// runs at once. A lane whose driver says it may find nothing is not
/// scheduled, so an idle lane never spins.
#[tokio::test(flavor = "multi_thread")]
async fn the_compaction_lanes_run_at_once_and_an_idle_lane_waits() {
    #[derive(Default)]
    struct Lanes {
        /// Turns each lane ran, small then large.
        turns: [AtomicU64; 2],
        /// Turns with work each lane has left.
        work: [AtomicU64; 2],
        /// Ends the large lane's turn.
        release_large: Notify,
        large_done: std::sync::atomic::AtomicBool,
    }
    const fn slot(lane: CompactionLane) -> usize {
        match lane {
            CompactionLane::Small => 0,
            CompactionLane::Large => 1,
        }
    }
    #[async_trait]
    impl ActiveTextCompactionDriver for Lanes {
        async fn may_compact_active_text(&self, _db: &Db, lane: CompactionLane) -> Result<bool> {
            Ok(self.work[slot(lane)].load(Ordering::SeqCst) > 0)
        }

        async fn compact_active_text_once(&self, _db: &Db, lane: CompactionLane) -> Result<bool> {
            self.turns[slot(lane)].fetch_add(1, Ordering::SeqCst);
            if lane == CompactionLane::Large {
                self.release_large.notified().await;
                self.large_done.store(true, Ordering::SeqCst);
            }
            Ok(self.work[slot(lane)]
                .fetch_update(Ordering::SeqCst, Ordering::SeqCst, |left| {
                    left.checked_sub(1)
                })
                .is_ok())
        }
    }
    let db = Arc::new(
        Db::builder("worker-compaction-lanes", Arc::new(InMemory::new()))
            .build()
            .await
            .unwrap(),
    );
    let lanes = Arc::new(Lanes::default());
    lanes.work[slot(CompactionLane::Large)].store(1, Ordering::SeqCst);
    let capability = IndexFamilyCapability::new(
        Arc::new(NeverSteps),
        SearchIndexBackfillLimits::default().batch(),
        IndexDriverScheduling::Automatic,
    );
    let wake = IndexWorkerWakeHandle::default();
    let supervisor = IndexWorkerSupervisor::start(
        Arc::clone(&db),
        IndexFamilyCapabilities::new(
            capability.clone(),
            capability.clone(),
            capability,
            Arc::clone(&lanes) as Arc<dyn ActiveTextCompactionDriver>,
            Arc::default(),
        ),
        None,
        Duration::from_secs(3_600),
        IndexLifecycleConcurrency::default(),
        Arc::new(ClaimSequenceAllocator::new()),
        wake.clone(),
        #[cfg(feature = "index-lifecycle-testing")]
        Arc::new(crate::index_lifecycle_testing::AutomaticLifecycleMetrics::new()),
    );
    let turns = |lane| lanes.turns[slot(lane)].load(Ordering::SeqCst);
    let until = async |reached: &dyn Fn() -> bool| {
        tokio::time::timeout(Duration::from_secs(30), async {
            while !reached() {
                tokio::time::sleep(Duration::from_millis(5)).await;
            }
        })
        .await
        .expect("the compactor runs its lanes");
    };

    // The large lane's turn is in progress; the idle small lane waits.
    until(&|| turns(CompactionLane::Large) == 1).await;
    tokio::time::sleep(Duration::from_millis(200)).await;
    assert_eq!(turns(CompactionLane::Small), 0);

    // Work for the small lane runs while the large turn goes on.
    lanes.work[slot(CompactionLane::Small)].store(3, Ordering::SeqCst);
    wake.wake();
    until(&|| turns(CompactionLane::Small) == 3).await;
    assert!(!lanes.large_done.load(Ordering::SeqCst));

    // Both lanes out of work: neither runs again.
    lanes.release_large.notify_one();
    until(&|| lanes.large_done.load(Ordering::SeqCst)).await;
    tokio::time::sleep(Duration::from_millis(200)).await;
    assert_eq!(turns(CompactionLane::Small), 3);
    assert_eq!(turns(CompactionLane::Large), 1);
    supervisor.stop().await;
}
