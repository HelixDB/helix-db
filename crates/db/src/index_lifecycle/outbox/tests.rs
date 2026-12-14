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
        _limits: SearchIndexBatchLimits,
    ) -> Result<IndexOperationStepExecution> {
        transaction.delete(self.probe_key.clone())?;
        Err(match self.mode {
            FailureMode::PrepareCorruption | FailureMode::StageCorruption => {
                corruption("stage fixture")
            }
            FailureMode::StageInvariant => HelixDbError::InvariantViolation("stage fixture".into()),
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
    async fn delay_at(db: &Db, operation: IndexOperationId, epoch: WriterEpoch, now: u64) -> u64 {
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

async fn gated_db(name: &str, store: &Arc<crate::search::vector::gated_wal::GatedWalStore>) -> Db {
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
    use crate::search::vector::gated_wal::{GatedWalStore, WalUploads};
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
        let store = Arc::new(GatedWalStore::new());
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
        store.uploads.send_replace(WalUploads::Held);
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
        store.uploads.send_replace(WalUploads::Open);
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
        [CleanupEnd::Drop, CleanupEnd::BuildAbort].map(CleanupEnd::outcome),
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
    use crate::search::vector::gated_wal::{GatedWalStore, WalUploads};

    let name = "outbox-durability-crash";
    let store = Arc::new(GatedWalStore::new());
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

    store.uploads.send_replace(WalUploads::Held);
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
