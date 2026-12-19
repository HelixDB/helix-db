//! Contracts of the vector driver's build stage dispatch and activation.
//!
//! Each runs build steps through the production outbox claim and step entry
//! points against raw SlateDB databases, with the driver's shared fixtures.

use slatedb::IsolationLevel;

use super::super::rows::{generation_prefix, scoped_index_key};
use super::super::test_support::{
    create_build, definition, drive_one, drive_to_terminal, driver, prefix_keys, properties,
    put_source, read_index, read_operation, test_db,
};
use super::super::*;
use crate::config::SearchIndexBackfillLimits;
use crate::encoding::v2::keys::{IndexEntity, IndexEntityStateKey, ScopedKey};
use crate::encoding::v2::values::encode_build_delta;
use crate::index_lifecycle::outbox::CommittedOperationStep;
use crate::index_lifecycle::work::CoalescedBuildDeltaValue;
use crate::index_lifecycle::{
    BuildOperationOutcome, IndexElementKind, IndexEntityId, IndexOperationBlocker,
    IndexOperationOutcome, IndexStateV2, NoCursorProgress, OperationCounters, PrefixScanProgress,
};

/// A build started before operations were queued may hold `BuildDelta`
/// rows that nothing replays; every stage that could activate them
/// blocks. Without a delta the same stages move on, so each block is the
/// delta's.
#[tokio::test]
async fn pre_queue_build_deltas_block_catch_up_validation_and_activation() {
    let db = test_db("vector-driver-pre-queue-deltas").await;
    let scope = DataScope::LegacyUnscoped;
    let definition = definition(None);
    let (operation_id, index_id, generation) = create_build(&db, scope, &definition, 0).await;
    let operation = read_operation(&db, scope, operation_id).await;
    let record = read_index(&db, scope, &definition).await;
    let ValidatedDynamicIndexDefinition::Vector(vector_definition) = &definition else {
        unreachable!("fixture definition is vector");
    };
    let driver = driver();
    let transaction = db.begin(IsolationLevel::Snapshot).unwrap();
    let counters = OperationCounters::default();
    let catch_up = VectorBuildStage::CatchUp(PrefixScanProgress {
        cursor: None,
        counters,
    });
    let validate = VectorBuildStage::ValidateDescriptor(PrefixScanProgress {
        cursor: None,
        counters,
    });
    let activate = VectorBuildStage::Activate(NoCursorProgress { counters });
    let step = |stage: VectorBuildStage| {
        let (db, transaction, operation, record, driver) =
            (&db, &transaction, &operation, &record, &driver);
        let registry = Arc::clone(&driver.simhasher_registry);
        async move {
            step_build::<vector::distance::Euclidean>(
                db,
                transaction,
                scope,
                operation,
                record,
                vector_definition,
                &stage,
                AppliedStateCheck::InTransaction,
                SearchIndexBackfillLimits::default().batch(),
                IndexLifecycleScanTuning::default(),
                registry,
                driver.batch_reads,
                &driver.build_cache,
                &driver.bulk,
            )
            .await
            .expect("vector build step runs")
            .result
        }
    };

    assert!(matches!(
        step(catch_up.clone()).await,
        IndexOperationStepResult::Progressed(IndexOperationProgress::VectorBuild(
            VectorBuildProgress::Constructing(VectorBuildStage::ValidateDescriptor(_))
        ))
    ));
    assert!(matches!(
        step(validate.clone()).await,
        IndexOperationStepResult::Progressed(IndexOperationProgress::VectorBuild(
            VectorBuildProgress::Constructing(VectorBuildStage::Activate(_))
        ))
    ));
    assert!(matches!(
        step(activate.clone()).await,
        IndexOperationStepResult::Completed(IndexOperationOutcome::Build(
            BuildOperationOutcome::Succeeded
        ))
    ));

    let entity = IndexEntity {
        kind: IndexElementKind::Node,
        id: IndexEntityId::new(0),
    };
    transaction
        .put(
            scoped_index_key(
                scope,
                ScopedKey::BuildDelta(IndexEntityStateKey {
                    index_id,
                    generation,
                    entity,
                }),
            ),
            encode_build_delta(&CoalescedBuildDeltaValue {
                index_id,
                generation,
                entity_kind: entity.kind,
                entity_id: entity.id,
                state: crate::index_lifecycle::work::CoalescedBuildDeltaState::Marker,
            }),
        )
        .unwrap();
    for stage in [catch_up, validate, activate] {
        assert!(
            matches!(
                step(stage.clone()).await,
                IndexOperationStepResult::Blocked(IndexOperationBlocker::InvariantViolation)
            ),
            "{stage:?} must block on a pre-queue build delta"
        );
    }
    drop(transaction);
    db.close().await.expect("vector test database closes");
}

/// Proves activation looks for applied state before it takes its permit, not
/// again under it, and still goes back to validation when some is left.
///
/// The activation permit stops planning and every writer, and a scan of the
/// applied-state prefix steps over every row validation deleted, so the step
/// must not read the prefix while it holds the permit.
#[tokio::test]
async fn activation_looks_for_applied_state_before_its_permit() {
    let db = test_db("vector-driver-activation-applied-state").await;
    let scope = DataScope::LegacyUnscoped;
    let definition = definition(None);
    for entity_id in 0..3 {
        put_source(&db, scope, entity_id, &properties([1.0, 2.0, 3.0], None)).await;
    }
    let (build_id, index_id, generation) = create_build(&db, scope, &definition, 2).await;
    let driver = driver();
    let limits = SearchIndexBackfillLimits::default().batch();
    let mut claim_sequence = 1;
    let applied_prefix = generation_prefix(scope, RecordKind::AppliedState, index_id, generation);
    let activating = async |db: &Db| {
        matches!(
            read_operation(db, scope, build_id).await.progress(),
            IndexOperationProgress::VectorBuild(VectorBuildProgress::Constructing(
                VectorBuildStage::Activate(_)
            ))
        )
    };
    // One applied-state row of the build, kept to put back at activation.
    let mut applied = None;
    for _ in 0..64 {
        if activating(&db).await {
            break;
        }
        assert_eq!(
            drive_one(&db, &driver, build_id, &mut claim_sequence, limits).await,
            CommittedOperationStep::Progressed
        );
        let mut rows = db.scan_prefix(&applied_prefix, ..).await.unwrap();
        if let Some(row) = rows.next().await.unwrap() {
            applied = Some((row.key, row.value));
        }
    }
    assert!(activating(&db).await, "the build reached activation");
    let (applied_key, applied_value) = applied.expect("the scan applied its entities");
    assert!(prefix_keys(&db, applied_prefix.clone()).await.is_empty());

    // Applied state left at activation: its preparation finds it, and the
    // step sends the build back to validation, which releases the row.
    db.put(&applied_key, &applied_value).await.unwrap();
    assert_eq!(
        drive_one(&db, &driver, build_id, &mut claim_sequence, limits).await,
        CommittedOperationStep::Progressed
    );
    assert!(matches!(
        read_operation(&db, scope, build_id).await.progress(),
        IndexOperationProgress::VectorBuild(VectorBuildProgress::Constructing(
            VectorBuildStage::ValidateDescriptor(_)
        ))
    ));
    for _ in 0..64 {
        if activating(&db).await {
            break;
        }
        assert_eq!(
            drive_one(&db, &driver, build_id, &mut claim_sequence, limits).await,
            CommittedOperationStep::Progressed
        );
    }
    assert!(prefix_keys(&db, applied_prefix.clone()).await.is_empty());

    // None left: the preparation records that before taking the permit. A
    // row put back afterwards, which no writer can do while the build owns
    // its generation, goes unseen: the step does not read the prefix again.
    let operation = read_operation(&db, scope, build_id).await;
    let prepared = driver
        .prepare_step(&db, scope, &operation, limits)
        .await
        .expect("activation prepares");
    assert!(matches!(
        &prepared,
        PreparedIndexOperationStep::Vector {
            prepared: PreparedVectorStep::ActivationWithoutAppliedState,
            ..
        }
    ));
    db.put(&applied_key, &applied_value).await.unwrap();
    let transaction = db.begin(IsolationLevel::SerializableSnapshot).unwrap();
    assert!(matches!(
        prepared
            .stage(&driver, &db, &transaction, scope, &operation, limits)
            .await
            .expect("prepared activation stages")
            .result(),
        IndexOperationStepResult::Completed(IndexOperationOutcome::Build(
            BuildOperationOutcome::Succeeded
        ))
    ));
    drop(transaction);
    // The observation belonged to that step alone: one that was not prepared
    // with it scans in its transaction and finds the row.
    let transaction = db.begin(IsolationLevel::SerializableSnapshot).unwrap();
    assert!(matches!(
        driver
            .step(
                &db,
                &transaction,
                scope,
                &operation,
                DriverPreparation::Nothing,
                limits
            )
            .await
            .expect("unprepared activation stages")
            .result(),
        IndexOperationStepResult::Progressed(IndexOperationProgress::VectorBuild(
            VectorBuildProgress::Constructing(VectorBuildStage::ValidateDescriptor(_))
        ))
    ));
    drop(transaction);
    drop(prepared);

    db.delete(&applied_key).await.unwrap();
    assert_eq!(
        drive_to_terminal(&db, &driver, build_id, &mut claim_sequence).await,
        CommittedOperationStep::Completed
    );
    assert!(matches!(
        read_index(&db, scope, &definition).await.state(),
        IndexStateV2::Active { .. }
    ));
    db.close().await.expect("vector test database closes");
}
