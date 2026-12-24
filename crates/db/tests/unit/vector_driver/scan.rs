//! Contracts of the vector driver's serial source scan.
//!
//! Each runs build steps through the production outbox claim and step entry
//! points against raw SlateDB databases, with the driver's shared fixtures.

use std::num::{NonZeroU64, NonZeroUsize};

use bytes::Bytes;
use slatedb::object_store::memory::InMemory;
use slatedb::IsolationLevel;

use super::super::rows::stage_applied;
use super::super::test_support::{
    batch_limits, create_build, definition, drive_one, drive_to_terminal, driver, properties,
    put_source, read_index, read_operation, source_cursor, source_key, test_db, NOW_MILLIS,
};
use super::super::*;
use super::scan_source;
use crate::config::{SearchIndexBackfillLimits, VectorIndexDefinition};
use crate::encoding::property::property_value::PropertyValue;
use crate::encoding::property::Property;
use crate::encoding::v2::values::property::encode_properties;
use crate::error::HelixDbError;
use crate::index_lifecycle::outbox::{
    claim_operation, execute_claimed_step, observe_operation_pointer, ClaimPermission,
    CommittedOperationStep, OperationPointerObservation, WriteDuringStepDriver,
};
use crate::index_lifecycle::{
    ActiveIndexHandle, ClaimSequence, IndexElementKind, IndexEntityId, IndexOperationBlocker,
    IndexStateV2, OperationCounters, PhysicalGeneration, SourceScanProgress, TextPartition,
    ValidatedVectorIndexDefinition, VectorPhysicalLayout, WriterEpoch,
};
use crate::migrations::startup::bootstrap_writer;
use crate::search::vector::{ValidatedVectorGenerationHandle, VectorDistanceMetric, VectorIndex};

/// Covers source-bound ordering, indivisible input admission, malformed
/// documents, and duplicate applied-state rejection before HNSW planning.
#[tokio::test]
async fn source_scan_rejects_every_preplanning_boundary() {
    let db = test_db("vector-driver-source-boundaries").await;
    let scope = DataScope::LegacyUnscoped;
    let definition = definition(None);
    put_source(&db, scope, 0, &properties([1.0, 2.0, 3.0], None)).await;
    let (operation_id, _, _) = create_build(&db, scope, &definition, 0).await;
    let operation = crate::index_lifecycle::outbox::read_operation(&db, scope, operation_id)
        .await
        .unwrap()
        .expect("build operation exists");
    let record = read_index(&db, scope, &definition).await;
    let ValidatedDynamicIndexDefinition::Vector(vector_definition) = &definition else {
        unreachable!("fixture definition is vector");
    };
    let IndexOperationProgress::VectorBuild(VectorBuildProgress::Constructing(
        VectorBuildStage::Scan(initial_progress),
    )) = operation.progress()
    else {
        panic!("new vector build begins at source scan");
    };
    let driver = driver();
    let limits = SearchIndexBackfillLimits::default().batch();

    let transaction = db.begin(IsolationLevel::Snapshot).unwrap();
    let equal = SourceScanProgress {
        inclusive_upper_bound: initial_progress.inclusive_upper_bound.clone(),
        cursor: Some(initial_progress.inclusive_upper_bound.clone()),
        counters: OperationCounters::default(),
    };
    assert!(matches!(
        scan_source::<vector::distance::Euclidean>(
            &db,
            &transaction,
            scope,
            &operation,
            &record,
            vector_definition,
            &equal,
            limits,
            IndexLifecycleScanTuning::default(),
            Arc::clone(&driver.simhasher_registry),
            driver.batch_reads,
            &mut driver.build_cache.checkout_fresh().await,
        )
        .await
        .unwrap()
        .result,
        IndexOperationStepResult::Progressed(IndexOperationProgress::VectorBuild(
            VectorBuildProgress::Constructing(VectorBuildStage::ValidateDescriptor(_))
        ))
    ));
    let greater = SourceScanProgress {
        inclusive_upper_bound: initial_progress.inclusive_upper_bound.clone(),
        cursor: Some(source_cursor(scope, 1)),
        counters: OperationCounters::default(),
    };
    assert!(matches!(
        scan_source::<vector::distance::Euclidean>(
            &db,
            &transaction,
            scope,
            &operation,
            &record,
            vector_definition,
            &greater,
            limits,
            IndexLifecycleScanTuning::default(),
            Arc::clone(&driver.simhasher_registry),
            driver.batch_reads,
            &mut driver.build_cache.checkout_fresh().await,
        )
        .await,
        Err(HelixDbError::IndexCatalogCorruption(_))
    ));
    drop(transaction);

    let tiny = SearchIndexBatchLimits::try_new(
        NonZeroUsize::MIN,
        NonZeroU64::MIN,
        NonZeroU64::new(1024).unwrap(),
        NonZeroU64::new(1024).unwrap(),
        NonZeroU64::new(1024).unwrap(),
    )
    .unwrap();
    let transaction = db.begin(IsolationLevel::Snapshot).unwrap();
    assert!(matches!(
        scan_source::<vector::distance::Euclidean>(
            &db,
            &transaction,
            scope,
            &operation,
            &record,
            vector_definition,
            initial_progress,
            tiny,
            IndexLifecycleScanTuning::default(),
            Arc::clone(&driver.simhasher_registry),
            driver.batch_reads,
            &mut driver.build_cache.checkout_fresh().await,
        )
        .await
        .unwrap()
        .result,
        IndexOperationStepResult::Blocked(IndexOperationBlocker::OversizedEntity {
            entity_id,
            ..
        }) if entity_id == IndexEntityId::new(0)
    ));
    drop(transaction);

    db.put(source_key(scope, 0), Bytes::from_static(&[0xff]))
        .await
        .unwrap();
    let transaction = db.begin(IsolationLevel::Snapshot).unwrap();
    assert!(matches!(
        scan_source::<vector::distance::Euclidean>(
            &db,
            &transaction,
            scope,
            &operation,
            &record,
            vector_definition,
            initial_progress,
            limits,
            IndexLifecycleScanTuning::default(),
            Arc::clone(&driver.simhasher_registry),
            driver.batch_reads,
            &mut driver.build_cache.checkout_fresh().await,
        )
        .await
        .unwrap()
        .result,
        IndexOperationStepResult::Blocked(IndexOperationBlocker::InvalidSourceData {
            entity_id,
            ..
        }) if entity_id == IndexEntityId::new(0)
    ));
    drop(transaction);

    let wrong_dimension = vec![
        Property::new("$label", PropertyValue::String("Document".to_string())),
        Property::new("embedding", PropertyValue::F32Array(vec![1.0, 2.0])),
    ];
    put_source(&db, scope, 0, &wrong_dimension).await;
    let transaction = db.begin(IsolationLevel::Snapshot).unwrap();
    assert!(matches!(
        scan_source::<vector::distance::Euclidean>(
            &db,
            &transaction,
            scope,
            &operation,
            &record,
            vector_definition,
            initial_progress,
            limits,
            IndexLifecycleScanTuning::default(),
            Arc::clone(&driver.simhasher_registry),
            driver.batch_reads,
            &mut driver.build_cache.checkout_fresh().await,
        )
        .await
        .unwrap()
        .result,
        IndexOperationStepResult::Blocked(IndexOperationBlocker::InvalidSourceData { .. })
    ));
    drop(transaction);

    put_source(&db, scope, 0, &properties([1.0, 2.0, 3.0], None)).await;
    let transaction = db.begin(IsolationLevel::Snapshot).unwrap();
    stage_applied(
        &transaction,
        scope,
        &operation,
        IndexElementKind::Node,
        IndexEntityId::new(0),
        TextPartition::Unpartitioned,
    )
    .unwrap();
    assert!(matches!(
        scan_source::<vector::distance::Euclidean>(
            &db,
            &transaction,
            scope,
            &operation,
            &record,
            vector_definition,
            initial_progress,
            limits,
            IndexLifecycleScanTuning::default(),
            Arc::clone(&driver.simhasher_registry),
            driver.batch_reads,
            &mut driver.build_cache.checkout_fresh().await,
        )
        .await,
        Err(HelixDbError::IndexCatalogCorruption(reason))
            if reason.contains("existing applied state")
    ));
    drop(transaction);
    db.close().await.expect("vector test database closes");
}

/// A blocked step commits what it staged beside an unchanged cursor, and a
/// rescan cannot revisit an entity with applied state. So a `Scan` step that
/// admits rows and then meets an invalid one commits the admitted rows with
/// the cursor at the last of them, the next step blocks with nothing staged,
/// and once the row is repaired the retried build activates.
#[tokio::test]
async fn a_scan_step_ends_before_a_blocker_behind_admitted_rows() {
    let db = test_db("vector-driver-blocker-behind-admitted-rows").await;
    let scope = DataScope::LegacyUnscoped;
    let definition = definition(Some("account_id"));
    put_source(&db, scope, 0, &properties([1.0, 2.0, 3.0], Some(10))).await;
    put_source(&db, scope, 1, &properties([3.0, 2.0, 1.0], Some(10))).await;
    let wrong_dimension = vec![
        Property::new("$label", PropertyValue::String("Document".to_string())),
        Property::new("embedding", PropertyValue::F32Array(vec![1.0, 2.0])),
        Property::new("account_id", PropertyValue::I64(10)),
    ];
    put_source(&db, scope, 2, &wrong_dimension).await;
    let (operation_id, _, _) = create_build(&db, scope, &definition, 2).await;
    let scan = |operation: &IndexOperationRecord| {
        let IndexOperationProgress::VectorBuild(VectorBuildProgress::Constructing(
            VectorBuildStage::Scan(progress),
        )) = operation.progress()
        else {
            panic!("the build is still scanning: {:?}", operation.progress());
        };
        (progress.cursor.clone(), progress.counters.entities)
    };
    let driver = driver();
    let limits = SearchIndexBackfillLimits::default().batch();
    let mut claim_sequence = 1;
    let mut progressed = None;
    let blocked = loop {
        match drive_one(&db, &driver, operation_id, &mut claim_sequence, limits).await {
            CommittedOperationStep::Progressed => {
                progressed = Some(read_operation(&db, scope, operation_id).await);
            }
            CommittedOperationStep::Blocked => {
                break read_operation(&db, scope, operation_id).await
            }
            step @ (CommittedOperationStep::TransientFailure
            | CommittedOperationStep::Completed) => {
                panic!("the scan must block on the invalid row: {step:?}")
            }
        }
    };
    let admitted = progressed.expect("a progressed step commits the admitted rows");
    assert_eq!(scan(&admitted), (Some(source_cursor(scope, 1)), 2));
    assert!(
        matches!(
            blocked.execution_state(),
            crate::index_lifecycle::IndexOperationExecutionState::Blocked(
                IndexOperationBlocker::InvalidSourceData { entity_id, .. }
            ) if *entity_id == IndexEntityId::new(2)
        ),
        "{:?}",
        blocked.execution_state()
    );
    assert_eq!(
        scan(&blocked),
        scan(&admitted),
        "the blocker leaves the admitted rows' cursor"
    );

    put_source(&db, scope, 2, &properties([2.0, 2.0, 2.0], Some(10))).await;
    crate::index_lifecycle::outbox::retry_operation(&db, scope, operation_id)
        .await
        .expect("the blocked build retries");
    assert_eq!(
        drive_to_terminal(&db, &driver, operation_id, &mut claim_sequence).await,
        CommittedOperationStep::Completed,
        "the rescan resumes after the admitted rows"
    );
    assert!(matches!(
        read_index(&db, scope, &definition).await.state(),
        IndexStateV2::Active { .. }
    ));
    db.close().await.expect("vector test database closes");
}

/// An entity whose output the step's budget cannot admit behind admitted
/// entities ends the step like an invalid row: with an output budget of
/// exactly the first entity's output, the first step commits that entity
/// alone, and the build still activates under the default budget.
#[tokio::test]
async fn a_scan_step_ends_before_an_entity_its_output_budget_cannot_admit() {
    let scope = DataScope::LegacyUnscoped;
    let definition = definition(Some("account_id"));
    let seeded = |name: &'static str| {
        let definition = definition.clone();
        async move {
            let db = test_db(name).await;
            put_source(&db, scope, 0, &properties([1.0, 2.0, 3.0], Some(10))).await;
            put_source(&db, scope, 1, &properties([3.0, 2.0, 1.0], Some(10))).await;
            let (operation_id, _, _) = create_build(&db, scope, &definition, 1).await;
            (db, operation_id)
        }
    };
    let scan = |operation: &IndexOperationRecord| {
        let IndexOperationProgress::VectorBuild(VectorBuildProgress::Constructing(
            VectorBuildStage::Scan(progress),
        )) = operation.progress()
        else {
            panic!("the build is still scanning: {:?}", operation.progress());
        };
        (progress.cursor.clone(), progress.counters)
    };
    let driver = driver();

    // The first entity's exact output, measured by a one-entity step.
    let (db, operation_id) = seeded("vector-driver-first-entity-output").await;
    let mut claim_sequence = 1;
    assert_eq!(
        drive_one(
            &db,
            &driver,
            operation_id,
            &mut claim_sequence,
            batch_limits(1, 1024 * 1024, 1024, 16 * 1024 * 1024),
        )
        .await,
        CommittedOperationStep::Progressed
    );
    let (cursor, first) = scan(&read_operation(&db, scope, operation_id).await);
    assert_eq!((cursor, first.entities), (Some(source_cursor(scope, 0)), 1));
    db.close().await.expect("vector test database closes");

    let (db, operation_id) = seeded("vector-driver-output-budget-behind-admitted").await;
    let mut claim_sequence = 1;
    assert_eq!(
        drive_one(
            &db,
            &driver,
            operation_id,
            &mut claim_sequence,
            batch_limits(16, 1024 * 1024, 1024, first.output_bytes),
        )
        .await,
        CommittedOperationStep::Progressed
    );
    assert_eq!(
        scan(&read_operation(&db, scope, operation_id).await),
        (Some(source_cursor(scope, 0)), first),
        "the step ends before the entity its budget cannot admit"
    );
    assert_eq!(
        drive_to_terminal(&db, &driver, operation_id, &mut claim_sequence).await,
        CommittedOperationStep::Completed
    );
    assert!(matches!(
        read_index(&db, scope, &definition).await.state(),
        IndexStateV2::Active { .. }
    ));
    db.close().await.expect("vector test database closes");
}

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
        let runtime =
            VectorIndexDefinition::new_node(label, "embedding", 3, VectorDistanceMetric::Euclidean)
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
    let generation =
        ValidatedVectorGenerationHandle::try_from_active::<vector::distance::Euclidean>(
            &active_handle,
            *physical_index_id,
        )
        .expect("active physical generation validates");
    let index =
        VectorIndex::<vector::distance::Euclidean>::from_generation(&generation, Arc::default());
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
    let generation =
        ValidatedVectorGenerationHandle::try_from_active::<vector::distance::Euclidean>(
            &active_handle,
            *physical_index_id,
        )
        .expect("active physical generation validates");
    let item =
        VectorIndex::<vector::distance::Euclidean>::from_generation(&generation, Arc::default())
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
    let limit = crate::search::vector::test_support::magnitude_oracle::inclusive_limit(
        VectorDistanceMetric::Euclidean,
        3,
    )
    .unwrap();
    let outside = crate::search::vector::test_support::magnitude_oracle::next_up(limit);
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
