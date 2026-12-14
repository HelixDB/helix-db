use std::num::{NonZeroU64, NonZeroUsize};

use slatedb::object_store::memory::InMemory;

use super::driver_contracts::{
    create_build, definition, drive_one, drive_to_terminal, driver, mapping_values, properties,
    put_source, read_index, read_operation, source_cursor, source_key, test_db, NOW_MILLIS,
};
use super::*;
use crate::config::{SearchIndexBackfillLimits, VectorIndexDefinition};
use crate::encoding::property::property_value::PropertyValue;
use crate::encoding::property::Property;
use crate::encoding::v2::values::property::encode_properties;
use crate::index_lifecycle::lifecycle::{
    create_legacy_vector_adoption_operation, drop_index_operation,
};
use crate::index_lifecycle::outbox::{
    claim_operation, execute_claimed_step, observe_operation_pointer, ClaimPermission,
    CommittedOperationStep, OperationPointerObservation, WriteDuringStepDriver,
};
use crate::index_lifecycle::{
    ActiveIndexHandle, ClaimSequence, IndexDdlReceipt, IndexOperationId, IndexScopeGates,
    IndexStateV2, WriterEpoch,
};
use crate::migrations::startup::bootstrap_writer;
use crate::search::vector::{
    DistanceScore, SearchParams, SimHashMode, ValidatedVectorGenerationHandle,
};

/// Failpoints are process-global, so the contracts that arm one run in
/// their own process.
fn isolated<F: std::future::Future<Output = ()>>(contract: impl FnOnce() -> F) {
    crate::test_isolation::in_own_process(|| {
        tokio::runtime::Builder::new_current_thread()
            .enable_all()
            .build()
            .expect("contract runtime builds")
            .block_on(contract());
    });
}

#[test]
fn a_failed_final_step_leaves_neither_the_entry_nor_the_dropped_record() {
    isolated(
        super::driver_contracts::a_failed_final_step_leaves_neither_the_entry_nor_the_dropped_record,
    );
}

#[test]
fn a_refresh_that_fails_before_its_flush_arms_nothing() {
    isolated(super::driver_contracts::a_refresh_that_fails_before_its_flush_arms_nothing);
}

#[test]
fn a_failed_final_step_of_an_abort_leaves_neither_the_entry_nor_the_dropped_record() {
    isolated(
        super::driver_contracts::a_failed_final_step_of_an_abort_leaves_neither_the_entry_nor_the_dropped_record,
    );
}

#[test]
fn batch_admission_uses_cumulative_last_write_wins_vector_measurement() {
    let limits = SearchIndexBackfillLimits::default().batch();
    let mut accounting = VectorBatchAccounting::new(OperationCounters::default(), limits);
    accounting
        .admit(10, VectorWriteMeasurement::for_test(2, 20), 20, 1, 5)
        .unwrap();
    accounting
        .admit(10, VectorWriteMeasurement::for_test(2, 14), 8, 1, 5)
        .unwrap();

    let counters = accounting.finish().unwrap();
    assert_eq!(counters.entities, 2);
    assert_eq!(counters.output_operations, 4);
    assert_eq!(counters.output_bytes, 24);
}

/// A build reads only its label's rows: among 3,000 rows of another
/// label, an empty label finishes its scan in one step, and ten rows of
/// the label take one step, which indexes those ten and no other row.
#[tokio::test]
async fn builds_scan_only_their_label() {
    let scope = DataScope::LegacyUnscoped;
    for (members, name) in [(0_u64, "vector-label-empty"), (10, "vector-label-small")] {
        let db = test_db(name).await;
        for id in 0..3_000_u64 {
            let mut row = properties([id as f32, 1.0, 0.0], None);
            if !(members > 0 && id % 300 == 7) {
                row[0] = Property::new("$label", PropertyValue::String("Other".into()));
            }
            put_source(&db, scope, id, &row).await;
        }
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
        let index = VectorIndex::<vector::distance::Euclidean>::from_generation(&generation);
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
        let index = VectorIndex::<vector::distance::Euclidean>::from_generation(&generation);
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
        let index = VectorIndex::<vector::distance::Euclidean>::from_generation(&generation);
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
    let generation =
        ValidatedVectorGenerationHandle::try_from_active::<vector::distance::Euclidean>(
            &active_handle,
            *physical_index_id,
        )
        .expect("active physical generation validates");
    let index = VectorIndex::<vector::distance::Euclidean>::from_generation(&generation);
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
        mapping_deleted,
        resume: Some(first_row),
    } = delete_physical_namespace::<vector::distance::Euclidean>(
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
    assert!(!mapping_deleted);
    assert!(
        index.owns_cleanup_row(&first_row),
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
        mapping_deleted: false,
        resume: None,
    } = delete_physical_namespace::<vector::distance::Euclidean>(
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
        mapping_deleted,
        resume,
    } = delete_physical_namespace::<vector::distance::Euclidean>(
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
    assert!(!mapping_deleted);
    assert!(
        resume.is_none(),
        "an emptied namespace hands on no position"
    );
    assert!(
        counters.entities
            > u64::try_from(one_entity.max_entities().get()).expect("source-entity limit fits u64"),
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
    assert!(index
        .cleanup_scan(&db, VectorCleanupFrom::Start)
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
    let generation =
        ValidatedVectorGenerationHandle::try_from_active::<vector::distance::Euclidean>(
            &active_handle,
            *physical_index_id,
        )
        .expect("active physical generation validates");
    let index = VectorIndex::<vector::distance::Euclidean>::from_generation(&generation);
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
    let item = VectorIndex::<vector::distance::Euclidean>::from_generation(&generation)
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
    let (build_id, _, _) = create_build(&db, scope, &definition, VECTORS.len() as u64 - 1).await;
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
    let generation =
        ValidatedVectorGenerationHandle::try_from_active::<vector::distance::Euclidean>(
            &active_handle,
            *physical_index_id,
        )
        .expect("active physical generation validates");
    let index = VectorIndex::<vector::distance::Euclidean>::from_generation(&generation);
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

#[tokio::test]
async fn adoption_blocks_out_of_domain_legacy_physical_as_invalid() {
    let db = test_db("vector-driver-magnitude-legacy-adoption").await;
    let scope = DataScope::LegacyUnscoped;
    let definition = definition(None);
    let ValidatedDynamicIndexDefinition::Vector(vector_definition) = &definition else {
        unreachable!("vector definition is vector")
    };
    let runtime = vector_definition.to_runtime();
    let physical_name = crate::search::vector_index_name(
        runtime.element_type(),
        runtime.label(),
        runtime.property(),
    );
    let physical_index_id =
        VectorPhysicalIndexId::new(crate::search::vector::index_id_from_name(&physical_name))
            .expect("legacy fixture physical ID is nonzero");
    let limit = crate::search::vector::magnitude_oracle::inclusive_limit(
        VectorDistanceMetric::Euclidean,
        3,
    )
    .unwrap();
    let outside = crate::search::vector::magnitude_oracle::next_up(limit);
    let mut metadata = crate::search::vector::VectorIndexMetadata::new(
        VectorIndexConfig::from_v2_definition(vector_definition, &physical_name),
    );
    metadata.entry_point = Some(1);
    metadata.count = 1;
    let (legacy_key, legacy_value) =
        crate::migrations::migration_parity_legacy_catalog_row(&definition, false)
            .expect("legacy catalog row encodes");
    let simhash_bits = 0_u64;
    let transaction = db
        .begin(IsolationLevel::SerializableSnapshot)
        .expect("legacy magnitude seed transaction opens");
    transaction
        .put(legacy_key, legacy_value)
        .expect("legacy catalog row stages");
    transaction
        .put(
            DataKey::Data {
                scope,
                kind: DataKeyKind::Vector(
                    crate::encoding::v2::keys::indexes::vector::VectorKey::IndexMetadata(
                        crate::encoding::v2::keys::indexes::vector::VectorIndexMetadataKey::new(
                            physical_index_id.get(),
                        ),
                    ),
                ),
            }
            .to_bytes(),
            Bytes::copy_from_slice(
                &crate::encoding::v2::legacy::vector::metadata::encode_legacy_metadata_for_contract(
                    &metadata,
                ),
            ),
        )
        .expect("legacy metadata stages");
    transaction
        .put(
            DataKey::Data {
                scope,
                kind: DataKeyKind::Vector(
                    crate::encoding::v2::keys::indexes::vector::VectorKey::SimHash(
                        crate::encoding::v2::keys::indexes::vector::VectorSimHashKey::new(
                            physical_index_id.get(),
                            1,
                        ),
                    ),
                ),
            }
            .to_bytes(),
            Bytes::copy_from_slice(
                &crate::encoding::v2::values::indexes::vector::simhash::encode_simhash(
                    simhash_bits,
                ),
            ),
        )
        .expect("legacy SimHash stages");
    transaction
        .put(
            DataKey::Data {
                scope,
                kind: DataKeyKind::Vector(
                    crate::encoding::v2::keys::indexes::vector::VectorKey::Vector(
                        crate::encoding::v2::keys::indexes::vector::VectorItemKey::new(
                            physical_index_id.get(),
                            crate::search::vector::simhash::order_code_from_simhash_bits(
                                simhash_bits,
                            ),
                            1,
                        ),
                    ),
                ),
            }
            .to_bytes(),
            crate::search::vector::encode_item(&crate::search::vector::Item::<
                crate::search::vector::distance::Euclidean,
            >::new(vec![outside, 0.0, 0.0])),
        )
        .expect("legacy out-of-domain payload stages");
    transaction
        .commit()
        .await
        .expect("legacy magnitude fixture commits");
    crate::migrations::preflight_legacy_vector_reservations(&db)
        .await
        .expect("legacy namespace preflight succeeds");
    let receipt =
        create_legacy_vector_adoption_operation(&db, scope, definition.clone(), physical_index_id)
            .await
            .expect("legacy adoption enqueues");
    let IndexDdlReceipt::Accepted { operation_id, .. } = receipt else {
        panic!("new legacy adoption must enqueue one build")
    };
    let mut claim_sequence = 1;
    let driver = driver();
    assert_eq!(
        drive_one(
            &db,
            &driver,
            operation_id,
            &mut claim_sequence,
            SearchIndexBackfillLimits::default().batch(),
        )
        .await,
        CommittedOperationStep::Progressed
    );
    assert_eq!(
        drive_one(
            &db,
            &driver,
            operation_id,
            &mut claim_sequence,
            SearchIndexBackfillLimits::default().batch(),
        )
        .await,
        CommittedOperationStep::Progressed
    );
    let outcome = drive_one(
        &db,
        &driver,
        operation_id,
        &mut claim_sequence,
        SearchIndexBackfillLimits::default().batch(),
    )
    .await;
    let operation = read_operation(&db, scope, operation_id).await;
    db.close().await.expect("vector test database closes");

    assert_eq!(outcome, CommittedOperationStep::Blocked);
    assert!(matches!(
        operation.execution_state(),
        crate::index_lifecycle::IndexOperationExecutionState::Blocked(
            IndexOperationBlocker::InvalidLegacyPhysical
        )
    ));
}

#[tokio::test]
async fn adoption_reopens_after_each_validation_lane_and_activation_boundary() {
    let store = Arc::new(InMemory::new());
    let database = "vector-driver-adoption-lane-reopen";
    let db = Db::builder(database, store.clone())
        .build()
        .await
        .expect("vector adoption database opens");
    bootstrap_writer(&db)
        .await
        .expect("vector adoption database bootstraps");
    let scope = DataScope::LegacyUnscoped;
    let definition = definition(None);
    let ValidatedDynamicIndexDefinition::Vector(vector_definition) = &definition else {
        unreachable!("vector definition is vector")
    };
    let runtime = vector_definition.to_runtime();
    let physical_name = crate::search::vector_index_name(
        runtime.element_type(),
        runtime.label(),
        runtime.property(),
    );
    let physical_index_id =
        VectorPhysicalIndexId::new(crate::search::vector::index_id_from_name(&physical_name))
            .expect("legacy fixture physical ID is nonzero");
    let metadata = crate::search::vector::VectorIndexMetadata::new(
        VectorIndexConfig::from_v2_definition(vector_definition, &physical_name),
    );
    let (legacy_key, legacy_value) =
        crate::migrations::migration_parity_legacy_catalog_row(&definition, false)
            .expect("legacy catalog row encodes");
    let transaction = db
        .begin(IsolationLevel::SerializableSnapshot)
        .expect("legacy seed transaction opens");
    transaction
        .put(legacy_key.clone(), legacy_value)
        .expect("legacy catalog row stages");
    transaction
        .put(
            DataKey::Data {
                scope,
                kind: DataKeyKind::Vector(
                    crate::encoding::v2::keys::indexes::vector::VectorKey::IndexMetadata(
                        crate::encoding::v2::keys::indexes::vector::VectorIndexMetadataKey::new(
                            physical_index_id.get(),
                        ),
                    ),
                ),
            }
            .to_bytes(),
            Bytes::copy_from_slice(
                &crate::encoding::v2::legacy::vector::metadata::encode_legacy_metadata_for_contract(
                    &metadata,
                ),
            ),
        )
        .expect("legacy metadata stages");
    transaction
        .commit()
        .await
        .expect("legacy seed transaction commits");
    crate::migrations::preflight_legacy_vector_reservations(&db)
        .await
        .expect("legacy namespace preflight succeeds");
    let receipt =
        create_legacy_vector_adoption_operation(&db, scope, definition.clone(), physical_index_id)
            .await
            .expect("legacy adoption enqueues");
    let IndexDdlReceipt::Accepted { operation_id, .. } = receipt else {
        panic!("new legacy adoption must enqueue one build")
    };
    let mut claim_sequence = 1;
    let driver = driver();
    assert_eq!(
        drive_one(
            &db,
            &driver,
            operation_id,
            &mut claim_sequence,
            SearchIndexBackfillLimits::default().batch(),
        )
        .await,
        CommittedOperationStep::Progressed
    );
    assert!(matches!(
        read_operation(&db, scope, operation_id).await.progress(),
        IndexOperationProgress::VectorBuild(VectorBuildProgress::Constructing(
            VectorBuildStage::AdoptLegacy(LegacyVectorValidationProgress {
                lane: LegacyVectorValidationLane::Hot,
                ..
            })
        ))
    ));
    db.close().await.expect("core checkpoint closes");

    let db = Db::builder(database, store.clone())
        .build()
        .await
        .expect("core checkpoint reopens");
    assert_eq!(
        drive_one(
            &db,
            &driver,
            operation_id,
            &mut claim_sequence,
            SearchIndexBackfillLimits::default().batch(),
        )
        .await,
        CommittedOperationStep::Progressed
    );
    assert!(matches!(
        read_operation(&db, scope, operation_id).await.progress(),
        IndexOperationProgress::VectorBuild(VectorBuildProgress::Constructing(
            VectorBuildStage::AdoptLegacy(LegacyVectorValidationProgress {
                lane: LegacyVectorValidationLane::Layer0,
                ..
            })
        ))
    ));
    db.close().await.expect("hot checkpoint closes");

    let db = Db::builder(database, store.clone())
        .build()
        .await
        .expect("hot checkpoint reopens");
    assert_eq!(
        drive_one(
            &db,
            &driver,
            operation_id,
            &mut claim_sequence,
            SearchIndexBackfillLimits::default().batch(),
        )
        .await,
        CommittedOperationStep::Progressed
    );
    assert!(matches!(
        read_operation(&db, scope, operation_id).await.progress(),
        IndexOperationProgress::VectorBuild(VectorBuildProgress::Constructing(
            VectorBuildStage::ValidateAdoptedDirectory(_)
        ))
    ));
    db.close().await.expect("layer-zero checkpoint closes");

    let db = Db::builder(database, store.clone())
        .build()
        .await
        .expect("directory checkpoint reopens");
    assert_eq!(
        drive_one(
            &db,
            &driver,
            operation_id,
            &mut claim_sequence,
            SearchIndexBackfillLimits::default().batch(),
        )
        .await,
        CommittedOperationStep::Progressed
    );
    assert!(matches!(
        read_operation(&db, scope, operation_id).await.progress(),
        IndexOperationProgress::VectorBuild(VectorBuildProgress::Constructing(
            VectorBuildStage::Activate(_)
        ))
    ));
    db.close().await.expect("directory checkpoint closes");

    let db = Db::builder(database, store)
        .build()
        .await
        .expect("activation checkpoint reopens");
    assert_eq!(
        drive_one(
            &db,
            &driver,
            operation_id,
            &mut claim_sequence,
            SearchIndexBackfillLimits::default().batch(),
        )
        .await,
        CommittedOperationStep::Completed
    );
    assert!(matches!(
        read_index(&db, scope, &definition).await.state(),
        IndexStateV2::Active { .. }
    ));
    assert!(db
        .get(legacy_key)
        .await
        .expect("legacy catalog reads")
        .is_none());
    assert!(matches!(
        crate::index_lifecycle::repository::load_legacy_vector_physical_reservation(
            &db,
            physical_index_id,
        )
        .await
        .expect("active reservation reads"),
        Some(LegacyVectorPhysicalReservation::AdoptedActive { .. })
    ));
    db.close().await.expect("active adoption closes");
}

mod build_cache;
