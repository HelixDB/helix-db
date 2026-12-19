//! Whole-lifecycle contracts of the vector lifecycle driver.
//!
//! A build restarts, activates, serves search and is dropped, through the
//! production outbox claim and step entry points, with the driver's shared
//! fixtures.

use std::num::{NonZeroU64, NonZeroUsize};

use slatedb::IsolationLevel;

use super::cleanup::{delete_physical_namespace, PhysicalCleanupOutcome, PhysicalRows};
use super::test_support::{
    create_build, definition, drive_one, drive_to_terminal, driver, properties, put_source,
    read_index, test_db,
};
use super::*;
use crate::config::SearchIndexBackfillLimits;
use crate::index_lifecycle::lifecycle::drop_index_operation;
use crate::index_lifecycle::outbox::CommittedOperationStep;
use crate::index_lifecycle::{
    ActiveIndexHandle, IndexDdlReceipt, IndexElementKind, IndexStateV2, OperationCounters,
    PhysicalGeneration, VectorPhysicalLayout,
};
use crate::search::vector::{
    DistanceScore, SearchParams, SimHashMode, ValidatedVectorGenerationHandle, VectorCleanupFrom,
    VectorIndex,
};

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
    let index =
        VectorIndex::<vector::distance::Euclidean>::from_generation(&generation, Arc::default());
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
