#![cfg(feature = "index-lifecycle-testing")]

use std::num::{NonZeroU64, NonZeroUsize};

use db::config::{SearchIndexBackfillLimits, SearchIndexBatchLimits, TextBackfillCompactionLimits};
use db::encoding::v2::keys::scope::DataScope;
use db::index_lifecycle::{
    IndexOperationId, IndexOperationStage, IndexOperationStageMetrics, IndexOperationStatus,
};
use db::index_lifecycle_testing::{
    LifecycleTestController, LifecycleTestScheduling, LifecycleWorkTarget,
};
use db::{DbConfig, HelixDB, HelixDbSource};
use helix_ast::query::{QueryRequest, SearchConsistency};
use helix_ast::{batch, traversal, value::PropertyInput};
use tempfile::TempDir;

const LABEL: &str = "Passage";
const PROPERTY: &str = "body";
const TENANT: &str = "tenant";

fn body_for(index: usize) -> String {
    let topic = index % 37;
    let secondary = (index.wrapping_mul(7)) % 23;
    format!(
        "quiescent backfill passage {index} slatedb manifest bm25 tantivy reconciliation topic{topic} sec{secondary} alpha beta gamma delta epsilon zeta eta theta iota kappa lambda mu nu xi omicron pi rho sigma tau upsilon phi chi psi omega"
    )
}

async fn load_passages(db: &HelixDB, count: usize, partitions: usize) {
    for batch_start in (0..count).step_by(200) {
        let end = (batch_start + 200).min(count);
        let mut write = batch::write_batch();
        for index in batch_start..end {
            let tenant = format!("tenant-{:02}", index % partitions);
            let props = if index % 19 == 0 {
                vec![("tenant", PropertyInput::from(tenant))]
            } else {
                vec![
                    ("tenant", PropertyInput::from(tenant)),
                    ("body", PropertyInput::from(body_for(index))),
                ]
            };
            write = write.var_as(&format!("p{index}"), traversal::g().add_n(LABEL, props));
        }
        let last = format!("p{}", end - 1);
        Box::pin(db.query(QueryRequest::write(write.returning([last.as_str()]))))
            .await
            .expect("batch inserts");
    }
}

async fn create_text_index(db: &HelixDB) -> IndexOperationId {
    let created = Box::pin(
        db.query(QueryRequest::write(
            batch::write_batch()
                .var_as(
                    "created",
                    traversal::g().create_text_index_nodes(LABEL, PROPERTY, Some(TENANT)),
                )
                .returning(["created"]),
        )),
    )
    .await
    .expect("create text index");
    IndexOperationId::new(
        uuid::Uuid::parse_str(created["created"]["operation_id"].as_str().unwrap()).unwrap(),
    )
    .unwrap()
}

async fn drive_until(
    db: &HelixDB,
    controller: &LifecycleTestController,
    op_id: IndexOperationId,
    mut stop: impl FnMut(&IndexOperationStatus) -> bool,
) -> IndexOperationStatus {
    for step in 0..2_000 {
        let status = db
            .get_index_operation(DataScope::LegacyUnscoped, op_id)
            .await
            .expect("operation status reads");
        if stop(&status) {
            return status;
        }
        assert!(
            !matches!(
                status,
                IndexOperationStatus::Blocked { .. } | IndexOperationStatus::Aborted { .. }
            ),
            "operation terminated unexpectedly at step {step}: {status:?}"
        );
        controller
            .advance(
                db,
                LifecycleWorkTarget::Operation {
                    scope: DataScope::LegacyUnscoped,
                    operation_id: op_id,
                },
            )
            .await
            .unwrap_or_else(|error| panic!("step {step} failed at status {status:?}: {error:?}"));
    }
    panic!("operation did not satisfy predicate within 2000 steps");
}

async fn drive_to_succeeded(
    db: &HelixDB,
    controller: &LifecycleTestController,
    op_id: IndexOperationId,
) -> IndexOperationStatus {
    let terminal = drive_until(db, controller, op_id, |status| {
        matches!(status, IndexOperationStatus::Succeeded { .. })
    })
    .await;
    assert!(
        matches!(terminal, IndexOperationStatus::Succeeded { .. }),
        "expected succeeded status, got {terminal:?}"
    );
    terminal
}

async fn query_bm25(db: &HelixDB, tenant: &str, query: &str, limit: usize) -> Vec<(u64, u64)> {
    let request = QueryRequest::read(
        batch::read_batch()
            .var_as(
                "hits",
                traversal::g().text_search_nodes(
                    LABEL,
                    PROPERTY,
                    query,
                    limit,
                    Some(helix_ast::value::PropertyValue::from(tenant)),
                ),
            )
            .returning(["hits"]),
    )
    .with_search_consistency(SearchConsistency::Strong)
    .expect("strong consistency validates");
    let response = Box::pin(db.query(request))
        .await
        .expect("bm25 query succeeds");
    response["hits"]
        .as_array()
        .map_or_else(Vec::new, |entries| {
            entries
                .iter()
                .map(|hit| {
                    (
                        hit["$id"].as_u64().expect("hit has $id"),
                        hit["$score"].as_f64().expect("hit has $score").to_bits(),
                    )
                })
                .collect()
        })
}

async fn assert_exact_bm25_parity(left: &HelixDB, right: &HelixDB, partitions: usize) {
    let queries = [
        "quiescent reconciliation bm25",
        "slatedb manifest tantivy topic3",
        "backfill passage alpha sec5",
        "topic11 omega",
    ];
    for partition in 0..partitions {
        let tenant = format!("tenant-{partition:02}");
        for query in queries {
            let left_hits = query_bm25(left, &tenant, query, 25).await;
            let right_hits = query_bm25(right, &tenant, query, 25).await;
            assert_eq!(
                left_hits, right_hits,
                "BM25 parity mismatch for {tenant} query {query:?}"
            );
        }
    }
}

fn stage_metric(
    metrics: &[IndexOperationStageMetrics],
    stage: IndexOperationStage,
) -> &IndexOperationStageMetrics {
    metrics
        .iter()
        .find(|metric| metric.stage == stage)
        .unwrap_or_else(|| panic!("missing stage {stage:?} in {metrics:?}"))
}

fn small_batch_config(max_entities: usize) -> DbConfig {
    let defaults = SearchIndexBackfillLimits::default();
    let batch = defaults.text_batch();
    let custom_batch = SearchIndexBatchLimits::try_new(
        NonZeroUsize::new(max_entities).expect("positive"),
        batch.max_input_bytes(),
        batch.max_output_operations(),
        batch.max_output_bytes(),
        batch.max_single_vector_output_bytes(),
    )
    .expect("custom batch limits valid");
    let limits = SearchIndexBackfillLimits::try_new(
        custom_batch,
        defaults.edge_property_read_batch(),
        defaults.text_artifacts(),
        defaults.text_compaction(),
    )
    .expect("backfill limits valid");
    DbConfig::new().with_search_index_backfill_limits(limits)
}

#[tokio::test]
async fn spilled_quiescent_build_completes_without_source_rereads_and_matches_normal_build() {
    let partitions = 6;
    let count = 1_200;

    let quiescent_dir = TempDir::new().expect("quiescent tempdir");
    let quiescent_db = HelixDB::open_for_index_lifecycle_testing(
        HelixDbSource::Disk {
            root: quiescent_dir.path().to_path_buf(),
            database: "quiescent-parity".to_string(),
        },
        DbConfig::new(),
        LifecycleTestScheduling::Explicit,
    )
    .await
    .expect("quiescent db opens");
    load_passages(&quiescent_db, count, partitions).await;
    let quiescent_op = create_text_index(&quiescent_db).await;
    let controller = LifecycleTestController::new();
    let quiescent_status = drive_to_succeeded(&quiescent_db, &controller, quiescent_op).await;
    let quiescent_metrics = quiescent_status
        .common()
        .stage_metrics
        .as_ref()
        .expect("quiescent stage metrics");
    assert!(stage_metric(quiescent_metrics, IndexOperationStage::Scan).source_bytes_read > 0);
    assert_eq!(
        stage_metric(quiescent_metrics, IndexOperationStage::ScanPartitions).source_bytes_read,
        0,
        "quiescent build must not reread source rows in ScanPartitions: {quiescent_metrics:?}"
    );
    assert!(
        stage_metric(quiescent_metrics, IndexOperationStage::Activate).steps == 1,
        "Activate stage must be recorded: {quiescent_metrics:?}"
    );

    let normal_dir = TempDir::new().expect("normal tempdir");
    let normal_db = HelixDB::open_for_index_lifecycle_testing(
        HelixDbSource::Disk {
            root: normal_dir.path().to_path_buf(),
            database: "normal-parity".to_string(),
        },
        small_batch_config(160),
        LifecycleTestScheduling::Explicit,
    )
    .await
    .expect("normal db opens");
    load_passages(&normal_db, count, partitions).await;
    let normal_op = create_text_index(&normal_db).await;
    let normal_controller = LifecycleTestController::new();
    drive_until(&normal_db, &normal_controller, normal_op, |status| {
        status.common().progress.entities > 0
    })
    .await;
    Box::pin(
        normal_db.query(QueryRequest::write(batch::write_batch().var_as(
            "marker",
            traversal::g().add_n("Marker", vec![("note", PropertyInput::from("break-seq"))]),
        ))),
    )
    .await
    .expect("marker write commits");
    let normal_status = drive_to_succeeded(&normal_db, &normal_controller, normal_op).await;
    let normal_metrics = normal_status
        .common()
        .stage_metrics
        .as_ref()
        .expect("normal stage metrics");
    assert!(
        stage_metric(normal_metrics, IndexOperationStage::ScanPartitions).source_bytes_read > 0,
        "non-quiescent build must fall back to normal ScanPartitions reconciliation: {normal_metrics:?}"
    );

    assert_exact_bm25_parity(&quiescent_db, &normal_db, partitions).await;
}

#[tokio::test]
async fn quiescent_build_falls_back_cleanly_on_concurrent_writes_mid_scan_and_mid_partitions() {
    for pause_in_partitions in [false, true] {
        let partitions = 4;
        let count = 420;
        let dir = TempDir::new().expect("concurrent tempdir");
        let db = HelixDB::open_for_index_lifecycle_testing(
            HelixDbSource::Disk {
                root: dir.path().to_path_buf(),
                database: format!("concurrent-{pause_in_partitions}"),
            },
            small_batch_config(96),
            LifecycleTestScheduling::Explicit,
        )
        .await
        .expect("db opens");
        load_passages(&db, count, partitions).await;
        let op_id = create_text_index(&db).await;
        let controller = LifecycleTestController::new();

        if pause_in_partitions {
            let entered = drive_until(&db, &controller, op_id, |status| {
                status.common().stage == IndexOperationStage::ScanPartitions
            })
            .await
            .common()
            .progress
            .output_operations;
            drive_until(&db, &controller, op_id, |status| {
                status.common().stage == IndexOperationStage::ScanPartitions
                    && status.common().progress.output_operations > entered
            })
            .await;
        } else {
            drive_until(&db, &controller, op_id, |status| {
                status.common().stage == IndexOperationStage::Scan
                    && status.common().progress.entities > 0
            })
            .await;
        }

        Box::pin(
            db.query(QueryRequest::write(
                batch::write_batch()
                    .var_as(
                        "added0",
                        traversal::g().add_n(
                            LABEL,
                            vec![
                            ("tenant", PropertyInput::from("tenant-00")),
                            (
                                "body",
                                PropertyInput::from(
                                    "quiescent reconciliation bm25 concurrent insert topic3 alpha",
                                ),
                            ),
                        ],
                        ),
                    )
                    .var_as(
                        "added1",
                        traversal::g().add_n(
                            LABEL,
                            vec![
                                ("tenant", PropertyInput::from("tenant-02")),
                                (
                                    "body",
                                    PropertyInput::from(
                                        "slatedb manifest tantivy topic3 concurrent write omega",
                                    ),
                                ),
                            ],
                        ),
                    ),
            )),
        )
        .await
        .expect("concurrent inserts succeed");

        let status = drive_to_succeeded(&db, &controller, op_id).await;
        let metrics = status
            .common()
            .stage_metrics
            .as_ref()
            .expect("stage metrics present");
        assert!(
            stage_metric(metrics, IndexOperationStage::ScanPartitions).source_bytes_read > 0,
            "concurrent write must trigger fallback to normal ScanPartitions: {metrics:?}"
        );
        db.publish_index_queues_for_lifecycle_testing()
            .await
            .expect("queued concurrent writes publish");

        let reference_dir = TempDir::new().expect("reference tempdir");
        let reference_db = HelixDB::open_for_index_lifecycle_testing(
            HelixDbSource::Disk {
                root: reference_dir.path().to_path_buf(),
                database: format!("reference-{pause_in_partitions}"),
            },
            DbConfig::new(),
            LifecycleTestScheduling::Explicit,
        )
        .await
        .expect("reference db opens");
        load_passages(&reference_db, count, partitions).await;
        Box::pin(
            reference_db.query(QueryRequest::write(
                batch::write_batch()
                    .var_as(
                        "added0",
                        traversal::g().add_n(
                            LABEL,
                            vec![
                            ("tenant", PropertyInput::from("tenant-00")),
                            (
                                "body",
                                PropertyInput::from(
                                    "quiescent reconciliation bm25 concurrent insert topic3 alpha",
                                ),
                            ),
                        ],
                        ),
                    )
                    .var_as(
                        "added1",
                        traversal::g().add_n(
                            LABEL,
                            vec![
                                ("tenant", PropertyInput::from("tenant-02")),
                                (
                                    "body",
                                    PropertyInput::from(
                                        "slatedb manifest tantivy topic3 concurrent write omega",
                                    ),
                                ),
                            ],
                        ),
                    ),
            )),
        )
        .await
        .expect("reference inserts succeed");
        let reference_op = create_text_index(&reference_db).await;
        let reference_controller = LifecycleTestController::new();
        drive_to_succeeded(&reference_db, &reference_controller, reference_op).await;

        assert_exact_bm25_parity(&db, &reference_db, partitions).await;
    }
}

#[tokio::test]
async fn quiescent_build_recovers_cleanly_across_restart_and_matches_exact_parity() {
    let partitions = 4;
    let count = 420;

    let reference_dir = TempDir::new().expect("reference tempdir");
    let reference_db = HelixDB::open_for_index_lifecycle_testing(
        HelixDbSource::Disk {
            root: reference_dir.path().to_path_buf(),
            database: "restart-reference".to_string(),
        },
        DbConfig::new(),
        LifecycleTestScheduling::Explicit,
    )
    .await
    .expect("reference db opens");
    load_passages(&reference_db, count, partitions).await;
    let reference_op = create_text_index(&reference_db).await;
    let reference_controller = LifecycleTestController::new();
    drive_to_succeeded(&reference_db, &reference_controller, reference_op).await;

    for restart_in_partitions in [false, true] {
        let dir = TempDir::new().expect("restart tempdir");
        let db_name = format!("restart-case-{restart_in_partitions}");
        let op_id = {
            let db = HelixDB::open_for_index_lifecycle_testing(
                HelixDbSource::Disk {
                    root: dir.path().to_path_buf(),
                    database: db_name.clone(),
                },
                small_batch_config(96),
                LifecycleTestScheduling::Explicit,
            )
            .await
            .expect("initial db opens");
            load_passages(&db, count, partitions).await;
            let op_id = create_text_index(&db).await;
            let controller = LifecycleTestController::new();
            if restart_in_partitions {
                let entered = drive_until(&db, &controller, op_id, |status| {
                    status.common().stage == IndexOperationStage::ScanPartitions
                })
                .await
                .common()
                .progress
                .output_operations;
                drive_until(&db, &controller, op_id, |status| {
                    status.common().stage == IndexOperationStage::ScanPartitions
                        && status.common().progress.output_operations > entered
                })
                .await;
            } else {
                drive_until(&db, &controller, op_id, |status| {
                    status.common().stage == IndexOperationStage::Scan
                        && status.common().progress.entities > 0
                })
                .await;
            }
            db.close().await.expect("initial db closes cleanly");
            op_id
        };

        let reopened = HelixDB::open_for_index_lifecycle_testing(
            HelixDbSource::Disk {
                root: dir.path().to_path_buf(),
                database: db_name,
            },
            small_batch_config(96),
            LifecycleTestScheduling::Explicit,
        )
        .await
        .expect("reopened db opens");
        let reopened_controller = LifecycleTestController::new();
        let status = drive_to_succeeded(&reopened, &reopened_controller, op_id).await;
        assert_eq!(
            status.common().progress.entities,
            count as u64,
            "restarted build must preserve exact scanned entity count without double-counting"
        );
        assert_exact_bm25_parity(&reopened, &reference_db, partitions).await;
    }
}

async fn load_large_passages(db: &HelixDB, count: usize, partitions: usize) {
    let filler = "alpha beta gamma delta epsilon zeta eta theta iota kappa lambda mu nu xi omicron pi rho sigma tau upsilon phi chi psi omega ".repeat(180);
    for batch_start in (0..count).step_by(32) {
        let end = (batch_start + 32).min(count);
        let mut write = batch::write_batch();
        for index in batch_start..end {
            let tenant = format!("tenant-{:02}", index % partitions);
            let body = format!("{} {filler}", body_for(index));
            write = write.var_as(
                &format!("p{index}"),
                traversal::g().add_n(
                    LABEL,
                    vec![
                        ("tenant", PropertyInput::from(tenant)),
                        ("body", PropertyInput::from(body)),
                    ],
                ),
            );
        }
        let last = format!("p{}", end - 1);
        Box::pin(db.query(QueryRequest::write(write.returning([last.as_str()]))))
            .await
            .expect("large batch inserts");
    }
}

#[tokio::test]
async fn quiescent_build_falls_back_when_temporary_disk_limit_is_exceeded() {
    let partitions = 4;
    let count = 420;
    let defaults = SearchIndexBackfillLimits::default();
    let tiny_temp = TextBackfillCompactionLimits::new(
        defaults.text_compaction().max_fan_in(),
        defaults.text_compaction().max_input_bytes(),
        NonZeroU64::new(1_024).expect("positive"),
        defaults.text_compaction().max_output_blob_bytes(),
        defaults.text_compaction().max_manifest_bytes(),
    );
    let limits = SearchIndexBackfillLimits::try_new(
        defaults.text_batch(),
        defaults.edge_property_read_batch(),
        defaults.text_artifacts(),
        tiny_temp,
    )
    .expect("tiny-temp limits valid");
    let config = DbConfig::new().with_search_index_backfill_limits(limits);

    let dir = TempDir::new().expect("temp-cap tempdir");
    let db = HelixDB::open_for_index_lifecycle_testing(
        HelixDbSource::Disk {
            root: dir.path().to_path_buf(),
            database: "quiescent-temp-cap".to_string(),
        },
        config,
        LifecycleTestScheduling::Explicit,
    )
    .await
    .expect("db opens");
    load_large_passages(&db, count, partitions).await;
    let op_id = create_text_index(&db).await;
    let controller = LifecycleTestController::new();
    let status = drive_to_succeeded(&db, &controller, op_id).await;
    let metrics = status
        .common()
        .stage_metrics
        .as_ref()
        .expect("stage metrics present");
    assert!(
        stage_metric(metrics, IndexOperationStage::ScanPartitions).source_bytes_read > 0,
        "exceeding max_temporary_disk_bytes must fall back to normal ScanPartitions: {metrics:?}"
    );

    let reference_dir = TempDir::new().expect("ref tempdir");
    let reference_db = HelixDB::open_for_index_lifecycle_testing(
        HelixDbSource::Disk {
            root: reference_dir.path().to_path_buf(),
            database: "quiescent-temp-cap-ref".to_string(),
        },
        DbConfig::new(),
        LifecycleTestScheduling::Explicit,
    )
    .await
    .expect("ref db opens");
    load_large_passages(&reference_db, count, partitions).await;
    let reference_op = create_text_index(&reference_db).await;
    let reference_controller = LifecycleTestController::new();
    drive_to_succeeded(&reference_db, &reference_controller, reference_op).await;

    assert_exact_bm25_parity(&db, &reference_db, partitions).await;
}

#[tokio::test]
async fn multi_pass_compaction_matches_normal_build_with_zero_ulp_parity() {
    let partitions = 1;
    let count = 640;
    let defaults = SearchIndexBackfillLimits::default();
    let small_batch = SearchIndexBatchLimits::try_new(
        NonZeroUsize::new(64).expect("positive"),
        defaults.text_batch().max_input_bytes(),
        defaults.text_batch().max_output_operations(),
        defaults.text_batch().max_output_bytes(),
        defaults.text_batch().max_single_vector_output_bytes(),
    )
    .expect("small batch valid");
    let low_fan_in = TextBackfillCompactionLimits::new(
        NonZeroUsize::new(3).expect("positive"),
        defaults.text_compaction().max_input_bytes(),
        defaults.text_compaction().max_temporary_disk_bytes(),
        defaults.text_compaction().max_output_blob_bytes(),
        defaults.text_compaction().max_manifest_bytes(),
    );
    let limits = SearchIndexBackfillLimits::try_new(
        small_batch,
        defaults.edge_property_read_batch(),
        defaults.text_artifacts(),
        low_fan_in,
    )
    .expect("multi-pass compaction limits valid");
    let config = DbConfig::new().with_search_index_backfill_limits(limits);

    let quiescent_dir = TempDir::new().expect("quiescent multi-pass tempdir");
    let quiescent_db = HelixDB::open_for_index_lifecycle_testing(
        HelixDbSource::Disk {
            root: quiescent_dir.path().to_path_buf(),
            database: "quiescent-multi-pass".to_string(),
        },
        config.clone(),
        LifecycleTestScheduling::Explicit,
    )
    .await
    .expect("quiescent db opens");
    load_passages(&quiescent_db, count, partitions).await;
    let op_id = create_text_index(&quiescent_db).await;
    let controller = LifecycleTestController::new();
    let status = drive_to_succeeded(&quiescent_db, &controller, op_id).await;
    let metrics = status
        .common()
        .stage_metrics
        .as_ref()
        .expect("stage metrics present");
    let compact = stage_metric(metrics, IndexOperationStage::Compact);
    assert!(
        compact.steps >= 5,
        "10 splits at max_fan_in=3 must execute multiple compaction rounds: {compact:?}"
    );
    assert!(compact.input_bytes > 0 && compact.upload_bytes > 0);

    let normal_dir = TempDir::new().expect("normal multi-pass tempdir");
    let normal_db = HelixDB::open_for_index_lifecycle_testing(
        HelixDbSource::Disk {
            root: normal_dir.path().to_path_buf(),
            database: "normal-multi-pass".to_string(),
        },
        config,
        LifecycleTestScheduling::Explicit,
    )
    .await
    .expect("normal db opens");
    load_passages(&normal_db, count, partitions).await;
    let normal_op = create_text_index(&normal_db).await;
    let normal_controller = LifecycleTestController::new();
    drive_until(&normal_db, &normal_controller, normal_op, |status| {
        status.common().stage == IndexOperationStage::Scan && status.common().progress.entities > 0
    })
    .await;
    Box::pin(
        normal_db.query(QueryRequest::write(
            batch::write_batch()
                .var_as(
                    "extra",
                    traversal::g().add_n(
                        "Other",
                        vec![("name", PropertyInput::from("forces-normal-fallback"))],
                    ),
                )
                .returning(["extra"]),
        )),
    )
    .await
    .expect("unrelated write forces normal reconciliation path");
    drive_to_succeeded(&normal_db, &normal_controller, normal_op).await;

    assert_exact_bm25_parity(&quiescent_db, &normal_db, partitions).await;
}

#[tokio::test]
async fn unpartitioned_quiescent_restart_preserves_not_indexed_entity_and_byte_counts() {
    let total = 180_usize;
    async fn load_mixed(db: &HelixDB, total: usize) {
        for batch_start in (0..total).step_by(30) {
            let end = (batch_start + 30).min(total);
            let mut write = batch::write_batch();
            for index in batch_start..end {
                let props = if index % 3 == 0 {
                    vec![("tag", PropertyInput::from(format!("missing-{index:04}")))]
                } else {
                    vec![
                        ("tag", PropertyInput::from(format!("present-{index:04}"))),
                        (PROPERTY, PropertyInput::from(body_for(index))),
                    ]
                };
                write = write.var_as(&format!("p{index}"), traversal::g().add_n(LABEL, props));
            }
            let last = format!("p{}", end - 1);
            Box::pin(db.query(QueryRequest::write(write.returning([last.as_str()]))))
                .await
                .expect("mixed batch inserts");
        }
    }
    async fn create_unpartitioned(db: &HelixDB) -> IndexOperationId {
        let created = Box::pin(
            db.query(QueryRequest::write(
                batch::write_batch()
                    .var_as(
                        "created",
                        traversal::g().create_text_index_nodes(LABEL, PROPERTY, None::<&str>),
                    )
                    .returning(["created"]),
            )),
        )
        .await
        .expect("create unpartitioned text index");
        IndexOperationId::new(
            uuid::Uuid::parse_str(created["created"]["operation_id"].as_str().unwrap()).unwrap(),
        )
        .unwrap()
    }
    async fn search(db: &HelixDB) -> serde_json::Value {
        Box::pin(
            db.query(QueryRequest::read(
                batch::read_batch()
                    .var_as(
                        "hits",
                        traversal::g().text_search_nodes(
                            LABEL,
                            PROPERTY,
                            "ledger quorum",
                            15,
                            None,
                        ),
                    )
                    .returning(["hits"]),
            )),
        )
        .await
        .expect("unpartitioned bm25 search succeeds")
    }

    let ref_dir = TempDir::new().expect("unpartitioned ref tempdir");
    let ref_db = HelixDB::open_for_index_lifecycle_testing(
        HelixDbSource::Disk {
            root: ref_dir.path().to_path_buf(),
            database: "unpartitioned-ref".to_string(),
        },
        DbConfig::new(),
        LifecycleTestScheduling::Explicit,
    )
    .await
    .expect("ref db opens");
    load_mixed(&ref_db, total).await;
    let ref_op = create_unpartitioned(&ref_db).await;
    let ref_controller = LifecycleTestController::new();
    let ref_status = drive_to_succeeded(&ref_db, &ref_controller, ref_op).await;

    let dir = TempDir::new().expect("unpartitioned restart tempdir");
    let op_id = {
        let db = HelixDB::open_for_index_lifecycle_testing(
            HelixDbSource::Disk {
                root: dir.path().to_path_buf(),
                database: "unpartitioned-restart".to_string(),
            },
            small_batch_config(32),
            LifecycleTestScheduling::Explicit,
        )
        .await
        .expect("initial db opens");
        load_mixed(&db, total).await;
        let op_id = create_unpartitioned(&db).await;
        let controller = LifecycleTestController::new();
        drive_until(&db, &controller, op_id, |status| {
            status.common().stage == IndexOperationStage::Scan
                && status.common().progress.entities > 0
        })
        .await;
        db.close().await.expect("initial db closes cleanly");
        op_id
    };

    let reopened = HelixDB::open_for_index_lifecycle_testing(
        HelixDbSource::Disk {
            root: dir.path().to_path_buf(),
            database: "unpartitioned-restart".to_string(),
        },
        small_batch_config(32),
        LifecycleTestScheduling::Explicit,
    )
    .await
    .expect("reopened db opens");
    let reopened_controller = LifecycleTestController::new();
    let status = drive_to_succeeded(&reopened, &reopened_controller, op_id).await;
    assert_eq!(
        status.common().progress.entities,
        total as u64,
        "unpartitioned restart must count every indexed and non-indexed entity exactly once"
    );
    assert!(
        status.common().progress.input_bytes >= ref_status.common().progress.input_bytes,
        "unpartitioned restart must not drop non-indexed input bytes"
    );

    assert_eq!(
        search(&reopened).await["hits"],
        search(&ref_db).await["hits"]
    );
}
