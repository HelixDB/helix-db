use std::sync::Arc;

use roaring::RoaringTreemap;
use slatedb::object_store::memory::InMemory;

use super::*;
use crate::encoding::keys::scope::TenantId;
use crate::encoding::keys::{
    AdjacencyKey, EdgeEndpointsKey, EdgePairIndexKey, EdgePropertyByIdKey,
};
use crate::encoding::property;
use crate::encoding::v1::values;
use crate::encoding::v2::legacy::edge_property_pair::LegacyEdgePropertyPairKey as EdgePropertyPairKey;
use crate::error::WriterMigrationRequirement;
use crate::{DbConfig, HelixDB};

fn migration_test_config() -> DbConfig {
    migration_test_config_with_batch_rows(config::MigrationTuning::DEFAULT_BATCH_ROWS)
}

fn migration_test_config_with_batch_rows(batch_rows: usize) -> DbConfig {
    DbConfig::new()
        .with_secondary_index_lifecycle_tuning(
            config::SecondaryIndexLifecycleTuning::default()
                .with_worker_mode(config::SecondaryIndexLifecycleWorkerMode::Disabled),
        )
        .with_migration_tuning(
            config::MigrationTuning::default()
                .with_batch_rows(
                    config::MigrationBatchRows::new(batch_rows)
                        .expect("test batch size is nonzero"),
                )
                .with_worker_mode(config::MigrationWorkerMode::Disabled),
        )
}

async fn all_test_rows(read: &(impl DbReadOps + Send + Sync)) -> Vec<(Bytes, Bytes)> {
    let mut rows = read.scan(..).await.expect("migration test scans");
    let mut collected = Vec::new();
    while let Some(row) = rows.next().await.expect("migration test row reads") {
        collected.push((row.key, row.value));
    }
    collected
}

#[tokio::test]
async fn index_storage_v4_cleanup_readiness_is_byte_frozen_and_strict() {
    let key = scoped_metadata_key(DataScope::LegacyUnscoped, INDEX_STORAGE_V4_CLEANUP_READY);
    assert_eq!(
        key.as_ref(),
        b"\xFFkv_migration_ready:index_storage_v4_cleanup"
    );

    let db = Db::builder(
        "index-storage-v4-cleanup-readiness",
        Arc::new(InMemory::new()),
    )
    .build()
    .await
    .unwrap();
    assert!(!index_storage_v4_cleanup_ready(&db).await.unwrap());

    let transaction = db.begin(IsolationLevel::SerializableSnapshot).unwrap();
    stage_index_storage_v4_cleanup_ready(&transaction).unwrap();
    transaction.commit().await.unwrap();
    assert_eq!(
        db.get(&key).await.unwrap().as_deref(),
        Some(b"1".as_slice())
    );
    assert!(index_storage_v4_cleanup_ready(&db).await.unwrap());

    db.put(key, Bytes::from_static(b"invalid")).await.unwrap();
    assert!(matches!(
        index_storage_v4_cleanup_ready(&db).await,
        Err(HelixDbError::MigrationRequired { reason })
            if reason == "index storage V4 cleanup readiness marker is malformed"
    ));
    db.close().await.unwrap();
}

#[tokio::test]
async fn tenant_key_envelope_readiness_is_byte_frozen_and_strict() {
    let key = scoped_metadata_key(DataScope::LegacyUnscoped, TENANT_KEY_ENVELOPE_READY);
    assert_eq!(
        key.as_ref(),
        b"\xFFkv_migration_ready:tenant_key_envelope_v1"
    );

    let db = Db::builder("tenant-key-envelope-readiness", Arc::new(InMemory::new()))
        .build()
        .await
        .unwrap();
    assert!(!tenant_key_envelope_ready(&db).await.unwrap());

    let transaction = db.begin(IsolationLevel::SerializableSnapshot).unwrap();
    stage_tenant_key_envelope_ready(&transaction).unwrap();
    transaction.commit().await.unwrap();
    assert_eq!(
        db.get(&key).await.unwrap().as_deref(),
        Some(b"1".as_slice())
    );
    assert!(tenant_key_envelope_ready(&db).await.unwrap());

    db.put(key, Bytes::from_static(b"invalid")).await.unwrap();
    assert!(matches!(
        tenant_key_envelope_ready(&db).await,
        Err(HelixDbError::MigrationRequired { reason })
            if reason == "tenant key envelope readiness marker is malformed"
    ));
    db.close().await.unwrap();
}

#[tokio::test]
async fn storage_schema_progress_accepts_only_ordered_prefixes() {
    let cases = [
        ((false, false, false), StorageSchemaProgress::NotStarted),
        ((true, false, false), StorageSchemaProgress::GraphReady),
        ((true, true, false), StorageSchemaProgress::IndexReady),
        ((true, true, true), StorageSchemaProgress::Complete),
    ];
    for (index, ((graph, catalog, schema), expected)) in cases.into_iter().enumerate() {
        let db = Db::builder(
            format!("storage-schema-progress-{index}"),
            Arc::new(InMemory::new()),
        )
        .build()
        .await
        .unwrap();
        if graph {
            db.put(
                scoped_metadata_key(DataScope::LegacyUnscoped, GRAPH_FORMAT_V1_READY),
                Bytes::from_static(b"1"),
            )
            .await
            .unwrap();
        }
        if catalog {
            db.put(
                scoped_metadata_key(DataScope::LegacyUnscoped, INDEX_V2_MIGRATION_READY),
                Bytes::from_static(b"1"),
            )
            .await
            .unwrap();
        }
        if schema {
            db.put(
                scoped_metadata_key(DataScope::LegacyUnscoped, STORAGE_SCHEMA_COMPLETE),
                Bytes::from_static(b"1"),
            )
            .await
            .unwrap();
        }
        assert_eq!(
            storage_schema_progress(&db, DataScope::LegacyUnscoped)
                .await
                .unwrap(),
            expected
        );
        db.close().await.unwrap();
    }
}

#[tokio::test]
async fn storage_schema_progress_rejects_malformed_and_unordered_markers() {
    type StorageSchemaMarkers<'a> = (Option<&'a [u8]>, Option<&'a [u8]>, Option<&'a [u8]>);

    let cases: [StorageSchemaMarkers<'static>; 8] = [
        (None, Some(b"1"), None),
        (None, None, Some(b"1")),
        (None, Some(b"1"), Some(b"1")),
        (Some(b"1"), None, Some(b"1")),
        (Some(b"invalid"), None, None),
        (Some(b"1"), Some(b"invalid"), None),
        (Some(b"1"), Some(b"1"), Some(b"invalid")),
        (Some(b"0"), None, None),
    ];
    for (index, (graph, catalog, schema)) in cases.into_iter().enumerate() {
        let db = Db::builder(
            format!("invalid-storage-schema-progress-{index}"),
            Arc::new(InMemory::new()),
        )
        .build()
        .await
        .unwrap();
        for (name, value) in [
            (GRAPH_FORMAT_V1_READY, graph),
            (INDEX_V2_MIGRATION_READY, catalog),
            (STORAGE_SCHEMA_COMPLETE, schema),
        ] {
            let Some(value) = value else { continue };
            db.put(
                scoped_metadata_key(DataScope::LegacyUnscoped, name),
                Bytes::copy_from_slice(value),
            )
            .await
            .unwrap();
        }
        assert!(matches!(
            storage_schema_progress(&db, DataScope::LegacyUnscoped).await,
            Err(HelixDbError::MigrationRequired { .. })
        ));
        db.close().await.unwrap();
    }
}

#[test]
fn migration_job_keys_are_scoped() {
    let tenant_a = TenantId::from_ulid_str("0000000000000000000000000A").expect("valid tenant");
    let tenant_b = TenantId::from_ulid_str("0000000000000000000000000B").expect("valid tenant");
    let scope_a = DataScope::Tenant(tenant_a);
    let scope_b = DataScope::Tenant(tenant_b);

    let key_a = MigrationJobKey::new(scope_a, MigrationId::GraphFormatV1Rewrite);
    let key_b = MigrationJobKey::new(scope_b, MigrationId::GraphFormatV1Rewrite);

    assert_ne!(key_a, key_b);
    assert!(key_a
        .as_ref()
        .starts_with(migration_job_scan_prefix_scoped(scope_a).as_ref()));
    assert!(key_b
        .as_ref()
        .starts_with(migration_job_scan_prefix_scoped(scope_b).as_ref()));
    assert!(!key_a
        .as_ref()
        .starts_with(migration_job_scan_prefix_scoped(scope_b).as_ref()));
}

#[test]
fn failed_job_retries_from_exact_durable_checkpoint() {
    let resume =
        MigrationResumeKey::try_from(vec![0x02, 0x01]).expect("test resume key is non-empty");
    let mut job = MigrationJob::new(
        MigrationId::GraphFormatV1Rewrite,
        MigrationMode::BlockingStartup,
    );
    job.record_advanced(resume.clone(), 17);
    job.fail("transient object-store timeout");
    assert!(job.is_failed());

    job.retry();

    assert_eq!(
        job.state,
        MigrationJobState::Running {
            stage: MigrationStage::PropertyIndexes,
            resume_after_key: Some(resume),
            processed_rows: 17,
        }
    );
}

#[test]
fn post_completion_failure_preserves_the_completed_counter() {
    let resume =
        MigrationResumeKey::try_from(vec![0x02, 0x01]).expect("test resume key is non-empty");
    let mut job = MigrationJob::new(
        MigrationId::LegacyVectorPhysicalCleanup,
        MigrationMode::BlockingStartup,
    );
    job.record_advanced(resume, 17);
    job.complete();

    job.fail("error observed after the committed transition");

    assert_eq!(
        job.state,
        MigrationJobState::Completed { processed_rows: 17 }
    );
}

#[test]
fn migration_job_json_rejects_empty_resume_keys_and_unknown_fields() {
    let empty_resume = br#"{
            "id":"graph_format_v1_rewrite",
            "mode":"blocking_startup",
            "state":{"running":{"stage":"node_properties","resume_after_key":[],"processed_rows":0}}
        }"#;
    let error =
        decode_json::<MigrationJob>(empty_resume).expect_err("empty resume keys must fail closed");
    assert!(error
        .to_string()
        .contains("migration resume key cannot be empty"));

    let unknown_field = br#"{
            "id":"graph_format_v1_rewrite",
            "mode":"blocking_startup",
            "state":{"completed":{"processed_rows":0}},
            "surprise":true
        }"#;
    let error = decode_json::<MigrationJob>(unknown_field)
        .expect_err("unknown job fields must fail closed");
    assert!(error.to_string().contains("unknown field"));
}

#[tokio::test]
async fn scan_batch_obeys_typed_source_byte_budget() {
    let object_store = Arc::new(InMemory::new());
    let raw = Db::builder("migration-byte-budget", object_store)
        .build()
        .await
        .expect("raw db opens");
    let first_key = Key::Data {
        scope: DataScope::LegacyUnscoped,
        kind: DataKeyKind::NodeProperty(crate::encoding::keys::NodePropertyKey::new(1)),
    }
    .to_bytes();
    let second_key = Key::Data {
        scope: DataScope::LegacyUnscoped,
        kind: DataKeyKind::NodeProperty(crate::encoding::keys::NodePropertyKey::new(2)),
    }
    .to_bytes();
    raw.put(&first_key, Bytes::from_static(b"first-value"))
        .await
        .expect("first row writes");
    raw.put(&second_key, Bytes::from_static(b"other-value"))
        .await
        .expect("second row writes");
    let first_row_bytes = first_key.len() + b"first-value".len();
    let tuning = config::MigrationTuning::default()
        .with_batch_rows(config::MigrationBatchRows::new(10).expect("positive row limit"))
        .with_batch_bytes(
            config::MigrationBatchBytes::new(first_row_bytes).expect("positive source byte limit"),
        );
    let txn = raw
        .begin(IsolationLevel::Snapshot)
        .expect("migration transaction begins");
    let job = MigrationJob::new(
        MigrationId::GraphFormatV1Rewrite,
        MigrationMode::BlockingStartup,
    );

    let batch = scan_stage_batch(
        &txn,
        DataScope::LegacyUnscoped,
        MigrationStage::NodeProperties,
        tuning,
        MigrationRowLimit::Tuned,
        &job,
        |_, _| async { Ok(()) },
    )
    .await
    .expect("bounded scan succeeds");
    txn.rollback();

    assert!(matches!(
        batch,
        MigrationBatch::Advanced {
            rows: 1,
            source_bytes,
            ..
        } if source_bytes == u64::try_from(first_row_bytes).expect("row bytes fit in u64")
    ));
    raw.close().await.expect("raw db closes");
}

#[tokio::test]
async fn scan_batch_fails_closed_when_one_row_exceeds_byte_budget() {
    let object_store = Arc::new(InMemory::new());
    let raw = Db::builder("migration-oversized-row", object_store)
        .build()
        .await
        .expect("raw db opens");
    let key = Key::Data {
        scope: DataScope::LegacyUnscoped,
        kind: DataKeyKind::NodeProperty(crate::encoding::keys::NodePropertyKey::new(1)),
    }
    .to_bytes();
    raw.put(&key, Bytes::from_static(b"oversized"))
        .await
        .expect("row writes");
    let tuning = config::MigrationTuning::default()
        .with_batch_bytes(config::MigrationBatchBytes::new(1).expect("positive source byte limit"));
    let txn = raw
        .begin(IsolationLevel::Snapshot)
        .expect("migration transaction begins");
    let job = MigrationJob::new(
        MigrationId::GraphFormatV1Rewrite,
        MigrationMode::BlockingStartup,
    );

    let error = scan_stage_batch(
        &txn,
        DataScope::LegacyUnscoped,
        MigrationStage::NodeProperties,
        tuning,
        MigrationRowLimit::Tuned,
        &job,
        |_, _| async { Ok(()) },
    )
    .await
    .expect_err("oversized source row must fail closed");
    txn.rollback();

    assert!(error
        .to_string()
        .contains("exceeding the 1 byte batch limit"));
    raw.close().await.expect("raw db closes");
}

#[tokio::test]
async fn cleanup_uses_byte_budget_instead_of_reopening_for_each_row_batch() {
    let object_store = Arc::new(InMemory::new());
    let raw = Db::builder("migration-cleanup-byte-batched", object_store)
        .build()
        .await
        .expect("raw db opens");
    let keys = (1_u64..=3)
        .map(|node_id| {
            Key::Data {
                scope: DataScope::LegacyUnscoped,
                kind: DataKeyKind::EdgePropertyPair(EdgePropertyPairKey::new(
                    node_id,
                    node_id + 10,
                )),
            }
            .to_bytes()
        })
        .collect::<Vec<_>>();
    for key in &keys {
        raw.put(key, property::encode_properties(&[]))
            .await
            .expect("legacy edge row writes");
    }
    let tuning = config::MigrationTuning::default()
        .with_batch_rows(config::MigrationBatchRows::new(1).expect("positive row limit"));
    let txn = raw
        .begin(IsolationLevel::Snapshot)
        .expect("cleanup transaction begins");
    let job = MigrationJob::new(MigrationId::GraphFormatV1Cleanup, MigrationMode::Background);

    let batch = cleanup_legacy_edge_pair_batch(&txn, DataScope::LegacyUnscoped, tuning, &job)
        .await
        .expect("cleanup scan succeeds");
    assert!(matches!(batch, MigrationBatch::Advanced { rows: 3, .. }));
    txn.commit().await.expect("cleanup transaction commits");
    for key in keys {
        assert!(raw
            .get(&key)
            .await
            .expect("legacy edge row reads")
            .is_none());
    }
    raw.close().await.expect("raw db closes");
}

#[tokio::test]
async fn batched_legacy_equivalence_checks_align_endpoints_and_properties() {
    let object_store = Arc::new(InMemory::new());
    let raw = Db::builder("migration-batched-legacy-equivalence", object_store)
        .build()
        .await
        .expect("raw db opens");
    let expected_properties = vec![Property::string("kind", "expected")];
    let wrong_properties = vec![Property::string("kind", "wrong")];
    let endpoint_rows = [
        (10_u64, 1_u64, 99_u64),
        (11_u64, 1_u64, 2_u64),
        (12_u64, 3_u64, 4_u64),
    ];
    for (edge_id, from, to) in endpoint_rows {
        raw.put(
            Key::Data {
                scope: DataScope::LegacyUnscoped,
                kind: DataKeyKind::EdgeEndpoints(EdgeEndpointsKey::new(edge_id)),
            }
            .to_bytes(),
            Bytes::copy_from_slice(&[from.to_be_bytes(), to.to_be_bytes()].concat()),
        )
        .await
        .expect("endpoint row writes");
    }
    for (edge_id, properties) in [(10_u64, &wrong_properties), (11_u64, &expected_properties)] {
        raw.put(
            Key::Data {
                scope: DataScope::LegacyUnscoped,
                kind: DataKeyKind::EdgePropertyById(EdgePropertyByIdKey::new(edge_id)),
            }
            .to_bytes(),
            property::encode_properties(properties),
        )
        .await
        .expect("property row writes");
    }

    let txn = raw
        .begin(IsolationLevel::Snapshot)
        .expect("migration transaction begins");
    let mut rows = vec![
        LegacyEdgePairMigrationRow {
            from: 1,
            to: 2,
            properties: expected_properties,
            candidates: RoaringTreemap::new(),
            equivalent: false,
        },
        LegacyEdgePairMigrationRow {
            from: 3,
            to: 4,
            properties: Vec::new(),
            candidates: RoaringTreemap::new(),
            equivalent: false,
        },
    ];

    mark_legacy_edge_equivalents(
        &txn,
        DataScope::LegacyUnscoped,
        &mut rows,
        &[(0, 10), (0, 11), (1, 12)],
    )
    .await
    .expect("batched candidate lookup succeeds");
    txn.rollback();

    assert!(rows[0].equivalent);
    assert!(rows[1].equivalent);
    raw.close().await.expect("raw db closes");
}

#[tokio::test]
async fn startup_reserves_node_and_edge_allocators_above_migrated_ids() {
    let object_store = Arc::new(InMemory::new());
    let database = "migration-reserves-both-allocators";
    let raw = Db::builder(database, object_store.clone())
        .build()
        .await
        .expect("raw db opens");
    let node_id = 41_u64;
    let edge_id = 73_u64;
    raw.put(
        Key::Data {
            scope: DataScope::LegacyUnscoped,
            kind: DataKeyKind::NodeProperty(crate::encoding::keys::NodePropertyKey::new(node_id)),
        }
        .to_bytes(),
        property::encode_properties(&[]),
    )
    .await
    .expect("node property writes");
    raw.put(
        Key::Data {
            scope: DataScope::LegacyUnscoped,
            kind: DataKeyKind::EdgePropertyById(EdgePropertyByIdKey::new(edge_id)),
        }
        .to_bytes(),
        property::encode_properties(&[]),
    )
    .await
    .expect("edge property writes");
    raw.put(
        Key::Data {
            scope: DataScope::LegacyUnscoped,
            kind: DataKeyKind::EdgeEndpoints(EdgeEndpointsKey::new(edge_id)),
        }
        .to_bytes(),
        Bytes::copy_from_slice(&[node_id.to_be_bytes(), node_id.to_be_bytes()].concat()),
    )
    .await
    .expect("edge endpoints write");
    raw.close().await.expect("raw db closes");

    let db =
        HelixDB::open_with_object_store_and_config(database, object_store, migration_test_config())
            .await
            .expect("migrated db opens");
    let raw = db.inner_db();
    let node_watermark = raw
        .get(MetadataKey::next_node_id_key().to_bytes())
        .await
        .expect("node watermark reads")
        .expect("node watermark exists");
    let edge_watermark = raw
        .get(MetadataKey::next_edge_id_key().to_bytes())
        .await
        .expect("edge watermark reads")
        .expect("edge watermark exists");
    assert!(
        u64::from_be_bytes(node_watermark.as_ref().try_into().expect("u64 watermark")) > node_id
    );
    assert!(
        u64::from_be_bytes(edge_watermark.as_ref().try_into().expect("u64 watermark")) > edge_id
    );
    db.close().await.expect("migrated db closes");
}

#[tokio::test]
async fn startup_fails_closed_at_maximum_node_id() {
    let object_store = Arc::new(InMemory::new());
    let database = "migration-rejects-maximum-node-id";
    let raw = Db::builder(database, object_store.clone())
        .build()
        .await
        .expect("raw db opens");
    raw.put(
        Key::Data {
            scope: DataScope::LegacyUnscoped,
            kind: DataKeyKind::NodeProperty(crate::encoding::keys::NodePropertyKey::new(u64::MAX)),
        }
        .to_bytes(),
        property::encode_properties(&[]),
    )
    .await
    .expect("maximum node property writes");
    raw.close().await.expect("raw db closes");

    let Err(error) =
        HelixDB::open_with_object_store_and_config(database, object_store, migration_test_config())
            .await
    else {
        panic!("maximum node id must fail closed");
    };
    assert!(error
        .to_string()
        .contains("cannot reserve node allocator above the maximum u64 node id"));
}

#[tokio::test]
async fn startup_fails_closed_at_maximum_edge_id() {
    let object_store = Arc::new(InMemory::new());
    let database = "migration-rejects-maximum-edge-id";
    let raw = Db::builder(database, object_store.clone())
        .build()
        .await
        .expect("raw db opens");
    raw.put(
        Key::Data {
            scope: DataScope::LegacyUnscoped,
            kind: DataKeyKind::EdgeEndpoints(EdgeEndpointsKey::new(u64::MAX)),
        }
        .to_bytes(),
        Bytes::copy_from_slice(&[1_u64.to_be_bytes(), 2_u64.to_be_bytes()].concat()),
    )
    .await
    .expect("maximum edge endpoints write");
    raw.close().await.expect("raw db closes");

    let Err(error) =
        HelixDB::open_with_object_store_and_config(database, object_store, migration_test_config())
            .await
    else {
        panic!("maximum edge id must fail closed");
    };
    assert!(error
        .to_string()
        .contains("cannot reserve edge allocator above the maximum u64 edge id"));
}

#[tokio::test]
async fn reader_rejects_incomplete_tenant_migration_without_mutating_storage() {
    let root = tempfile::tempdir().expect("temporary object-store root");
    let database = "reader-requires-migration";
    let object_store = Arc::new(
        slatedb::object_store::local::LocalFileSystem::new_with_prefix(root.path())
            .expect("local object store opens"),
    );
    let raw = Db::builder(database, object_store)
        .build()
        .await
        .expect("raw pre-migration db opens");
    let tenant = TenantId::from_ulid_str("01KZ6WZ9QREKZZ87492YXBTFJ3")
        .expect("production tenant ID is valid");
    let mut legacy_tenant_key = Vec::new();
    legacy_tenant_key.extend_from_slice(&tenant.as_u128().to_be_bytes());
    DataKeyKind::IndexMetadata(MetadataKey::next_node_id_key()).encode_into(&mut legacy_tenant_key);
    raw.put(
        &legacy_tenant_key,
        Bytes::copy_from_slice(&1_u64.to_be_bytes()),
    )
    .await
    .expect("legacy tenant row writes");
    let legacy_rows = all_test_rows(&raw).await;
    raw.close().await.expect("raw pre-migration db closes");
    let source = crate::HelixDbSource::Disk {
        root: root.path().to_path_buf(),
        database: database.to_string(),
    };

    let Err(error) = HelixDB::open_reader(source.clone()).await else {
        panic!("incomplete tenant migration must not become query-routable")
    };
    assert!(matches!(
        error,
        HelixDbError::WriterMigrationRequired {
            requirement: WriterMigrationRequirement::IncompleteStorageSchema,
        }
    ));

    let object_store = Arc::new(
        slatedb::object_store::local::LocalFileSystem::new_with_prefix(root.path())
            .expect("local object store reopens"),
    );
    let raw = Db::builder(database, object_store)
        .build()
        .await
        .expect("raw pre-migration db reopens");
    assert_eq!(all_test_rows(&raw).await, legacy_rows);
    assert!(
        !tenant_key_envelope_ready(&raw)
            .await
            .expect("tenant migration marker reads"),
        "reader must not create the tenant migration marker"
    );
    assert!(
        !index_v2_migration_ready(&raw, DataScope::LegacyUnscoped)
            .await
            .expect("migration completion marker reads"),
        "reader must not create the migration completion marker"
    );
    assert!(
        !storage_schema_complete(&raw, DataScope::LegacyUnscoped)
            .await
            .expect("storage schema completion marker reads"),
        "reader must not create the storage schema completion marker"
    );
    crate::migrations::startup::bootstrap_writer(&raw)
        .await
        .expect("writer bootstrap tuple commits");
    raw.flush().await.expect("bootstrap tuple flushes");
    let tuple_rows = all_test_rows(&raw).await;
    raw.close().await.expect("raw tuple-only db closes");
    let Err(error) = HelixDB::open_reader(source.clone()).await else {
        panic!("tuple-only storage must not become query-routable")
    };
    assert!(matches!(
        error,
        HelixDbError::WriterMigrationRequired {
            requirement: WriterMigrationRequirement::IncompleteStorageSchema,
        }
    ));
    let object_store = Arc::new(
        slatedb::object_store::local::LocalFileSystem::new_with_prefix(root.path())
            .expect("local object store reopens after tuple rejection"),
    );
    let raw = Db::builder(database, object_store)
        .build()
        .await
        .expect("raw tuple-only db reopens");
    assert_eq!(all_test_rows(&raw).await, tuple_rows);
    raw.close().await.expect("raw tuple-only db closes again");

    let writer = HelixDB::open_with_config(source.clone(), migration_test_config())
        .await
        .expect("writer completes migration and marks readiness");
    writer
        .inner_db()
        .flush()
        .await
        .expect("readiness marker flushes");
    let reader = HelixDB::open_reader_with_config(source, migration_test_config())
        .await
        .expect("reader opens after writer migration");
    let crate::HelixStorage::Reader(storage) = reader.storage() else {
        panic!("expected reader storage");
    };
    assert!(
        storage_schema_complete(storage.as_ref(), DataScope::LegacyUnscoped)
            .await
            .expect("completed storage schema marker reads")
    );
    reader.close().await.expect("reader closes");
    writer.close().await.expect("writer closes");
}

#[tokio::test]
async fn startup_rewrites_legacy_pair_edges_and_cleanup_preserves_current_label_indexes() {
    let object_store = Arc::new(InMemory::new());
    let database = "migration-startup-rewrites-legacy-pair";
    let raw = Db::builder(database, object_store.clone())
        .build()
        .await
        .expect("raw db opens");
    let from = 11;
    let to = 17;
    let legacy_key = Key::Data {
        scope: DataScope::LegacyUnscoped,
        kind: DataKeyKind::EdgePropertyPair(EdgePropertyPairKey::new(from, to)),
    }
    .to_bytes();
    let properties = vec![
        Property::string("$label", "FOLLOWS"),
        Property::i64("weight", 7),
    ];
    raw.put(&legacy_key, property::encode_properties(&properties))
        .await
        .expect("legacy pair row writes");
    raw.close().await.expect("raw db closes");

    let db =
        HelixDB::open_with_object_store_and_config(database, object_store, migration_test_config())
            .await
            .expect("db opens and runs startup migration");
    // The edges labeled FOLLOWS, read where the store files its label
    // rows: the hash rows until the label identity copy publishes.
    async fn follows(db: &HelixDB) -> roaring::RoaringTreemap {
        let read = db.inner_db().snapshot().unwrap();
        let layout = crate::index_lifecycle::repository::ReaderStorageCompatibility::of_version(
            startup::storage_version(read.as_ref()).await.unwrap(),
        )
        .label_rows();
        search::read_global_edge_label(
            read.as_ref(),
            layout,
            "FOLLOWS",
            DataScope::LegacyUnscoped,
            None,
        )
        .await
        .expect("label lookup succeeds")
        .into_unbudgeted()
    }

    let pair_ids = search::lookup_edge_pair_index(db.inner_db().as_ref(), from, to)
        .await
        .expect("pair index lookup succeeds");
    let edge_ids = pair_ids.iter().collect::<Vec<_>>();
    assert_eq!(edge_ids.len(), 1);
    let edge_id = edge_ids[0];
    assert_eq!(
        search::get_edge_endpoints(db.inner_db().as_ref(), edge_id)
            .await
            .expect("endpoints lookup succeeds"),
        Some((from, to))
    );
    assert_eq!(
        search::get_edge_properties_by_id(db.inner_db().as_ref(), edge_id)
            .await
            .expect("edge properties lookup succeeds"),
        properties
    );
    assert!(follows(&db).await.contains(edge_id));
    assert!(db
        .inner_db()
        .get(&legacy_key)
        .await
        .expect("legacy key read succeeds")
        .is_some());

    db.process_migration_once()
        .await
        .expect("cleanup batch runs");
    assert!(db
        .inner_db()
        .get(&legacy_key)
        .await
        .expect("legacy key read succeeds")
        .is_none());
    assert!(follows(&db).await.contains(edge_id));
}

#[tokio::test]
async fn default_writer_starts_owned_background_cleanup_worker() {
    let object_store = Arc::new(InMemory::new());
    let database = "migration-default-background-worker";
    let raw = Db::builder(database, object_store.clone())
        .build()
        .await
        .expect("raw db opens");
    let legacy_key = Key::Data {
        scope: DataScope::LegacyUnscoped,
        kind: DataKeyKind::EdgePropertyPair(EdgePropertyPairKey::new(11, 17)),
    }
    .to_bytes();
    raw.put(
        &legacy_key,
        property::encode_properties(&[Property::string("$label", "FOLLOWS")]),
    )
    .await
    .expect("legacy pair row writes");
    raw.close().await.expect("raw db closes");

    let db = HelixDB::open_with_object_store(database, object_store)
        .await
        .expect("default writer opens and starts its migration worker");

    tokio::time::timeout(std::time::Duration::from_secs(2), async {
        loop {
            if db
                .inner_db()
                .get(&legacy_key)
                .await
                .expect("legacy key read succeeds")
                .is_none()
            {
                break;
            }
            tokio::task::yield_now().await;
        }
    })
    .await
    .expect("owned background worker removes the obsolete row");

    db.close().await.expect("writer joins its migration worker");
}

#[tokio::test]
async fn startup_rewrites_legacy_pair_when_pair_index_has_non_equivalent_edge() {
    let object_store = Arc::new(InMemory::new());
    let database = "migration-startup-preserves-non-equivalent-legacy-pair";
    let raw = Db::builder(database, object_store.clone())
        .with_merge_operator(Arc::new(crate::merge_operator::HelixMergeOperator::new()))
        .build()
        .await
        .expect("raw db opens");
    let from = 11;
    let to = 17;
    let existing_neighbor = 23;
    let existing_edge_id = 41;
    let from_adjacency_key = Key::Data {
        scope: DataScope::LegacyUnscoped,
        kind: DataKeyKind::Adjacency(AdjacencyKey::new(from)),
    }
    .to_bytes();
    let legacy_key = Key::Data {
        scope: DataScope::LegacyUnscoped,
        kind: DataKeyKind::EdgePropertyPair(EdgePropertyPairKey::new(from, to)),
    }
    .to_bytes();
    let existing_property_key = Key::Data {
        scope: DataScope::LegacyUnscoped,
        kind: DataKeyKind::EdgePropertyById(EdgePropertyByIdKey::new(existing_edge_id)),
    }
    .to_bytes();
    let existing_endpoint_key = Key::Data {
        scope: DataScope::LegacyUnscoped,
        kind: DataKeyKind::EdgeEndpoints(EdgeEndpointsKey::new(existing_edge_id)),
    }
    .to_bytes();
    let pair_index_key = Key::Data {
        scope: DataScope::LegacyUnscoped,
        kind: DataKeyKind::EdgePairIndex(EdgePairIndexKey::new(from, to)),
    }
    .to_bytes();
    let legacy_properties = vec![
        Property::string("$label", "FOLLOWS"),
        Property::i64("weight", 7),
    ];
    let existing_properties = vec![
        Property::string("$label", "FOLLOWS"),
        Property::i64("weight", 99),
    ];
    let mut existing_edges = RoaringTreemap::new();
    existing_edges.insert(existing_edge_id);

    raw.put(&legacy_key, property::encode_properties(&legacy_properties))
        .await
        .expect("legacy pair row writes");
    raw.put(
        &existing_property_key,
        property::encode_properties(&existing_properties),
    )
    .await
    .expect("existing edge properties write");
    raw.put(
        &existing_endpoint_key,
        Bytes::copy_from_slice(&[from.to_be_bytes(), to.to_be_bytes()].concat()),
    )
    .await
    .expect("existing endpoints write");
    raw.put(
        &pair_index_key,
        search::encode_roaring_treemap(&existing_edges),
    )
    .await
    .expect("existing pair index writes");
    raw.merge(
        &from_adjacency_key,
        merge_operands::EdgeDelta::AddOut(existing_neighbor).encode(),
    )
    .await
    .expect("existing adjacency merge writes");
    raw.close().await.expect("raw db closes");

    let db = HelixDB::open_with_object_store_and_config(
        database,
        object_store,
        migration_test_config_with_batch_rows(1),
    )
    .await
    .expect("db opens and runs startup migration");

    let pair_ids = search::lookup_edge_pair_index(db.inner_db().as_ref(), from, to)
        .await
        .expect("pair index lookup succeeds");
    assert_eq!(pair_ids.len(), 2);
    assert!(pair_ids.contains(existing_edge_id));

    let mut found_legacy_equivalent = false;
    for edge_id in pair_ids.iter() {
        assert_eq!(
            search::get_edge_endpoints(db.inner_db().as_ref(), edge_id)
                .await
                .expect("endpoints lookup succeeds"),
            Some((from, to))
        );
        let properties = search::get_edge_properties_by_id(db.inner_db().as_ref(), edge_id)
            .await
            .expect("edge properties lookup succeeds");
        if properties == legacy_properties {
            found_legacy_equivalent = true;
        }
    }
    assert!(found_legacy_equivalent);

    let from_adjacency = db
        .inner_db()
        .get(&from_adjacency_key)
        .await
        .expect("adjacency read succeeds")
        .expect("adjacency exists");
    let from_edges = values::edges::decode_edges(&from_adjacency).expect("adjacency decodes");
    assert!(from_edges.contains_out(existing_neighbor));
    assert!(from_edges.contains_out(to));

    while db
        .process_migration_once()
        .await
        .expect("cleanup batch runs")
    {}
    assert!(db
        .inner_db()
        .get(&legacy_key)
        .await
        .expect("legacy key read succeeds")
        .is_none());
}
