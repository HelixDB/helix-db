use std::sync::Arc;

use helix_ast::batch::read_batch;
use helix_ast::expr::Predicate;
use helix_ast::query::QueryRequest;
use helix_ast::traversal::g;
use helix_ast::value::PropertyValue as AstPropertyValue;
use slatedb::object_store::memory::InMemory;
use slatedb::object_store::ObjectStore;

use super::*;
use crate::config::SecondaryIndexDefinition;
use crate::encoding::property::{encode_properties, Property};
use crate::encoding::v2::keys::{
    CanonicalSecondaryValue, EdgePropertyByIdKey, SecondaryEntryKey, SecondaryEntryLane,
};
use crate::encoding::v2::keys::{DataKey as GraphKey, DataKeyKind, NodePropertyKey};
use crate::encoding::v2::values::{
    decode_metadata_value, encode_index_record, encode_secondary_entry,
};
use crate::index_lifecycle::repository::ReaderStorageCompatibility;
use crate::index_lifecycle::work::SecondaryEntryValue;
use crate::index_lifecycle::{
    IndexEntityId, IndexGenerationId, IndexId, IndexOperationFamily, IndexOperationKind,
    IndexOperationRevision, IndexRecordV2, IndexRevision, LogicalIndexIdWatermark,
    PrefixScanProgress, VectorPhysicalIdWatermark, VectorPhysicalIndexId,
};

static TEST_LOCK: tokio::sync::Mutex<()> = tokio::sync::Mutex::const_new(());

async fn v3_db(name: &str) -> Db {
    legacy_db_with_store(name, Arc::new(InMemory::new()), 3).await
}

async fn v3_db_with_store(name: &str, store: Arc<dyn ObjectStore>) -> Db {
    legacy_db_with_store(name, store, 3).await
}

async fn legacy_db_with_store(name: &str, store: Arc<dyn ObjectStore>, version: u16) -> Db {
    let db = Db::builder(name, store)
        .with_merge_operator(Arc::new(crate::merge_operator::HelixMergeOperator::new()))
        .build()
        .await
        .unwrap();
    db.put(
        ManagedIndexKey::Global {
            kind: GlobalKey::StorageVersion,
        }
        .to_bytes(),
        encode_metadata_value(&IndexV2MetadataValue::StorageVersion(
            IndexStorageVersion::new(version).unwrap(),
        )),
    )
    .await
    .unwrap();
    db.put(
        ManagedIndexKey::Global {
            kind: GlobalKey::LogicalIndexIdWatermark,
        }
        .to_bytes(),
        encode_metadata_value(&IndexV2MetadataValue::LogicalIndexIdWatermark(
            LogicalIndexIdWatermark {
                next_id: IndexId::new(2).unwrap(),
            },
        )),
    )
    .await
    .unwrap();
    db.put(
        ManagedIndexKey::Global {
            kind: GlobalKey::VectorPhysicalIdWatermark,
        }
        .to_bytes(),
        encode_metadata_value(&IndexV2MetadataValue::VectorPhysicalIdWatermark(
            VectorPhysicalIdWatermark {
                next_id: VectorPhysicalIndexId::initial(),
            },
        )),
    )
    .await
    .unwrap();
    db
}

async fn assert_reader_queries(reader: &crate::HelixDB) {
    let response = reader
        .query(QueryRequest::read(
            read_batch()
                .var_as(
                    "point",
                    g().n_with_label_where("User", Predicate::eq("email", "shared"))
                        .count(),
                )
                .var_as(
                    "membership",
                    g().n_with_label_where(
                        "User",
                        Predicate::is_in(
                            "email",
                            AstPropertyValue::StringArray(vec![
                                "shared".to_string(),
                                "missing".to_string(),
                            ]),
                        ),
                    )
                    .count(),
                )
                .var_as("ordinary", g().n_with_label("User").count())
                .returning(["point", "membership", "ordinary"]),
        ))
        .await
        .expect("reader queries remain executable through V3-to-V4 migration");
    assert_eq!(response["point"], serde_json::Value::from(2));
    assert_eq!(response["membership"], serde_json::Value::from(2));
    assert_eq!(response["ordinary"], serde_json::Value::from(2));
}

async fn assert_node_and_edge_reader_queries(reader: &crate::HelixDB) {
    let values = AstPropertyValue::StringArray(vec!["shared".to_string(), "missing".to_string()]);
    let response = reader
        .query(QueryRequest::read(
            read_batch()
                .var_as(
                    "node_point",
                    g().n_with_label_where("User", Predicate::eq("email", "shared"))
                        .count(),
                )
                .var_as(
                    "node_membership",
                    g().n_with_label_where("User", Predicate::is_in("email", values.clone()))
                        .count(),
                )
                .var_as(
                    "edge_point",
                    g().e_with_label_where("KNOWS", Predicate::eq("kind", "shared"))
                        .count(),
                )
                .var_as(
                    "edge_membership",
                    g().e_with_label_where("KNOWS", Predicate::is_in("kind", values))
                        .count(),
                )
                .var_as("nodes", g().n_with_label("User").count())
                .var_as("edges", g().e_with_label("KNOWS").count())
                .returning([
                    "node_point",
                    "node_membership",
                    "edge_point",
                    "edge_membership",
                    "nodes",
                    "edges",
                ]),
        ))
        .await
        .expect("complete legacy reader executes indexed and ordinary reads");
    for name in [
        "node_point",
        "node_membership",
        "edge_point",
        "edge_membership",
        "nodes",
        "edges",
    ] {
        assert_eq!(response[name], serde_json::Value::from(2), "{name}");
    }
}

fn equality_definition() -> ValidatedDynamicIndexDefinition {
    SecondaryIndexDefinition::node_equality("User", "email")
        .unwrap()
        .try_into()
        .unwrap()
}

async fn put_graph_entity(db: &Db, scope: DataScope, entity_id: u64, email: &str) {
    let transaction = db.begin(IsolationLevel::Snapshot).unwrap();
    transaction
        .put(
            GraphKey::Data {
                scope,
                kind: DataKeyKind::NodeProperty(NodePropertyKey::new(entity_id)),
            }
            .to_bytes(),
            encode_properties(&[
                Property::string("$label", "User"),
                Property::string("email", email),
            ]),
        )
        .unwrap();
    crate::search::add_to_legacy_node_label_index_scoped(&transaction, "User", entity_id, scope)
        .unwrap();
    transaction.commit().await.unwrap();
}

async fn put_edge_graph_entity(db: &Db, scope: DataScope, entity_id: u64, kind: &str) {
    let transaction = db.begin(IsolationLevel::Snapshot).unwrap();
    transaction
        .put(
            GraphKey::Data {
                scope,
                kind: DataKeyKind::EdgePropertyById(EdgePropertyByIdKey::new(entity_id)),
            }
            .to_bytes(),
            encode_properties(&[
                Property::string("$label", "KNOWS"),
                Property::string("kind", kind),
            ]),
        )
        .unwrap();
    crate::search::stage_edge_endpoints_scoped(
        &transaction,
        entity_id,
        entity_id + 100,
        entity_id + 200,
        scope,
    )
    .await
    .unwrap();
    crate::search::add_to_legacy_global_edge_label_index_scoped(
        &transaction,
        "KNOWS",
        entity_id,
        scope,
    )
    .unwrap();
    transaction.commit().await.unwrap();
}

async fn put_v3_entry(
    db: &Db,
    scope: DataScope,
    index_id: IndexId,
    generation: IndexGenerationId,
    entity_id: u64,
    email: &str,
) {
    let entity_id = index_lifecycle::IndexEntityId::new(entity_id);
    let key = tenant_envelope_migration::legacy_data_key(
        scope,
        ScopedKey::SecondaryEntry(
            SecondaryEntryKey::try_new(
                index_id,
                generation,
                SecondaryEntryLane::NodeEquality,
                CanonicalSecondaryValue::equality_string(email),
                Some(entity_id),
            )
            .unwrap(),
        ),
    );
    db.put(
        key,
        encode_secondary_entry(&SecondaryEntryValue {
            index_id,
            generation,
            lane: SecondaryEntryLane::NodeEquality,
            entity_id,
        }),
    )
    .await
    .unwrap();
}

async fn put_v3_edge_entry(db: &Db, generation: &EqualityGeneration, entity_id: u64, kind: &str) {
    let entity_id = IndexEntityId::new(entity_id);
    let lane = SecondaryEntryLane::EdgeEquality;
    let key = tenant_envelope_migration::legacy_data_key(
        generation.scope,
        ScopedKey::SecondaryEntry(
            SecondaryEntryKey::try_new(
                generation.index_id,
                generation.generation,
                lane,
                CanonicalSecondaryValue::equality_string(kind),
                Some(entity_id),
            )
            .unwrap(),
        ),
    );
    db.put(
        key,
        encode_secondary_entry(&SecondaryEntryValue {
            index_id: generation.index_id,
            generation: generation.generation,
            lane,
            entity_id,
        }),
    )
    .await
    .unwrap();
}

async fn put_active_index(db: &Db, scope: DataScope) -> EqualityGeneration {
    put_active_definition(db, scope, equality_definition(), IndexId::initial()).await
}

async fn put_active_definition(
    db: &Db,
    scope: DataScope,
    definition: ValidatedDynamicIndexDefinition,
    index_id: IndexId,
) -> EqualityGeneration {
    let generation = IndexGenerationId::initial();
    let building = IndexRecordV2::building(
        index_id,
        definition.clone(),
        IndexRevision::initial(),
        PhysicalGeneration::Secondary { generation },
        index_lifecycle::IndexOperationId::new_v4(),
    )
    .unwrap();
    let active = building
        .transition(index_lifecycle::IndexStateTransition::Activate)
        .unwrap();
    db.put(
        tenant_envelope_migration::legacy_data_key(
            scope,
            ScopedKey::index_record(definition.identity()),
        ),
        encode_index_record(&active),
    )
    .await
    .unwrap();
    let ValidatedDynamicIndexDefinition::Secondary(definition) = definition else {
        unreachable!()
    };
    EqualityGeneration {
        scope,
        definition,
        index_id,
        generation,
    }
}

async fn setup_active_fixture(name: &str) -> (Db, EqualityGeneration) {
    let db = v3_db(name).await;
    let generation = put_active_index(&db, DataScope::LegacyUnscoped).await;
    for entity_id in 0..2 {
        put_graph_entity(&db, generation.scope, entity_id, "shared").await;
        put_v3_entry(
            &db,
            generation.scope,
            generation.index_id,
            generation.generation,
            entity_id,
            "shared",
        )
        .await;
    }
    (db, generation)
}

#[tokio::test]
async fn complete_v2_and_v3_readers_query_legacy_node_and_edge_equality() {
    for version in [2, 3] {
        let store: Arc<dyn ObjectStore> = Arc::new(InMemory::new());
        let database = format!("reader-compatible-storage-v{version}");
        let db = legacy_db_with_store(&database, Arc::clone(&store), version).await;
        let node = put_active_index(&db, DataScope::LegacyUnscoped).await;
        let edge = put_active_definition(
            &db,
            DataScope::LegacyUnscoped,
            SecondaryIndexDefinition::edge_equality("KNOWS", "kind")
                .unwrap()
                .try_into()
                .unwrap(),
            IndexId::new(2).unwrap(),
        )
        .await;
        for entity_id in 1..=2 {
            put_graph_entity(&db, node.scope, entity_id, "shared").await;
            put_v3_entry(
                &db,
                node.scope,
                node.index_id,
                node.generation,
                entity_id,
                "shared",
            )
            .await;
            let edge_id = entity_id + 10;
            put_edge_graph_entity(&db, edge.scope, edge_id, "shared").await;
            put_v3_edge_entry(&db, &edge, edge_id, "shared").await;
        }
        let transaction = db.begin(IsolationLevel::SerializableSnapshot).unwrap();
        crate::migrations::stage_current_storage_schema_ready(&transaction).unwrap();
        transaction.commit().await.unwrap();
        db.flush().await.unwrap();

        let reader =
            crate::HelixDB::open_reader_with_object_store_for_tests(database, Arc::clone(&store))
                .await
                .expect("complete V2/V3 storage opens in explicit union mode");
        assert_eq!(
            reader.reader_storage_compatibility_for_tests(),
            ReaderStorageCompatibility::LegacyEqualityUnion
        );
        assert_node_and_edge_reader_queries(&reader).await;
        reader.close().await.unwrap();
        db.close().await.unwrap();
    }
}

#[cfg(test)]
#[tokio::test]
async fn migration_parity_fixture_adds_v2_and_v3_rows_without_removing_bitmaps() {
    let _guard = TEST_LOCK.lock().await;
    for version in [2, 3] {
        let store: Arc<dyn ObjectStore> = Arc::new(InMemory::new());
        let database = format!("migration-parity-equality-v{version}");
        let db = legacy_db_with_store(&database, Arc::clone(&store), 3).await;
        let generation = put_active_index(&db, DataScope::LegacyUnscoped).await;
        for entity_id in 0..2 {
            put_graph_entity(&db, generation.scope, entity_id, "shared").await;
            put_v3_entry(
                &db,
                generation.scope,
                generation.index_id,
                generation.generation,
                entity_id,
                "shared",
            )
            .await;
        }
        let transaction = db.begin(IsolationLevel::SerializableSnapshot).unwrap();
        crate::migrations::stage_current_storage_schema_ready(&transaction).unwrap();
        transaction.commit().await.unwrap();
        migrate_v3_to_v4(&db).await.unwrap();

        make_legacy_equality_fixture(&db, version).await.unwrap();
        db.flush().await.unwrap();
        assert!(!db
            .scan_prefix(bitmap_prefix(&generation), ..)
            .await
            .unwrap()
            .next()
            .await
            .unwrap()
            .is_none());
        assert!(!db
            .scan_prefix(
                ManagedIndexKey::data_prefix(
                    generation.scope,
                    ScopedKey::generation_prefix(
                        RecordKind::SecondaryEntry,
                        generation.index_id,
                        generation.generation,
                    ),
                ),
                ..,
            )
            .await
            .unwrap()
            .next()
            .await
            .unwrap()
            .is_none());

        let reader =
            crate::HelixDB::open_reader_with_object_store_for_tests(database, Arc::clone(&store))
                .await
                .expect("converted V2/V3 fixture is reader-compatible");
        assert_reader_queries(&reader).await;

        migrate_v3_to_v4(&db).await.unwrap();
        db.flush().await.unwrap();
        tokio::time::timeout(std::time::Duration::from_secs(5), async {
            loop {
                assert_reader_queries(&reader).await;
                if reader.reader_storage_compatibility_for_tests()
                    == ReaderStorageCompatibility::LegacyLabelHash
                {
                    break;
                }
                tokio::time::sleep(std::time::Duration::from_millis(10)).await;
            }
        })
        .await
        .expect("the fixture reader switches to current after migration publication");
        assert_active_migrated(&db, &generation).await;

        reader.close().await.unwrap();
        db.close().await.unwrap();
    }
}

#[tokio::test]
async fn one_open_reader_remains_correct_across_every_v3_to_v4_boundary() {
    let _guard = TEST_LOCK.lock().await;
    let store: Arc<dyn ObjectStore> = Arc::new(InMemory::new());
    let database = "v4-open-reader-boundaries";
    let db = v3_db_with_store(database, Arc::clone(&store)).await;
    let generation = put_active_index(&db, DataScope::LegacyUnscoped).await;
    for entity_id in 1..=2 {
        put_graph_entity(&db, generation.scope, entity_id, "shared").await;
        put_v3_entry(
            &db,
            generation.scope,
            generation.index_id,
            generation.generation,
            entity_id,
            "shared",
        )
        .await;
    }
    let transaction = db.begin(IsolationLevel::SerializableSnapshot).unwrap();
    crate::migrations::stage_current_storage_schema_ready(&transaction).unwrap();
    transaction.commit().await.unwrap();
    db.flush().await.unwrap();

    let reader =
        crate::HelixDB::open_reader_with_object_store_for_tests(database, Arc::clone(&store))
            .await
            .expect("complete V3 storage opens in union mode");
    assert_eq!(
        reader.reader_storage_compatibility_for_tests(),
        ReaderStorageCompatibility::LegacyEqualityUnion
    );
    assert_reader_queries(&reader).await;

    inject_once(EqualityBitmapMigrationFailpoint::BatchAfter).unwrap();
    assert!(migrate_v3_to_v4(&db).await.is_err());
    db.flush().await.unwrap();
    assert_reader_queries(&reader).await;

    inject_once(EqualityBitmapMigrationFailpoint::PublicationAfter).unwrap();
    assert!(migrate_v3_to_v4(&db).await.is_err());
    db.flush().await.unwrap();
    tokio::time::timeout(std::time::Duration::from_secs(5), async {
        loop {
            assert_reader_queries(&reader).await;
            if reader.reader_storage_compatibility_for_tests()
                == ReaderStorageCompatibility::LegacyLabelHash
            {
                break;
            }
            tokio::time::sleep(std::time::Duration::from_millis(10)).await;
        }
    })
    .await
    .expect("the open reader switches monotonically to equality bitmaps");

    cleanup_v3_nonunique_equality_rows(&db).await.unwrap();
    db.flush().await.unwrap();
    assert_reader_queries(&reader).await;

    reader.close().await.unwrap();
    db.close().await.unwrap();
}

async fn assert_active_migrated(db: &Db, generation: &EqualityGeneration) {
    let marker = db
        .get(
            ManagedIndexKey::Global {
                kind: GlobalKey::StorageVersion,
            }
            .to_bytes(),
        )
        .await
        .unwrap()
        .unwrap();
    assert_eq!(
        decode_metadata_value(&marker).unwrap(),
        IndexV2MetadataValue::StorageVersion(IndexStorageVersion::OPERATION_QUEUES)
    );
    assert!(crate::migrations::index_storage_v4_cleanup_ready(db)
        .await
        .unwrap());

    let mut rows = db.scan_prefix(bitmap_prefix(generation), ..).await.unwrap();
    let row = rows.next().await.unwrap().unwrap();
    assert!(rows.next().await.unwrap().is_none());
    assert_eq!(
        SecondaryEqualityBitmapValue::decode(&row.value)
            .unwrap()
            .into_ids(),
        RoaringTreemap::from_iter([0, 1])
    );
    let v3_prefix = ManagedIndexKey::data_prefix(
        generation.scope,
        ScopedKey::generation_prefix(
            RecordKind::SecondaryEntry,
            generation.index_id,
            generation.generation,
        ),
    );
    assert!(db
        .scan_prefix(v3_prefix, ..)
        .await
        .unwrap()
        .next()
        .await
        .unwrap()
        .is_none());
}

#[tokio::test]
async fn active_v3_rows_rebuild_to_one_verified_v4_bitmap() {
    let _guard = TEST_LOCK.lock().await;
    let (db, generation) = setup_active_fixture("v4-equality-active-migration").await;

    crate::migrations::startup::bootstrap_writer(&db)
        .await
        .unwrap();

    assert_active_migrated(&db, &generation).await;
    db.close().await.unwrap();
}

#[tokio::test]
async fn completed_v4_startup_does_not_enter_cleanup() {
    let _guard = TEST_LOCK.lock().await;
    let db = v3_db("completed-v4-startup-skips-cleanup").await;
    db.put(
        ManagedIndexKey::Global {
            kind: GlobalKey::StorageVersion,
        }
        .to_bytes(),
        encode_metadata_value(&IndexV2MetadataValue::StorageVersion(
            IndexStorageVersion::CURRENT,
        )),
    )
    .await
    .unwrap();

    crate::migrations::startup::bootstrap_writer(&db)
        .await
        .unwrap();
    inject_once(EqualityBitmapMigrationFailpoint::CleanupBefore).unwrap();

    crate::migrations::startup::bootstrap_writer(&db)
        .await
        .expect("completed V4 startup skips cleanup discovery");
    assert!(!was_triggered());

    assert!(cleanup_v3_nonunique_equality_rows(&db).await.is_err());
    assert!(was_triggered());
    db.close().await.unwrap();
}

#[tokio::test]
async fn cleanup_removes_orphaned_v3_rows_across_every_scope() {
    let _guard = TEST_LOCK.lock().await;
    let db = v3_db("v4-global-orphan-cleanup").await;
    db.put(
        ManagedIndexKey::Global {
            kind: GlobalKey::StorageVersion,
        }
        .to_bytes(),
        encode_metadata_value(&IndexV2MetadataValue::StorageVersion(
            IndexStorageVersion::CURRENT,
        )),
    )
    .await
    .unwrap();
    let tenant = DataScope::Tenant(TenantId::from_ulid_str("01KZ6WZ9QREKZZ87492YXBTFJ3").unwrap());
    put_v3_entry(
        &db,
        DataScope::LegacyUnscoped,
        IndexId::new(31).unwrap(),
        IndexGenerationId::new(41).unwrap(),
        51,
        "orphan-unscoped",
    )
    .await;
    put_v3_entry(
        &db,
        tenant,
        IndexId::new(32).unwrap(),
        IndexGenerationId::new(42).unwrap(),
        52,
        "orphan-tenant",
    )
    .await;

    let edge_id = index_lifecycle::IndexEntityId::new(53);
    let edge_kind = ScopedKey::SecondaryEntry(
        SecondaryEntryKey::try_new(
            IndexId::new(33).unwrap(),
            IndexGenerationId::new(43).unwrap(),
            SecondaryEntryLane::EdgeEquality,
            CanonicalSecondaryValue::equality_string("orphan-edge"),
            Some(edge_id),
        )
        .unwrap(),
    );
    db.put(
        tenant_envelope_migration::legacy_data_key(tenant, edge_kind),
        encode_secondary_entry(&SecondaryEntryValue {
            index_id: IndexId::new(33).unwrap(),
            generation: IndexGenerationId::new(43).unwrap(),
            lane: SecondaryEntryLane::EdgeEquality,
            entity_id: edge_id,
        }),
    )
    .await
    .unwrap();

    // Unique node and edge owner rows are not V3 bitmap members.
    let mut preserved = Vec::new();
    for (index, lane) in [
        (34, SecondaryEntryLane::NodeUniqueEquality),
        (35, SecondaryEntryLane::EdgeUniqueEquality),
    ] {
        let unique_kind = ScopedKey::SecondaryEntry(
            SecondaryEntryKey::try_new(
                IndexId::new(index).unwrap(),
                IndexGenerationId::new(index + 10).unwrap(),
                lane,
                CanonicalSecondaryValue::equality_string("preserved-unique"),
                None,
            )
            .unwrap(),
        );
        let unique_key = ManagedIndexKey::Data {
            scope: tenant,
            kind: unique_kind.clone(),
        }
        .to_bytes();
        let unique_value = encode_secondary_entry(&SecondaryEntryValue {
            index_id: IndexId::new(index).unwrap(),
            generation: IndexGenerationId::new(index + 10).unwrap(),
            lane,
            entity_id: index_lifecycle::IndexEntityId::new(index + 20),
        });
        db.put(
            tenant_envelope_migration::legacy_data_key(tenant, unique_kind),
            unique_value.clone(),
        )
        .await
        .unwrap();
        preserved.push((unique_key, unique_value));
    }

    crate::migrations::startup::bootstrap_writer(&db)
        .await
        .unwrap();

    let mut rows = db.scan(..).await.unwrap();
    while let Some(row) = rows.next().await.unwrap() {
        assert!(
            !is_v3_nonunique_equality_key(&row.key),
            "orphaned V3 row remained at {:?}",
            row.key
        );
    }
    for (unique_key, unique_value) in preserved {
        assert_eq!(db.get(unique_key).await.unwrap(), Some(unique_value));
    }
    assert!(crate::migrations::index_storage_v4_cleanup_ready(&db)
        .await
        .unwrap());
    db.close().await.unwrap();
}

#[tokio::test]
async fn completed_cleanup_is_rechecked_after_tenant_migration() {
    let _guard = TEST_LOCK.lock().await;
    let db = v3_db("v4-cleanup-before-tenant-envelope").await;
    db.put(
        ManagedIndexKey::Global {
            kind: GlobalKey::StorageVersion,
        }
        .to_bytes(),
        encode_metadata_value(&IndexV2MetadataValue::StorageVersion(
            IndexStorageVersion::CURRENT,
        )),
    )
    .await
    .unwrap();
    let transaction = db.begin(IsolationLevel::SerializableSnapshot).unwrap();
    crate::migrations::stage_index_storage_v4_cleanup_ready(&transaction).unwrap();
    transaction.commit().await.unwrap();
    let tenant = DataScope::Tenant(TenantId::from_ulid_str("01KZ6WZ9QREKZZ87492YXBTFJ3").unwrap());
    put_v3_entry(
        &db,
        tenant,
        IndexId::new(35).unwrap(),
        IndexGenerationId::new(45).unwrap(),
        55,
        "orphan-after-cleanup",
    )
    .await;
    assert!(!crate::migrations::tenant_key_envelope_ready(&db)
        .await
        .unwrap());

    crate::migrations::startup::bootstrap_writer(&db)
        .await
        .unwrap();

    let mut rows = db.scan(..).await.unwrap();
    while let Some(row) = rows.next().await.unwrap() {
        assert!(!is_v3_nonunique_equality_key(&row.key));
    }
    assert!(crate::migrations::tenant_key_envelope_ready(&db)
        .await
        .unwrap());
    assert!(crate::migrations::index_storage_v4_cleanup_ready(&db)
        .await
        .unwrap());
    db.close().await.unwrap();
}

#[tokio::test]
async fn active_v3_rows_stream_across_multiple_source_batches() {
    let _guard = TEST_LOCK.lock().await;
    const ENTITY_COUNT: u64 = (MIGRATION_BATCH_SIZE as u64 * 2) + 1;
    let db = v3_db("v4-equality-bounded-source-batches").await;
    let generation = put_active_index(&db, DataScope::LegacyUnscoped).await;
    let properties = encode_properties(&[
        Property::string("$label", "User"),
        Property::string("email", "shared"),
    ]);
    let transaction = db.begin(IsolationLevel::SerializableSnapshot).unwrap();
    for entity_id in 0..ENTITY_COUNT {
        transaction
            .put(
                GraphKey::Data {
                    scope: generation.scope,
                    kind: DataKeyKind::NodeProperty(NodePropertyKey::new(entity_id)),
                }
                .to_bytes(),
                properties.clone(),
            )
            .unwrap();
        let entity_id = index_lifecycle::IndexEntityId::new(entity_id);
        transaction
            .put(
                tenant_envelope_migration::legacy_data_key(
                    generation.scope,
                    ScopedKey::SecondaryEntry(
                        SecondaryEntryKey::try_new(
                            generation.index_id,
                            generation.generation,
                            SecondaryEntryLane::NodeEquality,
                            CanonicalSecondaryValue::equality_string("shared"),
                            Some(entity_id),
                        )
                        .unwrap(),
                    ),
                ),
                encode_secondary_entry(&SecondaryEntryValue {
                    index_id: generation.index_id,
                    generation: generation.generation,
                    lane: SecondaryEntryLane::NodeEquality,
                    entity_id,
                }),
            )
            .unwrap();
    }
    transaction.commit().await.unwrap();

    crate::migrations::startup::bootstrap_writer(&db)
        .await
        .unwrap();

    let mut rows = db
        .scan_prefix(bitmap_prefix(&generation), ..)
        .await
        .unwrap();
    let row = rows.next().await.unwrap().unwrap();
    assert!(rows.next().await.unwrap().is_none());
    let bitmap = SecondaryEqualityBitmapValue::decode(&row.value)
        .unwrap()
        .into_ids();
    assert_eq!(bitmap.len(), ENTITY_COUNT);
    assert_eq!(bitmap.min(), Some(0));
    assert_eq!(bitmap.max(), Some(ENTITY_COUNT - 1));
    db.close().await.unwrap();
}

#[tokio::test]
async fn bounded_verification_rejects_missing_and_extra_membership() {
    let _guard = TEST_LOCK.lock().await;
    let (db, generation) = setup_active_fixture("v4-equality-bounded-verification").await;
    crate::migrations::startup::bootstrap_writer(&db)
        .await
        .unwrap();

    let mut rows = db
        .scan_prefix(bitmap_prefix(&generation), ..)
        .await
        .unwrap();
    let row = rows.next().await.unwrap().unwrap();
    let mut bitmap = SecondaryEqualityBitmapValue::decode(&row.value)
        .unwrap()
        .into_ids();
    bitmap.remove(1);
    db.put(
        row.key.clone(),
        SecondaryEqualityBitmapValue::new(bitmap.clone()).encode(),
    )
    .await
    .unwrap();
    assert!(matches!(
        verify_graph_to_bitmaps(&db, &generation).await,
        Err(HelixDbError::IndexCatalogCorruption(message))
            if message.contains("membership is absent")
    ));

    bitmap.insert(1);
    bitmap.insert(99);
    db.put(row.key, SecondaryEqualityBitmapValue::new(bitmap).encode())
        .await
        .unwrap();
    assert!(matches!(
        verify_bitmaps_to_graph(&db, &generation).await,
        Err(HelixDbError::IndexCatalogCorruption(message))
            if message.contains("absent graph entity")
    ));
    db.close().await.unwrap();
}

#[tokio::test]
async fn tenant_catalogs_migrate_without_changing_unrelated_bytes() {
    let _guard = TEST_LOCK.lock().await;
    let db = v3_db("v4-equality-tenant-migration").await;
    let tenant = DataScope::Tenant(TenantId::from_u128(
        0x0601_0000_0000_0000_0000_0000_0000_0000,
    ));
    let unscoped = put_active_index(&db, DataScope::LegacyUnscoped).await;
    let tenant_generation = put_active_index(&db, tenant).await;
    let unique_entity = index_lifecycle::IndexEntityId::new(99);
    let unique_kind = ScopedKey::SecondaryEntry(
        SecondaryEntryKey::try_new(
            IndexId::new(2).unwrap(),
            IndexGenerationId::initial(),
            SecondaryEntryLane::NodeUniqueEquality,
            CanonicalSecondaryValue::equality_string("unique"),
            None,
        )
        .unwrap(),
    );
    let old_unique_key = tenant_envelope_migration::legacy_data_key(tenant, unique_kind.clone());
    let new_unique_key = ManagedIndexKey::Data {
        scope: tenant,
        kind: unique_kind,
    }
    .to_bytes();
    let unique_value = encode_secondary_entry(&SecondaryEntryValue {
        index_id: IndexId::new(2).unwrap(),
        generation: IndexGenerationId::initial(),
        lane: SecondaryEntryLane::NodeUniqueEquality,
        entity_id: unique_entity,
    });
    db.put(old_unique_key.clone(), unique_value.clone())
        .await
        .unwrap();
    for entity_id in 0..2 {
        for generation in [&unscoped, &tenant_generation] {
            put_graph_entity(&db, generation.scope, entity_id, "shared").await;
            put_v3_entry(
                &db,
                generation.scope,
                generation.index_id,
                generation.generation,
                entity_id,
                "shared",
            )
            .await;
        }
    }
    let unrelated_key = Bytes::from_static(b"\xfeunrelated-migration-fixture");
    let unrelated_value = Bytes::from_static(b"preserve-exactly");
    db.put(unrelated_key.clone(), unrelated_value.clone())
        .await
        .unwrap();

    crate::migrations::startup::bootstrap_writer(&db)
        .await
        .unwrap();

    assert_active_migrated(&db, &unscoped).await;
    assert_active_migrated(&db, &tenant_generation).await;
    assert_eq!(db.get(&new_unique_key).await.unwrap(), Some(unique_value));
    assert_eq!(db.get(&old_unique_key).await.unwrap(), None);
    let old_catalog_key = tenant_envelope_migration::legacy_data_key(
        tenant,
        ScopedKey::index_record(tenant_generation.definition.identity()),
    );
    let new_catalog_key = ManagedIndexKey::Data {
        scope: tenant,
        kind: ScopedKey::index_record(tenant_generation.definition.identity()),
    }
    .to_bytes();
    assert_eq!(db.get(old_catalog_key).await.unwrap(), None);
    assert!(db.get(new_catalog_key).await.unwrap().is_some());
    assert_eq!(db.get(unrelated_key).await.unwrap(), Some(unrelated_value));
    db.close().await.unwrap();
}

#[tokio::test]
async fn tenant_migration_rejects_conflicting_destination_values() {
    let _guard = TEST_LOCK.lock().await;
    let db = v3_db("v4-tenant-envelope-conflict").await;
    let tenant = DataScope::Tenant(TenantId::from_u128(7));
    let _ = put_active_index(&db, tenant).await;
    let kind = ScopedKey::SecondaryEntry(
        SecondaryEntryKey::try_new(
            IndexId::new(2).unwrap(),
            IndexGenerationId::initial(),
            SecondaryEntryLane::NodeUniqueEquality,
            CanonicalSecondaryValue::equality_string("unique"),
            None,
        )
        .unwrap(),
    );
    let old_key = tenant_envelope_migration::legacy_data_key(tenant, kind.clone());
    let new_key = ManagedIndexKey::Data {
        scope: tenant,
        kind,
    }
    .to_bytes();
    let value = |entity_id| {
        encode_secondary_entry(&SecondaryEntryValue {
            index_id: IndexId::new(2).unwrap(),
            generation: IndexGenerationId::initial(),
            lane: SecondaryEntryLane::NodeUniqueEquality,
            entity_id: index_lifecycle::IndexEntityId::new(entity_id),
        })
    };
    db.put(old_key, value(1)).await.unwrap();
    db.put(new_key, value(2)).await.unwrap();

    assert!(matches!(
        crate::migrations::startup::bootstrap_writer(&db).await,
        Err(HelixDbError::IndexCatalogCorruption(message))
            if message.contains("destination conflicts with its legacy source")
    ));
    db.close().await.unwrap();
}

#[tokio::test]
async fn tenant_migration_preserves_managed_rows_without_a_catalog_root() {
    let _guard = TEST_LOCK.lock().await;
    let db = v3_db("v4-tenant-envelope-orphan").await;
    let tenant = DataScope::Tenant(TenantId::from_u128(7));
    let kind = ScopedKey::SecondaryEntry(
        SecondaryEntryKey::try_new(
            IndexId::new(2).unwrap(),
            IndexGenerationId::initial(),
            SecondaryEntryLane::NodeUniqueEquality,
            CanonicalSecondaryValue::equality_string("orphan"),
            None,
        )
        .unwrap(),
    );
    let old_key = tenant_envelope_migration::legacy_data_key(tenant, kind.clone());
    let new_key = ManagedIndexKey::Data {
        scope: tenant,
        kind,
    }
    .to_bytes();
    let value = encode_secondary_entry(&SecondaryEntryValue {
        index_id: IndexId::new(2).unwrap(),
        generation: IndexGenerationId::initial(),
        lane: SecondaryEntryLane::NodeUniqueEquality,
        entity_id: index_lifecycle::IndexEntityId::new(1),
    });
    db.put(&old_key, value.clone()).await.unwrap();

    crate::migrations::startup::bootstrap_writer(&db)
        .await
        .unwrap();
    assert_eq!(db.get(old_key).await.unwrap(), None);
    assert_eq!(db.get(new_key).await.unwrap(), Some(value));
    db.close().await.unwrap();
}

#[tokio::test]
async fn every_migration_failpoint_restarts_deterministically() {
    let _guard = TEST_LOCK.lock().await;
    for (ordinal, failpoint) in EqualityBitmapMigrationFailpoint::ALL
        .into_iter()
        .enumerate()
    {
        let (db, generation) =
            setup_active_fixture(&format!("v4-equality-restart-{ordinal}")).await;
        inject_once(failpoint).unwrap();
        assert!(crate::migrations::startup::bootstrap_writer(&db)
            .await
            .is_err());
        assert!(was_triggered());

        crate::migrations::startup::bootstrap_writer(&db)
            .await
            .unwrap();
        assert_active_migrated(&db, &generation).await;
        db.close().await.unwrap();
    }
}

#[tokio::test]
async fn incomplete_building_generation_restarts_its_existing_operation() {
    let _guard = TEST_LOCK.lock().await;
    let db = v3_db("v4-equality-building-reset").await;
    let scope = DataScope::LegacyUnscoped;
    let definition = equality_definition();
    let index_id = IndexId::initial();
    let generation = IndexGenerationId::initial();
    let operation_id = index_lifecycle::IndexOperationId::new_v4();
    let record = IndexRecordV2::building(
        index_id,
        definition.clone(),
        IndexRevision::initial(),
        PhysicalGeneration::Secondary { generation },
        operation_id,
    )
    .unwrap();
    db.put(
        ManagedIndexKey::Data {
            scope,
            kind: ScopedKey::index_record(definition.identity()),
        }
        .to_bytes(),
        encode_index_record(&record),
    )
    .await
    .unwrap();
    let operation = IndexOperationRecord::try_new(
        operation_id,
        index_id,
        definition.identity(),
        generation,
        record.revision(),
        IndexOperationRevision::initial(),
        IndexOperationKind::Build,
        IndexOperationFamily::Secondary,
        IndexOperationProgress::SecondaryBuild(SecondaryBuildProgress::Constructing(
            SecondaryBuildStage::CatchUp(PrefixScanProgress {
                cursor: None,
                counters: OperationCounters {
                    entities: 9,
                    ..OperationCounters::default()
                },
            }),
        )),
        3,
        IndexOperationExecutionState::Queued {
            not_before_unix_millis: None,
        },
    )
    .unwrap();
    db.put(
        ManagedIndexKey::Data {
            scope,
            kind: ScopedKey::operation(operation_id),
        }
        .to_bytes(),
        encode_operation_record(&operation),
    )
    .await
    .unwrap();
    db.put(
        ManagedIndexKey::Global {
            kind: GlobalKey::OperationPointer(operation_id),
        }
        .to_bytes(),
        encode_metadata_value(&IndexV2MetadataValue::OperationQueuePointer(
            OperationQueuePointerValue {
                scope,
                index_id,
                generation,
                record_revision: operation.operation_revision(),
            },
        )),
    )
    .await
    .unwrap();
    put_graph_entity(&db, scope, 0, "shared").await;
    put_v3_entry(&db, scope, index_id, generation, 0, "shared").await;

    crate::migrations::startup::bootstrap_writer(&db)
        .await
        .unwrap();

    let restarted = db
        .get(
            ManagedIndexKey::Data {
                scope,
                kind: ScopedKey::operation(operation_id),
            }
            .to_bytes(),
        )
        .await
        .unwrap()
        .map(|bytes| decode_operation_record(&bytes).unwrap())
        .unwrap();
    assert_eq!(restarted.operation_id(), operation_id);
    assert_eq!(restarted.attempt(), 3);
    assert_eq!(restarted.operation_revision().get(), 2);
    assert!(matches!(
        restarted.progress(),
        IndexOperationProgress::SecondaryBuild(SecondaryBuildProgress::Constructing(
            SecondaryBuildStage::Scan(SourceScanProgress {
                cursor: None,
                counters: OperationCounters { entities: 0, .. },
                ..
            })
        ))
    ));
    let v3_prefix = ManagedIndexKey::data_prefix(
        scope,
        ScopedKey::generation_prefix(RecordKind::SecondaryEntry, index_id, generation),
    );
    assert!(db
        .scan_prefix(v3_prefix, ..)
        .await
        .unwrap()
        .next()
        .await
        .unwrap()
        .is_none());
    db.close().await.unwrap();
}
