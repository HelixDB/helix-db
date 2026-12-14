use std::sync::Arc;

use slatedb::object_store::memory::InMemory;

use super::*;
use crate::encoding::v2::keys::metadata::MetadataKey;
use crate::encoding::v2::keys::scope::{TenantId, TENANT_KEY_PREFIX};
use crate::encoding::v2::keys::{DataKey as GraphKey, DataKeyKind};
use crate::migrations::startup::bootstrap_writer;

#[test]
fn label_row_writes_cover_both_layouts_only_while_the_copy_runs() {
    let writes = |version: u16| {
        LabelRowWrites::of_stored_version(Some(IndexStorageVersion::new(version).unwrap()))
    };
    assert_eq!(
        LabelRowWrites::of_stored_version(None),
        LabelRowWrites::Hash
    );
    for before_copy in [0x0002, 0x0004, 0x0005] {
        assert_eq!(writes(before_copy), LabelRowWrites::Hash);
    }
    assert_eq!(writes(0x0006), LabelRowWrites::HashAndExact);
    assert_eq!(writes(0x0007), LabelRowWrites::Exact);
    assert_eq!(writes(0x0008), LabelRowWrites::Exact);
    for (writes, hash, exact, reads) in [
        (
            LabelRowWrites::Hash,
            true,
            false,
            ReaderStorageCompatibility::LegacyLabelHash,
        ),
        (
            LabelRowWrites::HashAndExact,
            true,
            true,
            ReaderStorageCompatibility::LegacyLabelHash,
        ),
        (
            LabelRowWrites::Exact,
            false,
            true,
            ReaderStorageCompatibility::Current,
        ),
    ] {
        assert_eq!(writes.hash(), hash, "{writes:?}");
        assert_eq!(writes.exact(), exact, "{writes:?}");
        assert_eq!(writes.reads(), reads, "{writes:?}");
    }
}

#[test]
fn storage_versions_map_to_their_reader_compatibility() {
    assert_eq!(IndexStorageVersion::CURRENT.get(), 0x0008);
    assert_eq!(IndexStorageVersion::LABEL_IDENTITY.get(), 0x0007);
    assert_eq!(IndexStorageVersion::LABEL_COPY.get(), 0x0006);
    assert_eq!(IndexStorageVersion::OPERATION_QUEUES.get(), 0x0005);
    assert_eq!(IndexStorageVersion::EQUALITY_BITMAPS.get(), 0x0004);
    let logical = encode_metadata_value(&IndexV2MetadataValue::LogicalIndexIdWatermark(
        LogicalIndexIdWatermark {
            next_id: IndexId::initial(),
        },
    ));
    let vector = encode_metadata_value(&IndexV2MetadataValue::VectorPhysicalIdWatermark(
        VectorPhysicalIdWatermark {
            next_id: VectorPhysicalIndexId::initial(),
        },
    ));
    let marker = encode_metadata_value(&IndexV2MetadataValue::StorageVersion(
        IndexStorageVersion::CURRENT,
    ));
    assert_eq!(
        validate_bootstrap_values(&marker, Some(&logical), Some(&vector))
            .expect("storage with V4 equality encoding is accepted"),
        ReaderStorageCompatibility::Current
    );
    // Versions 9 and 10 are never written at bootstrap, but every reader
    // of this binary serves them; version 11 is refused. A binary whose
    // newest version is 9 refuses version 10 through the same check.
    assert_eq!(IndexStorageVersion::SUBSTRING_INDEXES.get(), 0x0009);
    assert_eq!(IndexStorageVersion::EDGE_UNIQUE_EQUALITY.get(), 0x000A);
    assert!(IndexStorageVersion::EDGE_UNIQUE_EQUALITY > IndexStorageVersion::SUBSTRING_INDEXES);
    assert_eq!(
        IndexStorageVersion::MAX_SUPPORTED,
        IndexStorageVersion::EDGE_UNIQUE_EQUALITY
    );
    for (version, store) in [
        (IndexStorageVersion::SUBSTRING_INDEXES, "substring indexes"),
        (
            IndexStorageVersion::EDGE_UNIQUE_EQUALITY,
            "unique edge equality indexes",
        ),
    ] {
        let marker = encode_metadata_value(&IndexV2MetadataValue::StorageVersion(version));
        assert_eq!(
            validate_bootstrap_values(&marker, Some(&logical), Some(&vector))
                .unwrap_or_else(|error| panic!("a store with {store} is refused: {error}")),
            ReaderStorageCompatibility::Current
        );
    }
    let newer = encode_metadata_value(&IndexV2MetadataValue::StorageVersion(
        IndexStorageVersion::new(0x000B).unwrap(),
    ));
    assert!(matches!(
        validate_bootstrap_values(&newer, Some(&logical), Some(&vector)),
        Err(HelixDbError::UnsupportedIndexStorageVersion {
            found: 0x000B,
            supported: 0x000A,
        })
    ));
    // A writer that has not yet published the label identity copy leaves
    // version-4 to version-6 stores readable through hash label rows.
    for pre_label in [
        IndexStorageVersion::EQUALITY_BITMAPS,
        IndexStorageVersion::OPERATION_QUEUES,
        IndexStorageVersion::LABEL_COPY,
    ] {
        let marker = encode_metadata_value(&IndexV2MetadataValue::StorageVersion(pre_label));
        assert_eq!(
            validate_bootstrap_values(&marker, Some(&logical), Some(&vector))
                .expect("pre-label versions share the current equality layout"),
            ReaderStorageCompatibility::LegacyLabelHash
        );
    }
    for legacy in [0x0002, 0x0003] {
        let marker = encode_metadata_value(&IndexV2MetadataValue::StorageVersion(
            IndexStorageVersion::new(legacy).unwrap(),
        ));
        assert_eq!(
            validate_bootstrap_values(&marker, Some(&logical), Some(&vector))
                .expect("only versions two and three have explicit reader compatibility"),
            ReaderStorageCompatibility::LegacyEqualityUnion
        );
    }
}

#[test]
fn reader_storage_compatibility_only_moves_forward_between_snapshots() {
    use ReaderStorageCompatibility::{Current, LegacyEqualityUnion, LegacyLabelHash};
    let ordered = [LegacyEqualityUnion, LegacyLabelHash, Current];
    for (index, opened) in ordered.into_iter().enumerate() {
        for (other, observed) in ordered.into_iter().enumerate() {
            let mut seen = ObservedReaderCompatibility::opened(opened);
            let result = seen.observe(observed, 10);
            if other < index {
                assert!(matches!(
                    result,
                    Err(HelixDbError::MigrationRequired { .. })
                ));
                assert_eq!(seen.newest(), opened);
            } else {
                result.unwrap();
                assert_eq!(seen.newest(), observed);
            }
        }
    }

    // A request whose snapshot predates the publication may report after
    // one whose snapshot follows it.
    let mut seen = ObservedReaderCompatibility::opened(LegacyLabelHash);
    seen.observe(Current, 20).unwrap();
    seen.observe(LegacyLabelHash, 19).unwrap();
    seen.observe(LegacyLabelHash, 12).unwrap();
    seen.observe(Current, 25).unwrap();
    assert_eq!(seen.newest(), Current);
    // Not at or after a snapshot that already saw the newer layout.
    for sequence in [20, 21] {
        assert!(matches!(
            seen.observe(LegacyLabelHash, sequence),
            Err(HelixDbError::MigrationRequired { .. })
        ));
    }
    // Nor a newer layout at or before a snapshot that saw an older one.
    let mut seen = ObservedReaderCompatibility::opened(LegacyEqualityUnion);
    seen.observe(LegacyLabelHash, 30).unwrap();
    for sequence in [29, 30] {
        assert!(matches!(
            seen.observe(Current, sequence),
            Err(HelixDbError::MigrationRequired { .. })
        ));
    }
    seen.observe(Current, 31).unwrap();
    assert_eq!(seen.newest(), Current);
}

#[test]
fn storage_version_one_requires_migration() {
    let version_one =
        IndexStorageVersion::new(0x0001).expect("storage version one remains representable");
    let marker = encode_metadata_value(&IndexV2MetadataValue::StorageVersion(version_one));
    let error = validate_bootstrap_values(&marker, None, None)
        .expect_err("storage version one requires migration");
    let HelixDbError::MigrationRequired { reason } = error else {
        panic!("storage version one returns MigrationRequired");
    };
    assert_eq!(
        reason,
        format!(
            "index storage version {} predates required version {}; recreate this development database",
            version_one.get(),
            IndexStorageVersion::CURRENT.get()
        )
    );
}

#[test]
fn storage_version_after_max_supported_is_rejected() {
    let unsupported = IndexStorageVersion::new(IndexStorageVersion::MAX_SUPPORTED.get() + 1)
        .expect("the next storage version remains representable");
    let marker = encode_metadata_value(&IndexV2MetadataValue::StorageVersion(unsupported));
    assert!(matches!(
        validate_bootstrap_values(&marker, None, None),
        Err(HelixDbError::UnsupportedIndexStorageVersion {
            found: 0x000B,
            supported: 0x000A,
        })
    ));
}

async fn put_bootstrap_tuple(db: &Db, version: IndexStorageVersion) {
    db.put(
        global_key(GlobalKey::StorageVersion),
        encode_metadata_value(&IndexV2MetadataValue::StorageVersion(version)),
    )
    .await
    .unwrap();
    db.put(
        global_key(GlobalKey::LogicalIndexIdWatermark),
        encode_metadata_value(&IndexV2MetadataValue::LogicalIndexIdWatermark(
            LogicalIndexIdWatermark {
                next_id: IndexId::initial(),
            },
        )),
    )
    .await
    .unwrap();
    db.put(
        global_key(GlobalKey::VectorPhysicalIdWatermark),
        encode_metadata_value(&IndexV2MetadataValue::VectorPhysicalIdWatermark(
            VectorPhysicalIdWatermark {
                next_id: VectorPhysicalIndexId::initial(),
            },
        )),
    )
    .await
    .unwrap();
}

async fn all_rows(db: &Db) -> Vec<(Bytes, Bytes)> {
    let mut rows = db.scan(..).await.unwrap();
    let mut collected = Vec::new();
    while let Some(row) = rows.next().await.unwrap() {
        collected.push((row.key, row.value));
    }
    collected
}

#[tokio::test]
async fn rejected_writer_preflight_preserves_every_byte() {
    for rejected_state in ["malformed", "partial", "v1", "future"] {
        let db = Db::builder(
            format!("writer-preflight-preserves-{rejected_state}"),
            Arc::new(InMemory::new()),
        )
        .build()
        .await
        .unwrap();
        let tenant = TenantId::from_ulid_str("01KZ6WZ9QREKZZ87492YXBTFJ3").unwrap();
        assert_eq!(tenant.as_u128().to_be_bytes()[0], 0x01);
        let logical =
            DataKeyKind::NodeProperty(crate::encoding::v2::keys::NodePropertyKey::new(11));
        let mut tenant_key = Vec::new();
        tenant_key.extend_from_slice(&tenant.as_u128().to_be_bytes());
        logical.encode_into(&mut tenant_key);
        db.put(&tenant_key, Bytes::from_static(b"tenant-row"))
            .await
            .unwrap();

        match rejected_state {
            "malformed" => {
                put_bootstrap_tuple(&db, IndexStorageVersion::CURRENT).await;
                db.put(
                    global_key(GlobalKey::StorageVersion),
                    Bytes::from_static(b"malformed"),
                )
                .await
                .unwrap();
            }
            "partial" => {
                db.put(
                    global_key(GlobalKey::StorageVersion),
                    encode_metadata_value(&IndexV2MetadataValue::StorageVersion(
                        IndexStorageVersion::CURRENT,
                    )),
                )
                .await
                .unwrap();
            }
            "v1" => {
                put_bootstrap_tuple(&db, IndexStorageVersion::new(0x0001).unwrap()).await;
            }
            "future" => {
                put_bootstrap_tuple(
                    &db,
                    IndexStorageVersion::new(IndexStorageVersion::MAX_SUPPORTED.get() + 1).unwrap(),
                )
                .await;
            }
            _ => unreachable!(),
        }
        let before = all_rows(&db).await;

        assert!(bootstrap_writer(&db).await.is_err());

        assert_eq!(
            all_rows(&db).await,
            before,
            "rejected state: {rejected_state}"
        );
        assert!(!crate::migrations::tenant_key_envelope_ready(&db)
            .await
            .unwrap());
        db.close().await.unwrap();
    }
}

#[tokio::test]
async fn markerless_bootstrap_resumes_after_tenant_migration_completed() {
    let db = Db::builder(
        "markerless-bootstrap-after-tenant-migration",
        Arc::new(InMemory::new()),
    )
    .build()
    .await
    .unwrap();
    let scope = DataScope::Tenant(TenantId::from_ulid_str("01KZ6WZ9QREKZZ87492YXBTFJ3").unwrap());
    let migrated_key = ManagedIndexKey::Data {
        scope,
        kind: ScopedKey::operation(IndexOperationId::from_bytes([0x11; 16]).unwrap()),
    }
    .to_bytes();
    let transaction = db.begin(IsolationLevel::SerializableSnapshot).unwrap();
    transaction
        .put(&migrated_key, Bytes::from_static(b"already-migrated"))
        .unwrap();
    crate::migrations::stage_tenant_key_envelope_ready(&transaction).unwrap();
    transaction.commit().await.unwrap();

    assert!(matches!(
        require_reader_bootstrap_or_legacy(&db).await,
        Err(HelixDbError::WriterMigrationRequired {
            requirement: WriterMigrationRequirement::IncompleteStorageSchema,
        })
    ));
    bootstrap_writer(&db).await.unwrap();

    assert_eq!(
        db.get(migrated_key).await.unwrap(),
        Some(Bytes::from_static(b"already-migrated"))
    );
    let marker = db
        .get(global_key(GlobalKey::StorageVersion))
        .await
        .unwrap()
        .unwrap();
    assert_eq!(
        decode_metadata_value(&marker).unwrap(),
        IndexV2MetadataValue::StorageVersion(IndexStorageVersion::OPERATION_QUEUES)
    );
    db.close().await.unwrap();
}

#[tokio::test]
async fn tenant_migration_readiness_alone_requires_writer_bootstrap() {
    let db = Db::builder(
        "tenant-migration-ready-before-bootstrap",
        Arc::new(InMemory::new()),
    )
    .build()
    .await
    .unwrap();
    let transaction = db.begin(IsolationLevel::SerializableSnapshot).unwrap();
    crate::migrations::stage_tenant_key_envelope_ready(&transaction).unwrap();
    transaction.commit().await.unwrap();

    assert!(matches!(
        require_reader_bootstrap_or_legacy(&db).await,
        Err(HelixDbError::WriterMigrationRequired {
            requirement: WriterMigrationRequirement::IncompleteStorageSchema,
        })
    ));
    bootstrap_writer(&db).await.unwrap();
    db.close().await.unwrap();
}

#[tokio::test]
async fn tenant_migration_readiness_beside_legacy_row_fails_closed() {
    let db = Db::builder(
        "tenant-migration-ready-with-legacy-row",
        Arc::new(InMemory::new()),
    )
    .build()
    .await
    .unwrap();
    let tenant = TenantId::from_ulid_str("01KZ6WZ9QREKZZ87492YXBTFJ3").unwrap();
    let kind = DataKeyKind::NodeProperty(crate::encoding::v2::keys::NodePropertyKey::new(11));
    let mut legacy_key = Vec::new();
    legacy_key.extend_from_slice(&tenant.as_u128().to_be_bytes());
    kind.encode_into(&mut legacy_key);
    db.put(legacy_key, Bytes::from_static(b"legacy-row"))
        .await
        .unwrap();
    let transaction = db.begin(IsolationLevel::SerializableSnapshot).unwrap();
    crate::migrations::stage_tenant_key_envelope_ready(&transaction).unwrap();
    transaction.commit().await.unwrap();
    let before = all_rows(&db).await;

    assert!(matches!(
        require_reader_bootstrap_or_legacy(&db).await,
        Err(HelixDbError::MigrationRequired { reason })
            if reason
                == "tenant key envelope readiness is inconsistent with a legacy tenant key"
    ));
    assert!(matches!(
        bootstrap_writer(&db).await,
        Err(HelixDbError::MigrationRequired { reason })
            if reason
                == "tenant key envelope readiness is inconsistent with a legacy tenant key"
    ));
    assert_eq!(all_rows(&db).await, before);
    db.close().await.unwrap();
}

#[test]
fn tenant_v2_cursor_uses_the_v2_envelope_parser() {
    let scope = DataScope::Tenant(TenantId::from_u128(7));
    let cursor = ManagedIndexKey::Data {
        scope,
        kind: ScopedKey::operation(IndexOperationId::from_bytes([0x11; 16]).unwrap()),
    }
    .to_bytes();

    assert!(complete_cursor_is_valid(scope, &cursor));
    assert!(!complete_cursor_is_valid(
        DataScope::Tenant(TenantId::from_u128(8)),
        &cursor
    ));
}

#[tokio::test]
async fn markerless_tenant_v2_storage_requires_writer_bootstrap() {
    let db = Db::builder("markerless-tenant-v2-reader", Arc::new(InMemory::new()))
        .build()
        .await
        .unwrap();
    let scope = DataScope::Tenant(TenantId::from_u128(7));
    db.put(
        ManagedIndexKey::Data {
            scope,
            kind: ScopedKey::operation(IndexOperationId::from_bytes([0x11; 16]).unwrap()),
        }
        .to_bytes(),
        Bytes::from_static(b"markerless"),
    )
    .await
    .unwrap();

    assert!(matches!(
        require_reader_bootstrap_or_legacy(&db).await,
        Err(HelixDbError::WriterMigrationRequired {
            requirement: WriterMigrationRequirement::IncompleteStorageSchema,
        })
    ));
    db.close().await.unwrap();
}

#[tokio::test]
async fn markerless_unscoped_legacy_storage_remains_reader_compatible() {
    let db = Db::builder(
        "markerless-unscoped-legacy-reader",
        Arc::new(InMemory::new()),
    )
    .build()
    .await
    .unwrap();
    db.put(
        GraphKey::Data {
            scope: DataScope::LegacyUnscoped,
            kind: DataKeyKind::IndexMetadata(MetadataKey::next_node_id_key()),
        }
        .to_bytes(),
        Bytes::copy_from_slice(&1_u64.to_be_bytes()),
    )
    .await
    .unwrap();

    require_reader_bootstrap_or_legacy(&db).await.unwrap();
    db.close().await.unwrap();
}

#[tokio::test]
async fn markerless_v2_envelopes_fail_closed_for_readers_and_writers() {
    let adversarial_tenant = TenantId::from_u128(u128::from_be_bytes([0xFD; 16]));
    let operation_id = IndexOperationId::from_bytes([0x11; 16]).unwrap();
    let cases = [
        (
            "global",
            ManagedIndexKey::Global {
                kind: GlobalKey::OperationPointer(operation_id),
            }
            .to_bytes(),
        ),
        (
            "unscoped",
            ManagedIndexKey::Data {
                scope: DataScope::LegacyUnscoped,
                kind: ScopedKey::operation(operation_id),
            }
            .to_bytes(),
        ),
        (
            "tenant",
            ManagedIndexKey::Data {
                scope: DataScope::Tenant(adversarial_tenant),
                kind: ScopedKey::operation(operation_id),
            }
            .to_bytes(),
        ),
    ];

    for (name, key) in cases {
        let db = Db::builder(format!("markerless-v2-{name}"), Arc::new(InMemory::new()))
            .build()
            .await
            .unwrap();
        db.put(&key, Bytes::from_static(b"markerless"))
            .await
            .unwrap();

        assert!(matches!(
            require_reader_bootstrap_or_legacy(&db).await,
            Err(HelixDbError::WriterMigrationRequired {
                requirement: WriterMigrationRequirement::IncompleteStorageSchema,
            })
        ));
        assert!(matches!(
            bootstrap_writer(&db).await,
            Err(HelixDbError::MigrationRequired { reason })
                if reason == "V2 storage rows exist without the complete bootstrap tuple"
        ));
        assert_eq!(
            db.get(&key).await.unwrap(),
            Some(Bytes::from_static(b"markerless"))
        );
        assert_eq!(
            db.get(global_key(GlobalKey::StorageVersion)).await.unwrap(),
            None
        );
        db.close().await.unwrap();
    }
}

#[tokio::test]
async fn legacy_tenant_id_starting_with_the_marker_is_migrated() {
    let scope = DataScope::Tenant(TenantId::from_u128(u128::from_be_bytes([0xFD; 16])));
    let DataScope::Tenant(tenant) = scope else {
        unreachable!()
    };
    let kind = DataKeyKind::IndexMetadata(MetadataKey::next_node_id_key());
    let mut legacy_key = Vec::new();
    legacy_key.extend_from_slice(&tenant.as_u128().to_be_bytes());
    kind.encode_into(&mut legacy_key);
    let legacy_key = Bytes::from(legacy_key);
    let current_key = GraphKey::Data { scope, kind }.to_bytes();
    assert_eq!(legacy_key.first().copied(), Some(TENANT_KEY_PREFIX));
    assert_eq!(current_key.first().copied(), Some(TENANT_KEY_PREFIX));
    assert_eq!(
        current_key.len(),
        legacy_key.len() + core::mem::size_of::<u8>()
    );
    let db = Db::builder("adversarial-v1-tenant-prefix", Arc::new(InMemory::new()))
        .build()
        .await
        .unwrap();
    db.put(&legacy_key, Bytes::from_static(b"v1-value"))
        .await
        .unwrap();

    assert!(matches!(
        require_reader_bootstrap_or_legacy(&db).await,
        Err(HelixDbError::WriterMigrationRequired {
            requirement: WriterMigrationRequirement::IncompleteStorageSchema,
        })
    ));
    bootstrap_writer(&db)
        .await
        .expect("writer bootstrap migrates the legacy tenant row");
    assert_eq!(db.get(&legacy_key).await.unwrap(), None);
    assert_eq!(
        db.get(&current_key).await.unwrap(),
        Some(Bytes::from_static(b"v1-value"))
    );
    let marker = db
        .get(global_key(GlobalKey::StorageVersion))
        .await
        .unwrap()
        .expect("writer publishes the bootstrap marker");
    assert_eq!(
        decode_metadata_value(&marker).unwrap(),
        IndexV2MetadataValue::StorageVersion(IndexStorageVersion::OPERATION_QUEUES)
    );
    assert!(crate::migrations::index_storage_v4_cleanup_ready(&db)
        .await
        .unwrap());
    db.close().await.unwrap();
}

#[tokio::test]
async fn markerless_v4_cleanup_runs_once_and_publishes_readiness() {
    let db = Db::builder("markerless-v4-cleanup", Arc::new(InMemory::new()))
        .build()
        .await
        .unwrap();
    put_bootstrap_tuple(&db, IndexStorageVersion::CURRENT).await;
    assert!(!crate::migrations::index_storage_v4_cleanup_ready(&db)
        .await
        .unwrap());

    bootstrap_writer(&db).await.unwrap();

    assert!(crate::migrations::index_storage_v4_cleanup_ready(&db)
        .await
        .unwrap());
    bootstrap_writer(&db).await.unwrap();
    db.close().await.unwrap();
}

#[tokio::test]
async fn malformed_or_premature_v4_cleanup_readiness_fails_closed() {
    let orphan = Db::builder("orphan-v4-cleanup", Arc::new(InMemory::new()))
        .build()
        .await
        .unwrap();
    let transaction = orphan.begin(IsolationLevel::SerializableSnapshot).unwrap();
    crate::migrations::stage_index_storage_v4_cleanup_ready(&transaction).unwrap();
    transaction.commit().await.unwrap();
    assert!(matches!(
        bootstrap_writer(&orphan).await,
        Err(HelixDbError::MigrationRequired { reason })
            if reason == "V2 storage bootstrap is partial"
    ));
    assert_eq!(
        orphan
            .get(global_key(GlobalKey::StorageVersion))
            .await
            .unwrap(),
        None
    );
    orphan.close().await.unwrap();

    let malformed = Db::builder("malformed-v4-cleanup", Arc::new(InMemory::new()))
        .build()
        .await
        .unwrap();
    put_bootstrap_tuple(&malformed, IndexStorageVersion::CURRENT).await;
    malformed
        .put(
            GraphKey::Data {
                scope: DataScope::LegacyUnscoped,
                kind: DataKeyKind::IndexMetadata(MetadataKey::new(
                    b"kv_migration_ready:index_storage_v4_cleanup",
                )),
            }
            .to_bytes(),
            Bytes::from_static(b"invalid"),
        )
        .await
        .unwrap();
    assert!(matches!(
        bootstrap_writer(&malformed).await,
        Err(HelixDbError::MigrationRequired { reason })
            if reason == "index storage V4 cleanup readiness marker is malformed"
    ));
    malformed.close().await.unwrap();

    let premature = Db::builder("premature-v4-cleanup", Arc::new(InMemory::new()))
        .build()
        .await
        .unwrap();
    put_bootstrap_tuple(&premature, IndexStorageVersion::new(0x0003).unwrap()).await;
    let transaction = premature
        .begin(IsolationLevel::SerializableSnapshot)
        .unwrap();
    crate::migrations::stage_index_storage_v4_cleanup_ready(&transaction).unwrap();
    transaction.commit().await.unwrap();
    assert!(matches!(
        bootstrap_writer(&premature).await,
        Err(HelixDbError::MigrationRequired { reason })
            if reason
                == "index storage V4 cleanup is marked complete beside storage version 3"
    ));
    assert!(matches!(
        require_reader_bootstrap_or_legacy(&premature).await,
        Err(HelixDbError::MigrationRequired { reason })
            if reason == "index storage V4 cleanup is marked complete beside legacy storage"
    ));
    premature.close().await.unwrap();
}

#[test]
fn bootstrap_tuple_matrix_rejects_every_incomplete_or_cross_typed_shape() {
    let marker = encode_metadata_value(&IndexV2MetadataValue::StorageVersion(
        IndexStorageVersion::CURRENT,
    ));
    let logical = encode_metadata_value(&IndexV2MetadataValue::LogicalIndexIdWatermark(
        LogicalIndexIdWatermark {
            next_id: IndexId::initial(),
        },
    ));
    let vector = encode_metadata_value(&IndexV2MetadataValue::VectorPhysicalIdWatermark(
        VectorPhysicalIdWatermark {
            next_id: VectorPhysicalIndexId::initial(),
        },
    ));
    for (candidate_logical, candidate_vector) in [
        (None, None),
        (Some(logical.as_ref()), None),
        (None, Some(vector.as_ref())),
        (Some(vector.as_ref()), Some(logical.as_ref())),
    ] {
        assert!(matches!(
            validate_bootstrap_values(&marker, candidate_logical, candidate_vector),
            Err(HelixDbError::MigrationRequired { .. })
        ));
    }
}

#[tokio::test]
async fn incomplete_older_readers_require_writer_migration_without_writing() {
    for version_number in [0x0002, 0x0003] {
        let db = Db::builder(
            format!("index-lifecycle-reader-migration-{version_number}"),
            Arc::new(InMemory::new()),
        )
        .build()
        .await
        .unwrap();
        let version = IndexStorageVersion::new(version_number).unwrap();
        put_bootstrap_tuple(&db, version).await;
        let marker_key = global_key(GlobalKey::StorageVersion);
        let marker_before = db.get(&marker_key).await.unwrap().unwrap();

        let before = all_rows(&db).await;
        let error = require_reader_bootstrap_or_legacy(&db)
            .await
            .expect_err("an incomplete older store requires writer-owned migration");

        assert!(matches!(
            error,
            HelixDbError::WriterMigrationRequired {
                requirement: WriterMigrationRequirement::IncompleteStorageSchema,
            }
        ));
        assert_eq!(db.get(marker_key).await.unwrap().unwrap(), marker_before);
        assert_eq!(all_rows(&db).await, before);
        db.close().await.unwrap();
    }
}

#[tokio::test]
async fn current_incomplete_reader_requires_writer_migration() {
    let db = Db::builder("index-v3-reader-migration", Arc::new(InMemory::new()))
        .build()
        .await
        .unwrap();
    bootstrap_writer(&db).await.unwrap();

    assert!(matches!(
        require_reader_bootstrap_or_legacy(&db).await,
        Err(HelixDbError::WriterMigrationRequired {
            requirement: WriterMigrationRequirement::IncompleteStorageSchema,
        })
    ));
}

#[test]
fn partial_v2_tuple_is_not_writer_promotable() {
    let version_two = IndexStorageVersion::new(0x0002).unwrap();
    let marker = encode_metadata_value(&IndexV2MetadataValue::StorageVersion(version_two));

    assert!(matches!(
        validate_bootstrap_values(&marker, None, None),
        Err(HelixDbError::MigrationRequired { .. })
    ));
}

#[tokio::test]
async fn writer_atomically_upgrades_a_complete_v2_tuple() {
    let db = Db::builder("index-v3-storage-upgrade", Arc::new(InMemory::new()))
        .build()
        .await
        .unwrap();
    put_bootstrap_tuple(&db, IndexStorageVersion::new(0x0002).unwrap()).await;

    bootstrap_writer(&db).await.unwrap();

    let marker = db
        .get(global_key(GlobalKey::StorageVersion))
        .await
        .unwrap()
        .unwrap();
    assert_eq!(
        decode_metadata_value(&marker).unwrap(),
        IndexV2MetadataValue::StorageVersion(IndexStorageVersion::OPERATION_QUEUES)
    );
}
