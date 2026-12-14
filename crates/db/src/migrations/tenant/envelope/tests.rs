use std::sync::Arc;

use slatedb::object_store::memory::InMemory;

use super::*;
use crate::encoding::indexes::range::RangeIndexDirection;
use crate::encoding::v2::keys::{
    CanonicalSecondaryValue, IndexEntity, IndexEntityStateKey, IndexOperationKey, ManagedIndexKey,
    PartitionFingerprint, SecondaryEntryKey, SecondaryEntryLane, TextBuildArtifactKey,
    TextEntityStateKey, TextManifestRootKey, VectorPartitionMappingKey,
};
use crate::encoding::v2::keys::{DataKey as GraphKey, DataKeyKind, NodePropertyKey};
use crate::encoding::v2::values::{encode_build_delta, encode_operation_record};
use crate::index_lifecycle::work::CoalescedBuildDeltaValue;
use crate::index_lifecycle::{
    IndexComponent, IndexElementKind, IndexEntityId, IndexGenerationId, IndexId, IndexIdentity,
    IndexIdentityFamily, IndexOperationExecutionState, IndexOperationFamily, IndexOperationId,
    IndexOperationProgress, IndexOperationRecord, IndexOperationRevision, IndexRevision,
    OperationCounters, PrefixScanProgress, SecondaryBuildProgress, SecondaryBuildStage,
    SecondaryCleanupProgress, TextBuildProgress, TextBuildStage, TextCleanupProgress,
    VectorBuildProgress, VectorBuildStage, VectorCleanupProgress,
};

fn index_id() -> IndexId {
    IndexId::new(7).unwrap()
}

fn generation() -> IndexGenerationId {
    IndexGenerationId::new(9).unwrap()
}

fn identity(family: IndexOperationFamily) -> IndexIdentity {
    let family = match family {
        IndexOperationFamily::Secondary => IndexIdentityFamily::SecondaryRange,
        IndexOperationFamily::Vector => IndexIdentityFamily::Vector,
        IndexOperationFamily::Text => IndexIdentityFamily::Text,
    };
    IndexIdentity::new(
        family,
        IndexElementKind::Node,
        IndexComponent::try_new("label", "Document").unwrap(),
        IndexComponent::try_new("property", "value").unwrap(),
    )
}

fn operation(ordinal: u8, progress: IndexOperationProgress) -> IndexOperationRecord {
    let family = progress.family();
    let kind = progress.kind();
    IndexOperationRecord::try_new(
        IndexOperationId::from_bytes([ordinal; 16]).unwrap(),
        index_id(),
        identity(family),
        generation(),
        IndexRevision::initial(),
        IndexOperationRevision::initial(),
        kind,
        family,
        progress,
        1,
        IndexOperationExecutionState::Queued {
            not_before_unix_millis: None,
        },
    )
    .unwrap()
}

fn migrated_cursor(scope: DataScope, kind: ScopedKey) -> (IndexCursor, Bytes) {
    let legacy = IndexCursor::try_new(legacy_data_key(scope, kind.clone())).unwrap();
    let current = ManagedIndexKey::Data { scope, kind }.to_bytes();
    (legacy, current)
}

fn prefix(cursor: IndexCursor) -> PrefixScanProgress {
    PrefixScanProgress {
        cursor: Some(cursor),
        counters: OperationCounters::default(),
    }
}

fn operation_cases(scope: DataScope) -> Vec<(IndexOperationRecord, Bytes)> {
    let entity = IndexEntity {
        kind: IndexElementKind::Node,
        id: IndexEntityId::new(11),
    };
    let applied = || {
        ScopedKey::AppliedState(IndexEntityStateKey {
            index_id: index_id(),
            generation: generation(),
            entity,
        })
    };
    let (secondary_build, secondary_build_current) = migrated_cursor(scope, applied());
    let (vector_build, vector_build_current) = migrated_cursor(scope, applied());
    let mapping = || {
        ScopedKey::VectorPartitionMapping(VectorPartitionMappingKey {
            index_id: index_id(),
            generation: generation(),
            partition: PartitionFingerprint::new([0x21; 32]),
        })
    };
    let (vector_cleanup, vector_cleanup_current) = migrated_cursor(scope, mapping());
    let range = ScopedKey::SecondaryEntry(
        SecondaryEntryKey::try_new(
            index_id(),
            generation(),
            SecondaryEntryLane::NodeRangeAscending,
            CanonicalSecondaryValue::range_string(RangeIndexDirection::Asc, "shared"),
            Some(entity.id),
        )
        .unwrap(),
    );
    let (secondary_cleanup, secondary_cleanup_current) = migrated_cursor(scope, range);
    let root = TextManifestRootKey {
        index_id: index_id(),
        generation: generation(),
        partition: PartitionFingerprint::new([0x22; 32]),
    };
    let (text_build, text_build_current) = migrated_cursor(
        scope,
        ScopedKey::TextBuildArtifact(TextBuildArtifactKey { root, ordinal: 3 }),
    );
    let (text_cleanup, text_cleanup_current) = migrated_cursor(
        scope,
        ScopedKey::TextEntityState(TextEntityStateKey { root, entity }),
    );

    vec![
        (
            operation(
                1,
                IndexOperationProgress::SecondaryBuild(SecondaryBuildProgress::Constructing(
                    SecondaryBuildStage::Validate(prefix(secondary_build)),
                )),
            ),
            secondary_build_current,
        ),
        (
            operation(
                2,
                IndexOperationProgress::SecondaryCleanup(SecondaryCleanupProgress::DeleteEntries(
                    prefix(secondary_cleanup),
                )),
            ),
            secondary_cleanup_current,
        ),
        (
            operation(
                3,
                IndexOperationProgress::VectorBuild(VectorBuildProgress::Constructing(
                    VectorBuildStage::ValidateDescriptor(prefix(vector_build)),
                )),
            ),
            vector_build_current,
        ),
        (
            operation(
                4,
                IndexOperationProgress::VectorCleanup(VectorCleanupProgress::DeletePhysical(
                    prefix(vector_cleanup),
                )),
            ),
            vector_cleanup_current,
        ),
        (
            operation(
                5,
                IndexOperationProgress::TextBuild(TextBuildProgress::Constructing(
                    TextBuildStage::PrepareManifests(prefix(text_build)),
                )),
            ),
            text_build_current,
        ),
        (
            operation(
                6,
                IndexOperationProgress::TextCleanup(TextCleanupProgress::DeleteMetadata(prefix(
                    text_cleanup,
                ))),
            ),
            text_cleanup_current,
        ),
    ]
}

#[test]
fn managed_cursors_are_reframed_for_every_lifecycle_family() {
    let scope = DataScope::Tenant(TenantId::from_u128(0xABCD));
    for (operation, expected_cursor) in operation_cases(scope) {
        assert!(
            !crate::index_lifecycle::repository::operation_record_cursors_are_valid(
                scope, &operation,
            )
        );
        let encoded = encode_operation_record(&operation);
        let migrated = migrate_legacy_value(
            scope,
            &TenantLogicalKey::Managed(ScopedKey::operation(operation.operation_id())),
            encoded,
        )
        .unwrap();
        let migrated = decode_operation_record(&migrated).unwrap();

        assert_eq!(
            migrated.operation_revision(),
            operation.operation_revision()
        );
        assert_eq!(migrated.execution_state(), operation.execution_state());
        assert!(
            crate::index_lifecycle::repository::operation_record_cursors_are_valid(
                scope, &migrated,
            )
        );
        assert!(migrated
            .progress()
            .cursors_are_valid(|cursor| cursor.as_bytes() == &expected_cursor));
    }
}

#[test]
fn current_graph_cursors_and_non_operation_values_remain_zero_copy() {
    let scope = DataScope::Tenant(TenantId::from_u128(0xABCD));
    let graph_cursor = IndexCursor::try_new(
        GraphKey::Data {
            scope,
            kind: DataKeyKind::NodeProperty(NodePropertyKey::new(11)),
        }
        .to_bytes(),
    )
    .unwrap();
    let operation = operation(
        7,
        IndexOperationProgress::SecondaryBuild(SecondaryBuildProgress::Constructing(
            SecondaryBuildStage::Scan(crate::index_lifecycle::SourceScanProgress {
                inclusive_upper_bound: graph_cursor.clone(),
                cursor: Some(graph_cursor),
                counters: OperationCounters::default(),
            }),
        )),
    );
    let encoded = encode_operation_record(&operation);
    let encoded_pointer = encoded.as_ptr();
    let migrated = migrate_legacy_value(
        scope,
        &TenantLogicalKey::Managed(ScopedKey::operation(operation.operation_id())),
        encoded,
    )
    .unwrap();
    assert_eq!(migrated.as_ptr(), encoded_pointer);

    let entity = IndexEntity {
        kind: IndexElementKind::Node,
        id: IndexEntityId::new(11),
    };
    let kind = ScopedKey::BuildDelta(IndexEntityStateKey {
        index_id: index_id(),
        generation: generation(),
        entity,
    });
    let encoded = encode_build_delta(&CoalescedBuildDeltaValue {
        index_id: index_id(),
        generation: generation(),
        entity_kind: entity.kind,
        entity_id: entity.id,
        state: crate::index_lifecycle::work::CoalescedBuildDeltaState::Marker,
    });
    let encoded_pointer = encoded.as_ptr();
    let migrated = migrate_legacy_value(scope, &TenantLogicalKey::Managed(kind), encoded).unwrap();
    assert_eq!(migrated.as_ptr(), encoded_pointer);
}

#[tokio::test]
async fn startup_migrates_graph_and_managed_keys_and_is_idempotent() {
    let db = Db::builder("one-byte-tenant-migration", Arc::new(InMemory::new()))
        .build()
        .await
        .unwrap();
    let tenant = TenantId::from_u128(0x0102_0304_0506_0708_1112_1314_1516_1718);
    let scope = DataScope::Tenant(tenant);
    let graph_logical = DataKeyKind::NodeProperty(NodePropertyKey::new(11)).to_bytes();
    let mut old_graph = Vec::with_capacity(TENANT_ID_LEN + graph_logical.len());
    old_graph.put_u128(tenant.as_u128());
    old_graph.put_slice(&graph_logical);
    let old_graph = Bytes::from(old_graph);
    let graph_value = Bytes::from_static(b"graph-value");

    let operation_kind = ScopedKey::Operation(IndexOperationKey {
        operation_id: IndexOperationId::from_bytes([7; 16]).unwrap(),
    });
    let old_cursor = IndexCursor::try_new(old_graph.clone()).unwrap();
    let old_operation = legacy_data_key(scope, operation_kind.clone());
    db.put(&old_graph, graph_value.clone()).await.unwrap();
    let operation = operation(
        7,
        IndexOperationProgress::SecondaryCleanup(SecondaryCleanupProgress::DeleteEntries(prefix(
            old_cursor,
        ))),
    );
    db.put(&old_operation, encode_operation_record(&operation))
        .await
        .unwrap();

    migrate_all_tenant_keys(&db).await.unwrap();
    migrate_all_tenant_keys(&db).await.unwrap();

    let new_graph = GraphKey::Data {
        scope,
        kind: DataKeyKind::NodeProperty(NodePropertyKey::new(11)),
    }
    .to_bytes();
    assert_eq!(
        new_graph.as_ref(),
        [&[TENANT_KEY_PREFIX], old_graph.as_ref()].concat()
    );
    assert_eq!(db.get(&old_graph).await.unwrap(), None);
    assert_eq!(db.get(&new_graph).await.unwrap(), Some(graph_value));
    assert_eq!(db.get(&old_operation).await.unwrap(), None);
    let migrated = db
        .get(
            ManagedIndexKey::Data {
                scope,
                kind: operation_kind,
            }
            .to_bytes(),
        )
        .await
        .unwrap()
        .map(|value| decode_operation_record(&value).unwrap())
        .unwrap();
    assert!(migrated
        .progress()
        .cursors_are_valid(|cursor| cursor.as_bytes() == &new_graph));
    assert!(crate::migrations::tenant_key_envelope_ready(&db)
        .await
        .unwrap());
    db.close().await.unwrap();
}

/// Retired hash label rows parse as no live key kind. A tenant's must
/// still move under its envelope, so the label identity copy started later
/// in the open finds them, and an unscoped or already enveloped one must stay:
/// read as a legacy tenant envelope, the key's tail can parse as a key.
#[tokio::test]
async fn retired_hash_label_rows_move_with_their_tenant_and_unscoped_ones_stay() {
    use crate::encoding::indexes::{hash_property_value, EdgeDirection};
    use crate::encoding::v2::legacy::tenant_envelope::encode_for_contract;

    let db = Db::builder(
        "retired-label-row-tenant-migration",
        Arc::new(InMemory::new()),
    )
    .build()
    .await
    .unwrap();
    let tenant = TenantId::from_u128(0x0102_0304_0506_0708_1112_1314_1516_1718);
    let scope = DataScope::Tenant(tenant);
    // The label's hash ends in `[0xFF][_][_]`, a metadata key.
    let label = (0u32..)
        .map(|n| format!("L{n}"))
        .find(|label| hash_property_value(label)[5] == 0xFF)
        .unwrap();
    let logical = [
        label_hash::LegacyEdgeLabelKey::for_label(&label).to_bytes(),
        label_hash::LegacyEdgeLabelNeighborKey::for_label(EdgeDirection::Out, 11, &label)
            .to_bytes(),
        label_hash::LegacyEdgeLabelNeighborKey::for_label(EdgeDirection::In, 12, &label).to_bytes(),
    ];
    let neighbor = &logical[1];
    assert!(DataKeyKind::parse_from_slice(&neighbor[TENANT_ID_LEN..]).is_ok());
    let value = Bytes::from_static(b"label-bitmap");
    for key in &logical {
        db.put(key, value.clone()).await.unwrap();
        db.put(encode_for_contract(tenant, key), value.clone())
            .await
            .unwrap();
    }
    // Moved by an interrupted earlier run: its envelope's last tenant byte
    // and its logical key read as a metadata key.
    let moved_tenant = DataScope::Tenant(TenantId::from_u128(0xFF));
    let moved = GraphKey::data_prefix(moved_tenant, neighbor.clone());
    assert!(DataKeyKind::parse_from_slice(&moved[TENANT_ID_LEN..]).is_ok());
    db.put(&moved, value.clone()).await.unwrap();

    migrate_all_tenant_keys(&db).await.unwrap();

    for key in &logical {
        assert_eq!(db.get(key).await.unwrap(), Some(value.clone()));
        assert_eq!(
            db.get(encode_for_contract(tenant, key)).await.unwrap(),
            None
        );
        assert_eq!(
            db.get(GraphKey::data_prefix(scope, key.clone()))
                .await
                .unwrap(),
            Some(value.clone())
        );
    }
    assert_eq!(db.get(&moved).await.unwrap(), Some(value.clone()));
    // No row moved under a tenant read from another key.
    let mut enveloped = db
        .scan(
            Bytes::from_static(&[TENANT_KEY_PREFIX])..Bytes::from_static(&[TENANT_KEY_PREFIX + 1]),
        )
        .await
        .unwrap();
    let mut tenant_rows = 0;
    while let Some(row) = enveloped.next().await.unwrap() {
        if row.key == moved {
            continue;
        }
        assert_eq!(
            DataScope::strip_tenant_envelope(&row.key).map(|(found, _)| found),
            Some(tenant)
        );
        tenant_rows += 1;
    }
    assert_eq!(tenant_rows, logical.len());
    assert!(crate::migrations::tenant_key_envelope_ready(&db)
        .await
        .unwrap());
    db.close().await.unwrap();
}

/// Older built-in bitmaps can carry trailing bytes that readers ignore.
/// The startup copy moves every legacy row verbatim, so such a row, or one
/// already corrupt, never fails startup. Deltas keep merging into the
/// tolerated rows after the move, and a delta onto the corrupt row still
/// lets the next memtable flush build: the copy was flushed first.
#[tokio::test]
async fn legacy_membership_rows_migrate_verbatim_and_keep_taking_deltas() {
    use crate::encoding::v2::keys::{AdjacencyKey, EdgePairIndexKey};
    use crate::encoding::v2::values::{adjacency, indexes::SecondaryEqualityValue};
    use crate::transaction::{merges, Mutation};

    let db = Db::builder("one-byte-tenant-membership", Arc::new(InMemory::new()))
        .with_merge_operator(Arc::new(crate::merge_operator::HelixMergeOperator::new()))
        .build()
        .await
        .unwrap();
    let tenant = TenantId::from_u128(0x0102_0304_0506_0708_1112_1314_1516_1718);
    let scope = DataScope::Tenant(tenant);
    let suffixed = |value: Bytes| Bytes::from([&value[..], b"deployed trailing bytes"].concat());
    let mut edges = adjacency::Edges::new();
    edges.add_out(1);
    let bitmap = DataKeyKind::EdgePairIndex(EdgePairIndexKey::new(1, 2));
    let adjacency_row = DataKeyKind::Adjacency(AdjacencyKey::new(1));
    let rows = [
        (
            bitmap.clone(),
            suffixed(SecondaryEqualityValue::encode_ids(
                &roaring::RoaringTreemap::from_iter([1, 2]),
            )),
        ),
        (
            adjacency_row.clone(),
            suffixed(adjacency::encode_edges(&edges)),
        ),
        (
            DataKeyKind::EdgePairIndex(EdgePairIndexKey::new(3, 4)),
            Bytes::from_static(b"corrupt"),
        ),
    ];
    for (kind, value) in &rows {
        let mut legacy = Vec::new();
        legacy.put_u128(tenant.as_u128());
        legacy.put_slice(&kind.to_bytes());
        db.put(legacy, value.clone()).await.unwrap();
    }

    migrate_all_tenant_keys(&db).await.unwrap();

    assert!(crate::migrations::tenant_key_envelope_ready(&db)
        .await
        .unwrap());
    let destination = |kind: &DataKeyKind<'static>| {
        GraphKey::Data {
            scope,
            kind: kind.clone(),
        }
        .to_bytes()
    };
    for (kind, value) in &rows {
        assert_eq!(
            db.get(destination(kind)).await.unwrap().as_ref(),
            Some(value)
        );
    }
    let bitmap_key = destination(&bitmap);
    let adjacency_key = destination(&adjacency_row);
    let corrupt_key = destination(&rows[2].0);
    let mut delta = crate::encoding::v2::values::BitmapMembershipDelta::default();
    delta.add(3);
    let mut edge_delta = adjacency::AdjacencyMembershipDelta::default();
    edge_delta.add_in(2);
    let transaction = db.begin(IsolationLevel::SerializableSnapshot).unwrap();
    let mut batch = Mutation::merge_batch(&transaction, 3).unwrap();
    drop(
        batch
            .bitmap(merges::Key::Encoded(&bitmap_key), &delta)
            .unwrap(),
    );
    drop(
        batch
            .bitmap(merges::Key::Encoded(&corrupt_key), &delta)
            .unwrap(),
    );
    drop(
        batch
            .adjacency(merges::Key::Encoded(&adjacency_key), &edge_delta)
            .unwrap(),
    );
    batch.stage().unwrap();
    transaction.commit().await.unwrap();
    db.flush_with_options(slatedb::config::FlushOptions {
        flush_type: slatedb::config::FlushType::MemTable,
    })
    .await
    .unwrap();
    assert_eq!(
        SecondaryEqualityValue::decode(&db.get(&bitmap_key).await.unwrap().unwrap())
            .unwrap()
            .into_ids(),
        roaring::RoaringTreemap::from_iter([1, 2, 3])
    );
    let merged = adjacency::decode_edges(&db.get(&adjacency_key).await.unwrap().unwrap()).unwrap();
    assert_eq!(merged.iter_out().collect::<Vec<_>>(), vec![1]);
    assert_eq!(merged.iter_in().collect::<Vec<_>>(), vec![2]);
    assert!(db.get(&corrupt_key).await.is_err());
    db.close().await.unwrap();
}

#[tokio::test]
async fn conflicting_destination_fails_without_deleting_the_source() {
    let db = Db::builder("one-byte-tenant-conflict", Arc::new(InMemory::new()))
        .build()
        .await
        .unwrap();
    let tenant = TenantId::from_u128(0x1122_3344_5566_7788_99AA_BBCC_DDEE_FF00);
    let logical = DataKeyKind::NodeProperty(NodePropertyKey::new(11)).to_bytes();
    let mut old = Vec::with_capacity(TENANT_ID_LEN + logical.len());
    old.put_u128(tenant.as_u128());
    old.put_slice(&logical);
    let old = Bytes::from(old);
    let new = GraphKey::Data {
        scope: DataScope::Tenant(tenant),
        kind: DataKeyKind::NodeProperty(NodePropertyKey::new(11)),
    }
    .to_bytes();
    db.put(&old, Bytes::from_static(b"source")).await.unwrap();
    db.put(&new, Bytes::from_static(b"conflict")).await.unwrap();

    assert!(matches!(
        migrate_all_tenant_keys(&db).await,
        Err(HelixDbError::IndexCatalogCorruption(_))
    ));
    assert_eq!(
        db.get(&old).await.unwrap(),
        Some(Bytes::from_static(b"source"))
    );
    assert!(!crate::migrations::tenant_key_envelope_ready(&db)
        .await
        .unwrap());
    db.close().await.unwrap();
}

/// A legacy tenant key of exactly `u16::MAX` bytes was writable, but its
/// enveloped form is one byte longer, so the migration stops with an
/// error instead of panicking in the write batch or dropping the row.
#[tokio::test]
async fn keys_at_the_storage_limit_fail_the_migration_cleanly() {
    let db = Db::builder("one-byte-tenant-key-limit", Arc::new(InMemory::new()))
        .build()
        .await
        .unwrap();
    let scope = DataScope::Tenant(TenantId::from_u128(0x0A0B));
    let entry = |length: usize| {
        let lane = SecondaryEntryLane::NodeRangeAscending;
        let key = SecondaryEntryKey::try_new(
            index_id(),
            generation(),
            lane,
            CanonicalSecondaryValue::range_string(RangeIndexDirection::Asc, &"x".repeat(length)),
            Some(IndexEntityId::new(11)),
        )
        .unwrap();
        let value = crate::encoding::v2::values::encode_secondary_entry(
            &crate::index_lifecycle::work::SecondaryEntryValue {
                index_id: index_id(),
                generation: generation(),
                lane,
                entity_id: IndexEntityId::new(11),
            },
        );
        (
            legacy_data_key(scope, ScopedKey::SecondaryEntry(key)),
            value,
        )
    };
    let (fitting, fitting_value) = entry(65_488);
    assert_eq!(fitting.len(), STORAGE_KEY_MAX_LEN - 1);
    let (longest, longest_value) = entry(65_489);
    assert_eq!(longest.len(), STORAGE_KEY_MAX_LEN);
    assert!(migration_row(fitting, fitting_value).unwrap().is_some());
    db.put(&longest, longest_value).await.unwrap();

    assert!(matches!(
        migrate_all_tenant_keys(&db).await,
        Err(HelixDbError::SecondaryIndexValue(
            SecondaryIndexValueError::EncodedKeyTooLarge {
                encoded_len,
                maximum: STORAGE_KEY_MAX_LEN,
            }
        )) if encoded_len == STORAGE_KEY_MAX_LEN + 1
    ));
    assert!(db.get(&longest).await.unwrap().is_some());
    assert!(!crate::migrations::tenant_key_envelope_ready(&db)
        .await
        .unwrap());
    db.close().await.unwrap();
}

#[test]
fn unchanged_values_remain_zero_copy() {
    let tenant = TenantId::from_u128(0x1122_3344_5566_7788_99AA_BBCC_DDEE_FF00);
    let logical = DataKeyKind::NodeProperty(NodePropertyKey::new(11)).to_bytes();
    let mut old = Vec::with_capacity(TENANT_ID_LEN + logical.len());
    old.put_u128(tenant.as_u128());
    old.put_slice(&logical);
    let value = Bytes::from_static(b"unchanged");
    let value_pointer = value.as_ptr();

    let row = migration_row(Bytes::from(old), value).unwrap().unwrap();

    assert_eq!(row.destination_value.as_ptr(), value_pointer);
}

#[test]
fn valid_unscoped_rows_win_over_a_coincidental_tenant_suffix() {
    use crate::encoding::v2::legacy::edge_property_pair::LegacyEdgePropertyPairKey;

    let key = GraphKey::Data {
        scope: DataScope::LegacyUnscoped,
        kind: DataKeyKind::EdgePropertyPair(LegacyEdgePropertyPairKey::new(1, 0xFF)),
    }
    .to_bytes();
    assert!(DataKeyKind::parse_from_slice(&key).is_ok());
    assert!(DataKeyKind::parse_from_slice(&key[TENANT_ID_LEN..]).is_ok());

    assert!(migration_row(key, Bytes::from_static(b"unscoped"))
        .unwrap()
        .is_none());
}

#[tokio::test]
async fn restart_after_copy_or_cleanup_finishes_idempotently() {
    for (name, cleanup_before_restart) in [("after-copy", false), ("after-cleanup", true)] {
        let db = Db::builder(
            format!("one-byte-tenant-restart-{name}"),
            Arc::new(InMemory::new()),
        )
        .build()
        .await
        .unwrap();
        let tenant = TenantId::from_u128(0x1122_3344_5566_7788_99AA_BBCC_DDEE_FF00);
        let logical = DataKeyKind::NodeProperty(NodePropertyKey::new(11)).to_bytes();
        let mut old = Vec::with_capacity(TENANT_ID_LEN + logical.len());
        old.put_u128(tenant.as_u128());
        old.put_slice(&logical);
        let old = Bytes::from(old);
        let new = GraphKey::Data {
            scope: DataScope::Tenant(tenant),
            kind: DataKeyKind::NodeProperty(NodePropertyKey::new(11)),
        }
        .to_bytes();
        db.put(&old, Bytes::from_static(b"value")).await.unwrap();

        assert!(copy_legacy_tenant_keys(&db).await.unwrap());
        assert!(db.get(&old).await.unwrap().is_some());
        assert!(db.get(&new).await.unwrap().is_some());
        if cleanup_before_restart {
            verify_legacy_tenant_keys(&db).await.unwrap();
            cleanup_legacy_tenant_keys(&db).await.unwrap();
            assert_eq!(db.get(&old).await.unwrap(), None);
        }
        assert!(!crate::migrations::tenant_key_envelope_ready(&db)
            .await
            .unwrap());

        migrate_all_tenant_keys(&db).await.unwrap();

        assert_eq!(db.get(&old).await.unwrap(), None);
        assert_eq!(
            db.get(&new).await.unwrap(),
            Some(Bytes::from_static(b"value"))
        );
        assert!(crate::migrations::tenant_key_envelope_ready(&db)
            .await
            .unwrap());
        db.close().await.unwrap();
    }
}
