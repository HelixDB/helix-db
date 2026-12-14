use super::*;
use std::num::{NonZeroU64, NonZeroUsize};

use slatedb::object_store::memory::InMemory;

fn limits(fan_in: usize) -> TextBackfillCompactionLimits {
    TextBackfillCompactionLimits::new(
        NonZeroUsize::new(fan_in).unwrap(),
        NonZeroU64::new(64 * 1024 * 1024).unwrap(),
        NonZeroU64::new(128 * 1024 * 1024).unwrap(),
        NonZeroU64::new(64 * 1024 * 1024).unwrap(),
        NonZeroU64::new(4 * 1024 * 1024).unwrap(),
    )
}

fn split(seed: u8, size: u64) -> work::SplitRef {
    work::SplitRef::try_new(
        work::BlobRef::new([seed; 32], size),
        0,
        0,
        0,
        size,
        work::SplitPruning::Unavailable,
    )
    .unwrap()
}

#[test]
fn tier_selection_is_deterministic_and_never_mix_sizes() {
    let entries = vec![
        split(1, 8),
        split(2, 9),
        split(3, 8),
        split(4, 8),
        split(5, 8),
    ];
    assert_eq!(select_tier(&entries, limits(3)), Some(vec![0, 2, 3]));
    assert_eq!(select_tier(&entries, limits(5)), None);
}

/// A store whose Active text generation has one manifest page of two
/// compactable splits and a pointer to it. Returns the store, the
/// generation's record and the page and pointer keys.
async fn compactable_page(
    database: &str,
) -> (
    Arc<dyn ObjectStore>,
    Db,
    index_lifecycle::IndexRecordV2,
    Bytes,
    Bytes,
) {
    let store: Arc<dyn ObjectStore> = Arc::new(InMemory::new());
    let db = Db::builder(database, Arc::clone(&store))
        .build()
        .await
        .unwrap();
    let runtime = crate::config::TextIndexDefinition::new_node("Doc", "body").unwrap();
    let definition =
        index_lifecycle::ValidatedTextIndexDefinition::try_from_runtime(&runtime).unwrap();
    let index_id = index_lifecycle::IndexId::initial();
    let generation = index_lifecycle::IndexGenerationId::initial();
    let record = index_lifecycle::IndexRecordV2::building(
        index_id,
        index_lifecycle::ValidatedDynamicIndexDefinition::Text(definition.clone()),
        index_lifecycle::IndexRevision::initial(),
        index_lifecycle::PhysicalGeneration::Text { generation },
        index_lifecycle::IndexOperationId::new_v4(),
    )
    .unwrap()
    .transition(index_lifecycle::IndexStateTransition::Activate)
    .unwrap();
    let scope = crate::encoding::v2::keys::scope::DataScope::LegacyUnscoped;
    db.put(
        scoped_key(
            scope,
            index_keys::ScopedKey::index_record(record.identity().clone()),
        ),
        index_values::encode_index_record(&record),
    )
    .await
    .unwrap();

    let mut splits = Vec::new();
    for (entity_id, text) in [(1_u64, "alpha shared"), (2_u64, "beta shared")] {
        let unpublished = crate::search::text::build_documents_as_split(
            &runtime,
            &[crate::search::text::TextDocumentInput::new(entity_id, text)
                .with_logical_version(entity_id)],
        )
        .unwrap()
        .unwrap();
        let (payload, runtime_split, pruning) = unpublished.into_parts();
        let uploaded = crate::search::text::upload_blob(&store, "db", &payload)
            .await
            .unwrap();
        splits.push(
            work::SplitRef::try_new(
                work::BlobRef::new(uploaded.sha256, uploaded.size_bytes),
                runtime_split.footer_offset,
                runtime_split.footer_len,
                runtime_split.hotcache_len,
                runtime_split.total_size_bytes,
                pruning,
            )
            .unwrap(),
        );
    }
    let partition = work::TextPartition::Unpartitioned;
    let root_typed = index_keys::TextManifestRootKey {
        index_id,
        generation,
        partition: partition.fingerprint(),
    };
    let revision = index_lifecycle::TextManifestRevision::new(3).unwrap();
    db.put(
        scoped_key(scope, index_keys::ScopedKey::TextManifestRoot(root_typed)),
        index_values::encode_manifest_root(
            &work::TextManifestRootValue::try_new(
                index_id,
                generation,
                partition.clone(),
                revision,
                1,
                2,
            )
            .unwrap(),
        ),
    )
    .await
    .unwrap();
    let page_key = scoped_key(
        scope,
        index_keys::ScopedKey::TextManifestPage(index_keys::TextManifestPageKey {
            root: root_typed,
            page: 0,
        }),
    );
    db.put(
        &page_key,
        index_values::encode_manifest_page(
            &work::TextManifestPageValue::try_new(
                index_id,
                generation,
                partition.clone(),
                0,
                splits,
            )
            .unwrap(),
        ),
    )
    .await
    .unwrap();
    for entity_id in [1_u64, 2_u64] {
        db.put(
            scoped_key(
                scope,
                index_keys::ScopedKey::TextEntityState(index_keys::TextEntityStateKey {
                    root: root_typed,
                    entity: index_keys::IndexEntity {
                        kind: index_lifecycle::IndexElementKind::Node,
                        id: index_lifecycle::IndexEntityId::new(entity_id),
                    },
                }),
            ),
            index_values::encode_text_entity_state(&work::TextEntityStateValue {
                index_id,
                generation,
                partition: partition.clone(),
                entity_kind: index_lifecycle::IndexElementKind::Node,
                entity_id: index_lifecycle::IndexEntityId::new(entity_id),
                logical_version: index_lifecycle::TextLogicalVersion::new(entity_id).unwrap(),
                live: true,
            }),
        )
        .await
        .unwrap();
    }
    let target = index_keys::TextCompactionTarget::try_new(
        scope,
        record.identity().clone(),
        index_id,
        generation,
        partition.fingerprint(),
        0,
    )
    .unwrap();
    let pointer_key = ManagedIndexKey::Global {
        kind: index_keys::GlobalKey::TextCompactionPointer(target),
    }
    .to_bytes();
    db.put(
        &pointer_key,
        index_values::encode_metadata_value(
            &index_lifecycle::IndexV2MetadataValue::TextCompactionPointer(
                index_lifecycle::TextCompactionPointerValue { revision },
            ),
        ),
    )
    .await
    .unwrap();
    (store, db, record, page_key, pointer_key)
}

#[tokio::test]
async fn active_page_compaction_replaces_inputs_and_consumes_pointer() {
    let (store, db, _, page_key, pointer_key) = compactable_page("active-page-compaction").await;

    let lanes = CompactorLanes::default();
    // Ranked pages belong to the small lane.
    assert!(!compact_once(
        &db,
        &index_lifecycle::IndexScopeGates::default(),
        &store,
        "db",
        limits(2),
        CompactionLane::Large,
        &lanes,
    )
    .await
    .unwrap());
    assert!(!may_compact(&db, CompactionLane::Large, &lanes)
        .await
        .unwrap());
    assert!(may_compact(&db, CompactionLane::Small, &lanes)
        .await
        .unwrap());
    assert!(compact_once(
        &db,
        &index_lifecycle::IndexScopeGates::default(),
        &store,
        "db",
        limits(2),
        CompactionLane::Small,
        &lanes,
    )
    .await
    .unwrap());

    let page =
        index_values::decode_manifest_page(&db.get(page_key).await.unwrap().unwrap()).unwrap();
    assert_eq!(page.entries().len(), 1);
    assert!(db.get(pointer_key).await.unwrap().is_none());
}

/// The compactor takes pointers in turn, wrapping around: with a cursor
/// on the first pointer it serves the later ones (here stale pages, which
/// it consumes) before it comes back to the first page and merges it.
#[tokio::test]
async fn the_compactor_takes_pointers_in_turn() {
    let (store, db, record, page_key, first) = compactable_page("active-page-turns").await;
    let index_keys::GlobalKey::TextCompactionPointer(target) =
        index_keys::GlobalKey::parse_from_slice(&first).unwrap()
    else {
        panic!("the fixture key is a compaction pointer");
    };
    let mut later = Vec::new();
    for page in [1, 2] {
        let key = ManagedIndexKey::Global {
            kind: index_keys::GlobalKey::TextCompactionPointer(
                index_keys::TextCompactionTarget::try_new(
                    target.scope(),
                    record.identity().clone(),
                    target.index_id(),
                    target.generation(),
                    target.partition(),
                    page,
                )
                .unwrap(),
            ),
        }
        .to_bytes();
        db.put(&key, db.get(&first).await.unwrap().unwrap())
            .await
            .unwrap();
        later.push(key);
    }
    async fn entries(db: &Db, page_key: &Bytes) -> usize {
        index_values::decode_manifest_page(&db.get(page_key).await.unwrap().unwrap())
            .unwrap()
            .entries()
            .len()
    }
    let gates = index_lifecycle::IndexScopeGates::default();
    let lanes = CompactorLanes::default();
    lanes.state(CompactionLane::Small).lock().cursor = Some(first.clone());
    let turn = || {
        compact_once(
            &db,
            &gates,
            &store,
            "db",
            limits(2),
            CompactionLane::Small,
            &lanes,
        )
    };
    let cursor = || lanes.state(CompactionLane::Small).lock().cursor.clone();

    for (served, key) in later.iter().enumerate() {
        assert!(turn().await.unwrap());
        assert_eq!(cursor().as_ref(), Some(key));
        assert!(db.get(key).await.unwrap().is_none(), "turn {served}");
        assert!(db.get(&first).await.unwrap().is_some());
        assert_eq!(entries(&db, &page_key).await, 2);
    }
    // Nothing sorts after the last pointer: the turn wraps to the first.
    assert!(turn().await.unwrap());
    assert_eq!(cursor().as_ref(), Some(&first));
    assert!(db.get(&first).await.unwrap().is_none());
    assert_eq!(entries(&db, &page_key).await, 1);
    assert!(!turn().await.unwrap());
    assert!(!may_compact(&db, CompactionLane::Small, &lanes)
        .await
        .unwrap());
}

/// Proves a compaction that runs after its generation's drop began or
/// completed writes no row of that generation. A completed drop gives the
/// generation's rows up to storage compactions under a dropped-generation
/// entry, and a row written after that entry was reclaimed would never be
/// removed. The compaction only consumes its pointer, which no generation
/// owns.
#[tokio::test]
async fn a_compaction_of_a_dropped_generation_writes_none_of_its_rows() {
    let drop_operation_id = index_lifecycle::IndexOperationId::new_v4();
    for completed in [false, true] {
        let (store, db, record, _, pointer_key) =
            compactable_page(&format!("dropped-page-compaction-{completed}")).await;
        let dropping = record
            .transition(index_lifecycle::IndexStateTransition::BeginDrop { drop_operation_id })
            .unwrap();
        let record = match completed {
            false => dropping,
            true => dropping
                .transition(index_lifecycle::IndexStateTransition::CompleteDrop)
                .unwrap(),
        };
        db.put(
            scoped_key(
                crate::encoding::v2::keys::scope::DataScope::LegacyUnscoped,
                index_keys::ScopedKey::index_record(record.identity().clone()),
            ),
            index_values::encode_index_record(&record),
        )
        .await
        .unwrap();
        async fn rows(db: &Db) -> BTreeMap<Bytes, Bytes> {
            let mut scan = db.scan_prefix(Bytes::new(), ..).await.unwrap();
            let mut rows = BTreeMap::new();
            while let Some(row) = scan.next().await.unwrap() {
                rows.insert(row.key, row.value);
            }
            rows
        }
        let mut expected = rows(&db).await;
        let lanes = CompactorLanes::default();

        assert!(compact_once(
            &db,
            &index_lifecycle::IndexScopeGates::default(),
            &store,
            "db",
            limits(2),
            CompactionLane::Small,
            &lanes,
        )
        .await
        .unwrap());

        assert!(expected.remove(&pointer_key).is_some());
        assert_eq!(rows(&db).await, expected, "completed: {completed}");
        for lane in CompactionLane::ALL {
            assert!(!compact_once(
                &db,
                &index_lifecycle::IndexScopeGates::default(),
                &store,
                "db",
                limits(2),
                lane,
                &lanes,
            )
            .await
            .unwrap());
        }
    }
}
