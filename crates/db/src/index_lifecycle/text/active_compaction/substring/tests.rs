use super::*;

fn split(seed: u8) -> work::SplitRef {
    sized_split(seed, 64)
}

/// A reference to a blob that was never uploaded, of `size` bytes.
fn sized_split(seed: u8, size: u64) -> work::SplitRef {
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

/// An Active all-strings substring generation over `Doc` nodes.
struct ActivePage {
    record: index_lifecycle::IndexRecordV2,
    scope: crate::encoding::v2::keys::scope::DataScope,
    root_typed: index_keys::TextManifestRootKey,
    root_key: Bytes,
    page_key: Bytes,
    pointer_key: Bytes,
}

impl ActivePage {
    async fn new(db: &Db) -> Self {
        let definition = index_lifecycle::ValidatedSubstringIndexDefinition::try_new(
            index_lifecycle::IndexElementKind::Node,
            "Doc",
            index_lifecycle::SubstringSource::AllStrings,
            helix_grep::gram::Scheme::V1,
        )
        .unwrap();
        let index_id = index_lifecycle::IndexId::initial();
        let generation = index_lifecycle::IndexGenerationId::initial();
        let record = index_lifecycle::IndexRecordV2::building(
            index_id,
            index_lifecycle::ValidatedDynamicIndexDefinition::Substring(definition),
            index_lifecycle::IndexRevision::initial(),
            index_lifecycle::PhysicalGeneration::Text { generation },
            index_lifecycle::IndexOperationId::new_v4(),
        )
        .unwrap()
        .transition(index_lifecycle::IndexStateTransition::Activate)
        .unwrap();
        let scope = crate::encoding::v2::keys::scope::DataScope::LegacyUnscoped;
        let root_typed = index_keys::TextManifestRootKey {
            index_id,
            generation,
            partition: work::TextPartition::Unpartitioned.fingerprint(),
        };
        let target = index_keys::TextCompactionTarget::try_new(
            scope,
            record.identity().clone(),
            index_id,
            generation,
            root_typed.partition,
            0,
        )
        .unwrap();
        db.put(
            scoped_key(
                scope,
                index_keys::ScopedKey::index_record(record.identity().clone()),
            ),
            index_values::encode_index_record(&record),
        )
        .await
        .unwrap();
        Self {
            record,
            scope,
            root_typed,
            root_key: scoped_key(scope, index_keys::ScopedKey::TextManifestRoot(root_typed)),
            page_key: scoped_key(
                scope,
                index_keys::ScopedKey::TextManifestPage(index_keys::TextManifestPageKey {
                    root: root_typed,
                    page: 0,
                }),
            ),
            pointer_key: ManagedIndexKey::Global {
                kind: index_keys::GlobalKey::TextCompactionPointer(target),
            }
            .to_bytes(),
        }
    }

    /// Writes the generation's one page holding `entries` at `revision`,
    /// and its pointer, as a publication does.
    async fn publish(&self, db: &Db, entries: Vec<work::SplitRef>, revision: u64) {
        let revision = index_lifecycle::TextManifestRevision::new(revision).unwrap();
        let partition = work::TextPartition::Unpartitioned;
        db.put(
            &self.root_key,
            index_values::encode_manifest_root(
                &work::TextManifestRootValue::try_new(
                    self.record.index_id(),
                    self.root_typed.generation,
                    partition.clone(),
                    revision,
                    1,
                    u64::try_from(entries.len()).unwrap(),
                )
                .unwrap(),
            ),
        )
        .await
        .unwrap();
        db.put(
            &self.page_key,
            index_values::encode_manifest_page(
                &work::TextManifestPageValue::try_new(
                    self.record.index_id(),
                    self.root_typed.generation,
                    partition,
                    0,
                    entries,
                )
                .unwrap(),
            ),
        )
        .await
        .unwrap();
        db.put(
            &self.pointer_key,
            index_values::encode_metadata_value(
                &index_lifecycle::IndexV2MetadataValue::TextCompactionPointer(
                    index_lifecycle::TextCompactionPointerValue { revision },
                ),
            ),
        )
        .await
        .unwrap();
    }

    /// Uploads a split of one live document per entity, at version 1,
    /// and writes the entities' state.
    async fn upload(
        &self,
        db: &Db,
        store: &Arc<dyn ObjectStore>,
        entities: std::ops::Range<u64>,
    ) -> work::SplitRef {
        let documents = entities
            .clone()
            .map(|entity_id| crate::search::text::TextDocumentInput {
                entity_id,
                logical_version: 1,
                text: format!("document {entity_id} of the bottom tier"),
            })
            .collect();
        let built = substring::build_split(helix_grep::gram::Scheme::V1, documents)
            .await
            .unwrap()
            .unwrap();
        crate::search::text::upload_blob(store, "db", &built.payload)
            .await
            .unwrap();
        for entity_id in entities {
            let entity = index_lifecycle::IndexEntityId::new(entity_id);
            db.put(
                scoped_key(
                    self.scope,
                    index_keys::ScopedKey::TextEntityState(index_keys::TextEntityStateKey {
                        root: self.root_typed,
                        entity: index_keys::IndexEntity {
                            kind: index_lifecycle::IndexElementKind::Node,
                            id: entity,
                        },
                    }),
                ),
                index_values::encode_text_entity_state(&work::TextEntityStateValue {
                    index_id: self.record.index_id(),
                    generation: self.root_typed.generation,
                    partition: work::TextPartition::Unpartitioned,
                    entity_kind: index_lifecycle::IndexElementKind::Node,
                    entity_id: entity,
                    logical_version: index_lifecycle::TextLogicalVersion::new(1).unwrap(),
                    live: true,
                }),
            )
            .await
            .unwrap();
        }
        built.split
    }

    async fn page(&self, db: &Db) -> Vec<work::SplitRef> {
        index_values::decode_manifest_page(&db.get(&self.page_key).await.unwrap().unwrap())
            .unwrap()
            .entries()
            .to_vec()
    }
}

/// A turn that finds nothing to merge consumes the pointer only under
/// the publication permit: a publication epoch, which re-arms the
/// pointer in its own transaction, is never aborted by it.
#[tokio::test]
async fn a_turn_with_nothing_to_merge_waits_for_the_publication_permit() {
    let store: Arc<dyn ObjectStore> = Arc::new(slatedb::object_store::memory::InMemory::new());
    let db = Db::builder("substring-pointer-permit", Arc::clone(&store))
        .build()
        .await
        .unwrap();
    let active = ActivePage::new(&db).await;
    active.publish(&db, vec![split(1), split(2)], 3).await;

    let gates = index_lifecycle::IndexScopeGates::default();
    let limits = crate::config::SearchIndexBackfillLimits::default().text_compaction();
    let lanes = CompactorLanes::default();
    let permit = gates
        .publication_permit(index_lifecycle::queue::QueueTarget::new(
            active.scope,
            active.record.index_id(),
            active.root_typed.generation,
        ))
        .await;
    let turn = compact_once(
        &db,
        &gates,
        &store,
        "db",
        limits,
        CompactionLane::Small,
        &lanes,
    );
    tokio::pin!(turn);
    assert!(
        tokio::time::timeout(std::time::Duration::from_millis(200), &mut turn)
            .await
            .is_err(),
        "the turn waits while an epoch holds the permit"
    );
    assert!(db.get(&active.pointer_key).await.unwrap().is_some());
    drop(permit);
    assert!(turn.await.unwrap());
    assert!(db.get(&active.pointer_key).await.unwrap().is_none());
    db.close().await.unwrap();
}

/// A lane never takes the other lane's work: a page whose only merge is
/// a large one is left to the large lane, pointer and all, and the small
/// lane idles until the pointer changes. A small merge then keeps every
/// larger split in place, and the pointer while they still need a merge,
/// so the large lane, merging them meanwhile, loses neither its inputs
/// nor its turn.
#[tokio::test]
async fn a_lane_leaves_the_other_lanes_work_and_its_pointer() {
    let store: Arc<dyn ObjectStore> = Arc::new(slatedb::object_store::memory::InMemory::new());
    let db = Db::builder("substring-compaction-lanes", Arc::clone(&store))
        .build()
        .await
        .unwrap();
    let active = ActivePage::new(&db).await;
    let gates = index_lifecycle::IndexScopeGates::default();
    let limits = crate::config::SearchIndexBackfillLimits::default().text_compaction();
    let lanes = CompactorLanes::default();
    let small_turn = || {
        compact_once(
            &db,
            &gates,
            &store,
            "db",
            limits,
            CompactionLane::Small,
            &lanes,
        )
    };
    // Eight splits of the tier above the bottom, never uploaded: only the
    // large lane would read them.
    let mib = 1024 * 1024;
    let large = (10..18)
        .map(|seed| sized_split(seed, 5 * mib))
        .collect::<Vec<_>>();
    let first = active.upload(&db, &store, 0..4).await;
    let mut entries = large.clone();
    entries.insert(3, first);
    active.publish(&db, entries.clone(), 4).await;
    let pointer = db.get(&active.pointer_key).await.unwrap();

    assert!(may_compact(&db, CompactionLane::Small, &lanes)
        .await
        .unwrap());
    assert!(!small_turn().await.unwrap());
    assert_eq!(db.get(&active.pointer_key).await.unwrap(), pointer);
    assert_eq!(active.page(&db).await, entries);
    assert!(!may_compact(&db, CompactionLane::Small, &lanes)
        .await
        .unwrap());
    assert!(may_compact(&db, CompactionLane::Large, &lanes)
        .await
        .unwrap());

    // Publications bring the bottom tier to eight splits and re-arm the
    // pointer.
    for start in (4..32).step_by(4) {
        entries.push(active.upload(&db, &store, start..start + 4).await);
    }
    active.publish(&db, entries.clone(), 5).await;
    assert!(may_compact(&db, CompactionLane::Small, &lanes)
        .await
        .unwrap());
    assert!(small_turn().await.unwrap());

    let page = active.page(&db).await;
    assert_eq!(page.len(), large.len() + 1);
    assert_eq!(page[..3], large[..3]);
    assert!(
        !large.contains(&page[3]),
        "the output takes the first input's place"
    );
    assert_eq!(page[4..], large[3..]);
    let root =
        index_values::decode_manifest_root(&db.get(&active.root_key).await.unwrap().unwrap())
            .unwrap();
    assert_eq!(root.split_count(), 9);
    assert_eq!(root.revision().get(), 6);
    let Some(index_lifecycle::IndexV2MetadataValue::TextCompactionPointer(pointer)) = db
        .get(&active.pointer_key)
        .await
        .unwrap()
        .map(|value| index_values::decode_metadata_value(&value).unwrap())
    else {
        panic!("the pointer stays while the large splits need a merge");
    };
    assert_eq!(pointer.revision, root.revision());
    // Nothing is left for the small lane.
    assert!(!small_turn().await.unwrap());
    assert_eq!(active.page(&db).await, page);
    db.close().await.unwrap();
}

#[test]
fn replacement_keeps_unselected_entries_and_places_the_output_first() {
    let entries = [split(1), split(2), split(3), split(4)];
    assert_eq!(
        replaced_entries(&entries, &[split(2), split(4)], Some(split(9))),
        Some(vec![split(1), split(9), split(3)])
    );
    assert_eq!(
        replaced_entries(&entries, &[split(2), split(4)], None),
        Some(vec![split(1), split(3)])
    );
    // Every entry merged away, nothing live: one placeholder remains.
    assert_eq!(
        replaced_entries(&entries, &entries, None),
        Some(vec![split(1)])
    );
    // An input gone from the page aborts the replacement.
    assert_eq!(
        replaced_entries(&entries, &[split(2), split(7)], Some(split(9))),
        None
    );
}
