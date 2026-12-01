//! Size-targeted compaction of an Active substring manifest page.
//!
//! Selection, download, merge and upload run without the generation's
//! publication permit; the permit is taken only to commit. That is sound
//! because the publisher only appends splits and writes entity state, and
//! the merges of a page that run at once, one per lane, never share an
//! input: each lane merges its own size tiers. The commit re-reads the
//! record, root and page and replaces its inputs only when every one is
//! still on the page, keeping every other entry, and returns once applied,
//! before its WAL upload.
//!
//! Entity state is read at a snapshot and not observed by the commit: a
//! document that a later publication supersedes or retires stays in the
//! output as a stale version, which a query verifies away and the next
//! compaction prunes. Every live version at the snapshot is kept.

use super::*;

use crate::index_lifecycle::text::substring;

/// Compacts the page `target` names in `lane`, or consumes its pointer when
/// the generation is not Active or the page needs no merge in either lane.
/// Returns false, touching nothing, when only the other lane has work there.
#[allow(
    clippy::too_many_arguments,
    reason = "a turn's storage services, its lane and the parsed pointer"
)]
pub(super) async fn compact_page(
    db: &Db,
    scope_gates: &index_lifecycle::IndexScopeGates,
    object_store: &Arc<dyn ObjectStore>,
    db_path: &str,
    max_manifest_bytes: std::num::NonZeroU64,
    lane: CompactionLane,
    (pointer_key, pointer_value): (Bytes, Bytes),
    target: index_keys::TextCompactionTarget,
) -> Result<bool> {
    let root_typed = index_keys::TextManifestRootKey {
        index_id: target.index_id(),
        generation: target.generation(),
        partition: target.partition(),
    };
    let record_key = scoped_key(
        target.scope(),
        index_keys::ScopedKey::index_record(target.identity().clone()),
    );
    let root_key = scoped_key(
        target.scope(),
        index_keys::ScopedKey::TextManifestRoot(root_typed),
    );
    let page_key = scoped_key(
        target.scope(),
        index_keys::ScopedKey::TextManifestPage(index_keys::TextManifestPageKey {
            root: root_typed,
            page: target.page(),
        }),
    );

    let snapshot = db.begin(IsolationLevel::Snapshot).await?;
    let Some(record_bytes) = snapshot.get(&record_key).await? else {
        drop(snapshot);
        consume_pointer(db, scope_gates, &target, &pointer_key, &pointer_value).await?;
        return Ok(true);
    };
    let record = index_values::decode_index_record(&record_bytes)?;
    let Some(definition) = active_definition(&record, &target)? else {
        drop(snapshot);
        consume_pointer(db, scope_gates, &target, &pointer_key, &pointer_value).await?;
        return Ok(true);
    };
    let (Some(root_bytes), Some(page_bytes)) = (
        snapshot.get(&root_key).await?,
        snapshot.get(&page_key).await?,
    ) else {
        drop(snapshot);
        consume_pointer(db, scope_gates, &target, &pointer_key, &pointer_value).await?;
        return Ok(true);
    };
    drop(snapshot);
    let (root, page) = decode_owned_page(&root_bytes, &page_bytes, &target)?;
    let Some(selected) = substring::select_compaction_inputs(page.entries(), lane) else {
        if CompactionLane::ALL
            .into_iter()
            .any(|lane| substring::select_compaction_inputs(page.entries(), lane).is_some())
        {
            return Ok(false);
        }
        consume_pointer(db, scope_gates, &target, &pointer_key, &pointer_value).await?;
        return Ok(true);
    };
    let inputs = selected
        .iter()
        .map(|index| page.entries()[*index])
        .collect::<Vec<_>>();
    let started = std::time::Instant::now();

    let prepared = crate::search::text::compaction::prepare_text_build_compaction(
        object_store,
        db_path,
        crate::search::text::compaction::SplitSchema::Substring(definition.scheme()),
        &inputs
            .iter()
            .copied()
            .map(runtime_split)
            .collect::<Vec<_>>(),
        work::SplitPruning::Unavailable,
        substring::compaction_limits(max_manifest_bytes),
    )
    .await
    .map_err(compaction_error)?;
    let prepared_at = started.elapsed();
    let live_versions = resolve_live_versions(
        db,
        &target,
        root_typed,
        definition.element_kind(),
        root.partition(),
        prepared.document_versions(),
    )
    .await?;
    let resolved_at = started.elapsed();
    let output = match prepared
        .finish(live_versions)
        .await
        .map_err(compaction_error)?
    {
        Some(unpublished) => {
            let (payload, runtime_ref, pruning) = unpublished.into_parts();
            let uploaded =
                crate::search::text::upload_blob(object_store, db_path, &payload).await?;
            if uploaded != runtime_ref.blob {
                return Err(corruption(
                    "Active substring compaction upload disagrees with prepared content",
                ));
            }
            Some(
                work::SplitRef::try_new(
                    work::BlobRef::new(uploaded.sha256, uploaded.size_bytes),
                    runtime_ref.footer_offset,
                    runtime_ref.footer_len,
                    runtime_ref.hotcache_len,
                    runtime_ref.total_size_bytes,
                    pruning,
                )
                .map_err(|error| corruption(error.to_string()))?,
            )
        }
        None => None,
    };
    let built_at = started.elapsed();

    // Compaction rewrites the rows publication appends to, so its commit
    // holds the generation's publication permit.
    let _ownership = scope_gates
        .publication_permit(index_lifecycle::queue::QueueTarget::new(
            target.scope(),
            target.index_id(),
            target.generation(),
        ))
        .await;
    let transaction = db.begin(IsolationLevel::SerializableSnapshot).await?;
    // A record that changed (dropped, rebuilt, or retired) abandons the
    // merge; the next turn consumes the pointer of a generation that is no
    // longer Active, and writes none of its rows.
    if transaction.get(&record_key).await?.as_ref() != Some(&record_bytes) {
        return Ok(true);
    }
    let (Some(root_bytes), Some(page_bytes)) = (
        transaction.get(&root_key).await?,
        transaction.get(&page_key).await?,
    ) else {
        return Err(corruption(
            "Active substring compaction lost the root or page of an unchanged record",
        ));
    };
    let (root, page) = decode_owned_page(&root_bytes, &page_bytes, &target)?;
    let Some(entries) = replaced_entries(page.entries(), &inputs, output) else {
        // An input left the page since selection: retry from a fresh read.
        return Ok(true);
    };
    let split_count = root
        .split_count()
        .checked_sub(u64::try_from(page.entries().len()).unwrap_or(u64::MAX))
        .and_then(|count| count.checked_add(u64::try_from(entries.len()).ok()?))
        .ok_or_else(|| corruption("Active substring compaction split count overflowed"))?;
    let revision = root
        .revision()
        .checked_next()
        .map_err(|error| corruption(error.to_string()))?;
    let next_root = work::TextManifestRootValue::try_new(
        target.index_id(),
        target.generation(),
        root.partition().clone(),
        revision,
        root.page_count(),
        split_count,
    )
    .map_err(|error| corruption(error.to_string()))?;
    let more = CompactionLane::ALL
        .into_iter()
        .any(|lane| substring::select_compaction_inputs(&entries, lane).is_some());
    let next_page = work::TextManifestPageValue::try_new(
        target.index_id(),
        target.generation(),
        root.partition().clone(),
        target.page(),
        entries,
    )
    .map_err(|error| corruption(error.to_string()))?;
    let page_value = index_values::encode_manifest_page(&next_page);
    if u64::try_from(page_value.len()).unwrap_or(u64::MAX) > max_manifest_bytes.get() {
        return Err(corruption(
            "Active substring compaction replacement exceeds the manifest page limit",
        ));
    }
    Mutation::put(
        &transaction,
        root_key,
        index_values::encode_manifest_root(&next_root),
    )?;
    Mutation::put(&transaction, page_key, page_value)?;
    // The pointer stays while the page still needs merges in either lane;
    // the publisher writes the pointer of the page it appends to.
    if more {
        Mutation::put(
            &transaction,
            &pointer_key,
            index_values::encode_metadata_value(
                &index_lifecycle::IndexV2MetadataValue::TextCompactionPointer(
                    index_lifecycle::TextCompactionPointerValue { revision },
                ),
            ),
        )?;
    } else {
        transaction.delete(&pointer_key)?;
    }
    // Applied, not durable: the commit releases the publication permit
    // without waiting for its WAL upload. A crash before that upload loses it
    // whole, with every later commit, and leaves the inputs and the pointer
    // as they were, so the merge is redone; only its output blob is left
    // unreferenced, as after any abandoned merge.
    transaction
        .commit_with_options(&crate::transaction::CommitDurability::Applied.write_options())
        .await?;
    tracing::debug!(
        index_id = target.index_id().get(),
        ?lane,
        inputs = inputs.len(),
        input_bytes = inputs.iter().map(|split| split.total_size()).sum::<u64>(),
        output_bytes = output.map_or(0, |split| split.total_size()),
        splits = split_count,
        prepare_ms = prepared_at.as_millis(),
        live_versions_ms = (resolved_at - prepared_at).as_millis(),
        merge_and_upload_ms = (built_at - resolved_at).as_millis(),
        commit_ms = (started.elapsed() - built_at).as_millis(),
        "substring compaction committed"
    );
    Ok(true)
}

/// Deletes the pointer, unless a later epoch re-armed it, under the
/// generation's publication permit.
///
/// Every publication epoch writes the pointer in its own transaction, so a
/// delete committing while an epoch runs aborts that epoch, wasting its
/// build and upload. Without the permit, the turns that find nothing to
/// merge, the common case between merges, aborted over a quarter of the
/// epochs of a bulk load.
async fn consume_pointer(
    db: &Db,
    scope_gates: &index_lifecycle::IndexScopeGates,
    target: &index_keys::TextCompactionTarget,
    pointer_key: &[u8],
    pointer_value: &[u8],
) -> Result<()> {
    let _ownership = scope_gates
        .publication_permit(index_lifecycle::queue::QueueTarget::new(
            target.scope(),
            target.index_id(),
            target.generation(),
        ))
        .await;
    delete_exact_pointer(db, pointer_key, pointer_value).await
}

/// Returns the substring definition of a record whose Active generation the
/// pointer names, or `None` when the generation is no longer Active.
fn active_definition(
    record: &index_lifecycle::IndexRecordV2,
    target: &index_keys::TextCompactionTarget,
) -> Result<Option<index_lifecycle::ValidatedSubstringIndexDefinition>> {
    if record.identity() != target.identity() {
        return Err(corruption(
            "substring compaction record key/value identity mismatch",
        ));
    }
    let index_lifecycle::IndexStateV2::Active { physical, .. } = record.state() else {
        return Ok(None);
    };
    let index_lifecycle::PhysicalGeneration::Text { generation } = physical else {
        return Err(corruption(
            "substring compaction pointer resolves to another physical family",
        ));
    };
    let index_lifecycle::ValidatedDynamicIndexDefinition::Substring(definition) =
        record.definition()
    else {
        return Err(corruption(
            "substring compaction pointer resolves to another definition family",
        ));
    };
    Ok(
        (record.index_id() == target.index_id() && *generation == target.generation())
            .then(|| definition.clone()),
    )
}

/// Decodes a root and the page the pointer names, both owned by its
/// generation and unpartitioned.
fn decode_owned_page(
    root_bytes: &[u8],
    page_bytes: &[u8],
    target: &index_keys::TextCompactionTarget,
) -> Result<(work::TextManifestRootValue, work::TextManifestPageValue)> {
    let root = index_values::decode_manifest_root(root_bytes)?;
    let page = index_values::decode_manifest_page(page_bytes)?;
    if root.index_id() != target.index_id()
        || root.generation() != target.generation()
        || root.partition() != &work::TextPartition::Unpartitioned
        || root.partition().fingerprint() != target.partition()
        || target.page() >= root.page_count()
        || page.index_id() != target.index_id()
        || page.generation() != target.generation()
        || page.partition() != root.partition()
        || page.page() != target.page()
    {
        return Err(corruption(
            "Active substring compaction root or page ownership mismatch",
        ));
    }
    Ok((root, page))
}

/// Resolves the live version of every entity in the selected splits from a
/// snapshot. A document without entity state is corruption: every document
/// a substring split holds was staged with its state.
async fn resolve_live_versions(
    db: &Db,
    target: &index_keys::TextCompactionTarget,
    root_typed: index_keys::TextManifestRootKey,
    element_kind: index_lifecycle::IndexElementKind,
    partition: &work::TextPartition,
    document_versions: &[(u64, u64)],
) -> Result<HashMap<u64, u64>> {
    let entity_ids = document_versions
        .iter()
        .map(|(entity_id, _)| *entity_id)
        .collect::<BTreeSet<_>>()
        .into_iter()
        .collect::<Vec<_>>();
    let snapshot = db.begin(IsolationLevel::Snapshot).await?;
    let mut live_versions = HashMap::new();
    for entity_ids in entity_ids.chunks(STATE_BATCH_SIZE) {
        let keys = entity_ids
            .iter()
            .map(|entity_id| {
                scoped_key(
                    target.scope(),
                    index_keys::ScopedKey::TextEntityState(index_keys::TextEntityStateKey {
                        root: root_typed,
                        entity: index_keys::IndexEntity {
                            kind: element_kind,
                            id: index_lifecycle::IndexEntityId::new(*entity_id),
                        },
                    }),
                )
            })
            .collect::<Vec<_>>();
        for (entity_id, value) in entity_ids.iter().zip(snapshot.multi_get(&keys).await?) {
            let Some(value) = value else {
                return Err(corruption(
                    "Active substring compaction document has no entity state",
                ));
            };
            let state = index_values::decode_text_entity_state(&value)?;
            if state.index_id != target.index_id()
                || state.generation != target.generation()
                || state.partition != *partition
                || state.entity_kind != element_kind
                || state.entity_id.get() != *entity_id
            {
                return Err(corruption(
                    "Active substring compaction state ownership mismatch",
                ));
            }
            if state.live {
                live_versions.insert(*entity_id, state.logical_version.get());
            }
        }
    }
    Ok(live_versions)
}

/// Replaces `inputs` on a page with `output`, placed where the first input
/// was, or returns `None` when an input is no longer on the page.
///
/// A page is never empty: when every entry was an input and nothing is
/// left to keep, the first input stays as a placeholder (its documents are
/// stale and verified away).
fn replaced_entries(
    entries: &[work::SplitRef],
    inputs: &[work::SplitRef],
    output: Option<work::SplitRef>,
) -> Option<Vec<work::SplitRef>> {
    let positions = inputs
        .iter()
        .map(|input| entries.iter().position(|entry| entry == input))
        .collect::<Option<BTreeSet<_>>>()?;
    if positions.len() != inputs.len() {
        return None;
    }
    let first = *positions.first()?;
    let mut replaced = entries
        .iter()
        .enumerate()
        .flat_map(|(index, entry)| {
            let kept = (!positions.contains(&index)).then_some(*entry);
            let inserted = (index == first).then_some(output).flatten();
            inserted.into_iter().chain(kept)
        })
        .collect::<Vec<_>>();
    if replaced.is_empty() {
        replaced.push(entries[first]);
    }
    Some(replaced)
}

#[cfg(test)]
mod tests {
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
}
