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

    let snapshot = db.begin(IsolationLevel::Snapshot)?;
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
    let transaction = db.begin(IsolationLevel::SerializableSnapshot)?;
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
    let snapshot = db.begin(IsolationLevel::Snapshot)?;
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
mod tests;
