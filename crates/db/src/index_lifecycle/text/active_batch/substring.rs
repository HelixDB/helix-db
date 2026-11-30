//! Transaction-epoch batching for Active substring generations.
//!
//! A queued substring operation names only its entity (stored format S7),
//! so publication reads each entity's record again, at its own publication
//! transaction's snapshot and without a conflict dependency
//! ([`read_records`]). That snapshot is at or after the commit of every
//! operation the epoch acknowledges, so it never indexes a state older than
//! one it acknowledges; a later write queues a new operation, which stays
//! pending. Reading at an older snapshot could lose an update, and the
//! caller's transaction is the only snapshot this module reads graph rows at.
//!
//! The previous indexed state is the entity's kind-`0x0C` live flag in the
//! one unpartitioned root; no statistics row is read or written.

use std::borrow::Cow;
use std::num::NonZeroUsize;

use super::*;
use crate::index_lifecycle::text::substring;

/// One substring epoch prepared from the publication transaction's snapshot.
pub(crate) struct PreparedSubstringEpoch {
    writes: Vec<PreparedRow>,
    uploads: Vec<substring::BuiltSplit>,
}

impl PreparedSubstringEpoch {
    /// Moves the immutable split payloads out, in append order.
    pub(crate) fn take_uploads(&mut self) -> Vec<(Bytes, work::SplitRef)> {
        std::mem::take(&mut self.uploads)
            .into_iter()
            .map(|built| (built.payload, built.split))
            .collect()
    }
}

/// The graph-property keys of `entities`, in order.
fn record_keys(scope: DataScope, entities: &[index_keys::IndexEntity]) -> Vec<Bytes> {
    entities
        .iter()
        .map(|entity| {
            let kind = match entity.kind {
                index_lifecycle::IndexElementKind::Node => index_keys::DataKeyKind::NodeProperty(
                    index_keys::NodePropertyKey::new(entity.id.get()),
                ),
                index_lifecycle::IndexElementKind::Edge => {
                    index_keys::DataKeyKind::EdgePropertyById(index_keys::EdgePropertyByIdKey::new(
                        entity.id.get(),
                    ))
                }
            };
            index_keys::DataKey::Data { scope, kind }.to_bytes()
        })
        .collect()
}

/// Reads the records of `entities` at `transaction`'s own snapshot, adding
/// no conflict dependency: a write after the snapshot queues an operation
/// of its own, so it cannot invalidate this epoch's documents.
pub(crate) async fn read_records(
    transaction: &DbTransaction,
    scope: DataScope,
    entities: &[index_keys::IndexEntity],
) -> Result<Vec<Option<Bytes>>> {
    let keys = record_keys(scope, entities);
    Ok(Mutation::read_without_dependency(transaction, &keys).await?)
}

/// Prepares one bounded publication epoch of substring operations.
///
/// `records` holds each collapsed entity with its record as
/// [`read_records`] read it. Each entity's current document replaces its
/// indexed one: a record that projects to text is staged live at the
/// epoch's logical version and built into the epoch's splits, and an entity
/// that was live and no longer projects to text is retired. Nothing is
/// written for an entity that was not live and still projects to nothing,
/// or when no entity changes. The epoch's output admission counts
/// `acknowledgement`, the queue writes the same transaction stages.
pub(crate) async fn prepare_queued_substring_epoch(
    transaction: &DbTransaction,
    handle: &index_lifecycle::ActiveIndexHandle,
    records: Vec<(index_keys::IndexEntity, Option<Bytes>)>,
    limits: ActiveTextMutationLimits,
    acknowledgement: index_lifecycle::queue::storage::AcknowledgementOutput,
) -> Result<PreparedSubstringEpoch> {
    let Some(definition) = handle.substring_definition() else {
        return Err(corruption(
            "queued substring publication received another family handle",
        ));
    };
    let mut scratch = crate::encoding::property::view::Scratch::new();
    let documents = records
        .into_iter()
        .map(|(entity, record)| {
            if entity.kind != definition.element_kind() {
                return Err(corruption(
                    "queued substring operation names another element kind",
                ));
            }
            let Some(record) = record else {
                return Ok((entity, None));
            };
            let properties = substring::decode_source(definition, &record, &mut scratch)?;
            let text = substring::project(definition, &properties).map(Cow::into_owned);
            text.as_deref().map(substring::admit_document).transpose()?;
            Ok((entity, text))
        })
        .collect::<Result<Vec<_>>>()?;

    // Every row this epoch decides from is read through the transaction:
    // the record row, the root, every state and the last page are
    // conflict-tracked.
    index_lifecycle::repository::revalidate_active_handle_row(transaction, handle).await?;
    let key = DestinationKey {
        scope: handle.scope(),
        index_id: handle.index_id(),
        generation: handle.generation(),
        partition: work::TextPartition::Unpartitioned,
    };
    let root_typed = index_keys::TextManifestRootKey {
        index_id: key.index_id,
        generation: key.generation,
        partition: key.partition.fingerprint(),
    };
    let root_key = scoped_key(
        key.scope,
        index_keys::ScopedKey::TextManifestRoot(root_typed),
    );
    let state_keys = documents
        .iter()
        .map(|(entity, _)| {
            scoped_key(
                key.scope,
                index_keys::ScopedKey::TextEntityState(index_keys::TextEntityStateKey {
                    root: root_typed,
                    entity: *entity,
                }),
            )
        })
        .collect::<Vec<_>>();
    let (root_bytes, states) = futures::try_join!(
        transaction.get(&root_key),
        transaction.multi_get(&state_keys)
    )?;
    let root = match &root_bytes {
        Some(bytes) => index_values::decode_manifest_root(bytes)?,
        None => {
            return Err(corruption(
                "Active substring generation has no manifest root",
            ))
        }
    };
    if root.index_id() != key.index_id
        || root.generation() != key.generation
        || root.partition() != &key.partition
    {
        return Err(corruption(
            "Active substring root key/value ownership mismatch",
        ));
    }
    let next_revision = root
        .revision()
        .checked_next()
        .map_err(|_| corruption("Active substring manifest revision is exhausted"))?;
    let logical_version = index_lifecycle::TextLogicalVersion::new(next_revision.get())
        .expect("a non-zero manifest revision forms a logical version");

    let mut live = Vec::new();
    let mut state_writes = Vec::new();
    let mut retired = false;
    for (((entity, text), state_key), state_bytes) in
        documents.into_iter().zip(state_keys).zip(states)
    {
        validate_existing_state(
            state_bytes.as_deref(),
            &key,
            entity,
            root.revision().get(),
            false,
        )?;
        let was_live = state_bytes
            .as_deref()
            .map(index_values::decode_text_entity_state)
            .transpose()?
            .is_some_and(|state| state.live);
        match text {
            Some(text) => {
                state_writes.push(PreparedRow {
                    key: state_key,
                    value: encode_state(&key, entity, logical_version, true),
                });
                live.push(crate::search::text::TextDocumentInput {
                    entity_id: entity.id.get(),
                    logical_version: logical_version.get(),
                    text,
                });
            }
            None if was_live => {
                retired = true;
                state_writes.push(PreparedRow {
                    key: state_key,
                    value: encode_state(&key, entity, logical_version, false),
                });
            }
            None => {}
        }
    }
    if state_writes.is_empty() {
        return Ok(PreparedSubstringEpoch {
            writes: Vec::new(),
            uploads: Vec::new(),
        });
    }
    if retired && root.page_count() == 0 {
        return Err(corruption(
            "Active substring retirement found an empty manifest",
        ));
    }

    let sub_splits = substring::publisher_sub_splits(live.len());
    let uploads = substring::build_splits(definition.scheme(), live, sub_splits).await?;
    uploads
        .iter()
        .map(|built| built.split.blob().size())
        .find(|size| *size > limits.max_split_bytes().get())
        .map_or(Ok(()), |observed| {
            Err(HelixDbError::ActiveTextMutationLimitExceeded {
                resource: crate::error::ActiveTextMutationResource::SplitBytes,
                observed,
                limit: limits.max_split_bytes().get(),
            })
        })?;
    let (next_root, page_write, pointer_page) = append_splits(
        transaction,
        &key,
        root_typed,
        &root,
        &uploads.iter().map(|built| built.split).collect::<Vec<_>>(),
        next_revision,
        limits,
    )
    .await?;
    let pointer_key = ManagedIndexKey::Global {
        kind: index_keys::GlobalKey::TextCompactionPointer(
            index_keys::TextCompactionTarget::try_new(
                key.scope,
                handle.identity().clone(),
                key.index_id,
                key.generation,
                key.partition.fingerprint(),
                pointer_page,
            )?,
        ),
    }
    .to_bytes();
    let mut writes = state_writes;
    writes.push(PreparedRow {
        key: root_key,
        value: index_values::encode_manifest_root(&next_root),
    });
    writes.extend(page_write);
    // The compactor takes the page from here; it decides from the page
    // itself whether a merge is due.
    writes.push(PreparedRow {
        key: pointer_key,
        value: index_values::encode_metadata_value(
            &index_lifecycle::IndexV2MetadataValue::TextCompactionPointer(
                index_lifecycle::TextCompactionPointerValue {
                    revision: next_revision,
                },
            ),
        ),
    });
    writes.sort_by(|left, right| left.key.cmp(&right.key));

    let output_operations = u64::try_from(writes.len())
        .unwrap_or(u64::MAX)
        .saturating_add(acknowledgement.operations);
    let output_bytes = writes.iter().fold(acknowledgement.bytes, |total, write| {
        total
            .saturating_add(u64::try_from(write.key.len()).unwrap_or(u64::MAX))
            .saturating_add(u64::try_from(write.value.len()).unwrap_or(u64::MAX))
    });
    let exceeded = [
        (
            crate::error::ActiveTextMutationResource::OutputOperations,
            output_operations,
            limits.max_output_operations().get(),
        ),
        (
            crate::error::ActiveTextMutationResource::OutputBytes,
            output_bytes,
            limits.max_output_bytes().get(),
        ),
    ]
    .into_iter()
    .find(|(_, observed, limit)| observed > limit);
    exceeded.map_or(Ok(()), |(resource, observed, limit)| {
        Err(HelixDbError::ActiveTextMutationLimitExceeded {
            resource,
            observed,
            limit,
        })
    })?;
    Ok(PreparedSubstringEpoch { writes, uploads })
}

/// Appends `splits` to the unpartitioned manifest: all into its last page
/// when they fit, else all into one new page. Returns the next root, the
/// page write and the page that received them.
///
/// One epoch opens at most one page, so the root revision, which advances
/// once per epoch, stays above the page count.
async fn append_splits(
    transaction: &DbTransaction,
    key: &DestinationKey,
    root_typed: index_keys::TextManifestRootKey,
    root: &work::TextManifestRootValue,
    splits: &[work::SplitRef],
    next_revision: index_lifecycle::TextManifestRevision,
    limits: ActiveTextMutationLimits,
) -> Result<(work::TextManifestRootValue, Option<PreparedRow>, u32)> {
    let page_key = |page| {
        scoped_key(
            key.scope,
            index_keys::ScopedKey::TextManifestPage(index_keys::TextManifestPageKey {
                root: root_typed,
                page,
            }),
        )
    };
    let added = u64::try_from(splits.len()).unwrap_or(u64::MAX);
    if splits.is_empty() {
        // A retirement-only epoch republishes the root at its next revision.
        let next_root = work::TextManifestRootValue::try_new(
            key.index_id,
            key.generation,
            key.partition.clone(),
            next_revision,
            root.page_count(),
            root.split_count(),
        )
        .map_err(|error| corruption(format!("retirement-only root is invalid: {error}")))?;
        return Ok((next_root, None, root.page_count().saturating_sub(1)));
    }
    let fits = |page: &work::TextManifestPageValue| {
        u64::try_from(index_values::encode_manifest_page(page).len()).unwrap_or(u64::MAX)
            <= limits.max_manifest_page_bytes().get()
    };
    if let Some(last) = root.page_count().checked_sub(1) {
        let Some(bytes) = transaction.get(page_key(last)).await? else {
            return Err(corruption(
                "Active substring manifest is missing its last contiguous page",
            ));
        };
        let page = index_values::decode_manifest_page(&bytes)?;
        if page.index_id() != key.index_id
            || page.generation() != key.generation
            || page.partition() != &key.partition
            || page.page() != last
        {
            return Err(corruption(
                "Active substring page key/value ownership mismatch",
            ));
        }
        let entries = page.entries().len().saturating_add(splits.len());
        let appended = (entries <= work::TextManifestPageValue::MAX_ENTRIES)
            .then(|| {
                work::TextManifestPageValue::try_new(
                    key.index_id,
                    key.generation,
                    key.partition.clone(),
                    last,
                    page.entries().iter().chain(splits).copied().collect(),
                )
            })
            .transpose()
            .map_err(|error| corruption(format!("Active substring page is invalid: {error}")))?
            .filter(fits);
        if let Some(appended) = appended {
            let next_root = work::TextManifestRootValue::try_new(
                key.index_id,
                key.generation,
                key.partition.clone(),
                next_revision,
                root.page_count(),
                root.split_count().saturating_add(added),
            )
            .map_err(|error| corruption(format!("Active substring root is invalid: {error}")))?;
            return Ok((
                next_root,
                Some(PreparedRow {
                    key: page_key(last),
                    value: index_values::encode_manifest_page(&appended),
                }),
                last,
            ));
        }
    }
    let number = root.page_count();
    if transaction.get(page_key(number)).await?.is_some() {
        return Err(corruption(
            "Active substring next contiguous manifest page is occupied",
        ));
    }
    let page = work::TextManifestPageValue::try_new(
        key.index_id,
        key.generation,
        key.partition.clone(),
        number,
        splits.to_vec(),
    )
    .map_err(|error| corruption(format!("Active substring page is invalid: {error}")))?;
    if !fits(&page) {
        return Err(HelixDbError::ActiveTextMutationLimitExceeded {
            resource: crate::error::ActiveTextMutationResource::ManifestPageBytes,
            observed: u64::try_from(index_values::encode_manifest_page(&page).len())
                .unwrap_or(u64::MAX),
            limit: limits.max_manifest_page_bytes().get(),
        });
    }
    let next_root = root
        .append_page(
            number,
            std::num::NonZeroU32::new(u32::try_from(splits.len()).unwrap_or(u32::MAX))
                .expect("a non-empty split list forms a non-empty page"),
        )
        .map_err(|error| corruption(format!("Active substring root is full: {error}")))?;
    debug_assert_eq!(next_root.revision(), next_revision);
    Ok((
        next_root,
        Some(PreparedRow {
            key: page_key(number),
            value: index_values::encode_manifest_page(&page),
        }),
        number,
    ))
}

/// Stages the index-owned rows of a published substring epoch.
pub(crate) fn stage_substring_epoch(
    transaction: &DbTransaction,
    published: &super::super::active_publication::PublishedSubstringEpoch,
) -> Result<()> {
    let prepared = published.prepared();
    debug_assert!(prepared.uploads.is_empty());
    prepared.writes.iter().try_for_each(|write| {
        Mutation::put(transaction, &write.key, &write.value).map_err(Into::into)
    })
}

/// Admits the longest prefix of `records` whose bytes fit `max_input_bytes`,
/// and always the first record, so an epoch always makes progress.
pub(crate) fn admitted_prefix(records: &[Option<Bytes>], max_input_bytes: u64) -> NonZeroUsize {
    let mut total = 0_u64;
    let admitted = records
        .iter()
        .take_while(|record| {
            total = total.saturating_add(
                record
                    .as_ref()
                    .map_or(0, |record| u64::try_from(record.len()).unwrap_or(u64::MAX)),
            );
            total <= max_input_bytes
        })
        .count();
    NonZeroUsize::new(admitted.clamp(1, records.len().max(1))).expect("clamped to at least one")
}

#[cfg(test)]
mod tests {
    use super::*;

    /// Records are read at the publication transaction's own snapshot (N5)
    /// and add no conflict dependency: a write committed after the snapshot
    /// is invisible to the epoch and never aborts its commit; it queued an
    /// operation of its own, which a later epoch publishes.
    #[tokio::test]
    async fn records_are_read_at_the_publication_snapshot_without_a_dependency() {
        let db = slatedb::Db::open(
            "substring-publication-snapshot",
            std::sync::Arc::new(slatedb::object_store::memory::InMemory::new()),
        )
        .await
        .unwrap();
        let scope = DataScope::LegacyUnscoped;
        let entities = [7, 8].map(|id| index_keys::IndexEntity {
            kind: index_lifecycle::IndexElementKind::Node,
            id: index_lifecycle::IndexEntityId::new(id),
        });
        let keys = record_keys(scope, &entities);
        db.put(&keys[0], b"before").await.unwrap();
        let transaction = db
            .begin(slatedb::IsolationLevel::SerializableSnapshot)
            .await
            .unwrap();
        db.put(&keys[0], b"after").await.unwrap();
        db.put(&keys[1], b"created").await.unwrap();
        assert_eq!(
            read_records(&transaction, scope, &entities).await.unwrap(),
            vec![Some(Bytes::from_static(b"before")), None]
        );
        transaction.put(b"unrelated", b"row").unwrap();
        transaction
            .commit()
            .await
            .expect("an untracked record read never conflicts");
        db.close().await.unwrap();
    }

    #[test]
    fn admitted_prefixes_fit_the_input_budget_and_always_take_one_record() {
        let record = |len: usize| Some(Bytes::from(vec![0; len]));
        let records = [record(4), None, record(4), record(4)];
        assert_eq!(admitted_prefix(&records, 8).get(), 3);
        assert_eq!(admitted_prefix(&records, 100).get(), 4);
        assert_eq!(admitted_prefix(&records, 1).get(), 1);
        assert_eq!(admitted_prefix(&[record(10)], 1).get(), 1);
    }
}
