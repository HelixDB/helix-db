//! Physical text search storage call contracts.

#[cfg(test)]
use std::cmp::Ordering;
#[cfg(test)]
use std::collections::BTreeMap;

use futures::StreamExt;

use super::generation::{ResolvedTextGenerationHandle, TextSearchAuthority};
use super::*;
use crate::search;
#[cfg(test)]
use crate::HelixStorage;
use slatedb::DbReadOps;

/// A checked V2 text root inseparably paired with its resolved generation.
///
/// Private fields prevent a root loaded under one Active generation from being
/// searched with another generation's canonical definition.
pub(super) struct ResolvedTextManifestRoot<'generation> {
    generation: &'generation ResolvedTextGenerationHandle,
    root: crate::index_lifecycle::text::serving::ValidatedActiveTextManifestRoot,
}

impl<'db> ExecutionContext<'db> {
    /// Loads one text manifest root only after managed ownership is resolved.
    ///
    /// The authority returns an absent normalized tenant partition without a
    /// physical read. A present root is point-loaded through the stable request
    /// view and cross-checked before any page, cache, or blob is accessed.
    pub(in crate::execution::interpreter::access::search) async fn load_text_manifest_root<
        'generation,
    >(
        &self,
        authority: TextSearchAuthority<&'generation ResolvedTextGenerationHandle>,
    ) -> Result<Option<ResolvedTextManifestRoot<'generation>>> {
        let generation = match authority {
            TextSearchAuthority::AbsentManagedPartition => return Ok(None),
            TextSearchAuthority::Managed(generation) => generation,
        };
        if let Some(active) = self.active_write_tx() {
            return load_text_root_in_view(&active.txn, generation).await;
        }
        if let Some(view) = self.request_read_view() {
            return load_text_root_in_view(view, generation).await;
        }
        outside_request_view!(
            relaxed: {
                match self.db.storage() {
                    HelixStorage::Reader(reader) => {
                        load_text_root_in_view(reader.as_ref(), generation).await
                    }
                    HelixStorage::Writer(writer) => {
                        load_text_root_in_view(writer.db(), generation).await
                    }
                }
            },
            closed: Err(HelixDbError::InvariantViolation(
                "text manifest root read escaped its request read view".to_string(),
            )),
        )
    }

    /// Loads bounded pages concurrently and searches their pruned splits.
    ///
    /// The page, split, and batched V2 candidate-state reads all use the same
    /// admitted request view. Query-level overfetch retains only live global
    /// candidates while opening and searching independent splits concurrently.
    ///
    /// Searches record one use of their splits per logical search through
    /// [`Self::search_text_manifest_with_statistics`]; tests call this to
    /// search a manifest once.
    #[cfg(test)]
    pub(in crate::execution::interpreter::access::search) async fn search_text_manifest_with_scope(
        &self,
        manifest: &ResolvedTextManifestRoot<'_>,
        query: &str,
        k: usize,
        scope: search::text::TextSearchScope,
    ) -> Result<Vec<search::text::TextSearchHit>> {
        self.search_text_manifest_with_statistics(
            manifest,
            query,
            k,
            scope,
            None,
            search::text::SplitDemand::Record,
        )
        .await
    }

    /// Searches persisted splits, optionally scoring with overlay-adjusted
    /// statistics instead of the persisted corpus statistics. `demand` says
    /// whether the search counts as a use of its splits.
    pub(in crate::execution::interpreter::access::search) async fn search_text_manifest_with_statistics(
        &self,
        manifest: &ResolvedTextManifestRoot<'_>,
        query: &str,
        k: usize,
        scope: search::text::TextSearchScope,
        statistics: Option<&crate::index_lifecycle::text::statistics::TextBm25Statistics>,
        demand: search::text::SplitDemand,
    ) -> Result<Vec<search::text::TextSearchHit>> {
        if let Some(active) = self.active_write_tx() {
            return search_text_manifest_in_view(
                self,
                &active.txn,
                manifest,
                query,
                k,
                scope,
                statistics,
                demand,
            )
            .await;
        }
        if let Some(view) = self.request_read_view() {
            return search_text_manifest_in_view(
                self, view, manifest, query, k, scope, statistics, demand,
            )
            .await;
        }
        outside_request_view!(
            relaxed: {
                match self.db.storage() {
                    HelixStorage::Reader(reader) => {
                        search_text_manifest_in_view(
                            self,
                            reader.as_ref(),
                            manifest,
                            query,
                            k,
                            scope,
                            statistics,
                            demand,
                        )
                        .await
                    }
                    HelixStorage::Writer(writer) => {
                        search_text_manifest_in_view(
                            self,
                            writer.db(),
                            manifest,
                            query,
                            k,
                            scope,
                            statistics,
                            demand,
                        )
                        .await
                    }
                }
            },
            closed: Err(HelixDbError::InvariantViolation(
                "text manifest search escaped its request read view".to_string(),
            )),
        )
    }
}

/// Point-loads one V2 root through the stable request view.
async fn load_text_root_in_view<'generation>(
    reader: &(impl DbReadOps + Sync),
    generation: &'generation ResolvedTextGenerationHandle,
) -> Result<Option<ResolvedTextManifestRoot<'generation>>> {
    let root = crate::index_lifecycle::text::serving::load_active_manifest_root(
        reader,
        generation.physical(),
        generation.partition(),
    )
    .await?;
    Ok(root.map(|root| ResolvedTextManifestRoot { generation, root }))
}

/// Searches a checked root through bounded page/blob/state batches.
#[allow(
    clippy::too_many_arguments,
    reason = "one manifest search binds its view, root, query, statistics, and split demand"
)]
async fn search_text_manifest_in_view(
    context: &ExecutionContext<'_>,
    reader: &(impl DbReadOps + Send + Sync),
    manifest: &ResolvedTextManifestRoot<'_>,
    query: &str,
    k: usize,
    scope: search::text::TextSearchScope,
    overlaid: Option<&crate::index_lifecycle::text::statistics::TextBm25Statistics>,
    demand: search::text::SplitDemand,
) -> Result<Vec<search::text::TextSearchHit>> {
    let generation = manifest.generation;
    let root = &manifest.root;
    let definition = generation.physical().definition();
    let statistics = match overlaid {
        Some(statistics) => statistics.clone(),
        None => match crate::index_lifecycle::text::statistics::load_query_statistics(
            reader,
            generation.physical().scope(),
            root.index_id(),
            root.generation(),
            root.partition(),
            definition.analyzer(),
            query,
        )
        .await?
        {
            crate::index_lifecycle::text::statistics::LoadedTextQueryStatistics::EmptyQuery => {
                return Ok(Vec::new());
            }
            crate::index_lifecycle::text::statistics::LoadedTextQueryStatistics::EmptyCorpus => {
                return Ok(Vec::new());
            }
            crate::index_lifecycle::text::statistics::LoadedTextQueryStatistics::Ready(
                statistics,
            ) => statistics,
        },
    };
    const PAGE_READ_CONCURRENCY: usize = 4;
    let loaded_pages = futures::stream::iter(0..root.page_count())
        .map(|page| async move {
            #[cfg(feature = "index-lifecycle-testing")]
            crate::index_lifecycle_testing::pause_text_search_before_manifest_page(page).await;
            crate::index_lifecycle::text::serving::load_active_manifest_page(reader, root, page)
                .await
        })
        .buffered(PAGE_READ_CONCURRENCY)
        .collect::<Vec<_>>()
        .await
        .into_iter()
        .collect::<Result<Vec<_>>>()?;
    let observed_splits = loaded_pages.iter().try_fold(0_u64, |total, entries| {
        total
            .checked_add(u64::try_from(entries.len()).map_err(|_| {
                HelixDbError::IndexCatalogCorruption(
                    "text manifest page split count exceeds u64".to_string(),
                )
            })?)
            .ok_or_else(|| {
                HelixDbError::IndexCatalogCorruption(
                    "text manifest observed split count overflowed".to_string(),
                )
            })
    })?;
    if observed_splits > root.split_count() {
        return Err(HelixDbError::IndexCatalogCorruption(
            "text manifest pages exceed their root split count".to_string(),
        ));
    }
    if observed_splits != root.split_count() {
        return Err(HelixDbError::IndexCatalogCorruption(
            "text manifest pages disagree with their root split count".to_string(),
        ));
    }
    let query_terms = search::text::analyze_text(definition.analyzer(), query).unique_terms;
    let splits = loaded_pages
        .into_iter()
        .flatten()
        .filter(|split| split.pruning().may_match_any(query_terms.iter()))
        .map(|split| search::text::TextSplitRef {
            blob: search::text::TextBlobRef {
                sha256: *split.blob().hash(),
                size_bytes: split.blob().size(),
            },
            footer_offset: split.footer_offset(),
            footer_len: split.footer_length(),
            hotcache_len: split.hot_cache_length(),
            total_size_bytes: split.total_size(),
        })
        .collect::<Vec<_>>();
    let Some(primary) = splits.first().cloned() else {
        return Ok(Vec::new());
    };
    let mut generation_manifest = search::text::TextIndexGenerationManifest::new_split(
        format!(
            "index-v2-text-{}-{}",
            root.index_id().get(),
            root.generation().get(),
        ),
        format!("{}", root.generation().get()),
        definition.analyzer(),
        definition.positions_enabled(),
        primary,
    );
    generation_manifest.splits = splits;
    search::text::search_manifest_with_v2_live_state_scoped_and_scope(
        reader,
        search::text::TextSearchRuntime::new(
            context.db.object_store(),
            context.db.path(),
            context.db.fts_cache(),
        ),
        root,
        &generation_manifest,
        &statistics,
        search::text::TextSearchRequest::new(query, k, scope).with_split_demand(demand),
    )
    .await
}

/// Merges one page's top hits while retaining at most the global top `k`.
#[cfg(test)]
fn retain_best_text_hits(
    retained: &mut Vec<search::text::TextSearchHit>,
    page_hits: Vec<search::text::TextSearchHit>,
    k: usize,
) -> Result<()> {
    let mut by_entity = BTreeMap::new();
    for hit in retained.drain(..).chain(page_hits) {
        if let Some(existing) = by_entity.insert(hit.entity_id, hit.clone())
            && existing.score.to_bits() != hit.score.to_bits()
        {
            return Err(HelixDbError::IndexCatalogCorruption(
                "duplicate live text versions have different cross-page BM25 score bits"
                    .to_string(),
            ));
        }
    }
    retained.extend(by_entity.into_values());
    retained.sort_by(|left, right| {
        right
            .score
            .partial_cmp(&left.score)
            .unwrap_or(Ordering::Equal)
            .then_with(|| left.entity_id.cmp(&right.entity_id))
    });
    retained.truncate(k);
    Ok(())
}

#[cfg(test)]
mod tests {
    use std::sync::Arc;

    use helix_planner::context::ParamBindings;
    use slatedb::object_store::memory::InMemory;

    use super::*;
    use crate::config::TextIndexDefinition;
    use crate::encoding::keys::scope::DataScope;
    use crate::encoding::v2::keys::ManagedIndexKey;
    use crate::encoding::v2::keys::{
        IndexEntity, ScopedKey, TextEntityStateKey, TextManifestPageKey, TextManifestRootKey,
    };
    use crate::encoding::v2::values::{
        encode_index_record, encode_manifest_page, encode_manifest_root, encode_text_entity_state,
    };
    use crate::index_lifecycle::work::{
        BlobRef, SplitRef, TextEntityStateValue, TextManifestPageValue, TextManifestRootValue,
        TextPartition,
    };
    use crate::index_lifecycle::{
        IndexEntityId, IndexGenerationId, IndexOperationId, IndexRecordV2, IndexRevision,
        IndexStateTransition, PhysicalGeneration, TextLogicalVersion, TextManifestRevision,
        ValidatedDynamicIndexDefinition, ValidatedTextIndexDefinition,
    };
    use crate::search::text::TextDocumentInput;

    #[test]
    fn paged_text_hit_merge_deduplicates_and_retains_global_top_k() {
        let mut retained = vec![
            search::text::TextSearchHit {
                entity_id: 1,
                score: 0.8,
            },
            search::text::TextSearchHit {
                entity_id: 2,
                score: 0.4,
            },
        ];
        retain_best_text_hits(
            &mut retained,
            vec![
                search::text::TextSearchHit {
                    entity_id: 1,
                    score: 0.8,
                },
                search::text::TextSearchHit {
                    entity_id: 3,
                    score: 0.7,
                },
            ],
            2,
        )
        .unwrap();

        assert_eq!(
            retained,
            vec![
                search::text::TextSearchHit {
                    entity_id: 1,
                    score: 0.8,
                },
                search::text::TextSearchHit {
                    entity_id: 3,
                    score: 0.7,
                },
            ]
        );
    }

    #[test]
    fn paged_text_hit_merge_rejects_divergent_duplicate_score_bits() {
        let mut retained = vec![search::text::TextSearchHit {
            entity_id: 1,
            score: 0.5,
        }];
        assert!(matches!(
            retain_best_text_hits(
                &mut retained,
                vec![search::text::TextSearchHit {
                    entity_id: 1,
                    score: 0.8,
                }],
                1,
            ),
            Err(HelixDbError::IndexCatalogCorruption(reason))
                if reason.contains("different cross-page BM25 score bits")
        ));
    }

    #[tokio::test]
    async fn absent_managed_text_partition_loads_no_root() {
        let object_store: Arc<dyn slatedb::object_store::ObjectStore> = Arc::new(InMemory::new());
        let database = HelixDB::open_with_object_store_for_tests(
            "search-storage-absent-managed-partition",
            object_store,
        )
        .await
        .unwrap();
        let context = ExecutionContext::new(&database, ParamBindings::default());

        assert!(context
            .load_text_manifest_root(TextSearchAuthority::AbsentManagedPartition)
            .await
            .unwrap()
            .is_none());
    }

    #[tokio::test]
    async fn managed_text_search_streams_v2_pages_and_filters_state() {
        let runtime = TextIndexDefinition::new_node("Document", "body").unwrap();
        let canonical = ValidatedTextIndexDefinition::try_from_runtime(&runtime).unwrap();
        let database_name = "search-storage-managed-text";
        let object_store: Arc<dyn slatedb::object_store::ObjectStore> = Arc::new(InMemory::new());
        let database = HelixDB::open_with_object_store_and_config(
            database_name,
            Arc::clone(&object_store),
            crate::DbConfig::new(),
        )
        .await
        .unwrap();
        let documents = [(7, "rust planner"), (9, "rust storage")];
        let mut splits = Vec::new();
        for (entity_id, text) in documents {
            let documents = [TextDocumentInput::new(entity_id, text)];
            let unpublished = search::text::build_documents_as_split(&runtime, &documents)
                .unwrap()
                .unwrap();
            let (payload, split, pruning) = unpublished.into_parts();
            let uploaded =
                search::text::upload_blob(database.object_store(), database.path(), &payload)
                    .await
                    .unwrap();
            assert_eq!(uploaded, split.blob);
            splits.push(
                SplitRef::try_new(
                    BlobRef::new(split.blob.sha256, split.blob.size_bytes),
                    split.footer_offset,
                    split.footer_len,
                    split.hotcache_len,
                    split.total_size_bytes,
                    pruning,
                )
                .unwrap(),
            );
        }

        let transaction = database
            .inner_db()
            .begin(slatedb::IsolationLevel::SerializableSnapshot)
            .unwrap();
        let index_id = crate::index_lifecycle::repository::allocate_index_id(&transaction)
            .await
            .unwrap();
        let generation = IndexGenerationId::initial();
        let active = IndexRecordV2::building(
            index_id,
            ValidatedDynamicIndexDefinition::Text(canonical),
            IndexRevision::initial(),
            PhysicalGeneration::Text { generation },
            IndexOperationId::new_v4(),
        )
        .unwrap()
        .transition(IndexStateTransition::Activate)
        .unwrap();
        transaction
            .put(
                ManagedIndexKey::Data {
                    scope: DataScope::LegacyUnscoped,
                    kind: ScopedKey::index_record(active.identity().clone()),
                }
                .to_bytes(),
                encode_index_record(&active),
            )
            .unwrap();
        let partition = TextPartition::Unpartitioned;
        let root = TextManifestRootKey {
            index_id,
            generation,
            partition: partition.fingerprint(),
        };
        transaction
            .put(
                ManagedIndexKey::Data {
                    scope: DataScope::LegacyUnscoped,
                    kind: ScopedKey::TextManifestRoot(root),
                }
                .to_bytes(),
                encode_manifest_root(
                    &TextManifestRootValue::try_new(
                        index_id,
                        generation,
                        partition.clone(),
                        TextManifestRevision::new(3).unwrap(),
                        2,
                        2,
                    )
                    .unwrap(),
                ),
            )
            .unwrap();
        for (page, split) in splits.iter().cloned().enumerate() {
            let page = u32::try_from(page).unwrap();
            transaction
                .put(
                    ManagedIndexKey::Data {
                        scope: DataScope::LegacyUnscoped,
                        kind: ScopedKey::TextManifestPage(TextManifestPageKey { root, page }),
                    }
                    .to_bytes(),
                    encode_manifest_page(
                        &TextManifestPageValue::try_new(
                            index_id,
                            generation,
                            partition.clone(),
                            page,
                            vec![split],
                        )
                        .unwrap(),
                    ),
                )
                .unwrap();
        }
        let mut statistics =
            crate::index_lifecycle::text::statistics::PreparedTextStatisticsBatch::default();
        for (entity_id, text) in documents {
            let entity = IndexEntity {
                kind: crate::index_lifecycle::IndexElementKind::Node,
                id: IndexEntityId::new(entity_id),
            };
            let contribution = crate::index_lifecycle::text::statistics::present_contribution(
                runtime.analyzer(),
                partition.clone(),
                text,
            )
            .unwrap();
            let transition =
                crate::index_lifecycle::text::statistics::prepare_source_scan_in_batch(
                    &transaction,
                    &statistics,
                    DataScope::LegacyUnscoped,
                    index_id,
                    generation,
                    entity,
                    contribution,
                )
                .await
                .unwrap()
                .unwrap();
            statistics.push(transition).unwrap();
            transaction
                .put(
                    ManagedIndexKey::Data {
                        scope: DataScope::LegacyUnscoped,
                        kind: ScopedKey::TextEntityState(TextEntityStateKey { root, entity }),
                    }
                    .to_bytes(),
                    encode_text_entity_state(&TextEntityStateValue {
                        index_id,
                        generation,
                        partition: partition.clone(),
                        entity_kind: entity.kind,
                        entity_id: entity.id,
                        logical_version: TextLogicalVersion::initial(),
                        live: true,
                    }),
                )
                .unwrap();
        }
        statistics.validate(&transaction).await.unwrap();
        statistics.stage_validated(&transaction).unwrap();
        transaction.commit().await.unwrap();
        database
            .refresh_runtime_catalog(DataScope::LegacyUnscoped)
            .await
            .unwrap();

        let context = ExecutionContext::new(&database, ParamBindings::default());
        let authority = context
            .managed_text_generation(&runtime, None)
            .await
            .unwrap();
        let TextSearchAuthority::Managed(generation_handle) = authority else {
            panic!("unpartitioned Active text generation must resolve");
        };
        let manifest = context
            .load_text_manifest_root(TextSearchAuthority::Managed(&generation_handle))
            .await
            .unwrap()
            .unwrap();
        let storage_hits = context
            .search_text_manifest_with_scope(
                &manifest,
                "storage",
                1,
                search::text::TextSearchScope::Unrestricted,
            )
            .await
            .unwrap();
        assert_eq!(
            storage_hits
                .iter()
                .map(|hit| hit.entity_id)
                .collect::<Vec<_>>(),
            [9]
        );
        assert!(storage_hits.iter().all(|hit| hit.score.is_finite()));

        let planner_hits = context
            .search_text_manifest_with_scope(
                &manifest,
                "planner",
                1,
                search::text::TextSearchScope::Unrestricted,
            )
            .await
            .unwrap();
        assert_eq!(
            planner_hits
                .iter()
                .map(|hit| hit.entity_id)
                .collect::<Vec<_>>(),
            [7]
        );
        assert!(planner_hits.iter().all(|hit| hit.score.is_finite()));

        database.inner_db().flush().await.unwrap();
        let reader = HelixDB::open_reader_with_object_store_and_config(
            database_name,
            object_store,
            crate::DbConfig::new(),
        )
        .await
        .unwrap();
        let reader_context = ExecutionContext::new(&reader, ParamBindings::default());
        let reader_generation = reader_context
            .managed_text_generation(&runtime, None)
            .await
            .unwrap();
        let TextSearchAuthority::Managed(reader_generation) = reader_generation else {
            panic!("reader resolves the unpartitioned Active text generation");
        };
        let reader_manifest = reader_context
            .load_text_manifest_root(TextSearchAuthority::Managed(&reader_generation))
            .await
            .unwrap()
            .unwrap();
        let reader_hits = reader_context
            .search_text_manifest_with_scope(
                &reader_manifest,
                "planner",
                1,
                search::text::TextSearchScope::Unrestricted,
            )
            .await
            .unwrap();
        assert_eq!(
            reader_hits
                .iter()
                .map(|hit| hit.entity_id)
                .collect::<Vec<_>>(),
            [7]
        );
        assert!(reader_hits.iter().all(|hit| hit.score.is_finite()));

        database
            .inner_db()
            .put(
                ManagedIndexKey::Data {
                    scope: DataScope::LegacyUnscoped,
                    kind: ScopedKey::TextEntityState(TextEntityStateKey {
                        root,
                        entity: IndexEntity {
                            kind: crate::index_lifecycle::IndexElementKind::Node,
                            id: IndexEntityId::new(9),
                        },
                    }),
                }
                .to_bytes(),
                encode_text_entity_state(&TextEntityStateValue {
                    index_id,
                    generation,
                    partition: partition.clone(),
                    entity_kind: crate::index_lifecycle::IndexElementKind::Node,
                    entity_id: IndexEntityId::new(9),
                    logical_version: TextLogicalVersion::initial(),
                    live: false,
                }),
            )
            .await
            .unwrap();

        let mut filtered = ExecutionContext::new(&database, ParamBindings::default());
        filtered.enable_request_write_scope().await.unwrap();
        let filtered_generation = filtered
            .managed_text_generation(&runtime, None)
            .await
            .unwrap();
        let TextSearchAuthority::Managed(filtered_generation) = filtered_generation else {
            panic!("unpartitioned Active text generation must remain available");
        };
        let filtered_manifest = filtered
            .load_text_manifest_root(TextSearchAuthority::Managed(&filtered_generation))
            .await
            .unwrap()
            .unwrap();
        assert!(filtered
            .search_text_manifest_with_scope(
                &filtered_manifest,
                "storage",
                1,
                search::text::TextSearchScope::Unrestricted,
            )
            .await
            .unwrap()
            .is_empty());

        let corrupt_manifest = database
            .inner_db()
            .begin(slatedb::IsolationLevel::SerializableSnapshot)
            .unwrap();
        corrupt_manifest
            .put(
                ManagedIndexKey::Data {
                    scope: DataScope::LegacyUnscoped,
                    kind: ScopedKey::TextManifestRoot(root),
                }
                .to_bytes(),
                encode_manifest_root(
                    &TextManifestRootValue::try_new(
                        index_id,
                        generation,
                        partition.clone(),
                        TextManifestRevision::new(3).unwrap(),
                        1,
                        1,
                    )
                    .unwrap(),
                ),
            )
            .unwrap();
        corrupt_manifest
            .put(
                ManagedIndexKey::Data {
                    scope: DataScope::LegacyUnscoped,
                    kind: ScopedKey::TextManifestPage(TextManifestPageKey { root, page: 0 }),
                }
                .to_bytes(),
                encode_manifest_page(
                    &TextManifestPageValue::try_new(index_id, generation, partition, 0, splits)
                        .unwrap(),
                ),
            )
            .unwrap();
        corrupt_manifest.commit().await.unwrap();

        let corrupt_context = ExecutionContext::new(&database, ParamBindings::default());
        let corrupt_authority = corrupt_context
            .managed_text_generation(&runtime, None)
            .await
            .unwrap();
        let corrupt_root = corrupt_context
            .load_text_manifest_root(corrupt_authority.as_ref())
            .await
            .unwrap()
            .unwrap();
        assert!(matches!(
            corrupt_context
                .search_text_manifest_with_scope(
                    &corrupt_root,
                    "storage",
                    1,
                    search::text::TextSearchScope::Unrestricted,
                )
                .await,
            Err(HelixDbError::IndexCatalogCorruption(message))
                if message.contains("pages exceed their root split count")
        ));
        filtered.abort_request_write_scope();
    }
}
