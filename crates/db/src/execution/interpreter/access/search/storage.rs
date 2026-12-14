//! Physical search storage call contracts.

use futures::StreamExt;

use super::generation::{
    ResolvedTextGenerationHandle, ResolvedVectorGenerationHandle, TextSearchAuthority,
    VectorSearchAuthority,
};
use super::*;
use crate::search;
#[cfg(test)]
use crate::search::vector::ValidatedVectorGenerationHandle;
use crate::search::vector::{
    Distance, RestrictedVectorCandidates, SearchParams, ValidatedVectorReadIndex, VectorReadView,
    VectorReadVisibility,
};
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
    /// Searches one physical vector index through its validated generation.
    ///
    /// Managed callers must supply a handle so descriptor validation and the
    /// complete physical metadata contract check happen before any vector row is read.
    /// The closed authority distinguishes an absent managed tenant partition
    /// from descriptor-bound managed access. It cannot represent a legacy or
    /// display-name-derived vector read.
    pub(in crate::execution::interpreter::access::search) async fn search_vector_index<
        D: Distance,
    >(
        &self,
        query: &[f32],
        k: usize,
        authority: VectorSearchAuthority<&ResolvedVectorGenerationHandle>,
    ) -> Result<Vec<search::vector::SearchResult>> {
        self.search_vector_index_with_candidates::<D>(query, k, authority, None)
            .await
    }

    /// Searches one generation while enforcing exact upstream traversal membership.
    pub(in crate::execution::interpreter::access::search) async fn search_vector_index_restricted<
        D: Distance,
    >(
        &self,
        query: &[f32],
        k: usize,
        authority: VectorSearchAuthority<&ResolvedVectorGenerationHandle>,
        candidates: &RestrictedVectorCandidates,
    ) -> Result<Vec<search::vector::SearchResult>> {
        self.search_vector_index_with_candidates::<D>(query, k, authority, Some(candidates))
            .await
    }

    async fn search_vector_index_with_candidates<D: Distance>(
        &self,
        query: &[f32],
        k: usize,
        authority: VectorSearchAuthority<&ResolvedVectorGenerationHandle>,
        candidates: Option<&RestrictedVectorCandidates>,
    ) -> Result<Vec<search::vector::SearchResult>> {
        let generation = match authority {
            VectorSearchAuthority::AbsentManagedPartition => return Ok(Vec::new()),
            VectorSearchAuthority::Managed(generation) => generation,
        };
        let generation = generation.physical();
        let visibility = if self.active_write_tx().is_some() {
            // Write requests need VS-08B's transaction-local dirty set before
            // shared cache rows can be observed safely.
            VectorReadVisibility::Unavailable
        } else if let Some(view) = self.request_read_view() {
            VectorReadVisibility::Comparable(view.comparable_sequence())
        } else {
            VectorReadVisibility::Unavailable
        };
        let index = ValidatedVectorReadIndex::<D>::managed(
            generation,
            self.db.vector_cache_registry(),
            std::sync::Arc::clone(self.db.simhasher_registry()),
            visibility,
        )
        .map_err(|error| {
            HelixDbError::InvariantViolation(format!(
                "validated vector read factory rejected generation: {error}"
            ))
        })?
        .with_batch_reads(self.db.batch_reads());
        let metadata = if let Some(active) = self.active_write_tx() {
            let view = VectorReadView::<
                crate::execution::interpreter::read_view::StableRequestReadView,
            >::transaction(&active.txn);
            index.get_metadata(&view).await
        } else if let Some(view) = self.request_read_view() {
            index.get_metadata(&VectorReadView::snapshot(view)).await
        } else {
            outside_request_view!(
                relaxed: {
                    match self.db.storage() {
                        HelixStorage::Reader(reader) => index.get_metadata(reader.as_ref()).await,
                        HelixStorage::Writer(writer) => index.get_metadata(writer.db()).await,
                    }
                },
                closed: Err(HelixDbError::InvariantViolation(
                    "vector metadata read escaped its request read view".to_string(),
                )),
            )
        }?;
        let Some(metadata) = metadata else {
            return Err(HelixDbError::InvariantViolation(
                "managed vector ownership references missing physical metadata".to_string(),
            ));
        };
        let expected = search::vector::VectorIndexConfig::from_v2_definition(
            generation.definition(),
            generation.physical_name(),
        );
        if !metadata.config.has_same_physical_contract(&expected) {
            return Err(HelixDbError::InvariantViolation(
                "managed vector descriptor and physical metadata contract mismatch".to_string(),
            ));
        }
        let params = SearchParams::new(k)
            .map_err(|error| HelixDbError::InvalidVectorConfig(error.into()))?;
        let results = if let Some(active) = self.active_write_tx() {
            let view = VectorReadView::<
                crate::execution::interpreter::read_view::StableRequestReadView,
            >::transaction(&active.txn);
            match candidates {
                Some(candidates) => {
                    index
                        .search_restricted(&view, query, &params, candidates)
                        .await
                }
                None => index.search(&view, query, &params).await,
            }
        } else if let Some(view) = self.request_read_view() {
            let view = VectorReadView::snapshot(view);
            match candidates {
                Some(candidates) => {
                    index
                        .search_restricted(&view, query, &params, candidates)
                        .await
                }
                None => index.search(&view, query, &params).await,
            }
        } else {
            outside_request_view!(
                relaxed: {
                    match self.db.storage() {
                        HelixStorage::Reader(reader) => match candidates {
                            Some(candidates) => {
                                index
                                    .search_restricted(reader.as_ref(), query, &params, candidates)
                                    .await
                            }
                            None => index.search(reader.as_ref(), query, &params).await,
                        },
                        HelixStorage::Writer(writer) => match candidates {
                            Some(candidates) => {
                                index
                                    .search_restricted(writer.db(), query, &params, candidates)
                                    .await
                            }
                            None => index.search(writer.db(), query, &params).await,
                        },
                    }
                },
                closed: Err(HelixDbError::InvariantViolation(
                    "vector traversal escaped its request read view".to_string(),
                )),
            )
        };
        let results = match results {
            Ok(results) => results,
            Err(HelixDbError::IndexNotFound(_)) => {
                return Err(HelixDbError::InvariantViolation(
                    "managed vector ownership references missing physical rows".to_string(),
                ));
            }
            Err(err) => return Err(err),
        };
        Ok(results)
    }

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

#[cfg(test)]
mod tests;
