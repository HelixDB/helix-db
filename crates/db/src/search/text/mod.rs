//! Tantivy-backed text split construction, loading, search, and cache contracts.
//!
//! V2 lifecycle code uploads immutable content-addressed split blobs before a
//! SlateDB transaction atomically attaches their durable references.

use std::cmp::Reverse;
use std::collections::{BTreeMap, BTreeSet, BinaryHeap};
use std::fs;
use std::future::Future;
use std::num::{NonZeroU64, NonZeroUsize};
use std::path::{Path, PathBuf};
use std::pin::Pin;
use std::sync::Arc;

use bytes::Bytes;
use futures::{future::try_join_all, StreamExt};
use range_cache::{CacheCapacity, RangeCache};
use serde::{Deserialize, Serialize};
use sha2::{Digest, Sha256};
use slatedb::object_store::{
    path::Path as ObjectStorePath, ObjectStore, ObjectStoreExt, PutPayload,
};
use tantivy::collector::{FilterCollector, TopDocs};
use tantivy::directory::RamDirectory;
use tantivy::merge_policy::NoMergePolicy;
use tantivy::query::{BooleanQuery, Occur, TermQuery};
use tantivy::schema::{IndexRecordOption, NumericOptions, Schema, TextFieldIndexing, TextOptions};
use tantivy::tokenizer::{
    Language, LowerCaser, PreTokenizedString, SimpleTokenizer, Stemmer, TextAnalyzer, Token,
    WhitespaceTokenizer, MAX_TOKEN_LEN,
};
use tantivy::{Index, IndexReader, IndexSettings, ReloadPolicy, TantivyDocument, Term};
use tempfile::TempDir;
use tokio::io::AsyncWriteExt;

use crate::config::{TextAnalyzerKind, TextIndexDefinition};
use crate::encoding::keys::scope::DataScope;
use crate::encoding::property::property_value::PropertyValue;
use crate::error::HelixDbError;
use crate::index_lifecycle::work::{self, SplitPruning};
use crate::search::make_text_index_manifest_prefix_scoped;
use slatedb::DbReadOps;

const BODY_FIELD_NAME: &str = "body";
const ENTITY_ID_FIELD_NAME: &str = "entity_id";
const LOGICAL_VERSION_FIELD_NAME: &str = "logical_version";
const META_JSON_FILE: &str = "meta.json";
const MANAGED_JSON_FILE: &str = ".managed.json";
pub(crate) const TEXT_INDEX_MANIFEST_FORMAT_V2: u32 = 2;
type TextWarmupFuture = Pin<Box<dyn Future<Output = Result<(), HelixDbError>> + Send>>;

mod bundle_storage;
mod cache;
mod caching_directory;
pub(crate) mod compaction;
mod debug_proxy_directory;
mod hot_directory;
#[cfg(test)]
mod live_state_tests;
mod overlay_directory;
pub(crate) mod pending;
#[cfg(feature = "bench-internals")]
mod prefilter_benchmark;
mod restricted;
mod split;
mod storage_directory;
#[cfg(test)]
mod test_support;
mod warmup;

#[cfg(test)]
pub(crate) use test_support::{list_blob_hashes, persist_documents_as_manifest};

use bundle_storage::{CachedSplitStorage, ObjectStoreSplitBundleStorage};
pub(crate) use cache::{FtsCache, FtsCacheConfig, OpenedTextSplit};
pub use cache::{FtsCacheStateSnapshot, FtsWarmSummary};
use caching_directory::CachingDirectory;
use hot_directory::HotDirectory;
#[cfg(feature = "bench-internals")]
pub use prefilter_benchmark::{
    FtsPrefilterBenchmarkCase, FtsPrefilterBenchmarkFixture, FtsPrefilterBenchmarkLayout,
    FtsPrefilterBenchmarkSample, FtsPrefilterBenchmarkStrategy,
};
pub(crate) use restricted::{
    RestrictedTextCandidates, RestrictedTextCandidatesBuilder, TextSearchScope,
};
#[cfg(any(test, feature = "index-lifecycle-testing"))]
pub(crate) use split::open_split_directory_from_bytes;
pub(crate) use split::{
    build_split_bundle, build_split_bundle_from_directory, decode_footer_cache_entry_bytes,
    open_split_directory_from_file, read_footer_cache_entry_from_file,
    split_reference_layout_is_exact, validate_split_bundle_file, BuiltTextSplit,
};
use storage_directory::StorageDirectory;
pub(crate) use warmup::{FastFieldWarmupInfo, WarmupInfo};

fn create_tempdir(context: &str) -> Result<TempDir, HelixDbError> {
    let base = std::env::temp_dir();
    fs::create_dir_all(&base).map_err(|err| {
        HelixDbError::Config(format!(
            "failed to ensure tempdir base '{}' for {context}: {err}",
            base.display()
        ))
    })?;

    tempfile::Builder::new()
        .prefix("helix-text-")
        .tempdir_in(&base)
        .map_err(|err| {
            HelixDbError::Config(format!(
                "failed to create {context} tempdir in '{}': {err}",
                base.display()
            ))
        })
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub(crate) struct TextBlobRef {
    pub(crate) sha256: [u8; 32],
    pub(crate) size_bytes: u64,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub(crate) struct TextSplitRef {
    pub(crate) blob: TextBlobRef,
    pub(crate) footer_offset: u64,
    pub(crate) footer_len: u32,
    pub(crate) hotcache_len: u32,
    pub(crate) total_size_bytes: u64,
}

/// Process-local storage and cache dependencies for one V2 text search.
pub(crate) struct TextSearchRuntime<'a> {
    store: &'a Arc<dyn ObjectStore>,
    db_path: &'a str,
    cache: Option<&'a Arc<FtsCache>>,
}

impl<'a> TextSearchRuntime<'a> {
    pub(crate) const fn new(
        store: &'a Arc<dyn ObjectStore>,
        db_path: &'a str,
        cache: Option<&'a Arc<FtsCache>>,
    ) -> Self {
        Self {
            store,
            db_path,
            cache,
        }
    }
}

/// Immutable query inputs for one restricted or unrestricted manifest search.
pub(crate) struct TextSearchRequest<'a> {
    query: &'a str,
    k: usize,
    scope: TextSearchScope,
    demand: SplitDemand,
}

impl<'a> TextSearchRequest<'a> {
    pub(crate) const fn new(query: &'a str, k: usize, scope: TextSearchScope) -> Self {
        Self {
            query,
            k,
            scope,
            demand: SplitDemand::Record,
        }
    }

    /// Sets whether this search counts toward disk-tier split admission.
    pub(crate) const fn with_split_demand(mut self, demand: SplitDemand) -> Self {
        self.demand = demand;
        self
    }
}

/// Whether a manifest search counts as a use of its splits for disk-tier
/// admission, which admits a split on its second successful use.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) enum SplitDemand {
    /// Records one successful use of every searched split.
    Record,
    /// Repeats a physical search of one logical search that already recorded
    /// its use, such as a widened overlay search.
    Skip,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub(crate) struct TextIndexGenerationManifest {
    pub(crate) format_version: u32,
    pub(crate) physical_index_name: String,
    pub(crate) generation_id: String,
    pub(crate) split: TextSplitRef,
    pub(crate) splits: Vec<TextSplitRef>,
    pub(crate) analyzer: TextAnalyzerKind,
    pub(crate) positions_enabled: bool,
}

impl TextIndexGenerationManifest {
    pub(crate) fn new_split(
        physical_index_name: impl Into<String>,
        generation_id: impl Into<String>,
        analyzer: TextAnalyzerKind,
        positions_enabled: bool,
        split: TextSplitRef,
    ) -> Self {
        Self {
            format_version: TEXT_INDEX_MANIFEST_FORMAT_V2,
            physical_index_name: physical_index_name.into(),
            generation_id: generation_id.into(),
            split: split.clone(),
            splits: vec![split],
            analyzer,
            positions_enabled,
        }
    }

    pub(crate) fn split_refs(&self) -> &[TextSplitRef] {
        self.splits.as_slice()
    }
}

#[derive(Debug, Clone, PartialEq)]
pub(crate) struct TextSearchHit {
    pub(crate) entity_id: u64,
    pub(crate) score: f32,
}

#[derive(Debug, Clone, PartialEq)]
pub(crate) struct TextSearchCandidate {
    pub(crate) entity_id: u64,
    pub(crate) logical_version: u64,
    pub(crate) score: f32,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct TextIndexLiveState {
    pub logical_version: u64,
    pub live: bool,
}

impl TextIndexLiveState {
    pub fn live(logical_version: u64) -> Self {
        Self {
            logical_version,
            live: true,
        }
    }

    pub fn dead(logical_version: u64) -> Self {
        Self {
            logical_version,
            live: false,
        }
    }
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub(crate) struct TextDocumentInput {
    pub(crate) entity_id: u64,
    pub(crate) logical_version: u64,
    pub(crate) text: String,
}

/// One foreground document whose canonical analyzer has already run exactly once.
#[derive(Debug, Clone, PartialEq, Eq)]
pub(crate) struct AnalyzedTextDocumentInput {
    pub(crate) entity_id: u64,
    pub(crate) logical_version: u64,
    pub(crate) analyzed: IndexedTextAnalysis,
}

/// Complete immutable split materialized before any object-store publication.
///
/// The V2 lifecycle uses this value to derive and validate the exact blob
/// identity before direct upload. Keeping the payload and reference together
/// prevents a caller from pairing metadata from one Tantivy bundle with bytes
/// from another. The paired unit tests below exercise construction, empty
/// input, and content hashing.
#[derive(Debug, Clone, PartialEq, Eq)]
pub(crate) struct UnpublishedTextSplit {
    payload: Bytes,
    split_ref: TextSplitRef,
    pruning: SplitPruning,
}

impl UnpublishedTextSplit {
    /// Wraps one locally built split with its deterministic content identity.
    ///
    /// Both ordinary split construction and lifecycle compaction use this
    /// boundary so neither path can persist metadata for bytes it did not hash.
    pub(crate) fn from_built_split(
        built_split: split::BuiltTextSplit,
        pruning: SplitPruning,
    ) -> Self {
        let sha256 = Sha256::digest(&built_split.bytes).into();
        let size_bytes = u64::try_from(built_split.bytes.len())
            .expect("usize text split lengths fit the durable u64 size on supported targets");
        let split_ref = TextSplitRef {
            blob: TextBlobRef { sha256, size_bytes },
            footer_offset: built_split.footer_offset,
            footer_len: built_split.footer_len,
            hotcache_len: built_split.hotcache_len,
            total_size_bytes: built_split.total_size_bytes,
        };
        Self {
            payload: Bytes::from(built_split.bytes),
            split_ref,
            pruning,
        }
    }

    /// Transfers the inseparable publication payload and reference to a V2 caller.
    pub(crate) fn into_parts(self) -> (Bytes, TextSplitRef, SplitPruning) {
        (self.payload, self.split_ref, self.pruning)
    }
}

#[derive(Clone, Copy)]
pub(crate) struct TextSchemaFields {
    entity_id: tantivy::schema::Field,
    logical_version: tantivy::schema::Field,
    body: tantivy::schema::Field,
}

impl TextDocumentInput {
    pub(crate) fn new(entity_id: u64, text: impl Into<String>) -> Self {
        Self {
            entity_id,
            logical_version: 1,
            text: text.into(),
        }
    }

    pub(crate) fn with_logical_version(mut self, logical_version: u64) -> Self {
        self.logical_version = logical_version;
        self
    }
}

pub(crate) async fn load_manifests_for_definition_scoped(
    reader: &(impl DbReadOps + Send + Sync),
    scope: DataScope,
    definition: &TextIndexDefinition,
) -> Result<Vec<(Bytes, TextIndexGenerationManifest)>, HelixDbError> {
    let prefix = make_text_index_manifest_prefix_scoped(
        scope,
        definition.element_type(),
        definition.label(),
        definition.property(),
        definition.tenant_property().is_some(),
    );
    let mut iter = reader.scan_prefix(prefix, ..).await?;
    let mut manifests = Vec::new();
    while let Some(kv) = iter.next().await? {
        let manifest = decode_manifest_bytes(&kv.value)?;
        manifests.push((kv.key, manifest));
    }
    Ok(manifests)
}

fn decode_manifest_bytes(bytes: &[u8]) -> Result<TextIndexGenerationManifest, HelixDbError> {
    crate::encoding::v2::legacy::text::manifest::decode(bytes)
        .map_err(|error| HelixDbError::Config(error.to_string()))
}

/// Searches one V2 generation manifest using the generation-owned live
/// state under `root`, an exact Active V2 manifest root.
///
/// The caller holds the matching blob reference guards across this future,
/// including split footer/cache/blob I/O and every candidate state point read.
///
/// Returns the `k` best live hits in [`HitRank`] order, exactly as an
/// exhaustive search of every split would after dropping each candidate whose
/// version is not the entity's live version.
///
/// Each split serves its candidates in descending [`HitRank`] and is
/// re-searched with a doubled limit only while fewer than `k` live hits are
/// known or its frontier (last served candidate) still outranks the `k`-th,
/// so unseen candidates can never displace a hit. Live state is resolved
/// lazily: candidates wait in a best-first queue and are resolved in batches
/// only while the best of them outranks the `k`-th live hit, so a search
/// reads about `k` states (plus dead or stale candidates above them) however
/// many splits it searches.
///
/// Corruption is reported only where it is read: a missing or foreign state
/// row, or live copies of one entity with different scores, fail the search
/// when the candidate is resolved, and a served hit's statistics marker is
/// validated before return. Candidates ranked below every resolved batch are
/// never read, so corruption confined to them is not reported.
pub(crate) async fn search_manifest_with_v2_live_state_scoped_and_scope(
    reader: &(impl DbReadOps + Send + Sync),
    runtime: TextSearchRuntime<'_>,
    root: &crate::index_lifecycle::text::serving::ValidatedActiveTextManifestRoot,
    manifest: &TextIndexGenerationManifest,
    statistics: &crate::index_lifecycle::text::statistics::TextBm25Statistics,
    request: TextSearchRequest<'_>,
) -> Result<Vec<TextSearchHit>, HelixDbError> {
    const SPLIT_READ_CONCURRENCY: usize = 8;
    /// Largest live-state batch; matches the V2 state loader's bound.
    const MAX_STATE_BATCH: usize = 512;
    /// Smallest live-state batch, so a run of dead or stale candidates
    /// resolves in few round trips once `k` hits are nearly known.
    const MIN_STATE_BATCH: usize = 64;
    let TextSearchRequest {
        query,
        k,
        scope,
        demand,
    } = request;
    if k == 0 || scope.is_empty_restricted() {
        return Ok(Vec::new());
    }

    /// How much of one split's ranked candidate list has been read.
    enum SplitProgress {
        /// Not searched yet; the first search asks for `min(k, total_docs)`.
        Unsearched,
        /// Served a full page of its best `served` candidates, fewer than its
        /// documents; unseen candidates rank at or below `frontier`, and the
        /// next search asks for twice as many.
        Partial { frontier: HitRank, served: usize },
        /// Served every candidate.
        Exhausted,
    }

    struct SplitSearchState {
        split_ref: TextSplitRef,
        reader: Arc<SplitSearchReader>,
        total_docs: usize,
        progress: SplitProgress,
    }

    let opened = futures::stream::iter(manifest.split_refs().iter().cloned())
        .map(|split_ref| async {
            let index_reader = SplitSearchReader::open(&runtime, &split_ref).await?;
            index_reader.warm(manifest.analyzer, query).await?;
            let total_docs = index_reader.total_docs();
            Ok::<_, HelixDbError>(SplitSearchState {
                split_ref,
                reader: Arc::new(index_reader),
                total_docs,
                progress: if total_docs == 0 {
                    SplitProgress::Exhausted
                } else {
                    SplitProgress::Unsearched
                },
            })
        })
        .buffered(SPLIT_READ_CONCURRENCY)
        .collect::<Vec<_>>()
        .await;
    let mut splits = opened.into_iter().collect::<Result<Vec<_>, _>>()?;
    // Resolved live state per entity.
    let mut live_states = BTreeMap::new();
    // Rank of every resolved live hit, keyed by entity to merge split copies.
    let mut hit_ranks = BTreeMap::<u64, HitRank>::new();
    // The best `k` hit ranks, worst on top, so its top is the `k`-th hit.
    let mut top_k = BinaryHeap::<Reverse<HitRank>>::new();
    // Served but unresolved candidates as (rank, logical version), best on
    // top. The version only orders an entity's copies deterministically.
    let mut unresolved = BinaryHeap::<(HitRank, u64)>::new();
    loop {
        let kth = loop {
            let kth = top_k
                .peek()
                .filter(|_| top_k.len() == k)
                .map(|Reverse(rank)| *rank);
            let Some(&(best, _)) = unresolved.peek() else {
                break kth;
            };
            if kth.is_some_and(|kth| best <= kth) {
                break kth;
            }
            let batch = std::iter::from_fn(|| unresolved.pop())
                .take(
                    k.saturating_sub(hit_ranks.len())
                        .clamp(MIN_STATE_BATCH, MAX_STATE_BATCH),
                )
                .collect::<Vec<_>>();
            let missing = batch
                .iter()
                .map(|(rank, _)| rank.entity_id.0)
                .filter(|entity_id| !live_states.contains_key(entity_id))
                .collect::<BTreeSet<_>>()
                .into_iter()
                .collect::<Vec<_>>();
            if !missing.is_empty() {
                live_states.append(
                    &mut crate::index_lifecycle::text::serving::load_active_entity_states(
                        reader, root, &missing,
                    )
                    .await?,
                );
            }
            for (rank, logical_version) in batch {
                let state = live_states
                    .get(&rank.entity_id.0)
                    .expect("every candidate in a resolved batch has loaded live state");
                if !(state.is_live() && state.logical_version() == logical_version) {
                    continue;
                }
                match hit_ranks.insert(rank.entity_id.0, rank) {
                    None => {
                        top_k.push(Reverse(rank));
                        if top_k.len() > k {
                            top_k.pop();
                        }
                    }
                    Some(existing) if existing == rank => {}
                    Some(_) => {
                        return Err(HelixDbError::IndexCatalogCorruption(
                            "duplicate live text versions have different BM25 score bits"
                                .to_string(),
                        ));
                    }
                }
            }
        };
        let selected = splits
            .iter()
            .enumerate()
            .filter_map(|(index, split)| {
                let limit = match split.progress {
                    SplitProgress::Unsearched => Some(k.min(split.total_docs)),
                    SplitProgress::Partial { frontier, served } => kth
                        .is_none_or(|kth| frontier > kth)
                        .then(|| served.saturating_mul(2).min(split.total_docs)),
                    SplitProgress::Exhausted => None,
                };
                limit.map(|limit| (index, Arc::clone(&split.reader), limit))
            })
            .collect::<Vec<_>>();
        if selected.is_empty() {
            break;
        }

        let analyzer = manifest.analyzer;
        let scope = scope.clone();
        let searched = futures::stream::iter(selected)
            .map(|(index, split_reader, limit)| {
                let query = query.to_owned();
                let statistics = statistics.clone();
                let scope = scope.clone();
                async move {
                    tokio::task::spawn_blocking(move || {
                        split_reader
                            .search_candidates(analyzer, &query, limit, Some(&statistics), &scope)
                            .map(|candidates| (index, limit, candidates))
                    })
                    .await
                    .map_err(|error| {
                        HelixDbError::Config(format!(
                            "failed to join text split search task: {error}"
                        ))
                    })?
                }
            })
            .buffer_unordered(SPLIT_READ_CONCURRENCY)
            .collect::<Vec<_>>()
            .await
            .into_iter()
            .collect::<Result<Vec<_>, _>>()?;

        for (index, requested, candidates) in searched {
            let split = &mut splits[index];
            // A re-search serves the previous page again first; skip it.
            let served = match split.progress {
                SplitProgress::Partial { served, .. } => served,
                SplitProgress::Unsearched | SplitProgress::Exhausted => 0,
            };
            split.progress = match candidates.last() {
                Some(last) if candidates.len() >= requested && requested < split.total_docs => {
                    SplitProgress::Partial {
                        frontier: HitRank::new(last.score, last.entity_id),
                        served: candidates.len(),
                    }
                }
                _ => SplitProgress::Exhausted,
            };
            unresolved.extend(candidates.into_iter().skip(served).map(|candidate| {
                (
                    HitRank::new(candidate.score, candidate.entity_id),
                    candidate.logical_version,
                )
            }));
        }
    }

    let hits = top_k
        .into_sorted_vec()
        .into_iter()
        .map(|Reverse(rank)| TextSearchHit {
            entity_id: rank.entity_id.0,
            score: f32::from_bits(rank.score_bits),
        })
        .collect::<Vec<_>>();
    let served = hits.iter().map(|hit| hit.entity_id).collect::<Vec<_>>();
    crate::index_lifecycle::text::serving::validate_live_entity_contributions(
        reader, root, &served,
    )
    .await?;
    if demand == SplitDemand::Record
        && let Some(cache) = runtime.cache
    {
        futures::stream::iter(splits.iter().map(|split| split.split_ref.clone()))
            .for_each_concurrent(SPLIT_READ_CONCURRENCY, |split| async move {
                cache.after_successful_search(split).await;
            })
            .await;
    }
    Ok(hits)
}

/// Serving rank of one BM25 candidate or hit: a higher score ranks higher,
/// then a lower entity ID.
///
/// The derived order compares the score's bits, which order like the score
/// for the finite non-negative scores BM25 produces. It is the split
/// collector's sort key, so a split serves its candidates in descending
/// `HitRank` and every candidate it has not served ranks at or below its last
/// served one. Two candidates of one entity with equal scores have equal
/// ranks.
#[derive(Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord)]
struct HitRank {
    score_bits: u32,
    entity_id: Reverse<u64>,
}

impl HitRank {
    const fn new(score: f32, entity_id: u64) -> Self {
        Self {
            score_bits: score.to_bits(),
            entity_id: Reverse(entity_id),
        }
    }
}

enum SplitSearchReader {
    Cached(Arc<OpenedTextSplit>),
    Direct {
        index: Index,
        reader: IndexReader,
        fields: TextSchemaFields,
    },
}

impl SplitSearchReader {
    async fn open(
        runtime: &TextSearchRuntime<'_>,
        split: &TextSplitRef,
    ) -> Result<Self, HelixDbError> {
        match runtime.cache {
            Some(cache) => Ok(Self::Cached(cache.get_or_open_split(split).await?)),
            None => {
                let index = open_remote_split_index(runtime.store, runtime.db_path, split).await?;
                let fields = lookup_schema_fields(&index.schema())?;
                let reader = build_reader(&index)?;
                Ok(Self::Direct {
                    index,
                    reader,
                    fields,
                })
            }
        }
    }

    async fn warm(&self, analyzer: TextAnalyzerKind, query: &str) -> Result<(), HelixDbError> {
        match self {
            Self::Cached(split) => split.warm(analyzer, query).await,
            Self::Direct {
                index,
                reader,
                fields,
            } => {
                register_analyzers(index, analyzer);
                warm_searcher(reader, *fields, analyzer, query).await
            }
        }
    }

    fn total_docs(&self) -> usize {
        match self {
            Self::Cached(split) => split.total_docs(),
            Self::Direct { reader, .. } => reader.searcher().num_docs() as usize,
        }
    }

    fn search_candidates(
        &self,
        analyzer: TextAnalyzerKind,
        query: &str,
        limit: usize,
        statistics: Option<&crate::index_lifecycle::text::statistics::TextBm25Statistics>,
        scope: &TextSearchScope,
    ) -> Result<Vec<TextSearchCandidate>, HelixDbError> {
        match self {
            Self::Cached(split) => {
                split.search_candidates_with_statistics(analyzer, query, limit, statistics, scope)
            }
            Self::Direct {
                index,
                reader,
                fields,
            } => {
                register_analyzers(index, analyzer);
                search_reader_candidates_with_statistics(
                    reader, *fields, analyzer, query, limit, statistics, scope,
                )
            }
        }
    }
}

pub(crate) async fn open_remote_split_index(
    store: &Arc<dyn ObjectStore>,
    db_path: &str,
    split_ref: &TextSplitRef,
) -> Result<Index, HelixDbError> {
    let blob_path = blob_object_store_path(db_path, split_ref.blob.sha256);
    let footer_cache_entry = Arc::new(decode_footer_cache_entry_bytes(
        &store
            .get_range(
                &blob_path,
                split_ref.footer_offset..split_ref.total_size_bytes,
            )
            .await?,
        split_ref,
    )?);
    let cache_bytes = usize::try_from(split_ref.total_size_bytes).map_err(|_| {
        HelixDbError::Config("text split size exceeds platform cache limits".into())
    })?;
    let capacity = NonZeroUsize::new(cache_bytes)
        .ok_or_else(|| HelixDbError::Config("text split cache size must be non-zero".into()))?;
    let range_cache = RangeCache::new(CacheCapacity::Bounded(capacity));
    let bundle_storage: Arc<dyn bundle_storage::SplitStorage> =
        Arc::new(ObjectStoreSplitBundleStorage::new(
            Arc::clone(store),
            blob_path,
            footer_cache_entry.footer.clone(),
        ));
    let directory = StorageDirectory::new(Arc::new(CachedSplitStorage::new(
        bundle_storage,
        range_cache.clone(),
    )));
    open_split_index_with_hotcache(
        directory,
        footer_cache_entry.hotcache_bytes.as_ref(),
        range_cache,
    )
}

fn open_split_index_with_hotcache(
    directory: impl tantivy::Directory + 'static,
    hotcache_bytes: &[u8],
    range_cache: RangeCache<PathBuf>,
) -> Result<Index, HelixDbError> {
    let caching_directory: Arc<dyn tantivy::Directory> =
        Arc::new(CachingDirectory::new(Arc::new(directory), range_cache));
    let hot_directory = HotDirectory::open(caching_directory, hotcache_bytes)?;
    Index::open(hot_directory).map_err(|err| {
        HelixDbError::Config(format!("failed to open split-backed Tantivy index: {err}"))
    })
}

/// Builds one unchanged current-format immutable text split without object I/O.
///
/// This is the construction half of the V2 publication contract. Callers
/// upload [`UnpublishedTextSplit::into_parts`] before transactionally attaching
/// the exact reference returned by [`UnpublishedTextSplit::split_ref`].
pub(crate) fn build_documents_as_split(
    definition: &TextIndexDefinition,
    documents: &[TextDocumentInput],
) -> Result<Option<UnpublishedTextSplit>, HelixDbError> {
    if documents.is_empty() {
        return Ok(None);
    }

    let tempdir = create_tempdir("text-index")?;
    let (index, fields) = create_disk_index(tempdir.path(), definition)?;
    populate_index(&index, fields, documents)?;

    let pruning = SplitPruning::from_terms(
        documents
            .iter()
            .flat_map(|document| analyze_text(definition.analyzer(), &document.text).unique_terms),
    );
    Ok(Some(UnpublishedTextSplit::from_built_split(
        build_split_bundle(tempdir.path())?,
        pruning,
    )))
}

/// Builds one current-format foreground split from canonical analyzed documents.
///
/// The in-memory directory changes only temporary construction. File ordering,
/// checksummed Tantivy bytes, hotcache, footer, and trailer use the same bundle
/// writer as the disk-backed lifecycle path.
pub(crate) fn build_analyzed_documents_as_split(
    definition: &TextIndexDefinition,
    documents: Vec<AnalyzedTextDocumentInput>,
) -> Result<Option<UnpublishedTextSplit>, HelixDbError> {
    if documents.is_empty() {
        return Ok(None);
    }

    let directory = RamDirectory::create();
    let (schema, fields) = build_schema(definition.analyzer(), definition.positions_enabled());
    let index =
        Index::create(directory.clone(), schema, IndexSettings::default()).map_err(|error| {
            HelixDbError::Config(format!("failed to create in-memory Tantivy index: {error}"))
        })?;
    register_analyzers(&index, definition.analyzer());
    let pruning = SplitPruning::from_terms(
        documents
            .iter()
            .flat_map(|document| document.analyzed.statistics().unique_terms.iter().cloned()),
    );
    populate_analyzed_index(&index, fields, documents)?;

    let mut file_names = index.directory().list_managed_files();
    file_names.insert(PathBuf::from(META_JSON_FILE));
    file_names.insert(PathBuf::from(MANAGED_JSON_FILE));
    let built = build_split_bundle_from_directory(&directory, file_names)?;
    Ok(Some(UnpublishedTextSplit::from_built_split(built, pruning)))
}

/// Builds one text split from `documents` and uploads it to the object store,
/// returning its reference, or `None` when `documents` is empty.
///
/// Test and benchmark fixture: it stops at the content-addressed upload and
/// makes no SlateDB visibility commit, so nothing serves the split until the
/// caller publishes it.
#[cfg(any(test, feature = "bench-internals"))]
pub(crate) async fn persist_documents_as_split(
    store: &Arc<dyn ObjectStore>,
    db_path: &str,
    definition: &TextIndexDefinition,
    documents: &[TextDocumentInput],
) -> Result<Option<TextSplitRef>, HelixDbError> {
    let Some(unpublished) = build_documents_as_split(definition, documents)? else {
        return Ok(None);
    };
    let (payload, split_ref, _) = unpublished.into_parts();
    let uploaded = upload_blob(store, db_path, &payload).await?;
    assert_eq!(
        uploaded, split_ref.blob,
        "the shared content-addressed constructor must return the precomputed split identity"
    );
    Ok(Some(split_ref))
}

/// Converts a supported text property into the exact document text.
///
/// Absence is owned by the caller before this boundary. A present property is
/// either a string/string array or a typed query error, so the return type does
/// not represent an unreachable successful-but-absent state.
pub(crate) fn normalize_indexed_text_value(value: &PropertyValue) -> Result<String, HelixDbError> {
    match value {
        PropertyValue::String(text) => Ok(text.clone()),
        PropertyValue::StringArray(items) => Ok(items.join("\n")),
        PropertyValue::Null => Err(HelixDbError::Query(
            "text indexes do not support null property values".into(),
        )),
        PropertyValue::Bool(_)
        | PropertyValue::I64(_)
        | PropertyValue::DateTime(_)
        | PropertyValue::F64(_)
        | PropertyValue::F32(_)
        | PropertyValue::Bytes(_)
        | PropertyValue::I64Array(_)
        | PropertyValue::F64Array(_)
        | PropertyValue::F32Array(_)
        | PropertyValue::Array(_)
        | PropertyValue::Object(_)
        | PropertyValue::DateTimeArray(_) => Err(HelixDbError::Query(
            "text indexes only support String and StringArray values".into(),
        )),
    }
}

pub(crate) fn normalize_tenant_value(value: &PropertyValue) -> Option<&PropertyValue> {
    match value {
        PropertyValue::Null => None,
        PropertyValue::Bool(_)
        | PropertyValue::I64(_)
        | PropertyValue::DateTime(_)
        | PropertyValue::F64(_)
        | PropertyValue::F32(_)
        | PropertyValue::String(_)
        | PropertyValue::Bytes(_)
        | PropertyValue::I64Array(_)
        | PropertyValue::F64Array(_)
        | PropertyValue::F32Array(_)
        | PropertyValue::StringArray(_)
        | PropertyValue::Array(_)
        | PropertyValue::Object(_)
        | PropertyValue::DateTimeArray(_) => Some(value),
    }
}

pub fn encode_live_state_bytes(state: &TextIndexLiveState) -> Result<Vec<u8>, HelixDbError> {
    crate::encoding::v2::legacy::text::live_state::encode_for_retained_api(state)
        .map(|bytes| bytes.to_vec())
        .map_err(|error| HelixDbError::Config(error.to_string()))
}

pub fn decode_live_state_bytes(bytes: &[u8]) -> Result<TextIndexLiveState, HelixDbError> {
    crate::encoding::v2::legacy::text::live_state::decode(bytes)
        .map_err(|error| HelixDbError::Config(error.to_string()))
}

pub(crate) async fn materialize_split_ref_to_file(
    store: &Arc<dyn ObjectStore>,
    db_path: &str,
    split_ref: &TextSplitRef,
    split_path: &Path,
) -> Result<(), HelixDbError> {
    let blob_path = blob_object_store_path(db_path, split_ref.blob.sha256);
    let mut stream = store.get(&blob_path).await?.into_stream();
    let mut file = tokio::fs::File::create(split_path).await.map_err(|err| {
        HelixDbError::Config(format!(
            "failed to create local text split file '{}': {err}",
            split_path.display()
        ))
    })?;

    while let Some(chunk) = stream.next().await {
        let chunk = chunk?;
        file.write_all(&chunk).await.map_err(|err| {
            HelixDbError::Config(format!(
                "failed to stream local text split file '{}': {err}",
                split_path.display()
            ))
        })?;
    }
    file.flush().await.map_err(|err| {
        HelixDbError::Config(format!(
            "failed to flush local text split file '{}': {err}",
            split_path.display()
        ))
    })?;
    Ok(())
}

fn create_disk_index(
    dir: &Path,
    definition: &TextIndexDefinition,
) -> Result<(Index, TextSchemaFields), HelixDbError> {
    let (schema, fields) = build_schema(definition.analyzer(), definition.positions_enabled());
    let index = Index::create_in_dir(dir, schema).map_err(|err| {
        HelixDbError::Config(format!("failed to create Tantivy index directory: {err}"))
    })?;
    register_analyzers(&index, definition.analyzer());
    Ok((index, fields))
}

fn build_schema(analyzer: TextAnalyzerKind, positions_enabled: bool) -> (Schema, TextSchemaFields) {
    let mut schema_builder = Schema::builder();
    let entity_id = schema_builder.add_u64_field(
        ENTITY_ID_FIELD_NAME,
        NumericOptions::default().set_indexed().set_fast(),
    );
    let logical_version = schema_builder.add_u64_field(
        LOGICAL_VERSION_FIELD_NAME,
        NumericOptions::default().set_indexed().set_fast(),
    );
    let body_indexing = TextFieldIndexing::default()
        .set_tokenizer(analyzer.as_str())
        .set_index_option(if positions_enabled {
            IndexRecordOption::WithFreqsAndPositions
        } else {
            IndexRecordOption::WithFreqs
        });
    let body = schema_builder.add_text_field(
        BODY_FIELD_NAME,
        TextOptions::default().set_indexing_options(body_indexing),
    );
    let schema = schema_builder.build();
    (
        schema,
        TextSchemaFields {
            entity_id,
            logical_version,
            body,
        },
    )
}

fn register_analyzers(index: &Index, default_analyzer: TextAnalyzerKind) {
    let tokenizers = index.tokenizers();
    tokenizers.register(
        TextAnalyzerKind::Standard.as_str(),
        build_text_analyzer(TextAnalyzerKind::Standard),
    );
    tokenizers.register(
        TextAnalyzerKind::StandardStemEn.as_str(),
        build_text_analyzer(TextAnalyzerKind::StandardStemEn),
    );
    tokenizers.register(
        TextAnalyzerKind::WhitespaceLowercase.as_str(),
        build_text_analyzer(TextAnalyzerKind::WhitespaceLowercase),
    );
    tokenizers.register(
        default_analyzer.as_str(),
        build_text_analyzer(default_analyzer),
    );
}

pub(crate) fn build_text_analyzer(kind: TextAnalyzerKind) -> TextAnalyzer {
    match kind {
        TextAnalyzerKind::Standard => TextAnalyzer::builder(SimpleTokenizer::default())
            .filter(LowerCaser)
            .build(),
        TextAnalyzerKind::StandardStemEn => TextAnalyzer::builder(SimpleTokenizer::default())
            .filter(LowerCaser)
            .filter(Stemmer::new(Language::English))
            .build(),
        TextAnalyzerKind::WhitespaceLowercase => {
            TextAnalyzer::builder(WhitespaceTokenizer::default())
                .filter(LowerCaser)
                .build()
        }
    }
}

fn populate_index(
    index: &Index,
    fields: TextSchemaFields,
    documents: &[TextDocumentInput],
) -> Result<(), HelixDbError> {
    let mut writer = index
        .writer(15_000_000)
        .map_err(|err| HelixDbError::Config(format!("failed to create Tantivy writer: {err}")))?;
    writer.set_merge_policy(Box::new(NoMergePolicy));
    for document in documents {
        let mut tantivy_document = TantivyDocument::default();
        tantivy_document.add_u64(fields.entity_id, document.entity_id);
        tantivy_document.add_u64(fields.logical_version, document.logical_version);
        tantivy_document.add_text(fields.body, document.text.as_str());
        writer.add_document(tantivy_document).map_err(|err| {
            HelixDbError::Config(format!("failed to add Tantivy document: {err}"))
        })?;
    }
    writer
        .commit()
        .map_err(|err| HelixDbError::Config(format!("failed to commit Tantivy writer: {err}")))?;
    drop(writer);
    Ok(())
}

fn populate_analyzed_index(
    index: &Index,
    fields: TextSchemaFields,
    documents: Vec<AnalyzedTextDocumentInput>,
) -> Result<(), HelixDbError> {
    let mut writer = index.writer(15_000_000).map_err(|error| {
        HelixDbError::Config(format!("failed to create Tantivy writer: {error}"))
    })?;
    writer.set_merge_policy(Box::new(NoMergePolicy));
    for document in documents {
        let mut tantivy_document = TantivyDocument::default();
        tantivy_document.add_u64(fields.entity_id, document.entity_id);
        tantivy_document.add_u64(fields.logical_version, document.logical_version);
        tantivy_document
            .add_pre_tokenized_text(fields.body, document.analyzed.into_pre_tokenized_string());
        writer.add_document(tantivy_document).map_err(|error| {
            HelixDbError::Config(format!("failed to add Tantivy document: {error}"))
        })?;
    }
    writer.commit().map_err(|error| {
        HelixDbError::Config(format!("failed to commit Tantivy writer: {error}"))
    })?;
    drop(writer);
    Ok(())
}

pub(crate) async fn warm_searcher(
    reader: &IndexReader,
    fields: TextSchemaFields,
    analyzer: TextAnalyzerKind,
    query: &str,
) -> Result<(), HelixDbError> {
    let mut warmup_info = query_warmup_info(fields, analyzer, query);
    warmup_info.field_norms = true;
    execute_warmup(reader, warmup_info).await
}

fn query_warmup_info(
    fields: TextSchemaFields,
    analyzer: TextAnalyzerKind,
    query: &str,
) -> WarmupInfo {
    let terms = analyze_query_terms(analyzer, query);
    let mut warmup = WarmupInfo::default();
    if !terms.is_empty() {
        warmup.terms_grouped_by_field.insert(
            fields.body,
            terms
                .into_iter()
                .map(|term| (Term::from_field_text(fields.body, &term), false))
                .collect(),
        );
    }
    warmup
        .fast_fields
        .insert(FastFieldWarmupInfo::new(ENTITY_ID_FIELD_NAME));
    warmup
        .fast_fields
        .insert(FastFieldWarmupInfo::new(LOGICAL_VERSION_FIELD_NAME));
    warmup
}

pub(crate) async fn execute_warmup(
    reader: &IndexReader,
    warmup_info: WarmupInfo,
) -> Result<(), HelixDbError> {
    let searcher = reader.searcher();
    let (_, _, _) = tokio::try_join!(
        warm_up_terms(&searcher, &warmup_info),
        warm_up_fastfields(&searcher, &warmup_info),
        warm_up_fieldnorms(&searcher, &warmup_info),
    )?;
    Ok(())
}

async fn warm_up_terms(
    searcher: &tantivy::Searcher,
    warmup_info: &WarmupInfo,
) -> Result<(), HelixDbError> {
    let mut warmup_futures: Vec<TextWarmupFuture> = Vec::new();
    for segment_reader in searcher.segment_readers() {
        for (field, terms) in &warmup_info.terms_grouped_by_field {
            let inverted_index = segment_reader.inverted_index(*field).map_err(|err| {
                HelixDbError::Config(format!(
                    "failed to open inverted index for term warmup: {err}"
                ))
            })?;
            for (term, include_positions) in terms {
                let inverted_index = inverted_index.clone();
                let term = term.clone();
                let include_positions = *include_positions;
                warmup_futures.push(Box::pin(async move {
                    inverted_index
                        .warm_postings(&term, include_positions)
                        .await
                        .map(|_| ())
                        .map_err(|err| {
                            HelixDbError::Config(format!("failed to warm text postings: {err}"))
                        })
                }));
            }
        }
    }
    try_join_all(warmup_futures).await.map(|_| ())
}

async fn warm_up_fastfields(
    searcher: &tantivy::Searcher,
    warmup_info: &WarmupInfo,
) -> Result<(), HelixDbError> {
    let mut warmup_futures: Vec<TextWarmupFuture> = Vec::new();
    for segment_reader in searcher.segment_readers() {
        for fast_field in &warmup_info.fast_fields {
            let fast_fields = segment_reader.fast_fields().clone();
            let field_name = fast_field.name.clone();
            warmup_futures.push(Box::pin(async move {
                let handles = fast_fields
                    .list_dynamic_column_handles(&field_name)
                    .await
                    .map_err(|err| {
                        HelixDbError::Config(format!(
                            "failed to list text fast field warmup handles: {err}"
                        ))
                    })?;
                try_join_all(handles.into_iter().map(|handle| async move {
                    handle.file_slice().read_bytes_async().await.map(|_| ())
                }))
                .await
                .map(|_| ())
                .map_err(|err| {
                    HelixDbError::Config(format!(
                        "failed to warm text fast field '{}': {err}",
                        field_name
                    ))
                })
            }));
        }
    }
    try_join_all(warmup_futures).await.map(|_| ())
}

async fn warm_up_fieldnorms(
    searcher: &tantivy::Searcher,
    warmup_info: &WarmupInfo,
) -> Result<(), HelixDbError> {
    if !warmup_info.field_norms {
        return Ok(());
    }

    let mut warmup_futures: Vec<TextWarmupFuture> = Vec::new();
    for segment_reader in searcher.segment_readers() {
        let schema = segment_reader.schema();
        let fieldnorm_file = segment_reader.fieldnorms_readers().get_inner_file();
        for (field, field_entry) in schema.fields() {
            if !field_entry.is_indexed() {
                continue;
            }
            if let Some(fieldnorm_slice) = fieldnorm_file.open_read(field) {
                warmup_futures.push(Box::pin(async move {
                    fieldnorm_slice
                        .read_bytes_async()
                        .await
                        .map(|_| ())
                        .map_err(|err| {
                            HelixDbError::Config(format!("failed to warm text field norms: {err}"))
                        })
                }));
            }
        }
    }
    try_join_all(warmup_futures).await.map(|_| ())
}

/// Analysis bytes of the pending documents each overlay scored, by index
/// label, so a test bounds its own searches' analysis without observing
/// searches of tests running beside it.
#[cfg(test)]
pub(crate) static PENDING_ANALYSIS_BYTES: std::sync::Mutex<Vec<(String, u64)>> =
    std::sync::Mutex::new(Vec::new());

/// Pending documents one scoring step scores between cancellation checks.
const PENDING_SCORE_CHUNK: usize = 4_096;

/// Scores pending documents exactly as persisted splits score them.
///
/// Each document arrives analyzed ([`analyze_text_for_indexing`]), possibly
/// by an earlier search, and is scored from that analysis in place rather
/// than copied into an in-memory index, and only the `k` best are kept, so a
/// search's memory grows with `k`, not its documents. Every query term is
/// one OR clause weighted by Tantivy's BM25 for the caller-supplied
/// statistics, as each persisted term query weighs it; a document's field
/// norm and term frequencies are those indexing its token stream records. A
/// document matching no term never ranks, and hits rank by score, then
/// ascending entity ID, as the persisted collector ranks them. Clause scores
/// are summed in query-term order: Tantivy's own order varies with index
/// layout, so a document matching three or more terms may differ from its
/// published score in the last place, as it may between two persisted
/// layouts.
///
/// The caller restricts `documents` to the search's traversal scope and
/// selected them within `analysis_limit` of charged analysis, so documents
/// charged past it are an invariant violation rather than a limit a request
/// can reach. Scoring calls `check` before each step of at most 4,096
/// documents and stops with its error.
pub(crate) fn search_pending_documents(
    definition: &TextIndexDefinition,
    documents: &[(u64, Arc<IndexedTextAnalysis>)],
    analysis_limit: NonZeroU64,
    query: &str,
    k: usize,
    statistics: &crate::index_lifecycle::text::statistics::TextBm25Statistics,
    mut check: impl FnMut() -> Result<(), HelixDbError>,
) -> Result<Vec<TextSearchHit>, HelixDbError> {
    let terms = analyze_query_terms(definition.analyzer(), query);
    if documents.is_empty() || terms.is_empty() || k == 0 {
        return Ok(Vec::new());
    }
    let charged = documents
        .iter()
        .map(|(_, analysis)| analysis.retained_bytes())
        .fold(0, u64::saturating_add);
    if charged > analysis_limit.get() {
        return Err(HelixDbError::InvariantViolation(format!(
            "pending text analysis reached {charged} bytes past the {analysis_limit} its \
             selection was sized to"
        )));
    }
    #[cfg(test)]
    PENDING_ANALYSIS_BYTES
        .lock()
        .expect("pending analysis log is never poisoned")
        .push((definition.label().to_string(), charged));
    let (_, fields) = build_schema(definition.analyzer(), definition.positions_enabled());
    let weights = terms
        .iter()
        .map(|term| {
            tantivy::query::Bm25Weight::for_terms(
                statistics,
                &[Term::from_field_text(fields.body, term)],
            )
        })
        .collect::<tantivy::Result<Vec<_>>>()
        .map_err(|error| {
            HelixDbError::InvariantViolation(format!(
                "pending text statistics failed to weigh a query term: {error}"
            ))
        })?;
    // Analyzed query terms are unique and sorted, so each token finds its
    // clause by binary search; the counts are reused across documents rather
    // than allocated per document.
    debug_assert!(terms.is_sorted());
    let mut term_frequencies = vec![0_u32; terms.len()];
    let mut score = |analysis: &IndexedTextAnalysis| {
        term_frequencies.fill(0);
        analysis
            .pre_tokenized
            .tokens
            .iter()
            .filter_map(|token| terms.binary_search(&token.text).ok())
            .for_each(|clause| {
                term_frequencies[clause] = term_frequencies[clause].saturating_add(1);
            });
        let fieldnorm_id = tantivy::fieldnorm::FieldNormReader::fieldnorm_to_id(
            u32::try_from(analysis.statistics.token_count).unwrap_or(u32::MAX),
        );
        term_frequencies
            .iter()
            .zip(&weights)
            .filter(|(frequency, _)| **frequency > 0)
            .map(|(frequency, weight)| weight.score(fieldnorm_id, *frequency))
            .reduce(|total, score| total + score)
    };
    let rank = |left: &TextSearchHit, right: &TextSearchHit| {
        right
            .score
            .total_cmp(&left.score)
            .then_with(|| left.entity_id.cmp(&right.entity_id))
    };
    // Only a document among a step's `k` best, ties broken by entity ID, can
    // be among the `k` best overall.
    let mut hits = documents.chunks(PENDING_SCORE_CHUNK).try_fold(
        Vec::with_capacity(k.saturating_add(PENDING_SCORE_CHUNK).min(documents.len())),
        |mut best, chunk| {
            check()?;
            best.extend(chunk.iter().filter_map(|(entity_id, analysis)| {
                score(analysis).map(|score| TextSearchHit {
                    entity_id: *entity_id,
                    score,
                })
            }));
            if best.len() > k {
                best.select_nth_unstable_by(k - 1, rank);
                best.truncate(k);
            }
            Ok::<_, HelixDbError>(best)
        },
    )?;
    hits.sort_unstable_by(rank);
    Ok(hits)
}

pub(crate) fn build_reader(index: &Index) -> Result<IndexReader, HelixDbError> {
    let reader = index
        .reader_builder()
        .reload_policy(ReloadPolicy::Manual)
        .try_into()
        .map_err(|err| HelixDbError::Config(format!("failed to create Tantivy reader: {err}")))?;
    reader
        .reload()
        .map_err(|err| HelixDbError::Config(format!("failed to reload Tantivy reader: {err}")))?;
    Ok(reader)
}

pub(crate) fn search_reader_candidates_with_statistics(
    reader: &IndexReader,
    fields: TextSchemaFields,
    analyzer: TextAnalyzerKind,
    query: &str,
    k: usize,
    statistics: Option<&crate::index_lifecycle::text::statistics::TextBm25Statistics>,
    scope: &TextSearchScope,
) -> Result<Vec<TextSearchCandidate>, HelixDbError> {
    let terms = analyze_query_terms(analyzer, query);
    if terms.is_empty() || k == 0 {
        return Ok(Vec::new());
    }

    let searcher = reader.searcher();
    let entity_id_columns = searcher
        .segment_readers()
        .iter()
        .map(|segment_reader| {
            segment_reader
                .fast_fields()
                .u64(ENTITY_ID_FIELD_NAME)
                .map_err(|err| {
                    HelixDbError::InvariantViolation(format!(
                        "text index fast field '{ENTITY_ID_FIELD_NAME}' is unavailable: {err}"
                    ))
                })
        })
        .collect::<Result<Vec<_>, _>>()?;
    let logical_version_columns = searcher
        .segment_readers()
        .iter()
        .map(|segment_reader| {
            segment_reader
                .fast_fields()
                .u64(LOGICAL_VERSION_FIELD_NAME)
                .map_err(|err| {
                    HelixDbError::InvariantViolation(format!(
                        "text index fast field '{LOGICAL_VERSION_FIELD_NAME}' is unavailable: {err}"
                    ))
                })
        })
        .collect::<Result<Vec<_>, _>>()?;
    let clauses = terms
        .into_iter()
        .map(|term| {
            (
                Occur::Should,
                Box::new(TermQuery::new(
                    Term::from_field_text(fields.body, &term),
                    IndexRecordOption::WithFreqs,
                )) as Box<dyn tantivy::query::Query>,
            )
        })
        .collect::<Vec<_>>();
    let query = BooleanQuery::new(clauses);
    let collector = TopDocs::with_limit(k).tweak_score(|segment_reader| {
        let entity_ids = segment_reader
            .fast_fields()
            .u64(ENTITY_ID_FIELD_NAME)
            .expect("text entity fast field was validated before collector construction")
            .first_or_default_col(0);
        move |doc, score: f32| {
            debug_assert!(score.is_finite() && score >= 0.0);
            HitRank::new(score, entity_ids.get_val(doc))
        }
    });
    let docs = match scope {
        TextSearchScope::Restricted(candidates) => {
            let candidates = Arc::clone(candidates);
            let collector = FilterCollector::new(
                ENTITY_ID_FIELD_NAME.to_owned(),
                move |entity_id: u64| candidates.contains(entity_id),
                collector,
            );
            match statistics {
                Some(statistics) => {
                    searcher.search_with_statistics_provider(&query, &collector, statistics)
                }
                None => searcher.search(&query, &collector),
            }
        }
        TextSearchScope::Unrestricted => match statistics {
            Some(statistics) => {
                searcher.search_with_statistics_provider(&query, &collector, statistics)
            }
            None => searcher.search(&query, &collector),
        },
    }
    .map_err(|err| HelixDbError::Config(format!("failed to execute Tantivy search: {err}")))?;

    let mut hits = Vec::with_capacity(docs.len());
    for (rank, address) in docs {
        let entity_id = entity_id_columns
            .get(address.segment_ord as usize)
            .ok_or_else(|| {
                HelixDbError::InvariantViolation(format!(
                    "text search hit references missing segment ordinal {}",
                    address.segment_ord
                ))
            })?
            .first(address.doc_id)
            .ok_or_else(|| {
                HelixDbError::InvariantViolation(
                    "text index document is missing the entity_id field".into(),
                )
            })?;
        if entity_id != rank.entity_id.0 {
            return Err(HelixDbError::InvariantViolation(
                "text deterministic collector observed inconsistent entity IDs".to_string(),
            ));
        }
        if let Some(candidates) = scope.candidates()
            && !candidates.contains(entity_id)
        {
            return Err(HelixDbError::InvariantViolation(
                "restricted text search returned an ID outside its exact bitmap".to_string(),
            ));
        }
        let logical_version = logical_version_columns
            .get(address.segment_ord as usize)
            .ok_or_else(|| {
                HelixDbError::InvariantViolation(format!(
                    "text search hit references missing logical-version segment ordinal {}",
                    address.segment_ord
                ))
            })?
            .first(address.doc_id)
            .ok_or_else(|| {
                HelixDbError::InvariantViolation(
                    "text index document is missing the logical_version field".into(),
                )
            })?;
        hits.push(TextSearchCandidate {
            entity_id,
            logical_version,
            score: f32::from_bits(rank.score_bits),
        });
    }
    Ok(hits)
}

fn lookup_schema_fields(schema: &Schema) -> Result<TextSchemaFields, HelixDbError> {
    let entity_id = schema.get_field(ENTITY_ID_FIELD_NAME).map_err(|err| {
        HelixDbError::InvariantViolation(format!("text index schema missing entity_id: {err}"))
    })?;
    let logical_version = schema
        .get_field(LOGICAL_VERSION_FIELD_NAME)
        .map_err(|err| {
            HelixDbError::InvariantViolation(format!(
                "text index schema missing logical_version: {err}"
            ))
        })?;
    let body = schema.get_field(BODY_FIELD_NAME).map_err(|err| {
        HelixDbError::InvariantViolation(format!("text index schema missing body: {err}"))
    })?;
    Ok(TextSchemaFields {
        entity_id,
        logical_version,
        body,
    })
}

/// Canonical token accounting shared by indexing, statistics, queries, and warmup.
#[derive(Debug, Clone, PartialEq, Eq)]
pub(crate) struct AnalyzedText {
    pub(crate) token_count: u64,
    pub(crate) unique_terms: Vec<Bytes>,
}

/// Canonical foreground analysis reusable by statistics, pruning, and Tantivy.
#[derive(Debug, Clone, PartialEq, Eq)]
pub(crate) struct IndexedTextAnalysis {
    statistics: AnalyzedText,
    pre_tokenized: PreTokenizedString,
    retained_bytes: u64,
}

impl IndexedTextAnalysis {
    pub(crate) const fn statistics(&self) -> &AnalyzedText {
        &self.statistics
    }

    fn into_pre_tokenized_string(self) -> PreTokenizedString {
        self.pre_tokenized
    }

    /// Returns the analyzed text.
    pub(crate) fn text(&self) -> &str {
        &self.pre_tokenized.text
    }

    pub(crate) fn retained_bytes(&self) -> u64 {
        self.retained_bytes
    }

    /// Charges `budget` exactly what analyzing this text again under it
    /// would ([`analyze_text_for_indexing`]): [`Self::retained_bytes`] when
    /// it fits, or else the same refusal, at the same token, that analysis
    /// reports.
    pub(crate) fn recharge(
        &self,
        budget: &mut TextAnalysisMemoryBudget,
    ) -> Result<(), HelixDbError> {
        if budget.try_reserve(self.retained_bytes).is_ok() {
            return Ok(());
        }
        // Analysis charged the text, then each retained token in order, and
        // nothing else, so replaying those charges fails where it would.
        budget
            .try_reserve(u64::try_from(self.pre_tokenized.text.capacity()).unwrap_or(u64::MAX))?;
        self.pre_tokenized.tokens.iter().try_for_each(|token| {
            budget.try_reserve(indexed_token_charge(
                u64::try_from(token.text.len()).unwrap_or(u64::MAX),
            ))
        })?;
        Err(HelixDbError::InvariantViolation(
            "a text analysis's charges fit a budget its total did not".to_string(),
        ))
    }
}

/// Aggregate peak-memory admission for foreground text analysis.
///
/// The accounting intentionally overestimates allocator, token-vector,
/// unique-term, and Tantivy ownership so the admitted value is a safe upper
/// bound rather than a heap-profiler estimate. The budget is consumed before
/// each retained token is cloned or allocated.
#[derive(Debug)]
pub(crate) struct TextAnalysisMemoryBudget {
    limit: NonZeroU64,
    used: u64,
}

impl TextAnalysisMemoryBudget {
    pub(crate) const fn new(limit: NonZeroU64) -> Self {
        Self { limit, used: 0 }
    }

    /// Charges `additional` bytes, or fails with the charge it would reach
    /// past the limit and charges nothing.
    fn try_reserve(&mut self, additional: u64) -> Result<(), HelixDbError> {
        let observed = self.used.saturating_add(additional);
        if observed > self.limit.get() {
            return Err(HelixDbError::ActiveTextMutationLimitExceeded {
                resource: crate::error::ActiveTextMutationResource::AnalysisBytes,
                observed,
                limit: self.limit.get(),
            });
        }
        self.used = observed;
        Ok(())
    }

    #[cfg(test)]
    const fn used(&self) -> u64 {
        self.used
    }
}

/// Bytes a [`TextAnalysisMemoryBudget`] charges for one retained indexed token.
///
/// Conservatively covers vector over-allocation, owned token text,
/// unique-term tree/vector storage, and downstream Tantivy copies.
pub(crate) const fn indexed_token_charge(token_bytes: u64) -> u64 {
    const OVERHEAD: u64 = (core::mem::size_of::<Token>() * 3
        + core::mem::size_of::<Bytes>() * 2
        + core::mem::size_of::<usize>() * 6) as u64;
    OVERHEAD.saturating_add(token_bytes.saturating_mul(3))
}

/// Split bytes that do not grow with the document, rounded up to over twice
/// the largest measured: Tantivy's meta, managed, fast-field, field-norm,
/// store, and file footers, plus the bundle footer and hotcache.
const SINGLE_DOCUMENT_SPLIT_OVERHEAD: u64 = 16 * 1024;

/// Upper bound on the immutable split holding only one document that a
/// [`TextAnalysisMemoryBudget`] charged `analysis_bytes`.
///
/// The body is indexed but not stored. Beyond its fixed layout, a split
/// stores each distinct term in up to three places (its term-dictionary
/// block, the block index, and the hotcache's copy of that index) plus a few
/// bytes of frequency and position per token. Analysis charges every retained
/// token [`indexed_token_charge`] (over 280 bytes plus three per token byte)
/// on top of the text, and lowercasing grows a token to at most one and a
/// half times its text, so every token byte is charged more than three and a
/// half bytes. Adversarial documents measure below 0.71 of their charge
/// beyond the fixed layout
/// (`single_document_splits_stay_within_the_analysis_bound`).
pub(crate) const fn single_document_split_bytes(analysis_bytes: u64) -> u64 {
    SINGLE_DOCUMENT_SPLIT_OVERHEAD.saturating_add(analysis_bytes)
}

/// What indexing one document charges and retains, as admission sizes it.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) struct TextAnalysisTotals {
    /// Bytes [`analyze_text_for_indexing`] charges for an owned copy of the
    /// text whose capacity equals its length.
    pub(crate) analysis_bytes: u64,
    /// Bytes of the source text.
    pub(crate) text_bytes: u64,
    /// Distinct indexed terms.
    pub(crate) unique_terms: u64,
    /// Bytes of all distinct indexed terms together.
    pub(crate) unique_term_bytes: u64,
}

impl TextAnalysisTotals {
    /// Returns totals no analyzer exceeds for ASCII `text`, without running
    /// one; `None` for other text, whose lowercase forms can grow.
    ///
    /// Both tokenizers emit disjoint, non-empty substrings of the text.
    /// Lowercasing keeps an ASCII token's length, and English stemming only
    /// deletes a suffix or replaces it with an ASCII one no longer than it.
    /// An ASCII text of `L` bytes therefore yields at most `L` tokens holding
    /// at most `L` bytes, so every total is at most its value for `L` distinct
    /// one-byte terms.
    pub(crate) fn ascii_bound(text: &str) -> Option<Self> {
        text.is_ascii().then(|| {
            let bytes = u64::try_from(text.len()).unwrap_or(u64::MAX);
            Self {
                analysis_bytes: bytes.saturating_add(bytes.saturating_mul(indexed_token_charge(1))),
                text_bytes: bytes,
                unique_terms: bytes,
                unique_term_bytes: bytes,
            }
        })
    }
}

/// Analyzes `text` like [`analyze_text`] while charging `budget` exactly what
/// [`analyze_text_for_indexing`] charges for an owned copy of it whose
/// capacity equals its length.
///
/// Only distinct terms are retained, and analysis stops at the first token
/// the budget rejects, so sizing a document neither copies its text nor
/// keeps its token stream.
pub(crate) fn analyze_text_within_budget(
    analyzer: TextAnalyzerKind,
    text: &str,
    budget: &mut TextAnalysisMemoryBudget,
) -> Result<(AnalyzedText, TextAnalysisTotals), HelixDbError> {
    let charged_before = budget.used;
    let text_bytes = u64::try_from(text.len()).unwrap_or(u64::MAX);
    budget.try_reserve(text_bytes)?;
    let mut terms = BTreeSet::<Bytes>::new();
    let mut token_count = 0_u64;
    let mut text_analyzer = build_text_analyzer(analyzer);
    let mut stream = text_analyzer.token_stream(text);
    // Tantivy streams tokens through one reused buffer rather than an
    // iterator, and the loop returns at the first rejected charge.
    while stream.advance() {
        let term = stream.token().text.as_bytes();
        if term.is_empty() || term.len() > MAX_TOKEN_LEN {
            continue;
        }
        budget.try_reserve(indexed_token_charge(
            u64::try_from(term.len()).unwrap_or(u64::MAX),
        ))?;
        token_count = token_count
            .checked_add(1)
            .expect("an in-memory text cannot contain more than u64 tokens");
        if !terms.contains(term) {
            terms.insert(Bytes::copy_from_slice(term));
        }
    }
    let totals = TextAnalysisTotals {
        analysis_bytes: budget
            .used
            .checked_sub(charged_before)
            .expect("text analysis budget consumption is monotonic"),
        text_bytes,
        unique_terms: u64::try_from(terms.len()).unwrap_or(u64::MAX),
        unique_term_bytes: terms
            .iter()
            .map(|term| u64::try_from(term.len()).unwrap_or(u64::MAX))
            .fold(0, u64::saturating_add),
    };
    Ok((
        AnalyzedText {
            token_count,
            unique_terms: terms.into_iter().collect(),
        },
        totals,
    ))
}

/// Applies the production analyzer and Tantivy's postings token-length boundary.
pub(crate) fn analyze_text(analyzer: TextAnalyzerKind, text: &str) -> AnalyzedText {
    let mut terms = BTreeSet::new();
    let mut token_count = 0_u64;
    let mut text_analyzer = build_text_analyzer(analyzer);
    let mut stream = text_analyzer.token_stream(text);
    stream.process(&mut |token| {
        if !token.text.is_empty() && token.text.len() <= MAX_TOKEN_LEN {
            token_count = token_count
                .checked_add(1)
                .expect("an in-memory text cannot contain more than u64 tokens");
            terms.insert(Bytes::copy_from_slice(token.text.as_bytes()));
        }
    });
    drop(stream);
    AnalyzedText {
        token_count,
        unique_terms: terms.into_iter().collect(),
    }
}

/// Runs the production analyzer once while retaining Tantivy's exact token stream.
pub(crate) fn analyze_text_for_indexing(
    analyzer: TextAnalyzerKind,
    text: String,
    budget: &mut TextAnalysisMemoryBudget,
) -> Result<IndexedTextAnalysis, HelixDbError> {
    // One temporary tokenizer token remains bounded by MAX_TOKEN_LEN. All
    // request-retained memory is charged before cloning from that token.
    let retained_before = budget.used;
    budget.try_reserve(u64::try_from(text.capacity()).unwrap_or(u64::MAX))?;
    let mut terms = BTreeSet::new();
    let mut tokens = Vec::new();
    let mut analysis_error = None;
    let mut text_analyzer = build_text_analyzer(analyzer);
    let mut stream = text_analyzer.token_stream(&text);
    stream.process(&mut |token| {
        if analysis_error.is_some() {
            return;
        }
        if !token.text.is_empty() && token.text.len() <= MAX_TOKEN_LEN {
            if let Err(error) = budget.try_reserve(indexed_token_charge(
                u64::try_from(token.text.len()).unwrap_or(u64::MAX),
            )) {
                analysis_error = Some(error);
                return;
            }
            terms.insert(Bytes::copy_from_slice(token.text.as_bytes()));
            tokens.push(token.clone());
        }
    });
    drop(stream);
    if let Some(error) = analysis_error {
        return Err(error);
    }
    let retained_bytes = budget
        .used
        .checked_sub(retained_before)
        .expect("text analysis budget consumption is monotonic");
    Ok(IndexedTextAnalysis {
        statistics: AnalyzedText {
            token_count: u64::try_from(tokens.len())
                .expect("an in-memory text cannot contain more than u64 tokens"),
            unique_terms: terms.into_iter().collect(),
        },
        pre_tokenized: PreTokenizedString { text, tokens },
        retained_bytes,
    })
}

fn analyze_query_terms(analyzer: TextAnalyzerKind, query: &str) -> Vec<String> {
    analyze_text(analyzer, query)
        .unique_terms
        .into_iter()
        .map(|term| {
            String::from_utf8(term.to_vec()).expect("Tantivy analyzers emit valid UTF-8 terms")
        })
        .collect()
}

pub(crate) async fn upload_blob(
    store: &Arc<dyn ObjectStore>,
    db_path: &str,
    payload: &[u8],
) -> Result<TextBlobRef, HelixDbError> {
    let sha256 = Sha256::digest(payload);
    let mut hash = [0u8; 32];
    hash.copy_from_slice(&sha256);
    let location = blob_object_store_path(db_path, hash);
    store
        .put(
            &location,
            PutPayload::from_bytes(Bytes::copy_from_slice(payload)),
        )
        .await?;
    Ok(TextBlobRef {
        sha256: hash,
        size_bytes: payload.len() as u64,
    })
}

/// Publishes an already hashed Active split without copying or hashing it again.
pub(crate) async fn upload_prepared_blob(
    store: &Arc<dyn ObjectStore>,
    db_path: &str,
    payload: Bytes,
    split: work::SplitRef,
) -> Result<(), HelixDbError> {
    let payload_size = u64::try_from(payload.len()).unwrap_or(u64::MAX);
    if payload_size != split.blob().size() {
        return Err(HelixDbError::InvariantViolation(
            "prepared text upload size disagrees with its split reference".to_string(),
        ));
    }
    let location = blob_object_store_path(db_path, *split.blob().hash());
    store
        .put(&location, PutPayload::from_bytes(payload))
        .await?;
    Ok(())
}

/// Returns the canonical content-addressed object path for one text blob.
///
/// Uploads and reads share one constructor so content-addressed paths cannot
/// drift onto differently normalized database prefixes.
pub(crate) fn blob_object_store_path(db_path: &str, sha256: [u8; 32]) -> ObjectStorePath {
    let base = db_path.trim_matches('/');
    let hex = sha256_hex(sha256);
    if base.is_empty() {
        ObjectStorePath::from(format!("fts/blobs/{hex}"))
    } else {
        ObjectStorePath::from(format!("{base}/fts/blobs/{hex}"))
    }
}

fn sha256_hex(sha256: [u8; 32]) -> String {
    sha256.iter().map(|byte| format!("{byte:02x}")).collect()
}

#[cfg(test)]
mod tests;
