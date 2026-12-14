//! Bounded split-aware cache for immutable Tantivy text artifacts.

use std::collections::{hash_map, HashMap, HashSet, VecDeque};
use std::fs;
use std::io::{self, Read};
use std::num::NonZeroUsize;
use std::path::{Path, PathBuf};
use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::Arc;
use std::time::{Duration, Instant, SystemTime, UNIX_EPOCH};

use dashmap::DashMap;
use futures::{stream, StreamExt, TryStreamExt};
use parking_lot::Mutex;
use range_cache::{CacheCapacity, RangeCache};
use serde::{Deserialize, Serialize};
use sha2::{Digest, Sha256};
use slatedb::object_store::{ObjectStore, ObjectStoreExt};
use tantivy::{Index, IndexReader};
use tokio::fs as tokio_fs;
use tokio::io::AsyncWriteExt;
use tokio::sync::Mutex as AsyncMutex;
use tokio::task::JoinHandle;

use helix_grep::gram;

use crate::config::{self, TextAnalyzerKind};
use crate::error::HelixDbError;
use crate::search::substring::split::SubstringSplitFields;

use super::bundle_storage::{CachedSplitStorage, ObjectStoreSplitBundleStorage};
use super::caching_directory::CachingDirectory;
use super::hot_directory::HotDirectory;
use super::storage_directory::StorageDirectory;
use super::{
    blob_object_store_path, build_reader, decode_footer_cache_entry_bytes, lookup_schema_fields,
    open_split_directory_from_file, read_footer_cache_entry_from_file, register_analyzers,
    search_reader_candidates_with_statistics, validate_split_bundle_file, warm_searcher,
    TextSchemaFields, TextSearchCandidate, TextSplitRef,
};

const CACHE_DIR: &str = "fts-split-cache-v2";
const BLOBS_DIR: &str = "blobs";
const METADATA_DIR: &str = "metadata";
const STAGING_DIR: &str = "staging";
const DEMAND_TRACKER_LIMIT: usize = 4096;
const ACCESS_WRITE_INTERVAL: Duration = Duration::from_secs(60);
/// Age past which `cleanup_disk` removes a staging file. A download writes
/// its staging file as each chunk arrives and a hydration removes it
/// however it ends, so one untouched this long was left by a killed
/// process, never by a download still in flight in any handle.
const STAGING_ORPHAN_AGE: Duration = Duration::from_secs(60 * 60);

/// Validated cache tier retained by the FTS runtime.
#[derive(Debug, Clone, PartialEq, Eq)]
pub(crate) enum FtsCacheConfig {
    /// Memory-only split caching.
    Memory(config::FtsMemoryCacheConfig),
    /// Memory plus complete local split artifacts.
    Hybrid(config::FtsHybridCacheConfig),
}

impl FtsCacheConfig {
    const fn memory_bytes(&self) -> u64 {
        match self {
            Self::Memory(config) => config.memory_bytes(),
            Self::Hybrid(config) => config.memory_bytes(),
        }
    }

    const fn disk(&self) -> Option<&config::DiskCacheConfig> {
        match self {
            Self::Memory(_) => None,
            Self::Hybrid(config) => Some(config.disk()),
        }
    }

    const fn warm_concurrency(&self) -> usize {
        match self {
            Self::Memory(config) => config.warm_concurrency(),
            Self::Hybrid(config) => config.warm_concurrency(),
        }
    }

    const fn generation_grace_period(&self) -> Duration {
        match self {
            Self::Memory(config) => config.generation_grace_period(),
            Self::Hybrid(config) => config.generation_grace_period(),
        }
    }
}

/// Exact immutable identity for one text split.
#[derive(Debug, Clone, PartialEq, Eq, PartialOrd, Ord, Hash)]
pub(crate) struct TextSplitCacheKey {
    sha256: [u8; 32],
    blob_size: u64,
    footer_offset: u64,
    footer_len: u32,
    hotcache_len: u32,
    total_size: u64,
}

impl From<&TextSplitRef> for TextSplitCacheKey {
    fn from(split: &TextSplitRef) -> Self {
        Self {
            sha256: split.blob.sha256,
            blob_size: split.blob.size_bytes,
            footer_offset: split.footer_offset,
            footer_len: split.footer_len,
            hotcache_len: split.hotcache_len,
            total_size: split.total_size_bytes,
        }
    }
}

/// The schema a caller expects of a split: the kind of the generation that
/// references it. A cached split of another kind is corruption.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) enum SplitKind {
    /// A BM25 split.
    Ranked,
    /// A substring split of one gram scheme.
    Substring(gram::Scheme),
}

/// Range-cache bytes a substring split opened from its local artifact holds
/// at most. A substring split is up to 256 MiB, so such a split is charged
/// its hotcache plus this bound, never its whole size, and stays resident in
/// the memory tier.
const SUBSTRING_RANGE_CACHE_BYTES: u64 = 8 * 1024 * 1024;

impl SplitKind {
    /// The range-cache bytes an open split holds at most and its memory-tier
    /// charge.
    ///
    /// A split read from its local artifact serves a cache miss from the
    /// file, so a substring split bounds its range cache and is charged its
    /// hotcache plus that bound. A split read from the object store serves
    /// a synchronous read only from what a search warmed into its range
    /// cache, so evicting a warmed range mid-search would fail the search:
    /// such a split, and every ranked split, keeps and is charged its whole
    /// size.
    fn residency(self, split: &TextSplitRef, local: bool) -> (u64, u64) {
        match (self, local) {
            (Self::Substring(_), true) => {
                let range_cache = split.total_size_bytes.min(SUBSTRING_RANGE_CACHE_BYTES);
                (
                    range_cache,
                    u64::from(split.hotcache_len).saturating_add(range_cache),
                )
            }
            (Self::Ranked, _) | (Self::Substring(_), false) => {
                (split.total_size_bytes, split.total_size_bytes)
            }
        }
    }
}

/// The fields of an opened split, resolved for its kind.
#[derive(Clone, Copy)]
enum OpenedSplitFields {
    Ranked(TextSchemaFields),
    Substring(gram::Scheme, SubstringSplitFields),
}

pub(crate) struct OpenedTextSplit {
    index: Index,
    reader: IndexReader,
    fields: OpenedSplitFields,
    size_bytes: u64,
    backing: SplitBacking,
}

/// Where an opened split reads the byte ranges its searches miss in the
/// split's range cache.
enum SplitBacking {
    /// The object store, one request per missed range.
    Remote,
    /// The local artifact, leased so disk cleanup keeps it while the split
    /// stays open.
    Local { _lease: DiskArtifactLease },
}

impl OpenedTextSplit {
    /// The kind of generation the split belongs to.
    const fn kind(&self) -> SplitKind {
        match self.fields {
            OpenedSplitFields::Ranked(_) => SplitKind::Ranked,
            OpenedSplitFields::Substring(scheme, _) => SplitKind::Substring(scheme),
        }
    }

    /// The BM25 fields; a substring split has none.
    fn ranked_fields(&self) -> Result<TextSchemaFields, HelixDbError> {
        match self.fields {
            OpenedSplitFields::Ranked(fields) => Ok(fields),
            OpenedSplitFields::Substring(..) => Err(HelixDbError::IndexCatalogCorruption(
                "a BM25 search opened a substring split".to_string(),
            )),
        }
    }

    /// The reader and fields of a substring split; a BM25 split has none.
    pub(crate) fn substring_reader(
        &self,
    ) -> Result<(&IndexReader, SubstringSplitFields), HelixDbError> {
        match self.fields {
            OpenedSplitFields::Substring(_, fields) => Ok((&self.reader, fields)),
            OpenedSplitFields::Ranked(_) => Err(HelixDbError::IndexCatalogCorruption(
                "a substring search opened a BM25 split".to_string(),
            )),
        }
    }

    pub(crate) async fn warm(
        &self,
        analyzer: TextAnalyzerKind,
        query: &str,
    ) -> Result<(), HelixDbError> {
        let fields = self.ranked_fields()?;
        register_analyzers(&self.index, analyzer);
        warm_searcher(&self.reader, fields, analyzer, query).await
    }

    pub(crate) fn total_docs(&self) -> usize {
        self.reader.searcher().num_docs() as usize
    }

    pub(crate) fn search_candidates_with_statistics(
        &self,
        analyzer: TextAnalyzerKind,
        query: &str,
        limit: usize,
        statistics: Option<&crate::index_lifecycle::text::statistics::TextBm25Statistics>,
        scope: &super::TextSearchScope,
    ) -> Result<Vec<TextSearchCandidate>, HelixDbError> {
        let fields = self.ranked_fields()?;
        register_analyzers(&self.index, analyzer);
        search_reader_candidates_with_statistics(
            &self.reader,
            fields,
            analyzer,
            query,
            limit,
            statistics,
            scope,
        )
    }
}

struct MemoryEntry {
    split: Arc<OpenedTextSplit>,
    size_bytes: u64,
    access_tick: u64,
}

#[derive(Default)]
struct MemoryState {
    entries: HashMap<TextSplitCacheKey, MemoryEntry>,
    bytes: u64,
    tick: u64,
}

#[derive(Default)]
struct DemandTracker {
    counts: HashMap<TextSplitCacheKey, u8>,
    order: VecDeque<TextSplitCacheKey>,
}

impl DemandTracker {
    fn record_success(&mut self, key: TextSplitCacheKey) -> bool {
        if let Some(count) = self.counts.get_mut(&key) {
            if *count == 1 {
                *count = 2;
                return true;
            }
            return false;
        }
        self.counts.insert(key.clone(), 1);
        self.order.push_back(key);
        while self.order.len() > DEMAND_TRACKER_LIMIT {
            if let Some(oldest) = self.order.pop_front() {
                self.counts.remove(&oldest);
            }
        }
        false
    }
}

#[derive(Debug, Clone, Serialize, Deserialize)]
struct ArtifactMetadata {
    size_bytes: u64,
    last_access_unix_ms: u64,
}

#[derive(Default)]
struct FtsStats {
    memory_hits: AtomicU64,
    memory_misses: AtomicU64,
    memory_evictions: AtomicU64,
    disk_hits: AtomicU64,
    disk_misses: AtomicU64,
    disk_corruptions: AtomicU64,
    disk_evictions: AtomicU64,
    remote_opens: AtomicU64,
    open_failures: AtomicU64,
    singleflight_followers: AtomicU64,
    hydration_attempts: AtomicU64,
    hydration_completions: AtomicU64,
    hydration_failures: AtomicU64,
}

/// Runtime state for the split cache.
#[derive(Debug, Clone, Default, PartialEq, Eq, Serialize, Deserialize)]
pub struct FtsCacheStateSnapshot {
    /// Whether this process has an FTS cache instance.
    pub enabled: bool,
    /// Configured resident-memory ceiling.
    pub resolved_memory_budget_bytes: u64,
    /// Configured local-disk ceiling.
    pub resolved_disk_budget_bytes: u64,
    /// Namespaced disk-cache root, when enabled.
    pub disk_root: Option<String>,
    /// Split readers retained in memory.
    pub retained_split_count: u64,
    /// Conservative bytes charged to retained split readers.
    pub retained_split_bytes: u64,
    /// Complete validated split artifacts on local disk.
    pub disk_artifact_count: u64,
    /// Bytes occupied by complete split artifacts on local disk.
    pub disk_artifact_bytes: u64,
    /// Exact-key memory hits.
    pub memory_hits: u64,
    /// Exact-key memory misses.
    pub memory_misses: u64,
    /// LRU memory evictions.
    pub memory_evictions: u64,
    /// Validated local-artifact hits.
    pub disk_hits: u64,
    /// Missing local-artifact lookups.
    pub disk_misses: u64,
    /// Corrupt local artifacts discarded before fallback.
    pub disk_corruptions: u64,
    /// Local artifacts removed to enforce the disk budget.
    pub disk_evictions: u64,
    /// Split readers opened against remote range storage.
    pub remote_opens: u64,
    /// Split open failures across local and remote paths.
    pub open_failures: u64,
    /// Concurrent callers that joined an existing exact-key open.
    pub singleflight_followers: u64,
    /// Full-artifact hydration attempts.
    pub hydration_attempts: u64,
    /// Successful full-artifact hydrations, each counted after the disk trim
    /// that follows it.
    pub hydration_completions: u64,
    /// Failed full-artifact hydrations.
    pub hydration_failures: u64,
}

/// Summary of one explicit/startup FTS warm pass.
#[derive(Debug, Clone, Default, PartialEq, Eq, Serialize, Deserialize)]
pub struct FtsWarmSummary {
    /// Active text generations considered.
    pub generation_count: usize,
    /// Unique exact split identities considered.
    pub split_count: usize,
    /// Split readers opened successfully.
    pub opened_splits: usize,
    /// New complete disk artifacts published.
    pub hydrated_splits: usize,
    /// Remote bytes written into newly published artifacts.
    pub hydrated_bytes: u64,
    /// Best-effort open, hydration, cleanup, or lease errors.
    pub warm_errors: u64,
    /// End-to-end elapsed milliseconds for this warm pass.
    pub warm_elapsed_ms: u64,
}

struct DiskArtifactLease {
    sha256: [u8; 32],
    counts: Arc<Mutex<HashMap<[u8; 32], usize>>>,
}

impl DiskArtifactLease {
    fn acquire(sha256: [u8; 32], counts: &Arc<Mutex<HashMap<[u8; 32], usize>>>) -> Self {
        *counts.lock().entry(sha256).or_default() += 1;
        Self {
            sha256,
            counts: Arc::clone(counts),
        }
    }
}

impl Drop for DiskArtifactLease {
    fn drop(&mut self) {
        let mut counts = self.counts.lock();
        let Some(count) = counts.get_mut(&self.sha256) else {
            return;
        };
        *count -= 1;
        if *count == 0 {
            counts.remove(&self.sha256);
        }
    }
}

/// Removes a hydration's staging file when dropped, which includes an
/// aborted hydration dropped mid-download. After the rename that publishes
/// it, the staging name no longer exists and the removal finds nothing.
/// Only a killed process leaves a staging file, which `cleanup_disk`
/// removes once it is [`STAGING_ORPHAN_AGE`] old.
///
/// The unlink is synchronous because `Drop` cannot await, and one unlink is
/// short enough to run on a runtime thread.
struct StagingFileGuard(PathBuf);

impl Drop for StagingFileGuard {
    fn drop(&mut self) {
        let _ = fs::remove_file(&self.0);
    }
}

/// Whether a cache still runs disk cleanups.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum DiskCleanup {
    Open,
    /// [`FtsCache::close`] has waited out every cleanup; none runs again.
    Closed,
}

/// Test hook that `cleanup_disk` calls with an eviction candidate's hash.
#[cfg(test)]
type EvictionHook = Box<dyn FnMut([u8; 32]) + Send>;

pub(crate) struct FtsCache {
    db_path: String,
    object_store: Arc<dyn ObjectStore>,
    config: FtsCacheConfig,
    namespace: String,
    memory: Mutex<MemoryState>,
    inflight: DashMap<TextSplitCacheKey, Arc<AsyncMutex<()>>>,
    hydration_inflight: DashMap<[u8; 32], Arc<AsyncMutex<()>>>,
    validated: Mutex<HashSet<TextSplitCacheKey>>,
    artifact_leases: Arc<Mutex<HashMap<[u8; 32], usize>>>,
    access_writes: Mutex<HashMap<[u8; 32], Instant>>,
    demand: Mutex<DemandTracker>,
    tasks: AsyncMutex<Vec<JoinHandle<()>>>,
    /// Held by a disk cleanup until its blocking work ends, which outlives
    /// an abort of the task awaiting it.
    cleanup: Arc<AsyncMutex<DiskCleanup>>,
    stats: FtsStats,
    disk_artifact_count: AtomicU64,
    disk_artifact_bytes: AtomicU64,
    /// Called by `cleanup_disk` with each eviction candidate's hash just
    /// before it checks that candidate's lease, so a test can lease or
    /// remove the artifact at that exact point.
    #[cfg(test)]
    before_eviction: Mutex<Option<EvictionHook>>,
}

impl FtsCache {
    pub(crate) fn new(
        db_path: impl Into<String>,
        object_store: Arc<dyn ObjectStore>,
        config: FtsCacheConfig,
    ) -> Result<Self, HelixDbError> {
        let db_path = db_path.into();
        let namespace = hex_digest(db_path.as_bytes());
        if let Some(disk) = config.disk() {
            for directory in [
                disk.root().join(CACHE_DIR).join(&namespace).join(BLOBS_DIR),
                disk.root()
                    .join(CACHE_DIR)
                    .join(&namespace)
                    .join(METADATA_DIR),
                disk.root()
                    .join(CACHE_DIR)
                    .join(&namespace)
                    .join(STAGING_DIR),
            ] {
                fs::create_dir_all(&directory).map_err(|error| {
                    HelixDbError::Config(format!(
                        "failed to create FTS cache directory '{}': {error}",
                        directory.display()
                    ))
                })?;
            }
        }
        let (disk_artifact_count, disk_artifact_bytes) = disk_usage_sync(
            config
                .disk()
                .map(|disk| disk.root().join(CACHE_DIR).join(&namespace).join(BLOBS_DIR))
                .as_deref(),
        )?;
        Ok(Self {
            db_path,
            object_store,
            config,
            namespace,
            memory: Mutex::new(MemoryState::default()),
            inflight: DashMap::new(),
            hydration_inflight: DashMap::new(),
            validated: Mutex::new(HashSet::new()),
            artifact_leases: Arc::new(Mutex::new(HashMap::new())),
            access_writes: Mutex::new(HashMap::new()),
            demand: Mutex::new(DemandTracker::default()),
            tasks: AsyncMutex::new(Vec::new()),
            cleanup: Arc::new(AsyncMutex::new(DiskCleanup::Open)),
            stats: FtsStats::default(),
            disk_artifact_count: AtomicU64::new(disk_artifact_count),
            disk_artifact_bytes: AtomicU64::new(disk_artifact_bytes),
            #[cfg(test)]
            before_eviction: Mutex::new(None),
        })
    }

    /// Opens a BM25 split, or returns the open one.
    pub(crate) async fn get_or_open_split(
        self: &Arc<Self>,
        split: &TextSplitRef,
    ) -> Result<Arc<OpenedTextSplit>, HelixDbError> {
        self.get_or_open(split, SplitKind::Ranked).await
    }

    /// Opens a substring split of `scheme`, or returns the open one. Its
    /// schema must be exactly the scheme's: anything else is corruption.
    pub(crate) async fn get_or_open_substring_split(
        self: &Arc<Self>,
        split: &TextSplitRef,
        scheme: gram::Scheme,
    ) -> Result<Arc<OpenedTextSplit>, HelixDbError> {
        self.get_or_open(split, SplitKind::Substring(scheme)).await
    }

    /// Opens `split` as `kind`, or returns the open one when it is of that
    /// kind. Blobs are content-addressed, so one open as another kind is
    /// corruption, never a reason to open it again.
    async fn get_or_open(
        self: &Arc<Self>,
        split: &TextSplitRef,
        kind: SplitKind,
    ) -> Result<Arc<OpenedTextSplit>, HelixDbError> {
        let opened = self.get_or_open_any(split, kind).await?;
        if opened.kind() != kind {
            return Err(HelixDbError::IndexCatalogCorruption(format!(
                "split cache holds a {:?} split where a {kind:?} split was expected",
                opened.kind()
            )));
        }
        Ok(opened)
    }

    async fn get_or_open_any(
        self: &Arc<Self>,
        split: &TextSplitRef,
        kind: SplitKind,
    ) -> Result<Arc<OpenedTextSplit>, HelixDbError> {
        let key = TextSplitCacheKey::from(split);
        if let Some(entry) = self.memory_hit(&key) {
            self.stats.memory_hits.fetch_add(1, Ordering::Relaxed);
            return Ok(entry);
        }
        self.stats.memory_misses.fetch_add(1, Ordering::Relaxed);

        let gate = self
            .inflight
            .entry(key.clone())
            .or_insert_with(|| Arc::new(AsyncMutex::new(())))
            .clone();
        if Arc::strong_count(&gate) > 2 {
            self.stats
                .singleflight_followers
                .fetch_add(1, Ordering::Relaxed);
        }
        let guard = gate.lock().await;
        if let Some(entry) = self.memory_hit(&key) {
            drop(guard);
            self.inflight.remove(&key);
            return Ok(entry);
        }

        let disk = self.try_open_disk(split, &key, kind).await;
        let missed_disk = matches!(disk, Ok(None));
        let opened = match disk {
            Ok(Some(opened)) => Ok(opened),
            Ok(None) => self.open_remote(split, kind).await,
            Err(error) => {
                self.stats.disk_corruptions.fetch_add(1, Ordering::Relaxed);
                tracing::warn!(%error, "discarding invalid FTS disk artifact");
                self.remove_artifact(key.sha256).await;
                self.open_remote(split, kind).await
            }
        };
        let opened = match opened {
            Ok(opened) => opened,
            Err(error) => {
                drop(guard);
                self.inflight.remove(&key);
                return Err(error);
            }
        };
        let opened = Arc::new(opened);
        self.insert_memory(key.clone(), Arc::clone(&opened));
        // A hydration that published the artifact after this open missed it
        // dropped remote splits before this one was retained, so this one is
        // dropped here and the next search opens the artifact. A fallback
        // from an artifact that failed to open stays retained: that artifact
        // may survive its removal, and every search would then rehash it and
        // reopen the split remotely.
        if missed_disk
            && let Some(path) = self.artifact_path(key.sha256)
            && tokio_fs::try_exists(&path).await.unwrap_or(false)
        {
            self.evict_remote_entry(&key);
        }
        drop(guard);
        self.inflight.remove(&key);
        Ok(opened)
    }

    pub(crate) async fn after_successful_search(self: &Arc<Self>, split: TextSplitRef) {
        // A split larger than the whole disk tier would only evict the rest.
        if self
            .config
            .disk()
            .is_none_or(|disk| split.blob.size_bytes > disk.bytes() as u64)
        {
            return;
        }
        let key = TextSplitCacheKey::from(&split);
        if !self.demand.lock().record_success(key) {
            return;
        }
        let cache = Arc::downgrade(self);
        let handle = tokio::spawn(async move {
            let Some(cache) = cache.upgrade() else {
                return;
            };
            cache
                .stats
                .hydration_attempts
                .fetch_add(1, Ordering::Relaxed);
            match cache.ensure_artifact(&split).await {
                Ok(_) => {
                    if let Err(error) = cache.cleanup_disk().await {
                        tracing::warn!(%error, "FTS disk cleanup failed after demand hydration");
                    }
                    // Last, so a completion seen in a snapshot means the
                    // task, trim included, has finished.
                    cache
                        .stats
                        .hydration_completions
                        .fetch_add(1, Ordering::Relaxed);
                }
                Err(error) => {
                    cache
                        .stats
                        .hydration_failures
                        .fetch_add(1, Ordering::Relaxed);
                    tracing::warn!(%error, "FTS demand hydration failed");
                }
            }
        });
        let mut handles = self.tasks.lock().await;
        handles.retain(|handle| !handle.is_finished());
        handles.push(handle);
    }

    pub(crate) async fn warm_splits(
        self: &Arc<Self>,
        generation_count: usize,
        mut splits: Vec<TextSplitRef>,
    ) -> FtsWarmSummary {
        let start = Instant::now();
        splits.sort_by_key(|split| TextSplitCacheKey::from(split));
        splits.dedup_by(|left, right| {
            TextSplitCacheKey::from(&*left) == TextSplitCacheKey::from(&*right)
        });
        let split_count = splits.len();
        let opened = Arc::new(AtomicU64::new(0));
        let hydrated = Arc::new(AtomicU64::new(0));
        let hydrated_bytes = Arc::new(AtomicU64::new(0));
        let errors = Arc::new(AtomicU64::new(0));

        stream::iter(splits)
            .for_each_concurrent(self.config.warm_concurrency(), |split| {
                let cache = Arc::clone(self);
                let opened = Arc::clone(&opened);
                let hydrated = Arc::clone(&hydrated);
                let hydrated_bytes = Arc::clone(&hydrated_bytes);
                let errors = Arc::clone(&errors);
                async move {
                    if cache
                        .config
                        .disk()
                        .is_some_and(|disk| split.blob.size_bytes <= disk.bytes() as u64)
                    {
                        match cache.ensure_artifact(&split).await {
                            Ok(bytes) => {
                                if bytes > 0 {
                                    hydrated.fetch_add(1, Ordering::Relaxed);
                                    hydrated_bytes.fetch_add(bytes, Ordering::Relaxed);
                                }
                            }
                            Err(error) => {
                                errors.fetch_add(1, Ordering::Relaxed);
                                tracing::warn!(%error, "FTS startup disk hydration failed");
                            }
                        }
                    }
                    match cache.get_or_open_split(&split).await {
                        Ok(_) => {
                            opened.fetch_add(1, Ordering::Relaxed);
                        }
                        Err(error) => {
                            errors.fetch_add(1, Ordering::Relaxed);
                            tracing::warn!(%error, "FTS startup split open failed");
                        }
                    }
                }
            })
            .await;
        if let Err(error) = self.cleanup_disk().await {
            errors.fetch_add(1, Ordering::Relaxed);
            tracing::warn!(%error, "FTS startup disk cleanup failed");
        }

        FtsWarmSummary {
            generation_count,
            split_count,
            opened_splits: opened.load(Ordering::Relaxed) as usize,
            hydrated_splits: hydrated.load(Ordering::Relaxed) as usize,
            hydrated_bytes: hydrated_bytes.load(Ordering::Relaxed),
            warm_errors: errors.load(Ordering::Relaxed),
            warm_elapsed_ms: start.elapsed().as_millis() as u64,
        }
    }

    pub(crate) fn snapshot(&self) -> FtsCacheStateSnapshot {
        let (retained_split_count, retained_split_bytes) = {
            let memory = self.memory.lock();
            (memory.entries.len() as u64, memory.bytes)
        };
        FtsCacheStateSnapshot {
            enabled: true,
            resolved_memory_budget_bytes: self.config.memory_bytes(),
            resolved_disk_budget_bytes: self.config.disk().map_or(0, |disk| disk.bytes() as u64),
            disk_root: self
                .config
                .disk()
                .map(|disk| disk.root().display().to_string()),
            retained_split_count,
            retained_split_bytes,
            disk_artifact_count: self.disk_artifact_count.load(Ordering::Relaxed),
            disk_artifact_bytes: self.disk_artifact_bytes.load(Ordering::Relaxed),
            memory_hits: self.stats.memory_hits.load(Ordering::Relaxed),
            memory_misses: self.stats.memory_misses.load(Ordering::Relaxed),
            memory_evictions: self.stats.memory_evictions.load(Ordering::Relaxed),
            disk_hits: self.stats.disk_hits.load(Ordering::Relaxed),
            disk_misses: self.stats.disk_misses.load(Ordering::Relaxed),
            disk_corruptions: self.stats.disk_corruptions.load(Ordering::Relaxed),
            disk_evictions: self.stats.disk_evictions.load(Ordering::Relaxed),
            remote_opens: self.stats.remote_opens.load(Ordering::Relaxed),
            open_failures: self.stats.open_failures.load(Ordering::Relaxed),
            singleflight_followers: self.stats.singleflight_followers.load(Ordering::Relaxed),
            hydration_attempts: self.stats.hydration_attempts.load(Ordering::Relaxed),
            hydration_completions: self.stats.hydration_completions.load(Ordering::Relaxed),
            hydration_failures: self.stats.hydration_failures.load(Ordering::Relaxed),
        }
    }

    pub(crate) async fn close(&self) {
        let handles = {
            let mut tasks = self.tasks.lock().await;
            core::mem::take(&mut *tasks)
        };
        for handle in &handles {
            handle.abort();
        }
        for handle in handles {
            let _ = handle.await;
        }
        // An aborted task's blocking cleanup still holds the lock, so every
        // deletion ends before the caller releases the cache directory.
        *self.cleanup.lock().await = DiskCleanup::Closed;
    }

    fn memory_hit(&self, key: &TextSplitCacheKey) -> Option<Arc<OpenedTextSplit>> {
        let mut memory = self.memory.lock();
        memory.tick = memory.tick.wrapping_add(1);
        let tick = memory.tick;
        let entry = memory.entries.get_mut(key)?;
        entry.access_tick = tick;
        Some(Arc::clone(&entry.split))
    }

    fn insert_memory(&self, key: TextSplitCacheKey, split: Arc<OpenedTextSplit>) {
        let memory_bytes = self.config.memory_bytes();
        if split.size_bytes > memory_bytes {
            return;
        }
        let mut memory = self.memory.lock();
        memory.tick = memory.tick.wrapping_add(1);
        let tick = memory.tick;
        if memory.entries.contains_key(&key) {
            return;
        }
        memory.bytes = memory.bytes.saturating_add(split.size_bytes);
        memory.entries.insert(
            key,
            MemoryEntry {
                size_bytes: split.size_bytes,
                split,
                access_tick: tick,
            },
        );
        while memory.bytes > memory_bytes {
            let Some(victim) = memory
                .entries
                .iter()
                .min_by_key(|(_, entry)| entry.access_tick)
                .map(|(key, _)| key.clone())
            else {
                break;
            };
            if let Some(entry) = memory.entries.remove(&victim) {
                memory.bytes = memory.bytes.saturating_sub(entry.size_bytes);
                self.stats.memory_evictions.fetch_add(1, Ordering::Relaxed);
            }
        }
    }

    /// Drops `key`'s retained split if it reads the object store, so the
    /// next search reopens the split from its local artifact.
    ///
    /// Called once the artifact is published: by [`Self::ensure_artifact`]
    /// for splits retained before it, and by [`Self::get_or_open_split`] for
    /// a remote open that missed the disk before the publication. A split
    /// already reopened from disk stays retained, and searches still holding
    /// a dropped split finish on it.
    fn evict_remote_entry(&self, key: &TextSplitCacheKey) {
        let mut memory = self.memory.lock();
        let hash_map::Entry::Occupied(entry) = memory.entries.entry(key.clone()) else {
            return;
        };
        if matches!(entry.get().split.backing, SplitBacking::Local { .. }) {
            return;
        }
        let evicted = entry.remove();
        memory.bytes = memory
            .bytes
            .checked_sub(evicted.size_bytes)
            .expect("retained bytes include every retained split");
    }

    async fn open_remote(
        &self,
        split: &TextSplitRef,
        kind: SplitKind,
    ) -> Result<OpenedTextSplit, HelixDbError> {
        self.stats.remote_opens.fetch_add(1, Ordering::Relaxed);
        let result = async {
            let blob_path = blob_object_store_path(&self.db_path, split.blob.sha256);
            let footer = Arc::new(decode_footer_cache_entry_bytes(
                &self
                    .object_store
                    .get_range(&blob_path, split.footer_offset..split.total_size_bytes)
                    .await?,
                split,
            )?);
            let (range_cache_bytes, charge) = kind.residency(split, false);
            let range_cache = split_range_cache(range_cache_bytes)?;
            let storage: Arc<dyn super::bundle_storage::SplitStorage> =
                Arc::new(ObjectStoreSplitBundleStorage::new(
                    Arc::clone(&self.object_store),
                    blob_path,
                    Arc::clone(&footer.footer),
                ));
            let directory = StorageDirectory::new(Arc::new(CachedSplitStorage::new(
                storage,
                range_cache.clone(),
            )));
            open_entry_from_directory(
                directory,
                footer.hotcache_bytes.as_ref(),
                kind,
                charge,
                range_cache,
                SplitBacking::Remote,
            )
        }
        .await;
        if result.is_err() {
            self.stats.open_failures.fetch_add(1, Ordering::Relaxed);
        }
        result
    }

    async fn try_open_disk(
        &self,
        split: &TextSplitRef,
        key: &TextSplitCacheKey,
        kind: SplitKind,
    ) -> Result<Option<OpenedTextSplit>, HelixDbError> {
        let Some(path) = self.artifact_path(split.blob.sha256) else {
            return Ok(None);
        };
        // Leased before the first check, so eviction cannot delete the
        // artifact while it is hashed and then report it corrupt.
        let lease = DiskArtifactLease::acquire(split.blob.sha256, &self.artifact_leases);
        if !tokio_fs::try_exists(&path).await.unwrap_or(false) {
            self.stats.disk_misses.fetch_add(1, Ordering::Relaxed);
            return Ok(None);
        }
        self.validate_artifact(path.clone(), split.clone(), key.clone())
            .await?;
        let path_for_open = path.clone();
        let split_for_open = split.clone();
        let opened = tokio::task::spawn_blocking(move || {
            let footer = read_footer_cache_entry_from_file(&path_for_open, &split_for_open)?;
            let directory = open_split_directory_from_file(&path_for_open)?;
            let (range_cache_bytes, charge) = kind.residency(&split_for_open, true);
            let range_cache = split_range_cache(range_cache_bytes)?;
            open_entry_from_directory(
                directory,
                footer.hotcache_bytes.as_ref(),
                kind,
                charge,
                range_cache,
                SplitBacking::Local { _lease: lease },
            )
        })
        .await
        .map_err(|error| HelixDbError::Config(format!("FTS disk open task failed: {error}")))??;
        self.stats.disk_hits.fetch_add(1, Ordering::Relaxed);
        self.note_access(split.blob.sha256, split.blob.size_bytes)
            .await;
        Ok(Some(opened))
    }

    /// Accepts a published artifact whose key this cache has recorded as
    /// hashed in full, if its length still matches, and otherwise verifies
    /// it in full and records the key.
    async fn validate_artifact(
        &self,
        path: PathBuf,
        split: TextSplitRef,
        key: TextSplitCacheKey,
    ) -> Result<(), HelixDbError> {
        if self.validated.lock().contains(&key) {
            let size = tokio_fs::metadata(&path)
                .await
                .map_err(|error| HelixDbError::Config(error.to_string()))?
                .len();
            if size == split.total_size_bytes {
                return Ok(());
            }
        }
        verify_artifact(path, split).await?;
        self.validated.lock().insert(key);
        Ok(())
    }

    async fn ensure_artifact(&self, split: &TextSplitRef) -> Result<u64, HelixDbError> {
        if self.config.disk().is_none() {
            return Ok(0);
        }
        let gate = self
            .hydration_inflight
            .entry(split.blob.sha256)
            .or_insert_with(|| Arc::new(AsyncMutex::new(())))
            .clone();
        let guard = gate.lock().await;
        // Held until the artifact has metadata: eviction would otherwise
        // delete it mid-validation, or once published, as never used.
        let _lease = DiskArtifactLease::acquire(split.blob.sha256, &self.artifact_leases);
        let key = TextSplitCacheKey::from(split);
        if let Some(path) = self.artifact_path(split.blob.sha256)
            && tokio_fs::try_exists(&path).await.unwrap_or(false)
        {
            if self
                .validate_artifact(path.clone(), split.clone(), key.clone())
                .await
                .is_ok()
            {
                self.note_access(split.blob.sha256, split.blob.size_bytes)
                    .await;
                drop(guard);
                self.hydration_inflight.remove(&split.blob.sha256);
                self.evict_remote_entry(&key);
                return Ok(0);
            }
            self.remove_artifact(split.blob.sha256).await;
        }
        // No valid copy is published, so an earlier validation of this key,
        // say before another cache evicted it, vouches for nothing.
        self.validated.lock().remove(&key);

        let final_path = self
            .artifact_path(split.blob.sha256)
            .expect("disk-enabled cache has an artifact path");
        let staging = self
            .staging_dir()
            .expect("disk-enabled cache has a staging directory")
            .join(format!(
                "{}.{}.tmp",
                sha_hex(split.blob.sha256),
                uuid::Uuid::new_v4()
            ));
        let _staging_guard = StagingFileGuard(staging.clone());
        let object_path = blob_object_store_path(&self.db_path, split.blob.sha256);
        let result = async {
            let response = self.object_store.get(&object_path).await?;
            let mut stream = response.into_stream();
            // Created synchronously, with no await between the guard and the
            // file. An abort during an asynchronous create would run the
            // guard first, and the create would then finish on the blocking
            // pool and leave the file. One create is short enough to run on
            // a runtime thread.
            let mut file = fs::File::create(&staging)
                .map(tokio_fs::File::from_std)
                .map_err(|error| {
                    HelixDbError::Config(format!(
                        "failed to create FTS staging file '{}': {error}",
                        staging.display()
                    ))
                })?;
            while let Some(chunk) = stream.try_next().await? {
                file.write_all(&chunk).await.map_err(|error| {
                    HelixDbError::Config(format!(
                        "failed to write FTS staging file '{}': {error}",
                        staging.display()
                    ))
                })?;
            }
            file.sync_all().await.map_err(|error| {
                HelixDbError::Config(format!(
                    "failed to sync FTS staging file '{}': {error}",
                    staging.display()
                ))
            })?;
            drop(file);
            // Always hashed in full, never vouched for by `validated`: a
            // concurrent open may have recorded this key for another
            // handle's published copy, which says nothing about this file.
            verify_artifact(staging.clone(), split.clone()).await?;
            let published = match tokio_fs::rename(&staging, &final_path).await {
                Ok(()) => true,
                Err(error) if tokio_fs::try_exists(&final_path).await.unwrap_or(false) => {
                    tracing::debug!(%error, "FTS artifact won publication race");
                    false
                }
                Err(error) => {
                    return Err(HelixDbError::Config(format!(
                        "failed to publish FTS artifact '{}' -> '{}': {error}",
                        staging.display(),
                        final_path.display()
                    )));
                }
            };
            sync_parent(final_path.clone()).await?;
            if published {
                self.validated.lock().insert(key.clone());
                let size = tokio_fs::metadata(&final_path)
                    .await
                    .map_err(|error| HelixDbError::Config(error.to_string()))?
                    .len();
                self.disk_artifact_count.fetch_add(1, Ordering::Relaxed);
                self.disk_artifact_bytes.fetch_add(size, Ordering::Relaxed);
            }
            self.write_metadata(split.blob.sha256, split.blob.size_bytes)
                .await?;
            Ok(split.blob.size_bytes)
        }
        .await;
        drop(guard);
        self.hydration_inflight.remove(&split.blob.sha256);
        result.inspect(|_| self.evict_remote_entry(&key))
    }

    /// Evicts the least recently used disk artifacts down to the disk budget,
    /// skipping leased ones and any used within the grace period. First it
    /// removes staging files older than [`STAGING_ORPHAN_AGE`], which only
    /// a killed process leaves behind.
    ///
    /// Runs on the blocking pool, because each eviction unlinks
    /// synchronously while it holds the lease lock. Aborting the calling task
    /// does not stop that work, so it holds the cleanup lock until it ends:
    /// [`Self::close`] waits for it, and once closed no cleanup runs.
    pub(crate) async fn cleanup_disk(self: &Arc<Self>) -> Result<(), HelixDbError> {
        let (Some(disk), Some(blob_dir), Some(staging_dir)) =
            (self.config.disk(), self.blob_dir(), self.staging_dir())
        else {
            return Ok(());
        };
        let cleanup = Arc::clone(&self.cleanup).lock_owned().await;
        if *cleanup == DiskCleanup::Closed {
            return Ok(());
        }
        let budget = disk.bytes() as u64;
        let cache = Arc::clone(self);
        tokio::task::spawn_blocking(move || {
            let _cleanup = cleanup;
            let now = SystemTime::now();
            fs::read_dir(&staging_dir)
                .into_iter()
                .flatten()
                .flatten()
                .map(|entry| entry.path())
                .filter(|path| {
                    path.extension().is_some_and(|extension| extension == "tmp")
                        && fs::metadata(path)
                            .and_then(|metadata| metadata.modified())
                            .is_ok_and(|modified| {
                                now.duration_since(modified).unwrap_or_default()
                                    >= STAGING_ORPHAN_AGE
                            })
                })
                .for_each(|path| {
                    let _ = fs::remove_file(path);
                });

            let entries = read_disk_entries(&blob_dir, cache.metadata_dir().as_deref())?;
            let mut total = entries.iter().map(|entry| entry.size).sum::<u64>();
            for entry in entries {
                if total <= budget {
                    break;
                }
                if now.duration_since(entry.last_access).unwrap_or_default()
                    < cache.config.generation_grace_period()
                {
                    continue;
                }
                #[cfg(test)]
                {
                    if let Some(hook) = cache.before_eviction.lock().as_mut() {
                        hook(entry.sha256);
                    }
                }
                // The lease check and the unlinks happen under the lease
                // lock, which `DiskArtifactLease::acquire` also takes. A
                // reader that leases this artifact at any point either
                // finds it gone at its first check, a plain miss, or has
                // its lease seen here. A copy of the leases taken earlier
                // would miss a later lease and delete the file while it is
                // hashed or opened.
                let removed = {
                    let leases = cache.artifact_leases.lock();
                    if leases.contains_key(&entry.sha256) {
                        continue;
                    }
                    let removed = fs::remove_file(&entry.path);
                    if removed.is_ok()
                        && let Some(metadata) = cache.metadata_path(entry.sha256)
                    {
                        let _ = fs::remove_file(metadata);
                    }
                    removed
                };
                match removed {
                    Ok(()) => {
                        atomic_saturating_sub(&cache.disk_artifact_count, 1);
                        atomic_saturating_sub(&cache.disk_artifact_bytes, entry.size);
                        cache.stats.disk_evictions.fetch_add(1, Ordering::Relaxed);
                    }
                    // Another trim listed it too and evicted it first, so
                    // that trim counts the eviction; this one carries on.
                    Err(error) if error.kind() == io::ErrorKind::NotFound => {}
                    Err(error) => {
                        return Err(HelixDbError::Config(format!(
                            "failed to evict FTS artifact '{}': {error}",
                            entry.path.display()
                        )));
                    }
                }
                cache
                    .validated
                    .lock()
                    .retain(|key| key.sha256 != entry.sha256);
                total = total.saturating_sub(entry.size);
            }
            Ok(())
        })
        .await
        .map_err(|error| HelixDbError::Config(format!("FTS disk cleanup task failed: {error}")))?
    }

    async fn note_access(&self, sha256: [u8; 32], size: u64) {
        let should_write = {
            let mut writes = self.access_writes.lock();
            match writes.get(&sha256) {
                Some(last) if last.elapsed() < ACCESS_WRITE_INTERVAL => false,
                _ => {
                    writes.insert(sha256, Instant::now());
                    true
                }
            }
        };
        if should_write && let Err(error) = self.write_metadata(sha256, size).await {
            tracing::warn!(%error, "failed to update FTS artifact access metadata");
        }
    }

    async fn write_metadata(&self, sha256: [u8; 32], size_bytes: u64) -> Result<(), HelixDbError> {
        let Some(path) = self.metadata_path(sha256) else {
            return Ok(());
        };
        let temporary = path.with_extension(format!("{}.tmp", uuid::Uuid::new_v4()));
        let payload = serde_json::to_vec(&ArtifactMetadata {
            size_bytes,
            last_access_unix_ms: unix_ms(SystemTime::now()),
        })
        .map_err(|error| HelixDbError::Config(error.to_string()))?;
        tokio_fs::write(&temporary, payload)
            .await
            .map_err(|error| {
                HelixDbError::Config(format!(
                    "failed to write FTS metadata '{}': {error}",
                    temporary.display()
                ))
            })?;
        tokio_fs::rename(&temporary, &path).await.map_err(|error| {
            HelixDbError::Config(format!(
                "failed to publish FTS metadata '{}': {error}",
                path.display()
            ))
        })
    }

    async fn remove_artifact(&self, sha256: [u8; 32]) {
        if let Some(path) = self.artifact_path(sha256) {
            let size = tokio_fs::metadata(&path).await.ok().map(|meta| meta.len());
            if tokio_fs::remove_file(path).await.is_ok() {
                atomic_saturating_sub(&self.disk_artifact_count, 1);
                if let Some(size) = size {
                    atomic_saturating_sub(&self.disk_artifact_bytes, size);
                }
            }
        }
        if let Some(path) = self.metadata_path(sha256) {
            let _ = tokio_fs::remove_file(path).await;
        }
        self.validated.lock().retain(|key| key.sha256 != sha256);
    }

    fn namespace_root(&self) -> Option<PathBuf> {
        Some(
            self.config
                .disk()?
                .root()
                .join(CACHE_DIR)
                .join(&self.namespace),
        )
    }

    fn blob_dir(&self) -> Option<PathBuf> {
        Some(self.namespace_root()?.join(BLOBS_DIR))
    }

    fn metadata_dir(&self) -> Option<PathBuf> {
        Some(self.namespace_root()?.join(METADATA_DIR))
    }

    fn staging_dir(&self) -> Option<PathBuf> {
        Some(self.namespace_root()?.join(STAGING_DIR))
    }

    fn artifact_path(&self, sha256: [u8; 32]) -> Option<PathBuf> {
        Some(self.blob_dir()?.join(format!("{}.split", sha_hex(sha256))))
    }

    fn metadata_path(&self, sha256: [u8; 32]) -> Option<PathBuf> {
        Some(
            self.metadata_dir()?
                .join(format!("{}.json", sha_hex(sha256))),
        )
    }
}

/// Opens one split of `kind`, charged `size_bytes` in the memory tier. Its
/// schema must be the kind's.
fn open_entry_from_directory(
    directory: impl tantivy::Directory + 'static,
    hotcache: &[u8],
    kind: SplitKind,
    size_bytes: u64,
    range_cache: RangeCache<PathBuf>,
    backing: SplitBacking,
) -> Result<OpenedTextSplit, HelixDbError> {
    let cached: Arc<dyn tantivy::Directory> =
        Arc::new(CachingDirectory::new(Arc::new(directory), range_cache));
    let hot = HotDirectory::open(cached, hotcache)?;
    let index = Index::open(hot).map_err(|error| {
        HelixDbError::Config(format!(
            "failed to open split-backed Tantivy index: {error}"
        ))
    })?;
    let fields = match kind {
        SplitKind::Ranked => OpenedSplitFields::Ranked(lookup_schema_fields(&index.schema())?),
        SplitKind::Substring(scheme) => {
            OpenedSplitFields::Substring(scheme, SubstringSplitFields::of(&index.schema(), scheme)?)
        }
    };
    let reader = build_reader(&index)?;
    Ok(OpenedTextSplit {
        index,
        reader,
        fields,
        size_bytes,
        backing,
    })
}

/// Checks a split file's bundle layout and its full SHA-256.
async fn verify_artifact(path: PathBuf, split: TextSplitRef) -> Result<(), HelixDbError> {
    tokio::task::spawn_blocking(move || {
        validate_split_bundle_file(&path, &split)?;
        let mut file = fs::File::open(&path).map_err(|error| {
            HelixDbError::Config(format!(
                "failed to hash FTS artifact '{}': {error}",
                path.display()
            ))
        })?;
        let mut digest = Sha256::new();
        let mut buffer = [0_u8; 64 * 1024];
        loop {
            let read = file.read(&mut buffer).map_err(|error| {
                HelixDbError::Config(format!(
                    "failed to hash FTS artifact '{}': {error}",
                    path.display()
                ))
            })?;
            if read == 0 {
                break;
            }
            digest.update(&buffer[..read]);
        }
        let actual: [u8; 32] = digest.finalize().into();
        if actual != split.blob.sha256 {
            return Err(HelixDbError::Config(format!(
                "cached FTS split '{}' hash mismatch",
                path.display()
            )));
        }
        Ok(())
    })
    .await
    .map_err(|error| HelixDbError::Config(format!("FTS validation task failed: {error}")))?
}

fn split_range_cache(size_bytes: u64) -> Result<RangeCache<PathBuf>, HelixDbError> {
    let cache_bytes = usize::try_from(size_bytes)
        .map_err(|_| HelixDbError::Config("text split size exceeds platform limits".into()))?;
    let capacity = NonZeroUsize::new(cache_bytes)
        .ok_or_else(|| HelixDbError::Config("text split cache size must be non-zero".into()))?;
    Ok(RangeCache::new(CacheCapacity::Bounded(capacity)))
}

struct DiskEntry {
    sha256: [u8; 32],
    path: PathBuf,
    size: u64,
    last_access: SystemTime,
}

fn read_disk_entries(
    blob_dir: &Path,
    metadata_dir: Option<&Path>,
) -> Result<Vec<DiskEntry>, HelixDbError> {
    let mut entries = Vec::new();
    for entry in fs::read_dir(blob_dir).map_err(|error| {
        HelixDbError::Config(format!(
            "failed to scan FTS cache '{}': {error}",
            blob_dir.display()
        ))
    })? {
        let entry = entry.map_err(|error| HelixDbError::Config(error.to_string()))?;
        let path = entry.path();
        let Some(stem) = path.file_stem().and_then(|stem| stem.to_str()) else {
            continue;
        };
        let Some(sha256) = parse_sha(stem) else {
            continue;
        };
        let size = entry
            .metadata()
            .map_err(|error| HelixDbError::Config(error.to_string()))?
            .len();
        let metadata = metadata_dir
            .map(|dir| dir.join(format!("{stem}.json")))
            .and_then(|path| fs::read(path).ok())
            .and_then(|bytes| serde_json::from_slice::<ArtifactMetadata>(&bytes).ok());
        let last_access = metadata
            .map(|metadata| UNIX_EPOCH + Duration::from_millis(metadata.last_access_unix_ms))
            .unwrap_or(UNIX_EPOCH);
        entries.push(DiskEntry {
            sha256,
            path,
            size,
            last_access,
        });
    }
    entries.sort_by_key(|entry| entry.last_access);
    Ok(entries)
}

fn disk_usage_sync(root: Option<&Path>) -> Result<(u64, u64), HelixDbError> {
    let Some(root) = root else {
        return Ok((0, 0));
    };
    let mut count = 0_u64;
    let mut bytes = 0_u64;
    for entry in fs::read_dir(root)
        .map_err(|error| HelixDbError::Config(format!("failed to scan FTS cache: {error}")))?
    {
        let entry = entry.map_err(|error| HelixDbError::Config(error.to_string()))?;
        let path = entry.path();
        let valid_name = path
            .file_stem()
            .and_then(|stem| stem.to_str())
            .and_then(parse_sha)
            .is_some();
        if path.extension().and_then(|extension| extension.to_str()) != Some("split") || !valid_name
        {
            continue;
        }
        let metadata = entry
            .metadata()
            .map_err(|error| HelixDbError::Config(error.to_string()))?;
        if metadata.is_file() {
            count = count.saturating_add(1);
            bytes = bytes.saturating_add(metadata.len());
        }
    }
    Ok((count, bytes))
}

fn atomic_saturating_sub(value: &AtomicU64, amount: u64) {
    let _ = value.fetch_update(Ordering::Relaxed, Ordering::Relaxed, |current| {
        Some(current.saturating_sub(amount))
    });
}

async fn sync_parent(path: PathBuf) -> Result<(), HelixDbError> {
    tokio::task::spawn_blocking(move || {
        let Some(parent) = path.parent() else {
            return Ok(());
        };
        fs::File::open(parent)
            .and_then(|directory| directory.sync_all())
            .map_err(|error| {
                HelixDbError::Config(format!(
                    "failed to sync FTS cache directory '{}': {error}",
                    parent.display()
                ))
            })
    })
    .await
    .map_err(|error| HelixDbError::Config(format!("FTS directory sync task failed: {error}")))?
}

fn sha_hex(sha256: [u8; 32]) -> String {
    sha256.iter().map(|byte| format!("{byte:02x}")).collect()
}

fn parse_sha(value: &str) -> Option<[u8; 32]> {
    if value.len() != 64 {
        return None;
    }
    let mut sha = [0_u8; 32];
    for (index, pair) in value.as_bytes().as_chunks::<2>().0.iter().enumerate() {
        sha[index] = u8::from_str_radix(std::str::from_utf8(pair).ok()?, 16).ok()?;
    }
    Some(sha)
}

fn hex_digest(bytes: &[u8]) -> String {
    sha_hex(Sha256::digest(bytes).into())
}

fn unix_ms(time: SystemTime) -> u64 {
    time.duration_since(UNIX_EPOCH)
        .unwrap_or_default()
        .as_millis()
        .try_into()
        .unwrap_or(u64::MAX)
}

#[cfg(test)]
mod tests;
