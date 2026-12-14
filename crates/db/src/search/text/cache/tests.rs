use super::*;
use crate::search::text::{build_split_bundle, TextBlobRef};
use bytes::Bytes;
use futures::stream::BoxStream;
use slatedb::object_store::path::Path as ObjectPath;
use slatedb::object_store::throttle::{ThrottleConfig, ThrottledStore};
use slatedb::object_store::{
    memory::InMemory, CopyOptions, GetOptions, GetResult, ListResult, MultipartUpload, ObjectMeta,
    PutMultipartOptions, PutOptions, PutPayload, PutResult, Result as ObjectStoreResult,
};
use std::fmt;
use tantivy::schema::{IndexRecordOption, NumericOptions, Schema, TextFieldIndexing, TextOptions};
use tantivy::{doc, Index};
use tokio::sync::{Notify, Semaphore};

fn split(seed: u8) -> TextSplitRef {
    TextSplitRef {
        blob: TextBlobRef {
            sha256: [seed; 32],
            size_bytes: 128,
        },
        footer_offset: 80,
        footer_len: 16,
        hotcache_len: 4,
        total_size_bytes: 128,
    }
}

/// Only a substring split read from its local artifact bounds its range
/// cache and charge; a remote one keeps every warmed range, as a ranked
/// split always does.
#[test]
fn substring_splits_bound_their_range_cache_only_when_local() {
    let substring = SplitKind::Substring(helix_grep::gram::Scheme::V1);
    let small = split(1);
    let mut large = split(2);
    large.total_size_bytes = 256 * 1024 * 1024;
    large.hotcache_len = 1024;
    assert_eq!(substring.residency(&small, true), (128, 4 + 128));
    assert_eq!(
        substring.residency(&large, true),
        (
            SUBSTRING_RANGE_CACHE_BYTES,
            1024 + SUBSTRING_RANGE_CACHE_BYTES
        )
    );
    for split in [&small, &large] {
        let whole = (split.total_size_bytes, split.total_size_bytes);
        assert_eq!(substring.residency(split, false), whole);
        assert_eq!(SplitKind::Ranked.residency(split, true), whole);
        assert_eq!(SplitKind::Ranked.residency(split, false), whole);
    }
}

fn valid_split(seed: u8) -> (Vec<u8>, TextSplitRef) {
    let directory = tempfile::tempdir().expect("tempdir");
    let mut schema = Schema::builder();
    let entity_id = schema.add_u64_field(
        "entity_id",
        NumericOptions::default().set_indexed().set_fast(),
    );
    let logical_version = schema.add_u64_field(
        "logical_version",
        NumericOptions::default().set_indexed().set_fast(),
    );
    let body = schema.add_text_field(
        "body",
        TextOptions::default().set_indexing_options(
            TextFieldIndexing::default()
                .set_tokenizer("default")
                .set_index_option(IndexRecordOption::WithFreqs),
        ),
    );
    let index = Index::create_in_dir(directory.path(), schema.build()).expect("create index");
    let mut writer = index.writer(15_000_000).expect("writer");
    writer
        .add_document(doc!(
            entity_id => u64::from(seed),
            logical_version => 1_u64,
            body => format!("split {seed}")
        ))
        .expect("add document");
    writer.commit().expect("commit");

    let built = build_split_bundle(directory.path()).expect("build split");
    let sha256 = Sha256::digest(&built.bytes).into();
    let split = TextSplitRef {
        blob: TextBlobRef {
            sha256,
            size_bytes: built.total_size_bytes,
        },
        footer_offset: built.footer_offset,
        footer_len: built.footer_len,
        hotcache_len: built.hotcache_len,
        total_size_bytes: built.total_size_bytes,
    };
    (built.bytes, split)
}

fn cache(
    database: &str,
    store: Arc<dyn ObjectStore>,
    disk_root: Option<PathBuf>,
    memory_bytes: u64,
    disk_bytes: u64,
    grace: Duration,
) -> Arc<FtsCache> {
    let warm = config::FtsWarmConfig::background(4, None).expect("warm config");
    let config = match disk_root {
        Some(disk_root) => FtsCacheConfig::Hybrid(
            config::FtsHybridCacheConfig::try_new(
                memory_bytes,
                disk_root,
                disk_bytes.try_into().expect("disk budget fits usize"),
                warm,
                grace.as_secs(),
            )
            .expect("hybrid cache config"),
        ),
        None => {
            assert_eq!(disk_bytes, 0, "memory cache cannot have a disk budget");
            FtsCacheConfig::Memory(
                config::FtsMemoryCacheConfig::try_new(memory_bytes, warm, grace.as_secs())
                    .expect("memory cache config"),
            )
        }
    };
    Arc::new(FtsCache::new(database, store, config).expect("cache"))
}

async fn put_split(
    store: &Arc<dyn ObjectStore>,
    database: &str,
    bytes: Vec<u8>,
    split: &TextSplitRef,
) {
    store
        .put(
            &blob_object_store_path(database, split.blob.sha256),
            PutPayload::from_bytes(Bytes::from(bytes)),
        )
        .await
        .expect("put split");
}

/// Holds every read until the test adds a permit to `gate`, so a
/// hydration can be paused mid-download at a known point, and counts the
/// reads in `reads`.
#[derive(Debug)]
struct GatedStore {
    inner: InMemory,
    reading: Notify,
    gate: Semaphore,
    reads: AtomicU64,
}

impl GatedStore {
    /// A store whose reads never wait, for tests that only count them.
    fn open() -> Self {
        Self {
            inner: InMemory::new(),
            reading: Notify::new(),
            gate: Semaphore::new(Semaphore::MAX_PERMITS),
            reads: AtomicU64::new(0),
        }
    }
}

impl fmt::Display for GatedStore {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        formatter.write_str("gated-memory")
    }
}

#[async_trait::async_trait]
impl ObjectStore for GatedStore {
    async fn put_opts(
        &self,
        location: &ObjectPath,
        payload: PutPayload,
        options: PutOptions,
    ) -> ObjectStoreResult<PutResult> {
        self.inner.put_opts(location, payload, options).await
    }

    async fn put_multipart_opts(
        &self,
        location: &ObjectPath,
        options: PutMultipartOptions,
    ) -> ObjectStoreResult<Box<dyn MultipartUpload>> {
        self.inner.put_multipart_opts(location, options).await
    }

    async fn get_opts(
        &self,
        location: &ObjectPath,
        options: GetOptions,
    ) -> ObjectStoreResult<GetResult> {
        self.reads.fetch_add(1, Ordering::SeqCst);
        self.reading.notify_one();
        let _permit = self.gate.acquire().await.expect("the gate is never closed");
        self.inner.get_opts(location, options).await
    }

    fn delete_stream(
        &self,
        locations: BoxStream<'static, ObjectStoreResult<ObjectPath>>,
    ) -> BoxStream<'static, ObjectStoreResult<ObjectPath>> {
        self.inner.delete_stream(locations)
    }

    fn list(
        &self,
        prefix: Option<&ObjectPath>,
    ) -> BoxStream<'static, ObjectStoreResult<ObjectMeta>> {
        self.inner.list(prefix)
    }

    async fn list_with_delimiter(
        &self,
        prefix: Option<&ObjectPath>,
    ) -> ObjectStoreResult<ListResult> {
        self.inner.list_with_delimiter(prefix).await
    }

    async fn copy_opts(
        &self,
        from: &ObjectPath,
        to: &ObjectPath,
        options: CopyOptions,
    ) -> ObjectStoreResult<()> {
        self.inner.copy_opts(from, to, options).await
    }
}

#[test]
fn exact_split_key_includes_layout_and_blob_length() {
    let base = split(1);
    let mut changed = base.clone();
    changed.footer_offset += 1;
    assert_ne!(
        TextSplitCacheKey::from(&base),
        TextSplitCacheKey::from(&changed)
    );

    changed = base.clone();
    changed.blob.size_bytes += 1;
    assert_ne!(
        TextSplitCacheKey::from(&base),
        TextSplitCacheKey::from(&changed)
    );
}

#[test]
fn demand_admission_triggers_only_on_second_success() {
    let key = TextSplitCacheKey::from(&split(2));
    let mut tracker = DemandTracker::default();

    assert!(!tracker.record_success(key.clone()));
    assert!(tracker.record_success(key.clone()));
    assert!(!tracker.record_success(key));
}

#[test]
fn content_hash_file_names_roundtrip() {
    let hash = [0xab; 32];
    assert_eq!(parse_sha(&sha_hex(hash)), Some(hash));
    assert_eq!(parse_sha("not-a-hash"), None);
}

#[tokio::test]
async fn remote_open_is_retained_and_exact_key_hits_memory() {
    let database = "fts-cache-memory-hit";
    let store: Arc<dyn ObjectStore> = Arc::new(InMemory::new());
    let (bytes, split) = valid_split(3);
    put_split(&store, database, bytes, &split).await;
    let cache = cache(
        database,
        store,
        None,
        split.total_size_bytes,
        0,
        Duration::from_secs(300),
    );

    let first = cache.get_or_open_split(&split).await.expect("remote open");
    let second = cache.get_or_open_split(&split).await.expect("memory hit");
    assert!(Arc::ptr_eq(&first, &second));
    assert_eq!(first.total_docs(), 1);
    let state = cache.snapshot();
    assert_eq!(state.remote_opens, 1);
    assert_eq!(state.memory_hits, 1);
    assert_eq!(state.retained_split_count, 1);
}

#[tokio::test]
async fn memory_budget_evicts_the_least_recently_used_split() {
    let database = "fts-cache-memory-eviction";
    let store: Arc<dyn ObjectStore> = Arc::new(InMemory::new());
    let (first_bytes, first) = valid_split(4);
    let (second_bytes, second) = valid_split(5);
    put_split(&store, database, first_bytes, &first).await;
    put_split(&store, database, second_bytes, &second).await;
    let budget = first.total_size_bytes.max(second.total_size_bytes);
    let cache = cache(database, store, None, budget, 0, Duration::from_secs(300));

    cache.get_or_open_split(&first).await.expect("first open");
    cache.get_or_open_split(&second).await.expect("second open");
    let state = cache.snapshot();
    assert_eq!(state.retained_split_count, 1);
    assert_eq!(state.memory_evictions, 1);
}

#[tokio::test]
async fn corrupt_disk_artifact_is_removed_before_remote_fallback() {
    let database = "fts-cache-corrupt-disk";
    let store: Arc<dyn ObjectStore> = Arc::new(InMemory::new());
    let (bytes, split) = valid_split(6);
    put_split(&store, database, bytes, &split).await;
    let disk = tempfile::tempdir().expect("disk cache");
    let cache = cache(
        database,
        store,
        Some(disk.path().to_path_buf()),
        split.total_size_bytes,
        split.total_size_bytes * 2,
        Duration::from_secs(1),
    );
    let artifact = cache
        .artifact_path(split.blob.sha256)
        .expect("artifact path");
    tokio_fs::write(&artifact, b"corrupt")
        .await
        .expect("write corrupt artifact");

    let opened = cache
        .get_or_open_split(&split)
        .await
        .expect("remote fallback");
    assert_eq!(opened.total_docs(), 1);
    assert!(!tokio_fs::try_exists(&artifact)
        .await
        .expect("artifact status"));
    let state = cache.snapshot();
    assert_eq!(state.disk_corruptions, 1);
    assert_eq!(state.remote_opens, 1);
}

/// A substring split opens from its local artifact, is charged its
/// hotcache plus its bounded range cache, and serves an unwarmed gram
/// from the file; the same blob is never served as a ranked split.
#[tokio::test]
async fn local_substring_splits_serve_unwarmed_grams_from_their_artifact() {
    use helix_grep::gram;
    let database = "fts-cache-substring-artifact";
    let store: Arc<dyn ObjectStore> = Arc::new(InMemory::new());
    let built = crate::search::substring::split::build_split(
        gram::Scheme::V1,
        ["trial NCT01234567", "no match here"]
            .into_iter()
            .zip(1_u64..)
            .map(
                |(text, entity_id)| crate::search::substring::split::SubstringSplitDocument {
                    entity_id,
                    logical_version: 1,
                    grams: gram::index_grams(text),
                },
            ),
    )
    .expect("substring split builds")
    .expect("documents build a split");
    let split = TextSplitRef {
        blob: TextBlobRef {
            sha256: Sha256::digest(&built.bytes).into(),
            size_bytes: built.total_size_bytes,
        },
        footer_offset: built.footer_offset,
        footer_len: built.footer_len,
        hotcache_len: built.hotcache_len,
        total_size_bytes: built.total_size_bytes,
    };
    put_split(&store, database, built.bytes, &split).await;
    let disk = tempfile::tempdir().expect("disk cache");
    let cache = cache(
        database,
        store,
        Some(disk.path().to_path_buf()),
        split.total_size_bytes * 4,
        split.total_size_bytes * 4,
        Duration::from_secs(1),
    );
    cache.ensure_artifact(&split).await.expect("hydration");
    let opened = cache
        .get_or_open_substring_split(&split, gram::Scheme::V1)
        .await
        .expect("disk open");
    assert!(matches!(opened.backing, SplitBacking::Local { .. }));
    assert_eq!(
        opened.size_bytes,
        u64::from(split.hotcache_len) + split.total_size_bytes
    );
    assert_eq!(cache.snapshot().disk_hits, 1);
    let (reader, fields) = opened.substring_reader().expect("a substring split");
    let searcher = reader.searcher();
    let hits = searcher
        .search(
            &tantivy::query::TermQuery::new(
                tantivy::Term::from_field_u64(
                    fields.gram_exact,
                    gram::Gram::exact(['N', 'C', 'T']).code(),
                ),
                IndexRecordOption::Basic,
            ),
            &tantivy::collector::Count,
        )
        .expect("an unwarmed gram reads from the artifact");
    assert_eq!(hits, 1);
    assert!(matches!(
        cache.get_or_open_split(&split).await,
        Err(HelixDbError::IndexCatalogCorruption(_))
    ));
    assert!(matches!(
        opened.warm(TextAnalyzerKind::Standard, "trial").await,
        Err(HelixDbError::IndexCatalogCorruption(_))
    ));
}

#[tokio::test]
async fn hydration_publishes_once_and_reuses_the_validated_artifact() {
    let database = "fts-cache-hydration";
    let store: Arc<dyn ObjectStore> = Arc::new(InMemory::new());
    let (bytes, split) = valid_split(7);
    put_split(&store, database, bytes, &split).await;
    let disk = tempfile::tempdir().expect("disk cache");
    let cache = cache(
        database,
        store,
        Some(disk.path().to_path_buf()),
        split.total_size_bytes,
        split.total_size_bytes * 2,
        Duration::from_secs(1),
    );

    assert_eq!(
        cache
            .ensure_artifact(&split)
            .await
            .expect("first hydration"),
        split.total_size_bytes
    );
    assert_eq!(cache.ensure_artifact(&split).await.expect("reuse"), 0);
    let artifact = cache
        .artifact_path(split.blob.sha256)
        .expect("artifact path");
    assert_eq!(
        tokio_fs::metadata(artifact)
            .await
            .expect("artifact metadata")
            .len(),
        split.total_size_bytes
    );
}

#[tokio::test]
async fn disk_cleanup_preserves_leased_artifacts() {
    let database = "fts-cache-leased-cleanup";
    let store: Arc<dyn ObjectStore> = Arc::new(InMemory::new());
    let disk = tempfile::tempdir().expect("disk cache");
    let cache = cache(
        database,
        store,
        Some(disk.path().to_path_buf()),
        1,
        1,
        Duration::from_secs(1),
    );
    let leased_hash = [8; 32];
    let evictable_hash = [9; 32];
    let leased_path = cache.artifact_path(leased_hash).expect("leased path");
    let evictable_path = cache.artifact_path(evictable_hash).expect("evictable path");
    tokio_fs::write(&leased_path, b"aa")
        .await
        .expect("leased artifact");
    tokio_fs::write(&evictable_path, b"bb")
        .await
        .expect("evictable artifact");
    for hash in [leased_hash, evictable_hash] {
        let metadata = serde_json::to_vec(&ArtifactMetadata {
            size_bytes: 2,
            last_access_unix_ms: 0,
        })
        .expect("serialize metadata");
        tokio_fs::write(cache.metadata_path(hash).expect("metadata path"), metadata)
            .await
            .expect("write metadata");
    }
    let lease = DiskArtifactLease::acquire(leased_hash, &cache.artifact_leases);

    cache.cleanup_disk().await.expect("cleanup");
    assert!(tokio_fs::try_exists(&leased_path)
        .await
        .expect("leased status"));
    assert!(!tokio_fs::try_exists(&evictable_path)
        .await
        .expect("evictable status"));
    drop(lease);
}

/// A restarted cache hashes an artifact on first use. Eviction running
/// meanwhile, with the artifact over budget and never recorded as used,
/// must skip it as leased rather than delete it mid-validation.
#[tokio::test]
async fn cleanup_spares_artifacts_while_they_are_validated() {
    let database = "fts-cache-validation-lease";
    let store: Arc<dyn ObjectStore> = Arc::new(InMemory::new());
    let (bytes, split) = valid_split(17);
    put_split(&store, database, bytes, &split).await;
    let disk = tempfile::tempdir().expect("disk cache");
    let restarted = || {
        cache(
            database,
            Arc::clone(&store),
            Some(disk.path().to_path_buf()),
            split.total_size_bytes,
            split.total_size_bytes - 1,
            Duration::from_secs(1),
        )
    };
    let publisher = restarted();
    publisher
        .ensure_artifact(&split)
        .await
        .expect("first hydration");
    let metadata = publisher
        .metadata_path(split.blob.sha256)
        .expect("metadata path");

    tokio_fs::remove_file(&metadata)
        .await
        .expect("forget the first use");
    let opening = restarted();
    let (opened, cleanup) = tokio::join!(opening.get_or_open_split(&split), opening.cleanup_disk());
    assert_eq!(opened.expect("disk open").total_docs(), 1);
    cleanup.expect("cleanup");
    let state = opening.snapshot();
    assert_eq!(
        (
            state.disk_hits,
            state.disk_corruptions,
            state.disk_evictions
        ),
        (1, 0, 0)
    );

    tokio_fs::remove_file(&metadata)
        .await
        .expect("forget the disk open");
    let hydrating = restarted();
    let (reused, cleanup) =
        tokio::join!(hydrating.ensure_artifact(&split), hydrating.cleanup_disk());
    assert_eq!(
        reused.expect("reuse"),
        0,
        "the artifact is not downloaded again"
    );
    cleanup.expect("cleanup");
    assert_eq!(hydrating.snapshot().disk_evictions, 0);
    assert!(tokio_fs::try_exists(
        hydrating
            .artifact_path(split.blob.sha256)
            .expect("artifact path")
    )
    .await
    .expect("artifact status"));
}

/// Cleanup checks each lease as it unlinks that artifact, so a lease
/// taken after cleanup listed its victims, here while it evicts an
/// older one, still keeps the artifact for the open that took it.
#[tokio::test]
async fn cleanup_spares_artifacts_leased_after_its_scan() {
    let database = "fts-cache-late-lease";
    let store: Arc<dyn ObjectStore> = Arc::new(InMemory::new());
    let (bytes, split) = valid_split(20);
    put_split(&store, database, bytes, &split).await;
    let disk = tempfile::tempdir().expect("disk cache");
    let cache = cache(
        database,
        store,
        Some(disk.path().to_path_buf()),
        split.total_size_bytes,
        1,
        Duration::from_secs(1),
    );
    cache
        .ensure_artifact(&split)
        .await
        .expect("first hydration");
    let older = [0xa0; 32];
    tokio_fs::write(cache.artifact_path(older).expect("older path"), b"aa")
        .await
        .expect("older artifact");
    for (last_access_unix_ms, (hash, size_bytes)) in
        [(older, 2), (split.blob.sha256, split.blob.size_bytes)]
            .into_iter()
            .enumerate()
    {
        let metadata = serde_json::to_vec(&ArtifactMetadata {
            size_bytes,
            last_access_unix_ms: last_access_unix_ms as u64,
        })
        .expect("serialize metadata");
        tokio_fs::write(cache.metadata_path(hash).expect("metadata path"), metadata)
            .await
            .expect("write metadata");
    }
    let late_lease = Arc::new(Mutex::new(None));
    *cache.before_eviction.lock() = Some(Box::new({
        let leases = Arc::clone(&cache.artifact_leases);
        let late_lease = Arc::clone(&late_lease);
        move |sha256| {
            if sha256 == split.blob.sha256 {
                *late_lease.lock() = Some(DiskArtifactLease::acquire(sha256, &leases));
            }
        }
    }));

    cache.cleanup_disk().await.expect("cleanup");
    assert!(
        late_lease.lock().is_some(),
        "cleanup reached the split after evicting the older artifact"
    );
    let opened = cache.get_or_open_split(&split).await.expect("disk open");
    assert_eq!(opened.total_docs(), 1);
    let state = cache.snapshot();
    assert_eq!(
        (
            state.disk_hits,
            state.disk_corruptions,
            state.disk_evictions
        ),
        (1, 0, 1),
        "only the older artifact is evicted"
    );
}

/// Concurrent trims, such as the startup trim and one after an
/// admission, can list the same victim. The one that finds it already
/// gone neither fails nor counts it, and still trims to the budget.
#[tokio::test]
async fn cleanup_continues_past_artifacts_another_trim_evicted() {
    let database = "fts-cache-concurrent-trims";
    let disk = tempfile::tempdir().expect("disk cache");
    let cache = cache(
        database,
        Arc::new(InMemory::new()),
        Some(disk.path().to_path_buf()),
        1,
        2,
        Duration::from_secs(1),
    );
    let [gone, evicted, kept] = [[0xb0; 32], [0xb1; 32], [0xb2; 32]];
    for (last_access_unix_ms, hash) in [gone, evicted, kept].into_iter().enumerate() {
        tokio_fs::write(cache.artifact_path(hash).expect("artifact path"), b"aa")
            .await
            .expect("artifact");
        let metadata = serde_json::to_vec(&ArtifactMetadata {
            size_bytes: 2,
            last_access_unix_ms: last_access_unix_ms as u64,
        })
        .expect("serialize metadata");
        tokio_fs::write(cache.metadata_path(hash).expect("metadata path"), metadata)
            .await
            .expect("write metadata");
    }
    *cache.before_eviction.lock() = Some(Box::new({
        let other_trim = [
            cache.artifact_path(gone).expect("artifact path"),
            cache.metadata_path(gone).expect("metadata path"),
        ];
        move |sha256| {
            if sha256 == gone {
                for path in &other_trim {
                    fs::remove_file(path).expect("the other trim evicts it first");
                }
            }
        }
    }));

    cache
        .cleanup_disk()
        .await
        .expect("a victim that is already gone does not fail the trim");
    let remaining = [gone, evicted, kept].map(|hash| {
        cache
            .artifact_path(hash)
            .expect("artifact path")
            .try_exists()
            .expect("artifact status")
    });
    assert_eq!(remaining, [false, false, true]);
    assert_eq!(cache.snapshot().disk_evictions, 1);
}

/// Shutdown aborts a trim's task but not the blocking eviction it
/// started. Close waits for that eviction, so its caller can release the
/// cache directory, and no trim runs once the cache is closed.
#[tokio::test]
async fn close_waits_for_an_aborted_trim_and_stops_later_ones() {
    let database = "fts-cache-close-aborted-trim";
    let disk = tempfile::tempdir().expect("disk cache");
    let cache = cache(
        database,
        Arc::new(InMemory::new()),
        Some(disk.path().to_path_buf()),
        1,
        2,
        Duration::from_secs(1),
    );
    let [evicted, kept, late] = [[0xc0; 32], [0xc1; 32], [0xc2; 32]];
    for (last_access_unix_ms, hash) in [evicted, kept].into_iter().enumerate() {
        tokio_fs::write(cache.artifact_path(hash).expect("artifact path"), b"aa")
            .await
            .expect("artifact");
        let metadata = serde_json::to_vec(&ArtifactMetadata {
            size_bytes: 2,
            last_access_unix_ms: last_access_unix_ms as u64,
        })
        .expect("serialize metadata");
        tokio_fs::write(cache.metadata_path(hash).expect("metadata path"), metadata)
            .await
            .expect("write metadata");
    }
    let (entered, entered_signal) = std::sync::mpsc::channel();
    let (release, release_signal) = std::sync::mpsc::channel::<()>();
    *cache.before_eviction.lock() = Some(Box::new(move |_| {
        let _ = entered.send(());
        let _ = release_signal.recv();
    }));

    let trim = tokio::spawn({
        let cache = Arc::clone(&cache);
        async move { cache.cleanup_disk().await }
    });
    tokio::task::spawn_blocking(move || entered_signal.recv())
        .await
        .expect("wait for the eviction")
        .expect("the trim reached its eviction");
    trim.abort();
    assert!(trim
        .await
        .expect_err("the trim task was aborted")
        .is_cancelled());

    let closing = tokio::spawn({
        let cache = Arc::clone(&cache);
        async move { cache.close().await }
    });
    tokio::time::sleep(Duration::from_millis(100)).await;
    let evicted_path = cache.artifact_path(evicted).expect("artifact path");
    assert!(
        !closing.is_finished(),
        "close waits for the blocked eviction"
    );
    assert!(evicted_path.try_exists().expect("artifact status"));

    release.send(()).expect("release the eviction");
    drop(release);
    closing.await.expect("close");
    assert!(
        !evicted_path.try_exists().expect("artifact status"),
        "the eviction ended before close returned"
    );
    assert_eq!(cache.snapshot().disk_evictions, 1);

    let late_path = cache.artifact_path(late).expect("artifact path");
    tokio_fs::write(&late_path, b"aa")
        .await
        .expect("artifact over budget");
    cache.cleanup_disk().await.expect("cleanup after close");
    assert!(late_path.try_exists().expect("artifact status"));
    assert_eq!(cache.snapshot().disk_evictions, 1);
}

/// Validation is remembered per key, but only while the validated file
/// stays published: after an eviction, by this cache or another on the
/// same directory, the next copy is hashed in full.
#[tokio::test]
async fn evicted_splits_are_hashed_in_full_again() {
    let database = "fts-cache-evicted-rehash";
    let store: Arc<dyn ObjectStore> = Arc::new(InMemory::new());
    let (bytes, split) = valid_split(18);
    let mut corrupt = bytes.clone();
    // Outside the footer, so only the hash can tell.
    corrupt[0] ^= 0xff;
    let disk = tempfile::tempdir().expect("disk cache");
    let open_cache = || {
        cache(
            database,
            Arc::clone(&store),
            Some(disk.path().to_path_buf()),
            split.total_size_bytes,
            split.total_size_bytes - 1,
            Duration::from_secs(1),
        )
    };
    let (hydrating, evicting) = (open_cache(), open_cache());
    let artifact = hydrating
        .artifact_path(split.blob.sha256)
        .expect("artifact path");
    let metadata = hydrating
        .metadata_path(split.blob.sha256)
        .expect("metadata path");

    put_split(&store, database, bytes.clone(), &split).await;
    hydrating
        .ensure_artifact(&split)
        .await
        .expect("first hydration");
    tokio_fs::remove_file(&metadata)
        .await
        .expect("forget the use");
    evicting.cleanup_disk().await.expect("cleanup");
    assert_eq!(evicting.snapshot().disk_evictions, 1);
    put_split(&store, database, corrupt.clone(), &split).await;
    assert!(
        hydrating.ensure_artifact(&split).await.is_err(),
        "a corrupt download is rejected after another cache's eviction"
    );
    assert!(!tokio_fs::try_exists(&artifact)
        .await
        .expect("artifact status"));

    put_split(&store, database, bytes, &split).await;
    hydrating
        .ensure_artifact(&split)
        .await
        .expect("second hydration");
    tokio_fs::remove_file(&metadata)
        .await
        .expect("forget the use");
    hydrating.cleanup_disk().await.expect("cleanup");
    tokio_fs::write(&artifact, corrupt)
        .await
        .expect("corrupt artifact of the same length");
    let opened = hydrating
        .get_or_open_split(&split)
        .await
        .expect("remote fallback");
    assert_eq!(opened.total_docs(), 1);
    let state = hydrating.snapshot();
    assert_eq!(
        (state.disk_evictions, state.disk_corruptions),
        (1, 1),
        "a file reappearing after this cache's own eviction is hashed"
    );
}

/// Another handle on the same directory can publish a split while this
/// cache downloads it, and an open here then records the split's key as
/// hashed. That record vouches for the other handle's copy only, so the
/// download is still hashed in full: a corrupt copy of the same length
/// is rejected and the published copy stays.
#[tokio::test]
async fn downloads_are_hashed_in_full_after_a_concurrent_open() {
    let database = "fts-cache-staging-rehash";
    let (bytes, split) = valid_split(21);
    let mut corrupt = bytes.clone();
    // Outside the footer, so only the hash can tell.
    corrupt[0] ^= 0xff;
    let gated = Arc::new(GatedStore {
        gate: Semaphore::new(0),
        ..GatedStore::open()
    });
    let gated_store: Arc<dyn ObjectStore> = Arc::<GatedStore>::clone(&gated);
    put_split(&gated_store, database, corrupt, &split).await;
    let valid_store: Arc<dyn ObjectStore> = Arc::new(InMemory::new());
    put_split(&valid_store, database, bytes.clone(), &split).await;
    let disk = tempfile::tempdir().expect("disk cache");
    let open_cache = |store: Arc<dyn ObjectStore>| {
        cache(
            database,
            store,
            Some(disk.path().to_path_buf()),
            split.total_size_bytes,
            split.total_size_bytes * 2,
            Duration::from_secs(1),
        )
    };
    let (downloading, other_handle) = (open_cache(gated_store), open_cache(valid_store));

    let (download, ()) = tokio::join!(downloading.ensure_artifact(&split), async {
        gated.reading.notified().await;
        other_handle
            .ensure_artifact(&split)
            .await
            .expect("the other handle publishes");
        downloading
            .get_or_open_split(&split)
            .await
            .expect("disk open of the published copy");
        gated.gate.add_permits(1);
    });
    assert!(download.is_err(), "the corrupt download is rejected");
    let published = tokio_fs::read(
        downloading
            .artifact_path(split.blob.sha256)
            .expect("artifact path"),
    )
    .await
    .expect("published artifact");
    assert!(published == bytes, "the published copy stays");
    assert_eq!(downloading.snapshot().disk_hits, 1);
}

/// Closing the cache aborts a hydration that is still downloading; the
/// partial download must not stay behind in `staging/`.
#[tokio::test]
async fn aborted_hydration_leaves_no_staging_file() {
    let database = "fts-cache-aborted-hydration";
    // Holds each chunk back a second per byte, so the download stalls
    // once its staging file exists.
    let store: Arc<dyn ObjectStore> = Arc::new(ThrottledStore::new(
        InMemory::new(),
        ThrottleConfig {
            wait_get_per_byte: Duration::from_secs(1),
            ..ThrottleConfig::default()
        },
    ));
    let (bytes, split) = valid_split(19);
    put_split(&store, database, bytes, &split).await;
    let disk = tempfile::tempdir().expect("disk cache");
    let cache = cache(
        database,
        store,
        Some(disk.path().to_path_buf()),
        split.total_size_bytes,
        split.total_size_bytes * 2,
        Duration::from_secs(1),
    );
    let staging = cache.staging_dir().expect("staging directory");
    let staged = || fs::read_dir(&staging).expect("staging directory").count();

    for _ in 0..2 {
        cache.after_successful_search(split.clone()).await;
    }
    tokio::time::timeout(Duration::from_secs(5), async {
        while staged() == 0 {
            tokio::task::yield_now().await;
        }
    })
    .await
    .expect("the download creates its staging file");
    cache.close().await;
    assert_eq!(staged(), 0, "closing removed the partial download");
    let state = cache.snapshot();
    assert_eq!(
        (
            state.hydration_attempts,
            state.hydration_completions,
            state.disk_artifact_count
        ),
        (1, 0, 0)
    );
}

/// A process killed mid-download leaves its staging file behind. A trim
/// removes one nothing has written to for an hour, even with the blobs
/// under budget, and keeps a younger one a download may still own.
#[tokio::test]
async fn cleanup_removes_only_abandoned_staging_files() {
    let database = "fts-cache-staging-sweep";
    let disk = tempfile::tempdir().expect("disk cache");
    let cache = cache(
        database,
        Arc::new(InMemory::new()),
        Some(disk.path().to_path_buf()),
        1,
        1,
        Duration::from_secs(1),
    );
    let staging = cache.staging_dir().expect("staging directory");
    let [abandoned, in_flight] =
        ["abandoned", "in-flight"].map(|name| staging.join(format!("{name}.tmp")));
    for path in [&abandoned, &in_flight] {
        fs::write(path, b"partial").expect("staging file");
    }
    fs::File::options()
        .write(true)
        .open(&abandoned)
        .and_then(|file| {
            file.set_modified(SystemTime::now() - STAGING_ORPHAN_AGE - Duration::from_secs(60))
        })
        .expect("age the abandoned download");

    cache.cleanup_disk().await.expect("cleanup");
    let remaining = [&abandoned, &in_flight].map(|path| path.try_exists().expect("staging status"));
    assert_eq!(remaining, [false, true]);
}

#[tokio::test]
async fn oversized_memory_entries_remain_usable_without_retention() {
    let database = "fts-cache-oversized-memory";
    let store: Arc<dyn ObjectStore> = Arc::new(InMemory::new());
    let (bytes, split) = valid_split(10);
    put_split(&store, database, bytes, &split).await;
    let cache = cache(database, store, None, 1, 0, Duration::from_secs(1));

    assert_eq!(
        cache
            .get_or_open_split(&split)
            .await
            .expect("first remote open")
            .total_docs(),
        1
    );
    assert_eq!(
        cache
            .get_or_open_split(&split)
            .await
            .expect("second remote open")
            .total_docs(),
        1
    );
    let state = cache.snapshot();
    assert_eq!(state.retained_split_count, 0);
    assert_eq!(state.remote_opens, 2);
}

#[tokio::test]
async fn concurrent_exact_opens_share_one_remote_reader() {
    let database = "fts-cache-concurrent-open";
    let store: Arc<dyn ObjectStore> = Arc::new(InMemory::new());
    let (bytes, split) = valid_split(11);
    put_split(&store, database, bytes, &split).await;
    let cache = cache(
        database,
        store,
        None,
        split.total_size_bytes,
        0,
        Duration::from_secs(1),
    );

    let opened = futures::future::join_all((0..8).map(|_| cache.get_or_open_split(&split)))
        .await
        .into_iter()
        .map(|result| result.expect("concurrent open"))
        .collect::<Vec<_>>();
    assert!(opened
        .iter()
        .all(|candidate| Arc::ptr_eq(&opened[0], candidate)));
    assert_eq!(cache.snapshot().remote_opens, 1);
}

#[tokio::test]
async fn concurrent_hydration_publishes_one_complete_artifact() {
    let database = "fts-cache-concurrent-hydration";
    let store: Arc<dyn ObjectStore> = Arc::new(InMemory::new());
    let (bytes, split) = valid_split(12);
    put_split(&store, database, bytes, &split).await;
    let disk = tempfile::tempdir().expect("disk cache");
    let cache = cache(
        database,
        store,
        Some(disk.path().to_path_buf()),
        split.total_size_bytes,
        split.total_size_bytes * 2,
        Duration::from_secs(1),
    );

    let hydrated = futures::future::join_all((0..8).map(|_| cache.ensure_artifact(&split)))
        .await
        .into_iter()
        .map(|result| result.expect("concurrent hydration"))
        .collect::<Vec<_>>();
    assert_eq!(hydrated.iter().sum::<u64>(), split.total_size_bytes);
    assert_eq!(hydrated.iter().filter(|bytes| **bytes > 0).count(), 1);
    assert_eq!(
        tokio_fs::metadata(
            cache
                .artifact_path(split.blob.sha256)
                .expect("artifact path")
        )
        .await
        .expect("artifact metadata")
        .len(),
        split.total_size_bytes
    );
}

#[tokio::test]
async fn second_success_admits_the_complete_disk_artifact() {
    let database = "fts-cache-second-success";
    let store: Arc<dyn ObjectStore> = Arc::new(InMemory::new());
    let (bytes, split) = valid_split(13);
    put_split(&store, database, bytes, &split).await;
    let disk = tempfile::tempdir().expect("disk cache");
    let cache = cache(
        database,
        store,
        Some(disk.path().to_path_buf()),
        split.total_size_bytes,
        split.total_size_bytes * 2,
        Duration::from_secs(1),
    );
    let artifact = cache
        .artifact_path(split.blob.sha256)
        .expect("artifact path");

    cache.after_successful_search(split.clone()).await;
    assert!(!tokio_fs::try_exists(&artifact)
        .await
        .expect("first-success artifact status"));
    cache.after_successful_search(split).await;
    tokio::time::timeout(Duration::from_secs(5), async {
        while !tokio_fs::try_exists(&artifact)
            .await
            .expect("artifact status")
        {
            tokio::task::yield_now().await;
        }
    })
    .await
    .expect("second success hydrates");
    cache.close().await;
}

#[tokio::test]
async fn splits_larger_than_the_disk_tier_are_never_admitted() {
    let database = "fts-cache-oversized-disk";
    let store: Arc<dyn ObjectStore> = Arc::new(InMemory::new());
    let (bytes, split) = valid_split(16);
    put_split(&store, database, bytes, &split).await;
    let disk = tempfile::tempdir().expect("disk cache");
    let cache = cache(
        database,
        store,
        Some(disk.path().to_path_buf()),
        split.total_size_bytes,
        split.blob.size_bytes - 1,
        Duration::from_secs(1),
    );

    for _ in 0..2 {
        cache.after_successful_search(split.clone()).await;
    }
    assert!(
        cache.tasks.lock().await.is_empty(),
        "a second search schedules no hydration"
    );
    let warmed = cache.warm_splits(1, vec![split.clone()]).await;
    assert_eq!(
        (
            warmed.opened_splits,
            warmed.hydrated_splits,
            warmed.warm_errors
        ),
        (1, 0, 0),
        "the warm still opens the split remotely"
    );
    let state = cache.snapshot();
    assert_eq!(state.hydration_attempts, 0);
    assert_eq!(state.disk_artifact_count, 0);
    assert!(!tokio_fs::try_exists(
        cache
            .artifact_path(split.blob.sha256)
            .expect("artifact path")
    )
    .await
    .expect("artifact status"));
    cache.close().await;
}

#[tokio::test]
async fn grace_period_defers_oldest_access_eviction() {
    let database = "fts-cache-grace-eviction";
    let store: Arc<dyn ObjectStore> = Arc::new(InMemory::new());
    let (first_bytes, first) = valid_split(14);
    let (second_bytes, second) = valid_split(15);
    put_split(&store, database, first_bytes, &first).await;
    put_split(&store, database, second_bytes, &second).await;
    let disk = tempfile::tempdir().expect("disk cache");
    let budget = first.total_size_bytes.max(second.total_size_bytes);
    let protected = cache(
        database,
        Arc::clone(&store),
        Some(disk.path().to_path_buf()),
        budget,
        budget,
        Duration::from_secs(300),
    );
    protected
        .ensure_artifact(&first)
        .await
        .expect("first hydration");
    protected
        .ensure_artifact(&second)
        .await
        .expect("second hydration");
    protected.cleanup_disk().await.expect("protected cleanup");
    assert_eq!(protected.snapshot().disk_artifact_count, 2);
    for split in [&first, &second] {
        let metadata = serde_json::to_vec(&ArtifactMetadata {
            size_bytes: split.blob.size_bytes,
            last_access_unix_ms: 0,
        })
        .expect("serialize metadata");
        tokio_fs::write(
            protected
                .metadata_path(split.blob.sha256)
                .expect("metadata path"),
            metadata,
        )
        .await
        .expect("write metadata");
    }

    let evicting = cache(
        database,
        store,
        Some(disk.path().to_path_buf()),
        budget,
        budget,
        Duration::from_secs(1),
    );
    evicting.cleanup_disk().await.expect("unprotected cleanup");
    assert_eq!(evicting.snapshot().disk_artifact_count, 1);
}

/// Warms `split` for `query` and returns how many documents match it.
async fn search(split: &OpenedTextSplit, query: &str) -> usize {
    split
        .warm(TextAnalyzerKind::Standard, query)
        .await
        .expect("warm");
    split
        .search_candidates_with_statistics(
            TextAnalyzerKind::Standard,
            query,
            10,
            None,
            &crate::search::text::TextSearchScope::Unrestricted,
        )
        .expect("search")
        .len()
}

/// The retained byte total equals the sum of the retained splits.
fn assert_exact_memory_bytes(cache: &FtsCache) {
    let memory = cache.memory.lock();
    assert_eq!(
        memory.bytes,
        memory
            .entries
            .values()
            .map(|entry| entry.size_bytes)
            .sum::<u64>()
    );
}

/// A split opened remotely before its second search stays retained
/// until demand hydration publishes it; the next search then reopens it
/// from disk and reads no term from the object store again, while a
/// search still holding the remote split finishes on it.
#[tokio::test]
async fn demand_hydration_reopens_retained_remote_splits_from_disk() {
    let database = "fts-cache-hydration-reopen";
    let counting = Arc::new(GatedStore::open());
    let store: Arc<dyn ObjectStore> = Arc::<GatedStore>::clone(&counting);
    let (bytes, split) = valid_split(22);
    put_split(&store, database, bytes, &split).await;
    let disk = tempfile::tempdir().expect("disk cache");
    let cache = cache(
        database,
        store,
        Some(disk.path().to_path_buf()),
        split.total_size_bytes,
        split.total_size_bytes * 2,
        Duration::from_secs(300),
    );

    let remote = cache.get_or_open_split(&split).await.expect("remote open");
    assert!(matches!(remote.backing, SplitBacking::Remote));
    assert_eq!(search(&remote, "split").await, 1);
    for _ in 0..2 {
        cache.after_successful_search(split.clone()).await;
    }
    tokio::time::timeout(Duration::from_secs(5), async {
        while cache.snapshot().hydration_completions == 0 {
            tokio::task::yield_now().await;
        }
    })
    .await
    .expect("the second search hydrates");
    let state = cache.snapshot();
    assert_eq!(
        (state.retained_split_count, state.retained_split_bytes),
        (0, 0),
        "hydration dropped the remote split"
    );

    let reads = counting.reads.load(Ordering::SeqCst);
    let local = cache.get_or_open_split(&split).await.expect("disk reopen");
    assert!(matches!(local.backing, SplitBacking::Local { .. }));
    assert_eq!(search(&local, "22").await, 1);
    assert_eq!(search(&local, "absent").await, 0);
    assert_eq!(
        counting.reads.load(Ordering::SeqCst),
        reads,
        "new terms on the reopened split read no object"
    );
    let state = cache.snapshot();
    assert_eq!(
        (
            state.remote_opens,
            state.disk_hits,
            state.retained_split_count,
            state.retained_split_bytes
        ),
        (1, 1, 1, split.total_size_bytes)
    );
    assert!(Arc::ptr_eq(
        &local,
        &cache.get_or_open_split(&split).await.expect("memory hit")
    ));

    assert_eq!(
        search(&remote, "22").await,
        1,
        "a search holding the dropped split finishes on it"
    );
    assert!(
        counting.reads.load(Ordering::SeqCst) > reads,
        "the dropped split still reads new terms from the object store"
    );
    assert_exact_memory_bytes(&cache);
    cache.close().await;
}

/// A remote open that misses the disk before another handle publishes
/// the artifact retains its split only after that publication dropped
/// remote splits. The open notices the artifact and drops its own
/// split, so the next search opens the artifact.
#[tokio::test]
async fn remote_open_racing_publication_reopens_from_disk() {
    let database = "fts-cache-open-races-publication";
    let (bytes, split) = valid_split(23);
    let gated = Arc::new(GatedStore {
        gate: Semaphore::new(0),
        ..GatedStore::open()
    });
    let gated_store: Arc<dyn ObjectStore> = Arc::<GatedStore>::clone(&gated);
    put_split(&gated_store, database, bytes.clone(), &split).await;
    let valid_store: Arc<dyn ObjectStore> = Arc::new(InMemory::new());
    put_split(&valid_store, database, bytes, &split).await;
    let disk = tempfile::tempdir().expect("disk cache");
    let open_cache = |store: Arc<dyn ObjectStore>| {
        cache(
            database,
            store,
            Some(disk.path().to_path_buf()),
            split.total_size_bytes,
            split.total_size_bytes * 2,
            Duration::from_secs(300),
        )
    };
    let (opening, publishing) = (open_cache(gated_store), open_cache(valid_store));

    let (remote, ()) = tokio::join!(opening.get_or_open_split(&split), async {
        gated.reading.notified().await;
        publishing
            .ensure_artifact(&split)
            .await
            .expect("the other handle publishes");
        gated.gate.add_permits(Semaphore::MAX_PERMITS);
    });
    let remote = remote.expect("remote open");
    assert!(matches!(remote.backing, SplitBacking::Remote));
    assert_eq!(search(&remote, "split").await, 1);
    let state = opening.snapshot();
    assert_eq!(
        (state.retained_split_count, state.retained_split_bytes),
        (0, 0),
        "the racing open dropped its remote split"
    );

    let local = opening.get_or_open_split(&split).await.expect("disk open");
    assert!(matches!(local.backing, SplitBacking::Local { .. }));
    let state = opening.snapshot();
    assert_eq!(
        (
            state.remote_opens,
            state.disk_hits,
            state.retained_split_count
        ),
        (1, 1, 1)
    );
    assert_exact_memory_bytes(&opening);
}

/// Hydrating a split already reopened from disk keeps that split.
#[tokio::test]
async fn hydration_keeps_splits_reopened_from_disk() {
    let database = "fts-cache-hydration-keeps-local";
    let store: Arc<dyn ObjectStore> = Arc::new(InMemory::new());
    let (bytes, split) = valid_split(24);
    put_split(&store, database, bytes, &split).await;
    let disk = tempfile::tempdir().expect("disk cache");
    let cache = cache(
        database,
        store,
        Some(disk.path().to_path_buf()),
        split.total_size_bytes,
        split.total_size_bytes * 2,
        Duration::from_secs(300),
    );

    cache.ensure_artifact(&split).await.expect("hydration");
    let local = cache.get_or_open_split(&split).await.expect("disk open");
    assert!(matches!(local.backing, SplitBacking::Local { .. }));
    assert_eq!(cache.ensure_artifact(&split).await.expect("reuse"), 0);
    assert!(Arc::ptr_eq(
        &local,
        &cache.get_or_open_split(&split).await.expect("memory hit")
    ));
    let state = cache.snapshot();
    assert_eq!(
        (state.memory_hits, state.disk_hits, state.remote_opens),
        (1, 1, 0)
    );
    assert_eq!(state.retained_split_bytes, split.total_size_bytes);
    assert_exact_memory_bytes(&cache);
}

/// A hydration that fails publishes nothing, so the remote split stays
/// retained; so does one in a memory-only cache, which never hydrates.
#[tokio::test]
async fn remote_splits_stay_retained_without_a_published_artifact() {
    let database = "fts-cache-failed-hydration-keeps-remote";
    let store: Arc<dyn ObjectStore> = Arc::new(InMemory::new());
    let (bytes, split) = valid_split(25);
    let mut corrupt = bytes.clone();
    // Outside the footer, so only the hash can tell.
    corrupt[0] ^= 0xff;
    put_split(&store, database, bytes, &split).await;
    let disk = tempfile::tempdir().expect("disk cache");
    let hybrid = cache(
        database,
        Arc::clone(&store),
        Some(disk.path().to_path_buf()),
        split.total_size_bytes,
        split.total_size_bytes * 2,
        Duration::from_secs(300),
    );
    let memory_only = cache(
        database,
        Arc::clone(&store),
        None,
        split.total_size_bytes,
        0,
        Duration::from_secs(300),
    );

    let failed = hybrid.get_or_open_split(&split).await.expect("remote open");
    let unhydrated = memory_only
        .get_or_open_split(&split)
        .await
        .expect("remote open");
    put_split(&store, database, corrupt, &split).await;
    assert!(hybrid.ensure_artifact(&split).await.is_err());
    assert_eq!(
        memory_only.ensure_artifact(&split).await.expect("no disk"),
        0
    );
    for (handle, retained) in [(&hybrid, &failed), (&memory_only, &unhydrated)] {
        assert!(Arc::ptr_eq(
            retained,
            &handle.get_or_open_split(&split).await.expect("memory hit")
        ));
        let state = handle.snapshot();
        assert_eq!(
            (
                state.memory_hits,
                state.remote_opens,
                state.retained_split_bytes
            ),
            (1, 1, split.total_size_bytes)
        );
        assert_exact_memory_bytes(handle);
    }
}

/// Dropping a hydrated split's remote copy leaves every other retained
/// split, and the retained byte total, exact; repeating it is a no-op.
#[tokio::test]
async fn remote_eviction_keeps_other_splits_and_exact_bytes() {
    let database = "fts-cache-eviction-accounting";
    let store: Arc<dyn ObjectStore> = Arc::new(InMemory::new());
    let (hydrated_bytes, hydrated) = valid_split(26);
    let (other_bytes, other) = valid_split(27);
    put_split(&store, database, hydrated_bytes, &hydrated).await;
    put_split(&store, database, other_bytes, &other).await;
    let total = hydrated.total_size_bytes + other.total_size_bytes;
    let disk = tempfile::tempdir().expect("disk cache");
    let cache = cache(
        database,
        store,
        Some(disk.path().to_path_buf()),
        total,
        total * 2,
        Duration::from_secs(300),
    );

    let other_split = cache.get_or_open_split(&other).await.expect("other open");
    cache.get_or_open_split(&hydrated).await.expect("open");
    assert_eq!(cache.snapshot().retained_split_bytes, total);
    cache.ensure_artifact(&hydrated).await.expect("hydration");
    cache.evict_remote_entry(&TextSplitCacheKey::from(&hydrated));
    let state = cache.snapshot();
    assert_eq!(
        (state.retained_split_count, state.retained_split_bytes),
        (1, other.total_size_bytes)
    );
    assert_exact_memory_bytes(&cache);
    assert!(Arc::ptr_eq(
        &other_split,
        &cache.get_or_open_split(&other).await.expect("memory hit")
    ));

    cache.get_or_open_split(&hydrated).await.expect("disk open");
    let state = cache.snapshot();
    assert_eq!(
        (
            state.retained_split_count,
            state.retained_split_bytes,
            state.memory_evictions
        ),
        (2, total, 0)
    );
    assert_exact_memory_bytes(&cache);
}

/// Searches racing a hydration all succeed, and once it lands the cache
/// settles on one retained split opened from disk.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn searches_racing_hydration_settle_on_the_disk_split() {
    let database = "fts-cache-searches-race-hydration";
    let store: Arc<dyn ObjectStore> = Arc::new(InMemory::new());
    let (bytes, split) = valid_split(28);
    put_split(&store, database, bytes, &split).await;
    let disk = tempfile::tempdir().expect("disk cache");
    let cache = cache(
        database,
        store,
        Some(disk.path().to_path_buf()),
        split.total_size_bytes,
        split.total_size_bytes * 2,
        Duration::from_secs(300),
    );

    let (searches, hydration) = tokio::join!(
        futures::future::join_all((0..16).map(|round| {
            let (cache, split) = (Arc::clone(&cache), split.clone());
            tokio::spawn(async move {
                for _ in 0..round {
                    tokio::task::yield_now().await;
                }
                let opened = cache.get_or_open_split(&split).await?;
                Ok::<_, HelixDbError>(search(&opened, "28").await)
            })
        })),
        cache.ensure_artifact(&split)
    );
    hydration.expect("hydration");
    assert!(searches
        .into_iter()
        .map(|result| result.expect("search task").expect("open"))
        .all(|hits| hits == 1));
    let settled = cache.get_or_open_split(&split).await.expect("open");
    assert!(matches!(settled.backing, SplitBacking::Local { .. }));
    let state = cache.snapshot();
    assert_eq!(
        (state.retained_split_count, state.retained_split_bytes),
        (1, split.total_size_bytes)
    );
    assert_exact_memory_bytes(&cache);
}

/// A split reopened from disk leases its artifact, so disk cleanup keeps
/// it however old and over budget. Once cleanup evicts an artifact
/// nothing leases, the next search opens the split remotely again and
/// keeps that split retained rather than reopening it every search.
#[tokio::test]
async fn cleanup_spares_reopened_splits_and_evicted_ones_stay_retained() {
    let database = "fts-cache-reopen-cleanup";
    let store: Arc<dyn ObjectStore> = Arc::new(InMemory::new());
    let (bytes, split) = valid_split(29);
    let (other_bytes, other) = valid_split(31);
    put_split(&store, database, bytes, &split).await;
    put_split(&store, database, other_bytes, &other).await;
    let disk = tempfile::tempdir().expect("disk cache");
    let cache = cache(
        database,
        store,
        Some(disk.path().to_path_buf()),
        split.total_size_bytes.max(other.total_size_bytes),
        split.total_size_bytes - 1,
        Duration::from_secs(1),
    );
    let artifact = cache
        .artifact_path(split.blob.sha256)
        .expect("artifact path");
    let forget_use = || async {
        let metadata = serde_json::to_vec(&ArtifactMetadata {
            size_bytes: split.blob.size_bytes,
            last_access_unix_ms: 0,
        })
        .expect("serialize metadata");
        tokio_fs::write(
            cache
                .metadata_path(split.blob.sha256)
                .expect("metadata path"),
            metadata,
        )
        .await
        .expect("write metadata");
    };

    cache.get_or_open_split(&split).await.expect("remote open");
    cache.ensure_artifact(&split).await.expect("hydration");
    let local = cache.get_or_open_split(&split).await.expect("disk open");
    assert!(matches!(local.backing, SplitBacking::Local { .. }));
    drop(local);
    forget_use().await;
    cache.cleanup_disk().await.expect("leased cleanup");
    assert!(
        artifact.try_exists().expect("artifact status"),
        "the retained split leases its artifact"
    );

    cache.get_or_open_split(&other).await.expect("other open");
    assert_eq!(cache.snapshot().memory_evictions, 1);
    forget_use().await;
    cache.cleanup_disk().await.expect("unleased cleanup");
    assert!(!artifact.try_exists().expect("artifact status"));

    let remote = cache.get_or_open_split(&split).await.expect("remote open");
    assert!(matches!(remote.backing, SplitBacking::Remote));
    assert!(Arc::ptr_eq(
        &remote,
        &cache.get_or_open_split(&split).await.expect("memory hit")
    ));
    let state = cache.snapshot();
    assert_eq!(
        (
            state.remote_opens,
            state.disk_evictions,
            state.retained_split_bytes
        ),
        (3, 1, split.total_size_bytes)
    );
    assert_exact_memory_bytes(&cache);
}

/// A warm of a split already retained remotely hydrates it and leaves
/// the split reopened from disk.
#[tokio::test]
async fn warm_reopens_retained_remote_splits_from_disk() {
    let database = "fts-cache-warm-reopen";
    let store: Arc<dyn ObjectStore> = Arc::new(InMemory::new());
    let (bytes, split) = valid_split(30);
    put_split(&store, database, bytes, &split).await;
    let disk = tempfile::tempdir().expect("disk cache");
    let cache = cache(
        database,
        store,
        Some(disk.path().to_path_buf()),
        split.total_size_bytes,
        split.total_size_bytes * 2,
        Duration::from_secs(300),
    );

    cache.get_or_open_split(&split).await.expect("remote open");
    let warmed = cache.warm_splits(1, vec![split.clone()]).await;
    assert_eq!(
        (
            warmed.opened_splits,
            warmed.hydrated_splits,
            warmed.warm_errors
        ),
        (1, 1, 0)
    );
    let warm = cache.get_or_open_split(&split).await.expect("memory hit");
    assert!(matches!(warm.backing, SplitBacking::Local { .. }));
    let state = cache.snapshot();
    assert_eq!(
        (state.remote_opens, state.disk_hits, state.memory_hits),
        (1, 1, 1)
    );
    assert_exact_memory_bytes(&cache);
}

/// A hydration that finds the artifact another handle already published
/// still drops this handle's remote split, so its next search opens the
/// artifact.
#[tokio::test]
async fn hydration_of_an_already_published_artifact_drops_the_remote_split() {
    let database = "fts-cache-hydration-finds-published";
    let store: Arc<dyn ObjectStore> = Arc::new(InMemory::new());
    let (bytes, split) = valid_split(32);
    put_split(&store, database, bytes, &split).await;
    let disk = tempfile::tempdir().expect("disk cache");
    let open_cache = || {
        cache(
            database,
            Arc::clone(&store),
            Some(disk.path().to_path_buf()),
            split.total_size_bytes,
            split.total_size_bytes * 2,
            Duration::from_secs(300),
        )
    };
    let (holding, publishing) = (open_cache(), open_cache());

    let remote = holding
        .get_or_open_split(&split)
        .await
        .expect("remote open");
    assert!(matches!(remote.backing, SplitBacking::Remote));
    publishing
        .ensure_artifact(&split)
        .await
        .expect("the other handle publishes");
    assert_eq!(
        holding.ensure_artifact(&split).await.expect("reuse"),
        0,
        "the artifact was already published"
    );
    let state = holding.snapshot();
    assert_eq!(
        (state.retained_split_count, state.retained_split_bytes),
        (0, 0),
        "the reused artifact dropped the remote split"
    );

    let local = holding.get_or_open_split(&split).await.expect("disk open");
    assert!(matches!(local.backing, SplitBacking::Local { .. }));
    let state = holding.snapshot();
    assert_eq!(
        (
            state.remote_opens,
            state.disk_hits,
            state.retained_split_count
        ),
        (1, 1, 1)
    );
    assert_exact_memory_bytes(&holding);
}

/// A remote fallback from an artifact that fails to open stays retained
/// even when the artifact cannot be removed (a directory stands in its
/// place here, as a read-only disk would keep a file). Dropping it would
/// rehash the artifact and reopen the split remotely on every search.
#[tokio::test]
async fn remote_fallback_from_an_unremovable_artifact_stays_retained() {
    let database = "fts-cache-unremovable-artifact";
    let store: Arc<dyn ObjectStore> = Arc::new(InMemory::new());
    let (bytes, split) = valid_split(33);
    put_split(&store, database, bytes, &split).await;
    let disk = tempfile::tempdir().expect("disk cache");
    let cache = cache(
        database,
        store,
        Some(disk.path().to_path_buf()),
        split.total_size_bytes,
        split.total_size_bytes * 2,
        Duration::from_secs(300),
    );
    let artifact = cache
        .artifact_path(split.blob.sha256)
        .expect("artifact path");
    tokio_fs::create_dir(&artifact)
        .await
        .expect("unremovable artifact");

    let remote = cache
        .get_or_open_split(&split)
        .await
        .expect("remote fallback");
    assert!(matches!(remote.backing, SplitBacking::Remote));
    assert!(Arc::ptr_eq(
        &remote,
        &cache.get_or_open_split(&split).await.expect("memory hit")
    ));
    let state = cache.snapshot();
    assert_eq!(
        (
            state.disk_corruptions,
            state.remote_opens,
            state.memory_hits
        ),
        (1, 1, 1)
    );
    assert!(artifact.is_dir(), "the artifact could not be removed");
    assert_exact_memory_bytes(&cache);
}
