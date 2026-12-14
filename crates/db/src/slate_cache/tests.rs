use std::cell::Cell;
use std::num::NonZeroU64;
use std::sync::atomic::{AtomicUsize, Ordering};
use std::time::{Duration, Instant};

use super::*;
use crate::encoding::keys::scope::DataScope;
use crate::error::WriterMigrationRequirement;
use crate::{HelixDB, HelixDbSource, ManagedWriterOpenIntent, ProcessLocalDatabaseToken};
use slatedb::object_store::memory::InMemory;

/// Time allowed for a closed handle's tasks to drop their cache handles.
const RELEASE_DEADLINE: Duration = Duration::from_secs(10);

/// Open attempts a test makes, as a caller retrying a failed open would.
const FAILED_OPEN_ATTEMPTS: usize = 3;

fn hybrid_slate_cache(root: &Path) -> config::SlateHybridCacheConfig {
    config::SlateHybridCacheConfig::try_new(1024 * 1024, root, 4 * 1024 * 1024)
        .expect("valid Slate hybrid cache")
}

fn hybrid_db_config(root: &Path) -> config::DbConfig {
    config::DbConfig::new().with_cache(config::CacheConfig::new(
        config::VectorMemorySettings::default(),
        config::CacheMode::Hybrid {
            slate_db: hybrid_slate_cache(root),
            object_store: config::SlateObjectStoreCacheSettings::try_new(
                root.join("object-store"),
                Some(1024 * 1024),
                4096,
                false,
                config::ObjectStoreWarmLevel::Off,
                None,
                1,
            )
            .expect("valid object-store cache"),
            slate_warm: config::SlateWarmConfig::Off,
            fts: None,
        },
    ))
}

/// The process's hybrid cache for `config`.
async fn shared_cache(config: &config::SlateHybridCacheConfig) -> Arc<dyn DbCache> {
    let SlateDbCache::Hybrid { cache, .. } =
        shared_hybrid(config).await.expect("hybrid cache builds")
    else {
        panic!("a hybrid config builds a hybrid cache");
    };
    cache
}

/// The cache `db` reads through.
fn cache_of(db: &HelixDB) -> Arc<dyn DbCache> {
    Arc::clone(
        db.inner
            .caches
            .slate_db
            .as_ref()
            .expect("hybrid mode builds a cache")
            .cache(),
    )
}

fn writer_migration_required(error: &HelixDbError) -> bool {
    matches!(
        error,
        HelixDbError::WriterMigrationRequired {
            requirement: WriterMigrationRequirement::IncompleteStorageSchema,
        }
    )
}

/// Descriptors this process holds on Foyer's partition files under
/// `root`, or `None` without procfs. Filtering by path keeps concurrent
/// tests' descriptors out of the count.
fn open_partition_files(root: &Path) -> Option<usize> {
    let entries = std::fs::read_dir("/proc/self/fd").ok()?;
    let root = root.canonicalize().expect("cache root resolves");
    Some(
        entries
            .filter_map(|entry| std::fs::read_link(entry.ok()?.path()).ok())
            .filter(|target| target.parent() == Some(root.as_path()))
            .count(),
    )
}

/// Asserts this process holds exactly one device's partition files under
/// `root`, where procfs can tell, once in-flight disk I/O has dropped its
/// descriptors or [`RELEASE_DEADLINE`] passes.
///
/// Foyer's disk tier can hold one partition file twice for a few
/// milliseconds while an I/O it started during a close is still running.
/// A second device (another full set of partitions) or a leaked
/// descriptor never settles, so waiting does not hide either.
async fn assert_one_device(root: &Path, context: &str) {
    let Some(mut open) = open_partition_files(root) else {
        return;
    };
    let partitions = hybrid_slate_cache(root).disk_partitions();
    let started = Instant::now();
    while open != partitions && started.elapsed() < RELEASE_DEADLINE {
        tokio::time::sleep(Duration::from_millis(10)).await;
        open = open_partition_files(root).expect("procfs stays readable");
    }
    assert_eq!(
        open, partitions,
        "{context}: {open} partition files are open, not one device's {partitions}"
    );
}

/// Handles on `cache` once closed handles' tasks have dropped theirs, or
/// [`RELEASE_DEADLINE`] passes.
async fn handles_after_release(cache: &Arc<dyn DbCache>, idle: usize) -> usize {
    let started = Instant::now();
    while Arc::strong_count(cache) > idle && started.elapsed() < RELEASE_DEADLINE {
        tokio::time::sleep(Duration::from_millis(10)).await;
    }
    Arc::strong_count(cache)
}

/// Asserts every one of [`FAILED_OPEN_ATTEMPTS`] calls to `open` fails as
/// `expected` accepts, reads through `root`'s one hybrid cache, and leaves
/// no SlateDB handle holding it.
///
/// Callers retry these failures, such as a reader waiting for bootstrap,
/// so an unclosed SlateDB handle would leave one more task polling the
/// object store on every attempt.
async fn assert_failed_opens_close_storage(
    root: &Path,
    open: impl AsyncFn() -> Result<HelixDB>,
    expected: impl Fn(&HelixDbError) -> bool,
) {
    let cache = shared_cache(&hybrid_slate_cache(root)).await;
    let idle = Arc::strong_count(&cache);
    for attempt in 0..FAILED_OPEN_ATTEMPTS {
        let Err(error) = open().await else {
            panic!("open attempt {attempt} must fail");
        };
        assert!(
            expected(&error),
            "open attempt {attempt} failed with {error}"
        );
        assert_eq!(
            handles_after_release(&cache, idle).await,
            idle,
            "open attempt {attempt} left a SlateDB handle reading through the cache"
        );
        assert_one_device(root, &format!("open attempt {attempt}")).await;
    }
}

#[tokio::test]
async fn repeated_opens_of_a_root_share_one_cache() {
    let root = tempfile::tempdir().expect("temporary cache root");
    let config = hybrid_slate_cache(root.path());
    let first = shared_cache(&config).await;
    for _ in 0..4 {
        assert!(Arc::ptr_eq(&first, &shared_cache(&config).await));
    }
    assert_one_device(root.path(), "repeated opens").await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn concurrent_opens_of_a_root_build_one_cache() {
    let root = tempfile::tempdir().expect("temporary cache root");
    let config = hybrid_slate_cache(root.path());
    let caches = futures::future::join_all((0..8).map(|_| {
        let config = config.clone();
        tokio::spawn(async move { shared_cache(&config).await })
    }))
    .await
    .into_iter()
    .map(|cache| cache.expect("open task completes"))
    .collect::<Vec<_>>();
    assert!(caches.iter().all(|cache| Arc::ptr_eq(cache, &caches[0])));
    assert_one_device(root.path(), "concurrent opens").await;
}

/// An open cancelled mid-build leaves the build running on the cache
/// runtime, so the next open reuses it rather than building a second
/// device over the same files.
#[tokio::test]
async fn a_cancelled_open_still_finishes_its_build() {
    use futures::FutureExt;

    let root = tempfile::tempdir().expect("temporary cache root");
    let config = hybrid_slate_cache(root.path());
    let _ = shared_hybrid(&config).now_or_never();
    let cell = Arc::clone(
        &HYBRID_CACHES.lock()[&root.path().canonicalize().expect("cache root resolves")],
    );
    let started = Instant::now();
    while !cell.initialized() && started.elapsed() < RELEASE_DEADLINE {
        tokio::time::sleep(Duration::from_millis(10)).await;
    }
    let built = cell.get().expect("a cancelled open's build finishes");
    assert!(Arc::ptr_eq(&built.cache, &shared_cache(&config).await));
    assert_one_device(root.path(), "an open after a cancelled open").await;
}

/// A failed build leaves the root's cell empty, so the next open builds.
#[tokio::test]
async fn an_open_after_a_failed_build_builds_the_cache() {
    let root = tempfile::tempdir().expect("temporary cache root");
    let config = hybrid_slate_cache(root.path());
    // A directory where a stale partition would be cannot be removed.
    let blocker = root
        .path()
        .join(format!("{FOYER_PARTITION_FILE_PREFIX}{:08}", 999_999));
    std::fs::create_dir(&blocker).expect("blocking directory");
    let Err(HelixDbError::Config(message)) = shared_hybrid(&config).await else {
        panic!("a build that cannot remove a stale partition must fail");
    };
    assert!(
        message.contains("failed to remove stale Slate hybrid cache partitions"),
        "{message}"
    );

    std::fs::remove_dir(&blocker).expect("blocking directory removes");
    let cache = shared_cache(&config).await;
    assert!(Arc::ptr_eq(&cache, &shared_cache(&config).await));
    assert_one_device(root.path(), "an open after a failed build").await;
}

#[tokio::test]
async fn a_root_that_is_a_file_is_rejected() {
    let dir = tempfile::tempdir().expect("temporary directory");
    let root = dir.path().join("cache");
    std::fs::write(&root, b"").expect("a regular file");
    let Err(HelixDbError::Config(message)) = shared_hybrid(&hybrid_slate_cache(&root)).await else {
        panic!("a regular file cannot be a cache root");
    };
    assert!(
        message.contains("failed to resolve Slate hybrid cache root"),
        "{message}"
    );
}

#[tokio::test]
async fn every_spelling_of_a_root_shares_one_cache() {
    let dir = tempfile::tempdir().expect("temporary cache root");
    let root = dir.path().join("nested").join("foyer");
    let cache = shared_cache(&hybrid_slate_cache(&root)).await;

    #[cfg_attr(not(unix), allow(unused_mut))]
    let mut aliases = vec![dir
        .path()
        .join("nested")
        .join("..")
        .join("nested")
        .join("foyer")];
    #[cfg(unix)]
    {
        let link = dir.path().join("link");
        std::os::unix::fs::symlink(&root, &link).expect("symlink to the cache root");
        aliases.push(link);
    }
    for alias in aliases {
        assert!(
            Arc::ptr_eq(&cache, &shared_cache(&hybrid_slate_cache(&alias)).await),
            "{} built a second cache over {}",
            alias.display(),
            root.display()
        );
    }
    assert_one_device(&root, "aliased opens").await;
}

#[tokio::test]
async fn different_roots_get_different_caches() {
    let first = tempfile::tempdir().expect("temporary cache root");
    let second = tempfile::tempdir().expect("temporary cache root");
    assert!(!Arc::ptr_eq(
        &shared_cache(&hybrid_slate_cache(first.path())).await,
        &shared_cache(&hybrid_slate_cache(second.path())).await,
    ));
}

#[tokio::test]
async fn reopening_a_root_with_other_capacities_is_rejected() {
    let root = tempfile::tempdir().expect("temporary cache root");
    shared_cache(&hybrid_slate_cache(root.path())).await;
    for (memory_bytes, disk_bytes) in [
        (2 * 1024 * 1024, 4 * 1024 * 1024),
        (1024 * 1024, 8 * 1024 * 1024),
    ] {
        let config = config::SlateHybridCacheConfig::try_new(memory_bytes, root.path(), disk_bytes)
            .expect("valid Slate hybrid cache");
        let Err(HelixDbError::Config(message)) = shared_hybrid(&config).await else {
            panic!("a differently sized cache must not reuse the root's device");
        };
        assert!(
            message.contains("already open in this process"),
            "{message}"
        );
    }
    assert_one_device(root.path(), "rejected reopens").await;
}

/// Counts the closes that reach it.
#[derive(Default)]
struct CloseCountingCache(AtomicUsize);

#[async_trait::async_trait]
impl DbCache for CloseCountingCache {
    async fn get_block(
        &self,
        _key: &CachedKey,
    ) -> std::result::Result<Option<CachedEntry>, slatedb::Error> {
        Ok(None)
    }

    async fn get_index(
        &self,
        _key: &CachedKey,
    ) -> std::result::Result<Option<CachedEntry>, slatedb::Error> {
        Ok(None)
    }

    async fn get_filter(
        &self,
        _key: &CachedKey,
    ) -> std::result::Result<Option<CachedEntry>, slatedb::Error> {
        Ok(None)
    }

    async fn get_stats(
        &self,
        _key: &CachedKey,
    ) -> std::result::Result<Option<CachedEntry>, slatedb::Error> {
        Ok(None)
    }

    async fn insert(&self, _key: CachedKey, _value: CachedEntry) {}

    async fn remove(&self, _key: &CachedKey) {}

    fn entry_count(&self) -> u64 {
        0
    }

    async fn close(&self) -> std::result::Result<(), slatedb::Error> {
        self.0.fetch_add(1, Ordering::SeqCst);
        Ok(())
    }
}

#[tokio::test]
async fn closing_closes_a_memory_cache() {
    let memory = Arc::new(CloseCountingCache::default());
    SlateDbCache::Memory(Arc::clone(&memory) as Arc<dyn DbCache>)
        .close()
        .await
        .expect("memory cache closes");
    assert_eq!(memory.0.load(Ordering::SeqCst), 1);
}

/// Closing a handle writes the shared cache's memory tier to disk, as
/// Foyer's own close would, and leaves the cache open for later opens.
#[tokio::test]
async fn closing_a_handle_writes_the_shared_memory_tier_to_disk() {
    let root = tempfile::tempdir().expect("temporary cache root");
    let token = ProcessLocalDatabaseToken::new("slate-cache-close-writes-memory-tier")
        .expect("valid process-local database");
    let source = || HelixDbSource::InMemoryToken {
        token: token.clone(),
    };
    let writer = HelixDB::open_managed_writer_with_config(
        source(),
        hybrid_db_config(root.path()),
        NonZeroU64::MIN,
        ManagedWriterOpenIntent::Bootstrap,
    )
    .await
    .expect("managed bootstrap succeeds");
    let storage = writer.inner_db();
    let key = |index: u32| format!("slate-cache-close-{index:04}");
    for index in 0..64 {
        storage
            .put(key(index), vec![7_u8; 1024])
            .await
            .expect("value writes");
    }
    storage
        .flush_with_options(slatedb::config::FlushOptions {
            flush_type: slatedb::config::FlushType::MemTable,
        })
        .await
        .expect("memtable flushes to an SST");
    for index in 0..64 {
        storage
            .get(key(index))
            .await
            .expect("value reads")
            .expect("value exists");
    }
    let Some(SlateDbCache::Hybrid { foyer, .. }) = writer.inner.caches.slate_db.as_ref() else {
        panic!("hybrid mode builds a hybrid cache");
    };
    let foyer = foyer.clone();
    assert!(foyer.memory().usage() > 0, "reads cache blocks in memory");
    let written = foyer.statistics().disk_write_bytes();

    writer.close().await.expect("writer closes");
    drop((storage, writer));
    assert!(
        foyer.statistics().disk_write_bytes() > written,
        "close left the memory tier unwritten"
    );
    let reader = HelixDB::open_reader_with_config(source(), hybrid_db_config(root.path()))
        .await
        .expect("a later open reads through the cache");
    reader.close().await.expect("reader closes");
}

#[test]
fn db_cache_id_is_stable_per_database_and_never_zero() {
    let store = InMemory::new();
    let id = db_cache_id("tenant-a/db", &store);
    assert_ne!(id, 0);
    assert_eq!(id, db_cache_id("tenant-a/db", &InMemory::new()));
    assert_eq!(id, db_cache_id("/tenant-a/db/", &store));
    assert_ne!(id, db_cache_id("tenant-b/db", &store));
    let local = slatedb::object_store::local::LocalFileSystem::new();
    assert_ne!(id, db_cache_id("tenant-a/db", &local));
}

/// A managed reader and writer on one root, as during a role handoff,
/// read through one cache, and closing both leaves it for the next open.
#[tokio::test]
async fn a_writer_and_reader_on_one_root_share_one_cache() {
    let root = tempfile::tempdir().expect("temporary cache root");
    let token = ProcessLocalDatabaseToken::new("slate-cache-shared-writer-reader")
        .expect("valid process-local database");
    let source = || HelixDbSource::InMemoryToken {
        token: token.clone(),
    };
    let writer = HelixDB::open_managed_writer_with_config(
        source(),
        hybrid_db_config(root.path()),
        NonZeroU64::MIN,
        ManagedWriterOpenIntent::Bootstrap,
    )
    .await
    .expect("managed bootstrap succeeds");
    let reader = HelixDB::open_reader_with_config(source(), hybrid_db_config(root.path()))
        .await
        .expect("reader opens");
    let cache = cache_of(&writer);
    assert!(Arc::ptr_eq(&cache, &cache_of(&reader)));
    assert_one_device(root.path(), "a writer and reader").await;

    writer.close().await.expect("writer closes");
    reader.close().await.expect("reader closes");
    drop((writer, reader));
    let reopened = HelixDB::open_reader_with_config(source(), hybrid_db_config(root.path()))
        .await
        .expect("reader reopens");
    assert!(Arc::ptr_eq(&cache, &cache_of(&reopened)));
    assert_one_device(root.path(), "a reopened reader").await;
    reopened.close().await.expect("reader closes");
}

/// A reader retrying while it waits for a writer to bootstrap the
/// database fails before SlateDB starts a task.
#[tokio::test]
async fn reader_opens_of_a_missing_database_close_storage() {
    let root = tempfile::tempdir().expect("temporary cache root");
    let object_store: Arc<dyn ObjectStore> = Arc::new(InMemory::new());
    assert_failed_opens_close_storage(
        root.path(),
        async || {
            HelixDB::open_reader_with_object_store_and_config(
                "missing",
                Arc::clone(&object_store),
                hybrid_db_config(root.path()),
            )
            .await
        },
        |error| {
            matches!(
                error,
                HelixDbError::Storage(storage)
                    if storage.code() == Some(slatedb::ErrorCode::DatabaseMissing)
            )
        },
    )
    .await;
}

/// A reader retrying while it waits for a writer migration fails after
/// SlateDB started the reader's manifest poller.
#[tokio::test]
async fn reader_opens_awaiting_a_writer_migration_close_storage() {
    let root = tempfile::tempdir().expect("temporary cache root");
    let token = ProcessLocalDatabaseToken::new("slate-cache-reader-awaiting-migration")
        .expect("valid process-local database");
    let source = || HelixDbSource::InMemoryToken {
        token: token.clone(),
    };
    let writer = HelixDB::open_managed_writer_with_config(
        source(),
        config::DbConfig::new(),
        NonZeroU64::MIN,
        ManagedWriterOpenIntent::Bootstrap,
    )
    .await
    .expect("managed bootstrap succeeds");
    writer
        .inner_db()
        .delete(crate::migrations::storage_schema_complete_key_for_tests(
            DataScope::LegacyUnscoped,
        ))
        .await
        .expect("schema completion marker is removed");
    writer.close().await.expect("writer closes");

    assert_failed_opens_close_storage(
        root.path(),
        async || HelixDB::open_reader_with_config(source(), hybrid_db_config(root.path())).await,
        writer_migration_required,
    )
    .await;
}

/// A managed writer whose storage checks fail after SlateDB started the
/// writer's tasks.
#[tokio::test]
async fn failed_managed_writer_opens_close_storage() {
    let root = tempfile::tempdir().expect("temporary cache root");
    let token = ProcessLocalDatabaseToken::new("slate-cache-failed-writer-open")
        .expect("valid process-local database");
    let writer_epoch = Cell::new(NonZeroU64::MIN);
    assert_failed_opens_close_storage(
        root.path(),
        async || {
            // Every attempt must fence with a newer epoch.
            let epoch = writer_epoch.get();
            writer_epoch.set(epoch.checked_add(1).expect("epoch below u64::MAX"));
            HelixDB::open_managed_writer_with_config(
                HelixDbSource::InMemoryToken {
                    token: token.clone(),
                },
                hybrid_db_config(root.path()),
                epoch,
                // Failover never initializes pristine storage.
                ManagedWriterOpenIntent::Failover,
            )
            .await
        },
        writer_migration_required,
    )
    .await;
}

#[test]
fn stale_foyer_partitions_are_indexes_past_the_device_or_another_block_size() {
    const BLOCK: u64 = 64 * 1024;
    let root = tempfile::tempdir().expect("temporary cache root");
    for (name, length) in [
        ("foyer-storage-direct-fs-00000000", BLOCK),
        ("foyer-storage-direct-fs-00000001", 2 * BLOCK),
        ("foyer-storage-direct-fs-00000003", BLOCK),
        ("foyer-storage-direct-fs-00000004", BLOCK),
        ("foyer-storage-direct-fs-not-a-number", BLOCK),
        ("unrelated", 2 * BLOCK),
    ] {
        std::fs::File::create(root.path().join(name))
            .and_then(|file| file.set_len(length))
            .expect("fixture file");
    }

    remove_stale_foyer_partitions(root.path(), 4, BLOCK as usize)
        .expect("stale partitions are removed");
    let mut remaining = std::fs::read_dir(root.path())
        .expect("cache root exists")
        .map(|entry| entry.expect("readable entry").file_name())
        .collect::<Vec<_>>();
    remaining.sort();
    assert_eq!(
        remaining,
        [
            "foyer-storage-direct-fs-00000000",
            "foyer-storage-direct-fs-00000003",
            "foyer-storage-direct-fs-not-a-number",
            "unrelated",
        ]
    );

    remove_stale_foyer_partitions(&root.path().join("missing"), 4, BLOCK as usize)
        .expect("a missing cache directory has nothing to remove");
}
