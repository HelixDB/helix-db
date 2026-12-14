//! SlateDB's block cache for a database handle.
//!
//! A hybrid cache belongs to the process, not to a handle: every handle whose
//! cache uses the same disk root reads through one Foyer device, built by the
//! first open of that root and kept until the process exits.
//!
//! Foyer 0.22's block engine never ends its background tasks. Each flusher
//! holds the block manager, whose reclaimer holds every flusher's queue sender,
//! so no queue ever closes and the device keeps one open file per disk block.
//! A device per open would strand a full set of files on every reader retry
//! and role handoff, and two devices on one root would overwrite each other's
//! blocks. One device per root bounds a process to one set.
//!
//! Every task a hybrid cache spawns runs on [`cache_runtime`], which the
//! process owns and never shuts down, like the caches themselves: the
//! engine's flushers and reclaimers, its disk I/O and its cache-miss loads.
//! Nothing then depends on the runtime that opened a root, and no runtime
//! shutdown can drop the cache's tasks. Dropping them can deadlock Foyer: a
//! dropped reclaim schedules the next one while it holds the block manager's
//! lock, and a dropped cache-miss load reports its cancellation under the
//! memory cache's lock, while a runtime that is shutting down drops each new
//! task in place, which takes the same lock again.

use std::collections::HashMap;
use std::path::{Path, PathBuf};
use std::sync::{Arc, LazyLock};

use foyer::DeviceBuilder;
use slatedb::db_cache::{foyer_hybrid, CachedEntry, CachedKey, DbCache};
use slatedb::object_store::ObjectStore;

use crate::config;
use crate::error::{HelixDbError, Result};

/// File name prefix of Foyer's partition files, one per disk block.
pub(crate) const FOYER_PARTITION_FILE_PREFIX: &str = "foyer-storage-direct-fs-";

/// The hybrid cache of each canonical disk root this process has opened.
///
/// A root maps to a cell rather than to a cache, so the map's lock is never
/// held across a build: a slow build cannot delay another root, and a failed
/// build leaves the cell empty for the next open to retry.
static HYBRID_CACHES: LazyLock<
    parking_lot::Mutex<HashMap<PathBuf, Arc<tokio::sync::OnceCell<SharedHybridCache>>>>,
> = LazyLock::new(Default::default);

/// SlateDB's block cache for one database handle.
pub(crate) enum SlateDbCache {
    /// Resident caches the handle owns and closes.
    Memory(Arc<dyn DbCache>),
    /// The process's hybrid cache for a disk root, shared with every other
    /// handle on that root and never closed.
    Hybrid {
        /// The cache SlateDB reads through.
        cache: Arc<dyn DbCache>,
        /// The Foyer cache under `cache`.
        foyer: foyer::HybridCache<CachedKey, CachedEntry>,
    },
}

impl SlateDbCache {
    /// The cache SlateDB reads through.
    pub(crate) fn cache(&self) -> &Arc<dyn DbCache> {
        match self {
            Self::Memory(cache) | Self::Hybrid { cache, .. } => cache,
        }
    }

    /// Closes a memory cache. A hybrid cache stays open, as other handles on
    /// its root and later opens read through it: closing writes its memory
    /// tier to disk and waits for the disk engine, as Foyer's own close would,
    /// so a restart on the same root reads those blocks back.
    pub(crate) async fn close(&self) -> Result<()> {
        match self {
            Self::Memory(cache) => cache.close().await?,
            Self::Hybrid { foyer, .. } => {
                foyer.memory().flush().await;
                foyer.storage().wait().await;
            }
        }
        Ok(())
    }
}

/// SlateDB's `db_cache_id` for the database at `path` in `object_store`.
///
/// SlateDB prefixes every cache key with this id. Every open of one database
/// gets the same id, so its writer and readers on a shared hybrid cache, and
/// a reopen on the same disk root, read each other's blocks. Different
/// databases on one cache get different ids, which keeps SlateDB's per-id
/// cache flushes and evictions to their own database. The path is
/// normalized as SlateDB normalizes it, so every spelling of one database
/// path shares an id. `0` is never returned: SlateDB decodes keys written
/// before it scoped them to `0`.
///
/// The store is identified by its `Display`, which for S3 names the bucket
/// but not the endpoint. Two databases with one bucket and path on different
/// endpoints therefore share an id: a flush or eviction for one also drops
/// the other's entries. Reads stay correct: WAL reads bypass this cache, and
/// every SST cached here is keyed by its globally unique ULID.
pub(crate) fn db_cache_id(path: &str, object_store: &dyn ObjectStore) -> u64 {
    let path = slatedb::object_store::path::Path::from(path);
    let identity = format!("{object_store}\0{path}");
    xxhash_rust::xxh3::xxh3_64(identity.as_bytes()).max(1)
}

/// A built hybrid cache and the settings, with a canonical root, it was
/// built with.
#[derive(Clone)]
struct SharedHybridCache {
    config: config::SlateHybridCacheConfig,
    cache: Arc<dyn DbCache>,
    foyer: foyer::HybridCache<CachedKey, CachedEntry>,
}

/// The runtime every hybrid cache's tasks run on, started by the first build
/// and never shut down. A failed start is retried by the next build.
fn cache_runtime() -> Result<tokio::runtime::Handle> {
    static RUNTIME: parking_lot::Mutex<Option<tokio::runtime::Handle>> =
        parking_lot::Mutex::new(None);
    let mut slot = RUNTIME.lock();
    let handle = match slot.as_ref() {
        Some(handle) => handle.clone(),
        None => {
            let started = tokio::runtime::Builder::new_multi_thread()
                .thread_name("helix-foyer")
                .enable_all()
                .build()
                .map_err(|err| {
                    HelixDbError::Config(format!(
                        "failed to start the Slate hybrid cache runtime: {err}"
                    ))
                })?;
            // Leaked rather than dropped: it serves caches that live until
            // the process exits.
            slot.insert(Box::leak(Box::new(started)).handle().clone())
                .clone()
        }
    };
    Ok(handle)
}

/// The process's hybrid cache for `config`'s disk root, built by the first
/// open of the root and shared with every later one, from any runtime, until
/// the process exits.
///
/// Every later open of the root must ask for the same capacities: the root
/// holds one device, so resizing it takes a restart.
pub(crate) async fn shared_hybrid(config: &config::SlateHybridCacheConfig) -> Result<SlateDbCache> {
    let requested_root = config.disk().root();
    // Every spelling of a root, such as through `..` or a symlink, must reach
    // one device, and only an existing directory canonicalizes.
    let root = std::fs::create_dir_all(requested_root)
        .and_then(|()| std::fs::canonicalize(requested_root))
        .map_err(|err| {
            HelixDbError::Config(format!(
                "failed to resolve Slate hybrid cache root '{}': {err}",
                requested_root.display()
            ))
        })?;
    let config = config::SlateHybridCacheConfig::try_new(
        config.memory_bytes(),
        root.clone(),
        config.disk().bytes(),
    )?;
    let cell = Arc::clone(HYBRID_CACHES.lock().entry(root.clone()).or_default());
    let runtime = cache_runtime()?;
    // Built on the cache runtime, so neither a cancelled open nor the opening
    // runtime's shutdown can drop a half-built device whose engine tasks
    // would hold its files beside the next attempt's device.
    let shared = runtime
        .spawn({
            let config = config.clone();
            let runtime = runtime.clone();
            async move {
                cell.get_or_try_init(|| build_hybrid(&config, runtime))
                    .await
                    .cloned()
            }
        })
        .await
        .map_err(|err| {
            HelixDbError::Config(format!(
                "Slate hybrid cache build for '{}' did not finish: {err}",
                root.display()
            ))
        })??;
    if shared.config != config {
        return Err(HelixDbError::Config(format!(
            "Slate hybrid cache root '{}' is already open in this process as {:?}, not {config:?}",
            root.display(),
            shared.config,
        )));
    }
    Ok(SlateDbCache::Hybrid {
        cache: shared.cache,
        foyer: shared.foyer,
    })
}

/// Builds the hybrid cache for a canonical `config`, with every task it
/// spawns on `runtime`.
async fn build_hybrid(
    config: &config::SlateHybridCacheConfig,
    runtime: tokio::runtime::Handle,
) -> Result<SharedHybridCache> {
    let root = config.disk().root();
    remove_stale_foyer_partitions(root, config.disk_partitions(), config.disk_block_bytes())
        .map_err(|err| {
            HelixDbError::Config(format!(
                "failed to remove stale Slate hybrid cache partitions in '{}': {err}",
                root.display()
            ))
        })?;
    let device = foyer::FsDeviceBuilder::new(root)
        .with_capacity(config.disk().bytes())
        .build()
        .map_err(|err| {
            HelixDbError::Config(format!("failed to build Slate hybrid cache device: {err}"))
        })?;
    let metrics = foyer_hybrid::FoyerHybridCacheMetrics::new();
    let foyer = foyer::HybridCacheBuilder::new()
        .with_name("helix-slate-hybrid")
        .with_metrics_registry(metrics.registry())
        .memory(config.memory_bytes())
        .with_weighter(|_, value: &CachedEntry| value.size())
        .storage()
        .with_io_engine_config(foyer::PsyncIoEngineConfig::new())
        .with_engine_config(
            foyer::BlockEngineConfig::new(device).with_block_size(config.disk_block_bytes()),
        )
        .with_spawner(foyer::Spawner::from(runtime))
        .build()
        .await
        .map_err(|err| {
            HelixDbError::Config(format!("failed to build Slate hybrid cache: {err}"))
        })?;
    Ok(SharedHybridCache {
        config: config.clone(),
        cache: Arc::new(foyer_hybrid::FoyerHybridCache::new_with_cache_and_metrics(
            foyer.clone(),
            metrics,
        )),
        foyer,
    })
}

/// Removes Foyer partition files that the device about to open would not own.
///
/// Foyer opens partitions `0..partitions`, resizing reused files in place, and
/// never looks at higher indexes. Files left by a larger earlier disk budget
/// would stay on disk forever, and files of another block size would be
/// recovered at the wrong block boundaries. Both are disposable cache data.
fn remove_stale_foyer_partitions(
    root: &Path,
    partitions: usize,
    block_bytes: usize,
) -> std::io::Result<()> {
    let entries = match std::fs::read_dir(root) {
        Err(error) if error.kind() == std::io::ErrorKind::NotFound => return Ok(()),
        entries => entries?,
    };
    entries.into_iter().try_for_each(|entry| {
        let entry = entry?;
        let Some(index) = entry
            .file_name()
            .to_str()
            .and_then(|name| name.strip_prefix(FOYER_PARTITION_FILE_PREFIX))
            .and_then(|index| index.parse::<usize>().ok())
        else {
            return Ok(());
        };
        if index < partitions && entry.metadata()?.len() == block_bytes as u64 {
            return Ok(());
        }
        std::fs::remove_file(entry.path())
    })
}

#[cfg(test)]
mod tests;
