use std::env;
use std::ffi::OsString;
use std::net::{AddrParseError, SocketAddr};
use std::num::{NonZeroU64, NonZeroUsize, ParseIntError};
use std::path::{Path, PathBuf};

use db::HelixDbSource;

/// Resident bytes for the hybrid SlateDB cache's memory tier when
/// `HELIX_DISK_CACHE_MEMORY_BYTES` is unset: the block plus metadata budget the
/// memory-only mode already uses.
///
/// The disk tier still adds RSS outside this budget. Foyer indexes every
/// entry of its `slate/` share in memory, about 50-90 bytes each, and an
/// entry (a 4 KiB SlateDB block plus its header) takes one or two 4 KiB pages
/// on disk. Once the share fills that is roughly 2-9 MiB of RAM per GiB of
/// `HELIX_DISK_CACHE_BYTES`, and a restart briefly needs about twice as much
/// while it rebuilds the index from disk.
const DEFAULT_CACHE_MEMORY_BYTES: NonZeroUsize = NonZeroUsize::new(
    (slatedb::db_cache::DEFAULT_BLOCK_CACHE_CAPACITY
        + slatedb::db_cache::DEFAULT_META_CACHE_CAPACITY) as usize,
)
.expect("SlateDB default cache capacities are nonzero");
/// Disk bytes shared by every disk tier when `HELIX_DISK_CACHE_BYTES` is unset:
/// 4 GiB for object-store parts, 3 GiB for the block cache in 24,576
/// partition files, and 1 GiB for full-text splits. It stays small because a
/// default that does not fit the cache's filesystem fails startup.
const DEFAULT_CACHE_DISK_BYTES: NonZeroUsize =
    NonZeroUsize::new(8 * 1024 * 1024 * 1024).expect("default cache disk budget is nonzero");
/// Smallest disk budget: its 32 MiB object-store share still holds
/// [`OBJECT_STORE_MIN_PARTS`] parts of 128 KiB.
const MIN_CACHE_DISK_BYTES: usize = 64 * 1024 * 1024;
/// Largest disk budget (1 TiB). Its 3/8 block-cache share keeps the block
/// cache within 32Ki partition files, each held open while the server runs,
/// and its full index within roughly 2-9 GiB of RAM (see
/// [`DEFAULT_CACHE_MEMORY_BYTES`]).
const MAX_CACHE_DISK_BYTES: usize = 1024 * 1024 * 1024 * 1024;
/// Fewest parts the object-store tier is split into. A miss fetches and
/// caches a whole part, so parts shrink below SlateDB's 4 MiB default until
/// the tier holds this many; budgets from 2 GiB keep the default.
const OBJECT_STORE_MIN_PARTS: usize = 256;
/// Open files the server needs besides the two disk-cache tiers: listeners,
/// connections, WAL and SST reads, and full-text split files.
const OPEN_FILE_HEADROOM: u64 = 1024;
/// File in the cache root a running server holds an exclusive lock on.
const CACHE_LOCK_FILE: &str = ".helix-cache.lock";
/// Cache root for object storage when `HELIX_DISK_CACHE_DIR` is unset: the
/// directory the product image creates for its runtime user.
const DEFAULT_OBJECT_STORAGE_CACHE_DIR: &str = "/var/cache/helix";
/// Seconds after its last use that a full-text split is still exempt from
/// eviction. The DB default of five minutes lets a burst of admissions keep
/// the tier over its share that long. One second, the shortest period, is
/// enough here: the cache lock keeps other servers off the tier, and this
/// server's own open splits hold leases that eviction already skips.
const FTS_EVICTION_GRACE_SECS: u64 = 1;
/// Longest `HELIX_WAL_FLUSH_INTERVAL_MS`. A durable commit waits for the next
/// upload, so anything longer than a minute only stalls every write.
const MAX_WAL_FLUSH_INTERVAL_MS: u64 = 60_000;

/// Runtime configuration for the standalone server.
#[derive(Debug, Clone)]
pub struct ServerConfig {
    /// HTTP listener address.
    pub http_addr: SocketAddr,
    /// gRPC listener address.
    pub grpc_addr: SocketAddr,
    /// Logical DB path inside the selected object store.
    pub db_path: String,
    /// Storage backend.
    pub storage: StorageConfig,
    /// Queued vector/text index policy: the defaults, with the strong search
    /// bounds from `HELIX_STRONG_VECTOR_SEARCH_MAX_PENDING_BYTES` and
    /// `HELIX_STRONG_TEXT_SEARCH_MAX_ANALYSIS_BYTES`.
    pub index_operation_queue: db::config::IndexOperationQueueTuning,
    /// Milliseconds between WAL uploads from `HELIX_WAL_FLUSH_INTERVAL_MS`, or
    /// `None` for SlateDB's default of 100 ms.
    pub wal_flush_interval_ms: Option<NonZeroU64>,
    /// Block codec of the SSTs the writer produces, WAL SSTs included
    /// (`HELIX_SST_COMPRESSION`, none when unset).
    pub sst_compression: db::config::SstCompression,
    /// Memory in-memory vector index builds may hold together
    /// (`HELIX_VECTOR_BULK_BUILD_MEMORY_BYTES`, off when unset).
    pub vector_bulk_build_memory: db::config::VectorBulkBuildMemory,
}

impl ServerConfig {
    /// Load server configuration from environment variables.
    ///
    /// Paths may be any bytes; every other variable must be UTF-8. At most one
    /// of `HELIX_DATA_DIR`, `S3_BUCKET`, `GCS_BUCKET` and `AZURE_CONTAINER_NAME`
    /// picks durable storage; with none, data stays in memory. An Azure
    /// container also needs `AZURE_STORAGE_ACCOUNT_NAME`. Object storage (S3,
    /// GCS or Azure) always runs a hybrid disk cache, rooted at
    /// `HELIX_DISK_CACHE_DIR` or else `/var/cache/helix`; with
    /// `HELIX_DATA_DIR` the cache is opt-in through `HELIX_DISK_CACHE_DIR`,
    /// and memory storage rejects every cache variable. Without `HELIX_DISK_CACHE_BYTES`, the default disk budget
    /// must fit the cache's filesystem. `HELIX_DISK_CACHE_WARM=off` stops the
    /// startup warm of the disk cache ([`HybridCache`]).
    /// `HELIX_STRONG_VECTOR_SEARCH_MAX_PENDING_BYTES` and
    /// `HELIX_STRONG_TEXT_SEARCH_MAX_ANALYSIS_BYTES`, each a positive byte
    /// count, replace the strong vector and text search bounds
    /// ([`db::config::IndexOperationQueueTuning::strong_vector_search_max_pending_bytes`],
    /// [`db::config::IndexOperationQueueTuning::strong_text_search_max_analysis_bytes`]).
    /// `HELIX_WAL_FLUSH_INTERVAL_MS`, from 1 to 60000, replaces the default of
    /// 100 ms between WAL uploads ([`db::DbConfig::with_wal_flush_interval_ms`]).
    /// `HELIX_SST_COMPRESSION`, `none` (the default) or `zstd` in any case,
    /// picks the block codec of the SSTs the writer produces
    /// ([`db::config::SstCompression`]).
    /// `HELIX_VECTOR_BULK_BUILD_MEMORY_BYTES` turns in-memory vector index
    /// builds on, which are off when it is unset or `0`: `auto`, in any
    /// case, gives them what the process's memory ceiling leaves, and a byte
    /// count exactly that much ([`db::config::VectorBulkBuildMemory`]).
    pub fn from_env() -> Result<Self, ServerConfigError> {
        Self::from_lookup(|name| env::var_os(name))
    }

    fn from_lookup(
        mut lookup: impl FnMut(&str) -> Option<OsString>,
    ) -> Result<Self, ServerConfigError> {
        let http_addr = parse_addr(
            text(&mut lookup, &["HELIX_HTTP_ADDR", "HTTP_ADDR"])?
                .unwrap_or(("HELIX_HTTP_ADDR", "0.0.0.0:8080".to_string())),
        )?;
        let grpc_addr = parse_addr(
            text(&mut lookup, &["HELIX_GRPC_ADDR", "GRPC_ADDR"])?
                .unwrap_or(("HELIX_GRPC_ADDR", "0.0.0.0:8081".to_string())),
        )?;
        let db_path =
            text(&mut lookup, &["DB_PATH"])?.map_or_else(|| "db/".to_string(), |(_, path)| path);
        let tuning = db::config::IndexOperationQueueTuning::default();
        let tuning =
            parse_queue_bytes(&mut lookup, "HELIX_STRONG_VECTOR_SEARCH_MAX_PENDING_BYTES")?
                .map_or(tuning, |bytes| {
                    tuning.with_strong_vector_search_max_pending_bytes(bytes)
                });
        let index_operation_queue =
            parse_queue_bytes(&mut lookup, "HELIX_STRONG_TEXT_SEARCH_MAX_ANALYSIS_BYTES")?
                .map_or(tuning, |bytes| {
                    tuning.with_strong_text_search_max_analysis_bytes(bytes)
                });
        let wal_flush_interval_ms = text(&mut lookup, &["HELIX_WAL_FLUSH_INTERVAL_MS"])?
            .map(|(_, value)| {
                value
                    .parse()
                    .ok()
                    .filter(|interval: &NonZeroU64| interval.get() <= MAX_WAL_FLUSH_INTERVAL_MS)
                    .ok_or(ServerConfigError::WalFlushInterval {
                        value,
                        maximum: MAX_WAL_FLUSH_INTERVAL_MS,
                    })
            })
            .transpose()?;
        let sst_compression = text(&mut lookup, &["HELIX_SST_COMPRESSION"])?
            .map(|(_, value)| {
                value
                    .parse()
                    .map_err(|_| ServerConfigError::SstCompression { value })
            })
            .transpose()?
            .unwrap_or_default();
        let vector_bulk_build_memory =
            text(&mut lookup, &["HELIX_VECTOR_BULK_BUILD_MEMORY_BYTES"])?
                .map(|(_, value)| {
                    if value.eq_ignore_ascii_case("auto") {
                        return Ok(db::config::VectorBulkBuildMemory::Automatic);
                    }
                    value
                        .parse::<u64>()
                        .map(|bytes| {
                            NonZeroU64::new(bytes).map_or(
                                db::config::VectorBulkBuildMemory::Off,
                                db::config::VectorBulkBuildMemory::Bytes,
                            )
                        })
                        .map_err(|source| ServerConfigError::VectorBulkBuildMemory {
                            value,
                            source,
                        })
                })
                .transpose()?
                .unwrap_or_default();
        // Last, so every other variable is valid before a cache directory is
        // created.
        let storage = StorageConfig::from_lookup(&mut lookup)?;

        Ok(Self {
            http_addr,
            grpc_addr,
            db_path,
            storage,
            index_operation_queue,
            wal_flush_interval_ms,
            sst_compression,
            vector_bulk_build_memory,
        })
    }

    /// Build the DB crate storage source.
    pub fn db_source(&self) -> HelixDbSource {
        match &self.storage {
            StorageConfig::Memory => HelixDbSource::InMemory {
                database: self.db_path.clone(),
            },
            StorageConfig::Disk { root, .. } => HelixDbSource::Disk {
                root: root.clone(),
                database: self.db_path.clone(),
            },
            StorageConfig::ObjectStorage { bucket, .. } => HelixDbSource::ObjectStorage {
                database: self.db_path.clone(),
                bucket: bucket.clone(),
            },
        }
    }

    /// Build the DB runtime config for the selected storage, cache, index
    /// queue policy, SST codec, and bulk vector build memory.
    ///
    /// Memory storage, and disk storage without a hybrid cache, keep
    /// [`db::DbConfig::new`]'s bounded in-memory caches.
    ///
    /// # Examples
    ///
    /// ```
    /// use std::num::NonZeroUsize;
    ///
    /// use server::{CacheConfig, HybridCache, ServerConfig, StorageConfig};
    ///
    /// let directory = tempfile::tempdir().unwrap();
    /// let cache = |name: &str| {
    ///     HybridCache::try_new(
    ///         directory.path().join(name),
    ///         NonZeroUsize::new(64 * 1024 * 1024).unwrap(),
    ///         NonZeroUsize::new(1024 * 1024 * 1024).unwrap(),
    ///     )
    ///     .unwrap()
    /// };
    /// let caches_sst_writes = |storage| {
    ///     let config = ServerConfig {
    ///         http_addr: "127.0.0.1:0".parse().unwrap(),
    ///         grpc_addr: "127.0.0.1:0".parse().unwrap(),
    ///         db_path: "db/".to_string(),
    ///         storage,
    ///         wal_flush_interval_ms: None,
    ///         sst_compression: db::config::SstCompression::default(),
    ///         vector_bulk_build_memory: db::config::VectorBulkBuildMemory::default(),
    ///         index_operation_queue: db::config::IndexOperationQueueTuning::default(),
    ///     };
    ///     let db::config::CacheMode::Hybrid { object_store, .. } =
    ///         config.db_config().cache().mode().clone()
    ///     else {
    ///         panic!("a hybrid cache builds hybrid tiers");
    ///     };
    ///     object_store.cache_puts()
    /// };
    /// // SSTs written to a local data directory are not copied into the cache.
    /// assert!(!caches_sst_writes(StorageConfig::Disk {
    ///     root: directory.path().join("data"),
    ///     cache: CacheConfig::Hybrid(Box::new(cache("disk-cache"))),
    /// }));
    /// // Object storage always has a disk cache, which also keeps the SSTs it
    /// // writes.
    /// assert!(caches_sst_writes(StorageConfig::ObjectStorage {
    ///     bucket: db::ObjectStorageBucket::Gcs { name: "bucket".to_string() },
    ///     cache: Box::new(cache("gcs-cache")),
    /// }));
    /// ```
    pub fn db_config(&self) -> db::DbConfig {
        let config = match &self.storage {
            StorageConfig::Memory
            | StorageConfig::Disk {
                cache: CacheConfig::Memory,
                ..
            } => db::DbConfig::new(),
            // SSTs in `HELIX_DATA_DIR` are already on local disk, so caching
            // them as they are written, or warming them at startup, would
            // only copy local files.
            StorageConfig::Disk {
                cache: CacheConfig::Hybrid(cache),
                ..
            } => cache.db_config(false),
            StorageConfig::ObjectStorage { cache, .. } => cache.db_config(true),
        }
        .with_index_operation_queue_tuning(self.index_operation_queue)
        .with_sst_compression(self.sst_compression);
        let throughput = config.index_lifecycle_throughput();
        let config = config.with_index_lifecycle_throughput_tuning(
            throughput.with_vector_bulk_build(
                throughput
                    .vector_bulk_build()
                    .with_memory(self.vector_bulk_build_memory),
            ),
        );
        match self.wal_flush_interval_ms {
            Some(interval) => config.with_wal_flush_interval_ms(interval),
            None => config,
        }
    }

    /// Minimum open files the hard limit must allow before storage opens, or
    /// `None` when only memory caches run and the process limit is left alone.
    ///
    /// # Examples
    ///
    /// ```
    /// use server::{ServerConfig, StorageConfig};
    ///
    /// let config = ServerConfig {
    ///     http_addr: "127.0.0.1:0".parse().unwrap(),
    ///     grpc_addr: "127.0.0.1:0".parse().unwrap(),
    ///     db_path: "db/".to_string(),
    ///     storage: StorageConfig::Memory,
    ///     wal_flush_interval_ms: None,
    ///     sst_compression: db::config::SstCompression::default(),
    ///     vector_bulk_build_memory: db::config::VectorBulkBuildMemory::default(),
    ///     index_operation_queue: db::config::IndexOperationQueueTuning::default(),
    /// };
    /// assert_eq!(config.required_open_files(), None);
    /// ```
    pub fn required_open_files(&self) -> Option<u64> {
        self.hybrid_cache().map(HybridCache::required_open_files)
    }

    /// The hybrid disk cache in front of durable storage, if one is set.
    pub(crate) fn hybrid_cache(&self) -> Option<&HybridCache> {
        self.storage.hybrid_cache()
    }
}

/// Supported storage backends.
///
/// Object storage always carries a [`HybridCache`]: without a local disk tier,
/// every read that misses the memory caches is a serial bucket GET, so a vector
/// index larger than the block cache stalls on one GET per graph hop. Local
/// disk storage makes the cache optional ([`CacheConfig`]), and in-memory
/// storage has no durable objects to cache.
#[derive(Debug, Clone, PartialEq)]
pub enum StorageConfig {
    /// In-memory object store.
    Memory,
    /// Local filesystem object store.
    Disk {
        /// Root directory containing the database object store.
        root: PathBuf,
        /// Local caches in front of the object store.
        cache: CacheConfig,
    },
    /// An S3 (`S3_BUCKET`) or GCS (`GCS_BUCKET`) bucket, or an Azure Blob
    /// Storage container (`AZURE_CONTAINER_NAME`).
    ObjectStorage {
        /// The bucket and the service that holds it.
        bucket: db::ObjectStorageBucket,
        /// Memory-plus-disk caches in front of the object store.
        cache: Box<HybridCache>,
    },
}

impl StorageConfig {
    /// The hybrid disk cache in front of durable storage, if one is set.
    pub(crate) fn hybrid_cache(&self) -> Option<&HybridCache> {
        match self {
            Self::Memory
            | Self::Disk {
                cache: CacheConfig::Memory,
                ..
            } => None,
            Self::Disk {
                cache: CacheConfig::Hybrid(cache),
                ..
            }
            | Self::ObjectStorage { cache, .. } => Some(cache),
        }
    }

    fn from_lookup(
        lookup: &mut impl FnMut(&str) -> Option<OsString>,
    ) -> Result<Self, ServerConfigError> {
        /// The durable store one selector variable picks.
        enum Selected {
            Disk(OsString),
            S3(String),
            Gcs(String),
            Azure(String),
        }
        let mut selected = [
            lookup("HELIX_DATA_DIR").map(Selected::Disk),
            text(lookup, &["S3_BUCKET"])?.map(|(_, name)| Selected::S3(name)),
            text(lookup, &["GCS_BUCKET"])?.map(|(_, name)| Selected::Gcs(name)),
            text(lookup, &["AZURE_CONTAINER_NAME"])?.map(|(_, name)| Selected::Azure(name)),
        ]
        .into_iter()
        .flatten();
        let (selected, conflicting) = (selected.next(), selected.next());
        if conflicting.is_some() {
            return Err(ServerConfigError::ConflictingStorageConfiguration);
        }
        let bucket = match selected {
            Some(Selected::Disk(root)) => {
                return Ok(Self::Disk {
                    root: PathBuf::from(root),
                    cache: CacheConfig::from_lookup(lookup)?,
                });
            }
            // Reject before any cache directory is created.
            None => {
                return [
                    "HELIX_DISK_CACHE_DIR",
                    "HELIX_DISK_CACHE_MEMORY_BYTES",
                    "HELIX_DISK_CACHE_BYTES",
                    "HELIX_DISK_CACHE_WARM",
                ]
                .into_iter()
                .find(|&variable| lookup(variable).is_some())
                .map_or(Ok(Self::Memory), |variable| {
                    Err(ServerConfigError::CacheWithMemoryStorage { variable })
                });
            }
            Some(Selected::S3(name)) => db::ObjectStorageBucket::S3 {
                name,
                region: text(lookup, &["S3_REGION", "AWS_REGION", "AWS_DEFAULT_REGION"])?
                    .map_or_else(|| "us-east-1".to_string(), |(_, region)| region),
                endpoint: text(lookup, &["AWS_ENDPOINT", "AWS_ENDPOINT_URL_S3"])?
                    .map(|(_, endpoint)| endpoint),
                allow_http: text(lookup, &["AWS_ALLOW_HTTP"])?
                    .is_some_and(|(_, value)| value.eq_ignore_ascii_case("true") || value == "1"),
            },
            Some(Selected::Gcs(name)) => db::ObjectStorageBucket::Gcs { name },
            Some(Selected::Azure(container)) => db::ObjectStorageBucket::Azure {
                account: text(lookup, &["AZURE_STORAGE_ACCOUNT_NAME"])?
                    .map(|(_, account)| account)
                    .ok_or(ServerConfigError::AzureAccountMissing)?,
                container,
            },
        };
        // Last, so every other variable is valid before the cache directory
        // is created.
        let root = lookup("HELIX_DISK_CACHE_DIR")
            .unwrap_or_else(|| DEFAULT_OBJECT_STORAGE_CACHE_DIR.into());
        Ok(Self::ObjectStorage {
            bucket,
            cache: Box::new(HybridCache::from_lookup(lookup, root)?),
        })
    }
}

/// Local caches placed in front of local disk storage.
#[derive(Debug, Clone, PartialEq)]
pub enum CacheConfig {
    /// Bounded in-memory SlateDB block/metadata and FTS split caches.
    Memory,
    /// Memory-plus-disk caches rooted in one local directory.
    Hybrid(Box<HybridCache>),
}

impl CacheConfig {
    fn from_lookup(
        lookup: &mut impl FnMut(&str) -> Option<OsString>,
    ) -> Result<Self, ServerConfigError> {
        let Some(root) = lookup("HELIX_DISK_CACHE_DIR") else {
            return [
                "HELIX_DISK_CACHE_MEMORY_BYTES",
                "HELIX_DISK_CACHE_BYTES",
                "HELIX_DISK_CACHE_WARM",
            ]
            .into_iter()
            .find(|&variable| lookup(variable).is_some())
            .map_or(Ok(Self::Memory), |variable| {
                Err(ServerConfigError::CacheSettingWithoutDirectory { variable })
            });
        };
        HybridCache::from_lookup(lookup, root).map(|cache| Self::Hybrid(Box::new(cache)))
    }
}

/// Validated memory-plus-disk caches rooted in one writable directory.
///
/// The directory holds three tiers, each bounded by a share of the disk budget:
///
/// | Subdirectory | Tier | Disk share |
/// | --- | --- | --- |
/// | `object-store/` | SlateDB object-store part cache | 1/2 |
/// | `slate/` | SlateDB block/metadata hybrid cache | 3/8 |
/// | `fts/` | Full-text split cache | the remaining ~1/8 |
///
/// The full-text tier is filled by searches only; startup warms nothing into
/// it but trims it to its share. Each admission also evicts the least
/// recently used splits down to the share. A trim spares splits admitted or
/// recorded as used in the second before it, and splits held open by
/// searches and the full-text memory cache; those keep the tier over its
/// share until the next admission. After a restart the first search to use
/// a cached split hashes all of it before answering.
///
/// With object storage the object-store tier also caches SSTs this server flushes
/// or compacts, so it reads its own writes back from local disk. With
/// `HELIX_DATA_DIR` those SSTs are already local, so the tier caches only the
/// SSTs the server reads.
///
/// Unless `HELIX_DISK_CACHE_WARM` is `off`, the server warms two tiers in the
/// background once storage opens: `slate/` with the index, filter and stats
/// blocks of the newest SSTs, and, with object storage only, `object-store/` with
/// the search rows of every Active vector index, reading at most half that
/// tier. Neither delays startup or readiness; queries read through whatever is
/// not warm yet. With `off`, every tier fills only as queries read.
///
/// Only one server may use a cache directory at a time: while its storage is
/// open, a server holds an exclusive lock on `.helix-cache.lock` in the root.
/// A process keeps the block cache it builds in `slate/` until it exits, so a
/// later server in the same process reads through it and must use the same
/// `HELIX_DISK_CACHE_BYTES`.
#[derive(Debug, Clone, PartialEq)]
pub struct HybridCache {
    root: PathBuf,
    disk_bytes: usize,
    warm: DiskCacheWarm,
    slate_db: db::config::SlateHybridCacheConfig,
    object_store: db::config::SlateObjectStoreCacheSettings,
    fts: db::config::FtsHybridCacheConfig,
}

/// Whether the server warms its disk cache at startup
/// (`HELIX_DISK_CACHE_WARM`).
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum DiskCacheWarm {
    /// Warm in the background once storage opens; the default.
    On,
    /// Warm nothing; every tier fills as queries read.
    Off,
}

impl DiskCacheWarm {
    /// Reads `HELIX_DISK_CACHE_WARM`, `on` or `off` in any case, defaulting
    /// to [`Self::On`] when unset.
    fn from_lookup(
        lookup: &mut impl FnMut(&str) -> Option<OsString>,
    ) -> Result<Self, ServerConfigError> {
        let Some((_, value)) = text(lookup, &["HELIX_DISK_CACHE_WARM"])? else {
            return Ok(Self::On);
        };
        match value.trim().to_ascii_lowercase().as_str() {
            "on" => Ok(Self::On),
            "off" => Ok(Self::Off),
            _ => Err(ServerConfigError::CacheWarm { value }),
        }
    }
}

impl HybridCache {
    /// Validate the cache budgets and prove every tier directory is writable.
    ///
    /// `root` and its tier subdirectories are created when missing.
    /// `memory_bytes` bounds the SlateDB block/metadata cache's memory tier;
    /// `disk_bytes` is split across the disk tiers and must be within
    /// 64 MiB..=1 TiB.
    ///
    /// # Examples
    ///
    /// ```
    /// use std::num::NonZeroUsize;
    ///
    /// use server::{HybridCache, ServerConfigError};
    ///
    /// let directory = tempfile::tempdir().unwrap();
    /// let root = directory.path().join("cache");
    /// let memory = NonZeroUsize::new(64 * 1024 * 1024).unwrap();
    /// let cache =
    ///     HybridCache::try_new(&root, memory, NonZeroUsize::new(1024 * 1024 * 1024).unwrap())
    ///         .unwrap();
    /// assert_eq!(cache.root(), root);
    /// assert!(root.join("slate").is_dir());
    ///
    /// let too_small = HybridCache::try_new(&root, memory, NonZeroUsize::new(1024).unwrap());
    /// assert!(matches!(too_small, Err(ServerConfigError::CacheDiskOutOfRange { .. })));
    /// ```
    #[expect(
        deprecated,
        reason = "SlateDB 0.18 deprecates CachedObjectStore; Helix still runs its disk tier on it"
    )]
    pub fn try_new(
        root: impl Into<PathBuf>,
        memory_bytes: NonZeroUsize,
        disk_bytes: NonZeroUsize,
    ) -> Result<Self, ServerConfigError> {
        let root = root.into();
        if root.as_os_str().is_empty() {
            return Err(ServerConfigError::EmptyCacheDirectory);
        }
        if !(MIN_CACHE_DISK_BYTES..=MAX_CACHE_DISK_BYTES).contains(&disk_bytes.get()) {
            return Err(ServerConfigError::CacheDiskOutOfRange {
                bytes: disk_bytes.get(),
                minimum: MIN_CACHE_DISK_BYTES,
                maximum: MAX_CACHE_DISK_BYTES,
            });
        }
        let object_store_bytes = disk_bytes.get() / 2;
        let slate_disk_bytes = disk_bytes.get() / 8 * 3;
        let fts_disk_bytes = disk_bytes.get() - object_store_bytes - slate_disk_bytes;
        let object_store_defaults = slatedb::config::ObjectStoreCacheOptions::default();
        let fts_defaults = db::config::FtsMemoryCacheConfig::default();
        let cache = Self {
            slate_db: db::config::SlateHybridCacheConfig::try_new(
                memory_bytes.get(),
                root.join("slate"),
                slate_disk_bytes,
            )?,
            object_store: db::config::SlateObjectStoreCacheSettings::try_new(
                root.join("object-store"),
                Some(object_store_bytes),
                // A power of two of at least 128 KiB, so a whole number of KiB
                // as SlateDB requires.
                (1 << (object_store_bytes / OBJECT_STORE_MIN_PARTS).ilog2())
                    .min(object_store_defaults.part_size_bytes),
                false,
                db::config::ObjectStoreWarmLevel::Off,
                object_store_defaults.scan_interval,
                object_store_defaults.max_open_file_handles,
            )?,
            // No startup warm: with a disk tier it would download every
            // active split whole, ignoring this tier's share, and re-hash
            // every cached split on each restart. Splits reach `fts/` only
            // once searches reuse them; startup and each admission evict
            // older splits down to the share.
            fts: db::config::FtsHybridCacheConfig::try_new(
                fts_defaults.memory_bytes(),
                root.join("fts"),
                fts_disk_bytes,
                db::config::FtsWarmConfig::Off,
                FTS_EVICTION_GRACE_SECS,
            )?,
            root,
            disk_bytes: disk_bytes.get(),
            warm: DiskCacheWarm::On,
        };
        [
            cache.root.as_path(),
            cache.slate_db.disk().root(),
            cache.object_store.root(),
            cache.fts.disk().root(),
        ]
        .into_iter()
        .try_for_each(|directory| {
            // Unique, so servers starting together never remove each
            // other's probe.
            let probe =
                directory.join(format!(".helix-cache-write-check-{}", uuid::Uuid::new_v4()));
            std::fs::create_dir_all(directory)
                .and_then(|()| std::fs::write(&probe, b""))
                .and_then(|()| std::fs::remove_file(&probe))
                .map_err(|source| ServerConfigError::CacheDirectory {
                    path: directory.to_path_buf(),
                    source,
                })
        })?;
        Ok(cache)
    }

    /// Reads the cache budgets and warm switch, defaulting each one that is
    /// unset, and validates a cache rooted at `root`. They are parsed before
    /// `root` is touched. A default disk budget must also fit the cache's
    /// filesystem ([`Self::fit_default_budget`]); a configured one only
    /// warns when it does not ([`Self::warn_on_disk_shortfall`]).
    fn from_lookup(
        lookup: &mut impl FnMut(&str) -> Option<OsString>,
        root: OsString,
    ) -> Result<Self, ServerConfigError> {
        let memory_bytes = parse_cache_bytes(lookup, "HELIX_DISK_CACHE_MEMORY_BYTES")?
            .unwrap_or(DEFAULT_CACHE_MEMORY_BYTES);
        let warm = DiskCacheWarm::from_lookup(lookup)?;
        match parse_cache_bytes(lookup, "HELIX_DISK_CACHE_BYTES")? {
            Some(disk_bytes) => Self::try_new(PathBuf::from(root), memory_bytes, disk_bytes),
            None => Self::try_new(PathBuf::from(root), memory_bytes, DEFAULT_CACHE_DISK_BYTES)
                .and_then(Self::fit_default_budget),
        }
        .map(|cache| Self { warm, ..cache })
    }

    /// Keeps a default disk budget only where the cache's filesystem has room
    /// for it: its free space plus what the cache already occupies (see
    /// [`Self::disk_shortfall`]). Nobody sized the default for this machine,
    /// and without a volume the cache shares the container runtime's
    /// filesystem, so a default that does not fit fails startup instead of
    /// filling that filesystem. Only Unix measures; elsewhere the default is
    /// kept.
    ///
    /// When free space alone falls short this walks the cache's files, which
    /// at the default budget number in the tens of thousands at most.
    fn fit_default_budget(self) -> Result<Self, ServerConfigError> {
        #[cfg(unix)]
        match self.disk_shortfall() {
            Ok(None) => {}
            Ok(Some(shortfall)) => {
                return Err(ServerConfigError::DefaultCacheDiskTooLarge {
                    path: self.root,
                    budget: self.disk_bytes,
                    shortfall,
                });
            }
            Err(source) => {
                return Err(ServerConfigError::DefaultCacheDiskUnmeasured {
                    path: self.root,
                    source,
                });
            }
        }
        Ok(self)
    }

    /// Cache root directory.
    pub fn root(&self) -> &Path {
        &self.root
    }

    /// Disk bytes shared by every disk tier (`HELIX_DISK_CACHE_BYTES`).
    pub(crate) const fn disk_bytes(&self) -> usize {
        self.disk_bytes
    }

    /// Whether the server warms this cache at startup (`HELIX_DISK_CACHE_WARM`).
    pub(crate) const fn warms_at_startup(&self) -> bool {
        matches!(self.warm, DiskCacheWarm::On)
    }

    /// This cache as `HELIX_DISK_CACHE_WARM=off` configures it.
    #[cfg(test)]
    pub(crate) fn without_startup_warm_for_tests(self) -> Self {
        Self {
            warm: DiskCacheWarm::Off,
            ..self
        }
    }

    /// Claims this cache directory for one server: takes the exclusive lock
    /// that keeps every other server off it until the returned file is
    /// dropped.
    ///
    /// The tiers assume one owner: a second server with a smaller budget
    /// would delete the block-cache partitions the first still has open. The
    /// lock is advisory and taken only on the server's open path, so a
    /// process embedding `db` may still open several databases on one cache.
    pub(crate) fn claim(&self) -> Result<std::fs::File, ServerConfigError> {
        std::fs::OpenOptions::new()
            .create(true)
            .truncate(false)
            .write(true)
            .open(self.root.join(CACHE_LOCK_FILE))
            .and_then(|file| file.try_lock().map(|()| file).map_err(std::io::Error::from))
            // Contention converts to `WouldBlock`. Any other failure, in
            // opening the lock file or in locking it, leaves the directory
            // unlockable.
            .map_err(|source| {
                if source.kind() == std::io::ErrorKind::WouldBlock {
                    ServerConfigError::CacheDirectoryInUse {
                        path: self.root.clone(),
                    }
                } else {
                    ServerConfigError::CacheDirectoryLock {
                        path: self.root.clone(),
                        source,
                    }
                }
            })
    }

    /// Logs a warning when the disk budget does not fit the cache's
    /// filesystem. Only a warning: the budget is still enforced, and free
    /// space changes as the data and other files grow.
    ///
    /// It blocks, possibly on a walk of every cached file (see
    /// [`Self::disk_shortfall`]), so the server runs it on a blocking thread
    /// without delaying startup.
    #[cfg(unix)]
    pub(crate) fn warn_on_disk_shortfall(&self) {
        match self.disk_shortfall() {
            Ok(None) => {}
            Ok(Some(shortfall)) => tracing::warn!(
                root = %self.root.display(),
                budget_bytes = self.disk_bytes,
                shortfall_bytes = shortfall,
                "HELIX_DISK_CACHE_BYTES exceeds the free space left for the disk cache; it can fill the filesystem, and durable writes fail too if HELIX_DATA_DIR shares it"
            ),
            Err(error) => tracing::warn!(
                root = %self.root.display(),
                %error,
                "could not compare HELIX_DISK_CACHE_BYTES with the free space for the disk cache"
            ),
        }
    }

    /// Bytes by which the disk budget exceeds the room its filesystem leaves
    /// the cache, or `None` when it fits. The room is the free space plus the
    /// space the cache's files already occupy, so a full cache still fits
    /// after a restart.
    ///
    /// Only when free space alone falls short does this walk every file below
    /// the root, which at the largest budget is on the order of 10^5 files.
    #[cfg(unix)]
    pub(crate) fn disk_shortfall(&self) -> std::io::Result<Option<u64>> {
        let filesystem = rustix::fs::statvfs(&self.root)?;
        let free = filesystem.f_bavail.saturating_mul(filesystem.f_frsize);
        let Some(beyond_free) = (self.disk_bytes as u64)
            .checked_sub(free)
            .filter(|&bytes| bytes > 0)
        else {
            return Ok(None);
        };
        Ok(beyond_free
            .checked_sub(allocated_bytes(&self.root)?)
            .filter(|&shortfall| shortfall > 0))
    }

    /// Minimum open files a server with this cache needs: one per
    /// block-cache partition (at most 32Ki), the object-store tier's handle
    /// cache, and headroom for everything else. The full-text tier's open
    /// split files come on top, so the server raises its soft limit to the
    /// hard limit rather than to this floor.
    pub fn required_open_files(&self) -> u64 {
        (self.slate_db.disk_partitions() + self.object_store.max_open_file_handles()) as u64
            + OPEN_FILE_HEADROOM
    }

    /// Build the DB runtime config with these caches and every other default.
    ///
    /// `remote_store` marks object storage. Only then does the object-store tier
    /// keep the SSTs the server flushes or compacts, and only then does
    /// startup warm vector search rows into it: in front of a local durable
    /// store both would copy files already on local disk.
    fn db_config(&self, remote_store: bool) -> db::DbConfig {
        let (slate_warm, vector_part_warm) = match (self.warm, remote_store) {
            (DiskCacheWarm::On, true) => (
                db::config::SlateWarmConfig::default(),
                db::config::VectorPartWarm::Background,
            ),
            (DiskCacheWarm::On, false) => (
                db::config::SlateWarmConfig::default(),
                db::config::VectorPartWarm::Off,
            ),
            (DiskCacheWarm::Off, _) => (
                db::config::SlateWarmConfig::Off,
                db::config::VectorPartWarm::Off,
            ),
        };
        let config = db::DbConfig::new();
        let cache = config
            .cache()
            .clone()
            .with_mode(db::config::CacheMode::Hybrid {
                slate_db: self.slate_db.clone(),
                object_store: self
                    .object_store
                    .clone()
                    .with_cache_puts(remote_store)
                    .with_vector_part_warm(vector_part_warm),
                slate_warm,
                fts: Some(self.fts.clone()),
            });
        config.with_cache(cache)
    }
}

/// Reads the first set variable among `variables`, which must be UTF-8.
fn text(
    lookup: &mut impl FnMut(&str) -> Option<OsString>,
    variables: &[&'static str],
) -> Result<Option<(&'static str, String)>, ServerConfigError> {
    variables
        .iter()
        .find_map(|&variable| {
            lookup(variable).map(|value| {
                value
                    .into_string()
                    .map(|value| (variable, value))
                    .map_err(|_| ServerConfigError::NotUnicode { variable })
            })
        })
        .transpose()
}

fn parse_addr((variable, value): (&'static str, String)) -> Result<SocketAddr, ServerConfigError> {
    value.parse().map_err(|source| ServerConfigError::Addr {
        variable,
        value,
        source,
    })
}

fn parse_cache_bytes(
    lookup: &mut impl FnMut(&str) -> Option<OsString>,
    variable: &'static str,
) -> Result<Option<NonZeroUsize>, ServerConfigError> {
    text(lookup, &[variable])?
        .map(|(_, value)| {
            value
                .parse()
                .map_err(|source| ServerConfigError::CacheBytes {
                    variable,
                    value,
                    source,
                })
        })
        .transpose()
}

fn parse_queue_bytes(
    lookup: &mut impl FnMut(&str) -> Option<OsString>,
    variable: &'static str,
) -> Result<Option<NonZeroU64>, ServerConfigError> {
    text(lookup, &[variable])?
        .map(|(_, value)| {
            value
                .parse()
                .map_err(|source| ServerConfigError::IndexQueueBytes {
                    variable,
                    value,
                    source,
                })
        })
        .transpose()
}

/// Disk space the files below `directory` occupy, counting allocated blocks
/// rather than lengths because block-cache partitions are sparse.
///
/// The tiers keep evicting while this walks them, so a file or subdirectory
/// below `directory` that disappears meanwhile counts as empty instead of
/// failing the walk.
#[cfg(unix)]
fn allocated_bytes(directory: &Path) -> std::io::Result<u64> {
    use std::os::unix::fs::MetadataExt;

    std::fs::read_dir(directory)?.try_fold(0_u64, |total, entry| {
        let bytes = entry.and_then(|entry| {
            let metadata = entry.metadata()?;
            if metadata.is_dir() {
                allocated_bytes(&entry.path())
            } else {
                // `st_blocks` counts 512-byte units on every Unix.
                Ok(metadata.blocks() * 512)
            }
        });
        match bytes {
            Err(error) if error.kind() == std::io::ErrorKind::NotFound => Ok(total),
            bytes => Ok(total.saturating_add(bytes?)),
        }
    })
}

/// Server configuration errors. Every message names the variable to fix.
#[derive(Debug, thiserror::Error)]
pub enum ServerConfigError {
    /// Listener address could not be parsed.
    #[error("invalid {variable} `{value}`")]
    Addr {
        /// Address variable.
        variable: &'static str,
        /// Raw address value.
        value: String,
        /// Parse error.
        source: AddrParseError,
    },
    /// A variable that must be text was not valid UTF-8.
    #[error("{variable} is not valid UTF-8")]
    NotUnicode {
        /// Variable found.
        variable: &'static str,
    },
    /// More than one durable storage backend was configured.
    #[error("set at most one of HELIX_DATA_DIR, S3_BUCKET, GCS_BUCKET and AZURE_CONTAINER_NAME")]
    ConflictingStorageConfiguration,
    /// An Azure container was selected without its storage account.
    #[error("AZURE_CONTAINER_NAME requires AZURE_STORAGE_ACCOUNT_NAME")]
    AzureAccountMissing,
    /// A disk cache setting was supplied for in-memory storage.
    #[error(
        "{variable} requires HELIX_DATA_DIR, S3_BUCKET, GCS_BUCKET or AZURE_CONTAINER_NAME; in-memory storage has no durable objects to cache on disk"
    )]
    CacheWithMemoryStorage {
        /// First cache variable found.
        variable: &'static str,
    },
    /// A disk cache setting was supplied for `HELIX_DATA_DIR` storage
    /// without a cache directory.
    #[error("{variable} requires HELIX_DISK_CACHE_DIR with HELIX_DATA_DIR storage")]
    CacheSettingWithoutDirectory {
        /// Cache variable found.
        variable: &'static str,
    },
    /// `HELIX_SST_COMPRESSION` was neither `zstd` nor `none`.
    #[error("invalid HELIX_SST_COMPRESSION `{value}`: expected zstd or none")]
    SstCompression {
        /// Raw value.
        value: String,
    },
    /// `HELIX_DISK_CACHE_WARM` was neither `on` nor `off`.
    #[error("invalid HELIX_DISK_CACHE_WARM `{value}`: expected on or off")]
    CacheWarm {
        /// Raw value.
        value: String,
    },
    /// An index queue limit was not a positive integer byte count.
    #[error("invalid {variable} `{value}`: expected a positive byte count")]
    IndexQueueBytes {
        /// Limit variable.
        variable: &'static str,
        /// Raw value.
        value: String,
        /// Parse error.
        source: ParseIntError,
    },
    /// `HELIX_WAL_FLUSH_INTERVAL_MS` was not a whole number of milliseconds in
    /// range.
    #[error(
        "invalid HELIX_WAL_FLUSH_INTERVAL_MS `{value}`: expected milliseconds from 1 to {maximum}"
    )]
    WalFlushInterval {
        /// Raw value.
        value: String,
        /// Largest accepted interval, in milliseconds.
        maximum: u64,
    },
    /// `HELIX_VECTOR_BULK_BUILD_MEMORY_BYTES` was neither `auto` nor a byte
    /// count.
    #[error(
        "invalid HELIX_VECTOR_BULK_BUILD_MEMORY_BYTES `{value}`: expected `auto`, a byte count, or 0 to keep bulk builds off"
    )]
    VectorBulkBuildMemory {
        /// Raw value.
        value: String,
        /// Parse error.
        source: ParseIntError,
    },
    /// A cache size was not a positive integer byte count.
    #[error("invalid {variable} `{value}`: expected a positive byte count")]
    CacheBytes {
        /// Size variable.
        variable: &'static str,
        /// Raw value.
        value: String,
        /// Parse error.
        source: ParseIntError,
    },
    /// The disk budget is too small to give every tier a usable share, or so
    /// large the block cache would need an unbounded number of open files.
    #[error("HELIX_DISK_CACHE_BYTES must be between {minimum} and {maximum} bytes, got {bytes}")]
    CacheDiskOutOfRange {
        /// Requested disk budget.
        bytes: usize,
        /// Smallest accepted disk budget.
        minimum: usize,
        /// Largest accepted disk budget.
        maximum: usize,
    },
    /// The cache directory was empty.
    #[error("HELIX_DISK_CACHE_DIR must not be empty")]
    EmptyCacheDirectory,
    /// The cache directory or one of its tier subdirectories could not be
    /// created or written. Object storage uses `/var/cache/helix` unless
    /// `HELIX_DISK_CACHE_DIR` is set, which another user or a read-only root
    /// filesystem cannot write, so the message gives both remedies.
    #[error(
        "HELIX_DISK_CACHE_DIR: `{}` is not a writable directory; mount a writable volume there or set HELIX_DISK_CACHE_DIR to a writable directory",
        .path.display()
    )]
    CacheDirectory {
        /// Unwritable directory.
        path: PathBuf,
        /// Filesystem error.
        source: std::io::Error,
    },
    /// The cache directory's lock file could not be created or locked, for
    /// example on a filesystem without `flock` support.
    #[error("HELIX_DISK_CACHE_DIR: could not lock `{}`", .path.display())]
    CacheDirectoryLock {
        /// Cache directory.
        path: PathBuf,
        /// Filesystem error.
        source: std::io::Error,
    },
    /// Another server holds the cache directory's lock.
    #[error(
        "HELIX_DISK_CACHE_DIR: `{}` is in use by another server; give each running server its own cache directory",
        .path.display()
    )]
    CacheDirectoryInUse {
        /// Locked cache directory.
        path: PathBuf,
    },
    /// `HELIX_DISK_CACHE_BYTES` is unset and its default exceeds the room the
    /// cache's filesystem leaves the cache.
    #[error(
        "HELIX_DISK_CACHE_BYTES is unset and its {budget}-byte default exceeds the space free for the disk cache at `{}` by {shortfall} bytes; set HELIX_DISK_CACHE_BYTES to a budget that fits, or mount a larger volume there",
        .path.display()
    )]
    DefaultCacheDiskTooLarge {
        /// Cache directory.
        path: PathBuf,
        /// Default disk budget.
        budget: usize,
        /// Bytes by which the budget exceeds the room.
        shortfall: u64,
    },
    /// `HELIX_DISK_CACHE_BYTES` is unset and the room for its default could
    /// not be measured.
    #[error(
        "HELIX_DISK_CACHE_BYTES is unset and the space free for its default at `{}` could not be measured; set HELIX_DISK_CACHE_BYTES",
        .path.display()
    )]
    DefaultCacheDiskUnmeasured {
        /// Cache directory.
        path: PathBuf,
        /// Filesystem error.
        source: std::io::Error,
    },
    /// The DB crate rejected a derived cache tier.
    #[error(
        "invalid HELIX_DISK_CACHE_DIR, HELIX_DISK_CACHE_BYTES or HELIX_DISK_CACHE_MEMORY_BYTES setting"
    )]
    Cache(#[from] db::config::ConfigError),
    /// The hard open-file limit is below the disk cache's minimum. The
    /// minimum does not fall steadily with the budget, so the remedy is a
    /// higher limit.
    #[error(
        "HELIX_DISK_CACHE_BYTES: the disk cache needs at least {required} open files but the hard open-file limit is {limit}; raise the hard limit (docker run --ulimit nofile=65536:65536)"
    )]
    OpenFileLimit {
        /// Open files the cache needs.
        required: u64,
        /// Hard open-file limit.
        limit: u64,
    },
    /// Raising the soft open-file limit failed.
    #[error(
        "HELIX_DISK_CACHE_BYTES: could not raise the soft open-file limit for a disk cache that needs at least {required} open files"
    )]
    RaiseOpenFileLimit {
        /// Open files the cache needs.
        required: u64,
        /// Operating-system error.
        source: std::io::Error,
    },
}

#[cfg(test)]
mod tests;
