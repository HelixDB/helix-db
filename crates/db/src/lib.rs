#![recursion_limit = "256"]
// Tests and the test, soak and bench-only features seed fixtures and inject
// corrupt rows with the backend's raw puts. Shipped builds stage every put
// through `transaction::Mutation`, which keeps merge-maintained membership
// rows decodable; clippy.toml forbids the raw puts there.
#![cfg_attr(
    any(
        test,
        feature = "index-lifecycle-testing",
        feature = "production-scale",
        feature = "bench-internals"
    ),
    allow(clippy::disallowed_methods)
)]

//! Helix database runtime, storage, query execution, and index lifecycle API.

#[cfg(test)]
extern crate self as db;

#[cfg(test)]
mod allocation_testing;
#[cfg(test)]
mod test_isolation;
#[cfg(test)]
mod test_seams;

mod batch_reads;
#[cfg(feature = "async-index-benchmark")]
#[doc(hidden)]
pub mod benchmark;
mod commit_completion;
pub mod config;
pub mod cypher;
pub mod encoding;
pub mod error;
pub mod execution;
pub mod execution_control;
#[cfg(feature = "fuzzing")]
#[doc(hidden)]
pub mod fuzzing;
mod id_allocator;
pub mod index_lifecycle;
#[cfg(feature = "index-lifecycle-testing")]
pub mod index_lifecycle_testing;
mod merge_operator;
#[cfg(any(test, feature = "index-lifecycle-testing"))]
pub mod migration_parity;
pub mod migrations;
mod query_resources;
pub mod query_service;
mod runtime_dependencies;
pub mod search;
mod slate_cache;
mod transaction;
mod write_runtime;

pub use runtime_dependencies::{IndexRuntimeReadiness, ProcessLocalDatabaseToken};

/// Internal fixtures driven by the `db` benchmarks.
///
/// Benchmarks are separate crates and cannot reach `cfg(test)` code, so the
/// `bench-internals` feature exposes exactly the fixtures they measure. It is
/// not part of the supported API and no production build enables it.
#[cfg(feature = "bench-internals")]
#[doc(hidden)]
pub mod bench_internals {
    #[cfg(feature = "index-lifecycle-testing")]
    pub use crate::execution::interpreter::text_transaction_benchmark::{
        run_text_transaction_batch_benchmark_sample, TextTransactionBatchBenchmarkCase,
        TextTransactionBatchBenchmarkSample,
    };
    pub use crate::index_lifecycle::secondary::hot_path_benchmark::{
        benchmark_million_sequential_id_bitmap, SecondaryEqualityHotPathFixture,
        SecondaryEqualityInsertMode, SecondaryEqualityInsertSample, SecondaryEqualityInspection,
        SecondaryEqualityMillionBitmapSample, SecondaryEqualityReadMode,
        SecondaryEqualityReadSample,
    };
    pub use crate::search::text::{
        FtsPrefilterBenchmarkCase, FtsPrefilterBenchmarkFixture, FtsPrefilterBenchmarkLayout,
        FtsPrefilterBenchmarkSample, FtsPrefilterBenchmarkStrategy,
    };
    pub use crate::search::vector::{
        VectorBatchBenchmarkCacheLimits, VectorBatchBenchmarkCase, VectorBatchBenchmarkFixture,
        VectorBatchBenchmarkMetric, VectorBatchBenchmarkSample, VectorBatchBenchmarkWorkload,
        VectorMemoryBenchmarkFixture, VectorMemoryBenchmarkShape, VectorMemoryBenchmarkStore,
    };
}

/// Release-scale soak entry points, compiled only with `production-scale`.
#[cfg(feature = "production-scale")]
#[doc(hidden)]
#[path = "../tests/scale_support/mod.rs"]
pub mod production_scale;

use std::collections::{HashMap, HashSet};
use std::num::{NonZeroU32, NonZeroU64, NonZeroUsize};
use std::path::PathBuf;
use std::sync::{Arc, RwLock, Weak};
use std::time::{Duration, Instant};

pub use config::{DbConfig, HelixConfig};
pub use index_lifecycle::dropped::reclaim::{DroppedStorageReclaim, LeftInPlace, ReclaimObstacle};
pub use index_lifecycle::dropped::retire::QuarantinedEntryRemoval;
pub use index_lifecycle::dropped::{
    DroppedEntryContradiction, DroppedEntryRows, DroppedIndexStorage, DroppedStorageCompactor,
    DroppedStoragePass, QuarantinedDroppedGeneration,
};
pub use index_lifecycle::queue::lag::PublicationLagHistogram;
pub use index_lifecycle::queue::{BlockedIndexEntity, IndexOperationQueueStats};
pub use merge_operator::{operation_queue_merge_stats, OperationQueueMergeStats, QueueMergeCost};

#[cfg(any(test, feature = "bench-internals"))]
use config::ValidatedDynamicIndexDefinition;
use config::{db::EmbeddedStorageProfile, runtime_catalog, CacheMode, RuntimeIndexCatalog};
use error::{HelixDbError, Result};
use execution::interpreter::{ExecutionResult, Interpreter};
use futures::{stream, StreamExt};
use helix_ast::query::QueryRequest;
use helix_metrics::query::transport::OssQueryMetrics;
use helix_metrics::telemetry;
use helix_planner::{
    catalog::IndexCatalogSnapshot,
    context::{ParamBindings, PlannerContext},
    exec, ir,
};
use id_allocator::{EdgeIdAllocator, NodeIdAllocator};
use serde_json::Value as JsonValue;
use slatedb::db_cache::{
    foyer::{FoyerCache, FoyerCacheOptions},
    CacheUsageSnapshot, DbCache, SplitCache,
};
#[cfg(test)]
use slatedb::object_store::memory::InMemory;
use slatedb::object_store::{
    aws::AmazonS3Builder, azure::MicrosoftAzureBuilder, gcp::GoogleCloudStorageBuilder,
    local::LocalFileSystem, ObjectStore,
};
use slatedb::{CacheTarget, Db, DbCacheManagerOps, DbMetadataOps, DbReader};
use tokio::sync::{oneshot, watch, Mutex};
use tokio::task::JoinHandle;

use crate::encoding::keys::scope::DataScope;

/// Open mode for a [`HelixDB`] handle.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum HelixDbMode {
    /// Read-only handle.
    ReadOnly,
    /// Read/write handle.
    Writer,
}

/// Durable storage schema understood by managed writer migration authorization.
pub const MANAGED_STORAGE_SCHEMA_VERSION: u32 = 1;

/// Non-forgeable capability data for one operator-authorized storage migration.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct ManagedMigrationAuthorization {
    operation_id: String,
    target_revision: String,
    target_schema_version: NonZeroU32,
}

impl ManagedMigrationAuthorization {
    /// Creates authorization for one exact controlled rollout operation.
    pub fn new(
        operation_id: impl Into<String>,
        target_revision: impl Into<String>,
        target_schema_version: NonZeroU32,
    ) -> Result<Self> {
        let operation_id = operation_id.into();
        if operation_id.trim().is_empty() || operation_id.trim() != operation_id {
            return Err(HelixDbError::Config(
                "managed migration operation ID must be nonempty and canonical".into(),
            ));
        }
        let target_revision = target_revision.into();
        if target_revision.trim().is_empty() || target_revision.trim() != target_revision {
            return Err(HelixDbError::Config(
                "managed migration target revision must be nonempty and canonical".into(),
            ));
        }
        Ok(Self {
            operation_id,
            target_revision,
            target_schema_version,
        })
    }

    /// Exact durable controlled-rollout operation authorizing migration.
    pub fn operation_id(&self) -> &str {
        &self.operation_id
    }

    /// Storage schema version the controlled rollout is authorized to install.
    pub const fn target_schema_version(&self) -> NonZeroU32 {
        self.target_schema_version
    }
}

/// Explicit purpose for opening a managed SlateDB writer.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum ManagedWriterOpenIntent {
    /// Initialize a pristine managed database at the current storage schema.
    Bootstrap,
    /// Recover current storage without running any migration work.
    Failover,
    /// Run storage migration authorized by one durable controlled rollout.
    ControlledMigration(ManagedMigrationAuthorization),
}

/// Meaning of the byte accounting exposed for one cache tier.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum CacheUsageSemantics {
    WeightedResident,
    EstimatedResident,
    PhysicalFiles,
    AllocatedBlocks,
}

/// Typed lifecycle and byte accounting for one cache tier.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum CacheTierState {
    Disabled,
    Initializing {
        capacity_bytes: Option<u64>,
    },
    Ready {
        used_bytes: u64,
        capacity_bytes: Option<u64>,
    },
    Unavailable,
}

/// One point-in-time cache tier measurement.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct CacheTierSnapshot {
    pub semantics: CacheUsageSemantics,
    pub state: CacheTierState,
}

impl CacheTierSnapshot {
    const fn disabled(semantics: CacheUsageSemantics) -> Self {
        Self {
            semantics,
            state: CacheTierState::Disabled,
        }
    }

    const fn ready(
        semantics: CacheUsageSemantics,
        used_bytes: u64,
        capacity_bytes: Option<u64>,
    ) -> Self {
        Self {
            semantics,
            state: CacheTierState::Ready {
                used_bytes,
                capacity_bytes,
            },
        }
    }

    const fn from_slate(semantics: CacheUsageSemantics, snapshot: CacheUsageSnapshot) -> Self {
        let state = match snapshot {
            CacheUsageSnapshot::Disabled => CacheTierState::Disabled,
            CacheUsageSnapshot::Initializing { capacity_bytes } => {
                CacheTierState::Initializing { capacity_bytes }
            }
            CacheUsageSnapshot::Ready {
                used_bytes,
                capacity_bytes,
            } => CacheTierState::Ready {
                used_bytes,
                capacity_bytes,
            },
            CacheUsageSnapshot::Unavailable => CacheTierState::Unavailable,
        };
        Self { semantics, state }
    }
}

/// Cheap aggregate cache snapshot for one live database handle.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct DatabaseCacheStats {
    pub slate_memory: CacheTierSnapshot,
    pub slate_object_store_disk: CacheTierSnapshot,
    pub foyer_hybrid_disk: CacheTierSnapshot,
    pub fts_memory: CacheTierSnapshot,
    pub fts_disk: CacheTierSnapshot,
    pub vector_memory: CacheTierSnapshot,
}

/// Monotonic storage sequence visible to one writer or reader handle.
///
/// Sequence lag is measured in committed storage progress rather than elapsed
/// wall-clock time.
///
/// # Examples
///
/// ```
/// use db::DatabaseSequence;
///
/// let reader = DatabaseSequence::new(17);
/// let writer = DatabaseSequence::new(23);
/// assert_eq!(reader.lag_to(writer), 6);
/// assert_eq!(writer.lag_to(reader), 0);
/// ```
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq, PartialOrd, Ord, Hash)]
pub struct DatabaseSequence(u64);

impl DatabaseSequence {
    /// Wraps a storage sequence captured by an external adapter or trace.
    pub const fn new(value: u64) -> Self {
        Self(value)
    }

    /// Returns the underlying monotonic storage sequence.
    pub const fn get(self) -> u64 {
        self.0
    }

    /// Returns commit lag from this visible sequence to a newer writer sequence.
    pub const fn lag_to(self, writer: Self) -> u64 {
        writer.0.saturating_sub(self.0)
    }
}

impl HelixDbMode {
    /// Stable lowercase name for diagnostics and errors.
    pub const fn as_str(self) -> &'static str {
        match self {
            Self::ReadOnly => "reader",
            Self::Writer => "writer",
        }
    }
}

/// Whether a handle's storage still serves, as SlateDB reports it.
///
/// Every state but [`Self::Open`] is terminal for the handle: SlateDB closes
/// its storage for good, so every later request fails. SlateDB moves a writer
/// to [`Self::Fenced`] when it notices a newer writer, on the commit that
/// fails or within one manifest poll (a second by default) when idle.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum StorageState {
    /// Storage is open and serves requests.
    Open,
    /// A newer writer opened the same store and fenced this one. Opening
    /// this process's store again as writer would fence that writer in turn.
    Fenced,
    /// A storage background task failed, and SlateDB closed storage.
    Failed,
    /// [`HelixDB::close`] closed storage.
    Closed,
}

impl StorageState {
    /// The state SlateDB's close reason gives: `None` while storage is open.
    fn of(close_reason: Option<slatedb::CloseReason>) -> Self {
        match close_reason {
            None => Self::Open,
            Some(slatedb::CloseReason::Fenced) => Self::Fenced,
            Some(slatedb::CloseReason::Clean) => Self::Closed,
            // `Panic`, and any reason a later SlateDB adds: none is ours.
            Some(_) => Self::Failed,
        }
    }

    /// Stable lowercase name for health responses.
    ///
    /// ```
    /// assert_eq!(db::StorageState::Fenced.as_str(), "fenced");
    /// ```
    pub const fn as_str(self) -> &'static str {
        match self {
            Self::Open => "open",
            Self::Fenced => "fenced",
            Self::Failed => "failed",
            Self::Closed => "closed",
        }
    }
}

/// Storage source used to open a [`HelixDB`] handle.
#[derive(Clone)]
pub enum HelixDbSource {
    /// In-memory object store scoped by logical database path.
    InMemory {
        /// Logical database path inside the in-memory store.
        database: String,
    },
    /// Reusable in-memory identity shared by every handle opened from the token.
    InMemoryToken {
        /// Reusable in-memory object-store identity.
        token: ProcessLocalDatabaseToken,
    },
    /// Local filesystem object store rooted at `root`.
    Disk {
        /// Filesystem directory used as the object-store root.
        root: PathBuf,
        /// Logical database path inside the local object store.
        database: String,
    },
    /// Remote object storage: an S3 or GCS bucket, or an Azure Blob Storage
    /// container.
    ObjectStorage {
        /// Logical database path inside the bucket.
        database: String,
        /// The bucket and the service that holds it.
        bucket: ObjectStorageBucket,
    },
}

/// The bucket an [`HelixDbSource::ObjectStorage`] database lives in, and the
/// service that holds it.
///
/// Every service gives SlateDB what its single-writer fencing needs: create-only
/// puts, compare-and-swap overwrites of GC boundary files, and strongly
/// consistent listings. GCS is reached through its own API, never its
/// S3-compatible endpoint, which does not offer the same conditional writes.
#[derive(Clone, Debug, PartialEq, Eq)]
pub enum ObjectStorageBucket {
    /// Amazon S3, or an S3-compatible server at `endpoint`. Credentials come
    /// from the standard AWS environment variables, web identity, or instance
    /// metadata.
    S3 {
        /// Bucket name.
        name: String,
        /// Bucket region.
        region: String,
        /// Endpoint of an S3-compatible server; `None` for AWS S3.
        endpoint: Option<String>,
        /// Whether a plain-HTTP endpoint is allowed.
        allow_http: bool,
    },
    /// Google Cloud Storage. Credentials come from `GOOGLE_SERVICE_ACCOUNT`,
    /// `GOOGLE_SERVICE_ACCOUNT_KEY` or `GOOGLE_APPLICATION_CREDENTIALS`, else
    /// from the GCE metadata server, which serves GKE Workload Identity.
    /// `GOOGLE_BASE_URL` replaces the API endpoint, for an emulator.
    Gcs {
        /// Bucket name.
        name: String,
    },
    /// An Azure Blob Storage container. Credentials come from, in order,
    /// `AZURE_STORAGE_TOKEN`, `AZURE_STORAGE_ACCOUNT_KEY`, workload identity
    /// (`AZURE_CLIENT_ID`, `AZURE_TENANT_ID` and `AZURE_FEDERATED_TOKEN_FILE`,
    /// which AKS Workload Identity injects), a service principal
    /// (`AZURE_CLIENT_SECRET`), `AZURE_STORAGE_SAS_KEY`, the Azure CLI
    /// (`AZURE_USE_AZURE_CLI`), else the instance's managed identity.
    /// `AZURE_STORAGE_USE_EMULATOR` selects Azurite.
    Azure {
        /// Storage account name.
        account: String,
        /// Container name.
        container: String,
    },
}

impl HelixDbSource {
    /// Telemetry deployment ID derived from this source's storage.
    ///
    /// Only AWS S3, GCS and Azure storage have one: their bucket and storage
    /// account names are globally unique, while memory, disk and custom S3
    /// endpoints reuse the same names across unrelated users. Buckets with the
    /// same name on different services give different IDs.
    ///
    /// ```
    /// use db::{HelixDbSource, ObjectStorageBucket};
    ///
    /// let s3 = |endpoint: Option<&str>| HelixDbSource::ObjectStorage {
    ///     database: "db/".to_string(),
    ///     bucket: ObjectStorageBucket::S3 {
    ///         name: "acme-data".to_string(),
    ///         region: "us-east-2".to_string(),
    ///         endpoint: endpoint.map(str::to_string),
    ///         allow_http: false,
    ///     },
    /// };
    /// assert!(s3(None).telemetry_deployment_id().is_some());
    /// assert!(s3(Some("http://seaweedfs:8333")).telemetry_deployment_id().is_none());
    /// let gcs = HelixDbSource::ObjectStorage {
    ///     database: "db/".to_string(),
    ///     bucket: ObjectStorageBucket::Gcs { name: "acme-data".to_string() },
    /// };
    /// assert!(gcs.telemetry_deployment_id().is_some());
    /// assert_ne!(gcs.telemetry_deployment_id(), s3(None).telemetry_deployment_id());
    /// let azure = HelixDbSource::ObjectStorage {
    ///     database: "db/".to_string(),
    ///     bucket: ObjectStorageBucket::Azure {
    ///         account: "acme".to_string(),
    ///         container: "acme-data".to_string(),
    ///     },
    /// };
    /// assert!(azure.telemetry_deployment_id().is_some());
    /// assert_ne!(azure.telemetry_deployment_id(), gcs.telemetry_deployment_id());
    /// let memory = HelixDbSource::InMemory { database: "db/".to_string() };
    /// assert!(memory.telemetry_deployment_id().is_none());
    /// ```
    #[must_use]
    pub fn telemetry_deployment_id(&self) -> Option<helix_metrics::attribution::DeploymentId> {
        match self {
            Self::ObjectStorage { database, bucket } => match bucket {
                ObjectStorageBucket::S3 { name, endpoint, .. } => {
                    helix_metrics::attribution::DeploymentId::for_s3(
                        name,
                        database,
                        endpoint.as_deref(),
                    )
                }
                ObjectStorageBucket::Gcs { name } => Some(
                    helix_metrics::attribution::DeploymentId::for_gcs(name, database),
                ),
                ObjectStorageBucket::Azure { account, container } => {
                    Some(helix_metrics::attribution::DeploymentId::for_azure(
                        account, container, database,
                    ))
                }
            },
            Self::InMemory { .. } | Self::InMemoryToken { .. } | Self::Disk { .. } => None,
        }
    }

    /// Build the bounded defaults used by an embedded handle for this source.
    ///
    /// Local storage uses a shorter durability cadence and smaller cache/write-buffer
    /// bounds than remote object storage. Object storage retains the general runtime
    /// defaults because its latency and request-cost tradeoffs are different.
    pub fn embedded_default_config(&self) -> DbConfig {
        match self {
            Self::InMemory { .. } | Self::InMemoryToken { .. } => {
                DbConfig::embedded_default(EmbeddedStorageProfile::InMemory)
            }
            Self::Disk { .. } => DbConfig::embedded_default(EmbeddedStorageProfile::Disk),
            Self::ObjectStorage { .. } => DbConfig::new(),
        }
    }

    /// The database path, its object store, and whether a writer's garbage
    /// collector may advance boundary files on that store.
    fn into_parts(self) -> Result<(String, Arc<dyn ObjectStore>, GcBoundaryFiles)> {
        // LocalFileSystem cannot advance GC boundary files: it has no conditional overwrite.
        let gc_boundary_files = match &self {
            Self::Disk { .. } => GcBoundaryFiles::Off,
            Self::InMemory { .. } | Self::InMemoryToken { .. } | Self::ObjectStorage { .. } => {
                GcBoundaryFiles::AsConfigured
            }
        };
        let (path, object_store): (String, Arc<dyn ObjectStore>) = match self {
            Self::InMemory { database } => {
                let token = ProcessLocalDatabaseToken::new(database)?;
                (token.database().to_string(), token.object_store())
            }
            Self::InMemoryToken { token } => (token.database().to_string(), token.object_store()),
            Self::Disk { root, database } => {
                // A write is durable once SlateDB's put returns, so every put fsyncs its file
                // and directory. Without it, a crash or a writeback error the kernel never
                // reports leaves a manifest naming an SST whose bytes never reached the disk.
                let object_store: Arc<dyn ObjectStore> =
                    Arc::new(LocalFileSystem::new_with_prefix(root)?.with_fsync(true));
                (database, object_store)
            }
            Self::ObjectStorage { database, bucket } => {
                let object_store: Arc<dyn ObjectStore> = match bucket {
                    ObjectStorageBucket::S3 {
                        name,
                        region,
                        endpoint,
                        allow_http,
                    } => {
                        let builder = AmazonS3Builder::from_env()
                            .with_bucket_name(name)
                            .with_region(region)
                            .with_allow_http(allow_http);
                        let builder = match endpoint {
                            Some(endpoint) => builder.with_endpoint(endpoint),
                            None => builder,
                        };
                        #[cfg(feature = "async-index-benchmark")]
                        let builder =
                            builder.with_http_connector(benchmark::io::Connector::default());
                        Arc::new(builder.build()?)
                    }
                    ObjectStorageBucket::Gcs { name } => {
                        let builder = GoogleCloudStorageBuilder::from_env().with_bucket_name(name);
                        #[cfg(feature = "async-index-benchmark")]
                        let builder =
                            builder.with_http_connector(benchmark::io::Connector::default());
                        Arc::new(builder.build()?)
                    }
                    ObjectStorageBucket::Azure { account, container } => {
                        let builder = MicrosoftAzureBuilder::from_env()
                            .with_account(account)
                            .with_container_name(container);
                        #[cfg(feature = "async-index-benchmark")]
                        let builder =
                            builder.with_http_connector(benchmark::io::Connector::default());
                        Arc::new(builder.build()?)
                    }
                };
                (database, object_store)
            }
        };
        Ok((path, object_store, gc_boundary_files))
    }
}

/// Whether SlateDB's garbage collector advances its boundary files before it
/// deletes `.manifest` and `.compactions` files.
///
/// A boundary file holds the newest metadata ID the collector may have
/// deleted, so a writer that stalls past the collector's `min_age` in the
/// middle of an update, and then recreates an ID the collector deleted, is
/// refused instead of reporting its stale update as committed. Advancing a
/// boundary overwrites it conditionally (`PutMode::Update`), which
/// `LocalFileSystem` does not implement: on disk storage every advance after
/// the first fails with `NotImplemented`, and the collector then deletes no
/// manifest or compactions file at all. What the collector deletes is the
/// same either way: never the latest file, a manifest a checkpoint names, or a
/// file younger than `min_age`. Writers still check a boundary file an earlier
/// collector wrote, and nothing deletes one.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum GcBoundaryFiles {
    /// As the writer's SlateDB settings say: on unless they turn them off.
    AsConfigured,
    /// Off whatever the settings say: the store has no conditional overwrite.
    /// A writer runs its compactor and collector in its own process, so
    /// suspending that process suspends the collector with them.
    Off,
}

impl GcBoundaryFiles {
    /// The SlateDB settings a writer opens with: `config`'s, with boundary
    /// files off when the store cannot advance them.
    fn writer_settings(self, config: &DbConfig) -> slatedb::Settings {
        let mut settings = config
            .slate()
            .to_writer_settings(config.cache().object_store_cache());
        match (self, settings.garbage_collector_options.as_mut()) {
            (Self::Off, Some(gc)) => gc.boundary_files_enabled = false,
            (Self::AsConfigured, _) | (Self::Off, None) => {}
        }
        settings
    }
}

#[derive(Clone)]
pub(crate) enum HelixStorage {
    Reader(Arc<DbReader>),
    Writer(Arc<HelixWriter>),
}

struct HelixStorageParts {
    path: String,
    object_store: Arc<dyn ObjectStore>,
    handle: HelixStorage,
}

impl HelixStorageParts {
    fn new(path: String, object_store: Arc<dyn ObjectStore>, handle: HelixStorage) -> Self {
        Self {
            path,
            object_store,
            handle,
        }
    }

    fn path(&self) -> &str {
        &self.path
    }

    fn object_store(&self) -> &Arc<dyn ObjectStore> {
        &self.object_store
    }

    fn handle(&self) -> &HelixStorage {
        &self.handle
    }

    fn cache_usage_snapshot(&self) -> slatedb::db_cache::SlateDbCacheUsageSnapshot {
        match &self.handle {
            HelixStorage::Reader(reader) => reader.cache_usage_snapshot(),
            HelixStorage::Writer(writer) => writer.db.cache_usage_snapshot(),
        }
    }
}

/// Writer-only state attached to a database handle.
pub(crate) struct HelixWriter {
    db: Arc<Db>,
    node_ids: Arc<NodeIdAllocator>,
    edge_ids: Arc<EdgeIdAllocator>,
    /// Whether this writer has seen its store publish exact label rows. A
    /// store never moves back, so from then on no transaction reads the
    /// storage marker to learn which keys its label rows go under.
    label_rows_published: std::sync::atomic::AtomicBool,
    /// The dropped generations whose rows this writer's compactions discard.
    dropped: Arc<index_lifecycle::dropped::Registry>,
}

impl HelixWriter {
    /// Writer state over `db`. `dropped` is the registry behind the
    /// compaction filter supplier `db` was built with, or a fresh one when
    /// `db` runs no compactor of this process.
    pub(crate) fn new(
        db: Arc<Db>,
        lease_size: u64,
        refill_threshold: u64,
        dropped: Arc<index_lifecycle::dropped::Registry>,
    ) -> Self {
        Self {
            dropped,
            db: Arc::clone(&db),
            node_ids: Arc::new(NodeIdAllocator::new_with_refill_threshold(
                Arc::clone(&db),
                lease_size,
                refill_threshold,
            )),
            edge_ids: Arc::new(EdgeIdAllocator::new_with_refill_threshold(
                db,
                lease_size,
                refill_threshold,
            )),
            label_rows_published: std::sync::atomic::AtomicBool::new(false),
        }
    }

    pub(crate) fn db(&self) -> &Db {
        self.db.as_ref()
    }

    pub(crate) fn dropped(&self) -> &index_lifecycle::dropped::Registry {
        self.dropped.as_ref()
    }

    /// The label row writes of every transaction from now on, once known
    /// without reading the store: only after publication. Before it, each
    /// transaction reads the storage marker in its own snapshot, so one that
    /// straddles publication conflicts with it rather than writing hash rows
    /// after it.
    pub(crate) fn known_label_row_writes(
        &self,
    ) -> Option<index_lifecycle::repository::LabelRowWrites> {
        self.label_rows_published
            .load(std::sync::atomic::Ordering::Acquire)
            .then_some(index_lifecycle::repository::LabelRowWrites::Exact)
    }

    /// Records that the store at `version` has published exact label rows,
    /// when it has.
    pub(crate) fn observe_storage_version(
        &self,
        version: Option<index_lifecycle::IndexStorageVersion>,
    ) {
        if index_lifecycle::repository::LabelRowWrites::of_stored_version(version)
            == index_lifecycle::repository::LabelRowWrites::Exact
        {
            self.label_rows_published
                .store(true, std::sync::atomic::Ordering::Release);
        }
    }

    pub(crate) fn node_ids(&self) -> &NodeIdAllocator {
        self.node_ids.as_ref()
    }

    pub(crate) fn edge_ids(&self) -> &EdgeIdAllocator {
        self.edge_ids.as_ref()
    }

    async fn close(&self) -> Result<()> {
        tokio::join!(self.node_ids.shutdown(), self.edge_ids.shutdown());
        self.db.close().await?;
        Ok(())
    }

    /// Preserve a writer-open error after draining allocators and closing storage.
    pub(crate) async fn close_on_open_error<T>(&self, result: Result<T>) -> Result<T> {
        match result {
            Ok(value) => Ok(value),
            Err(open_error) => {
                if let Err(close_error) = self.close().await {
                    tracing::warn!(
                        error = %close_error,
                        original_error = %open_error,
                        "failed to close SlateDB after writer open failed"
                    );
                }
                Err(open_error)
            }
        }
    }
}

impl std::ops::Deref for HelixWriter {
    type Target = Db;

    fn deref(&self) -> &Self::Target {
        self.db()
    }
}

struct VectorMemoryRefreshTask {
    shutdown: watch::Sender<bool>,
    initial_refresh: watch::Receiver<bool>,
    handle: JoinHandle<()>,
}

impl VectorMemoryRefreshTask {
    async fn stop(self) {
        let _ = self.shutdown.send(true);
        match self.handle.await {
            Ok(()) => {}
            Err(err) if err.is_cancelled() => {}
            Err(err) => {
                tracing::warn!(error = %err, "vector memory refresh task failed during shutdown");
            }
        }
    }
}

struct VectorMemoryCache {
    registry: Arc<search::vector::VectorCacheRegistry>,
    simhasher_registry: Arc<search::vector::SimHasherRegistry>,
    refresh_task: Mutex<Option<VectorMemoryRefreshTask>>,
}

impl VectorMemoryCache {
    /// Builds all vector runtime caches from one validated, non-persisted policy.
    fn new(
        settings: config::VectorMemorySettings,
        visibility: search::vector::VectorCacheVisibility,
    ) -> Self {
        Self {
            registry: Arc::new(search::vector::VectorCacheRegistry::new(visibility)),
            simhasher_registry: Arc::new(search::vector::SimHasherRegistry::new(
                search::vector::SimHasherRegistryLimits::from_config(settings.simhasher_cache()),
            )),
            refresh_task: Mutex::new(None),
        }
    }
}

struct CacheWarmTask {
    handle: JoinHandle<()>,
}

impl CacheWarmTask {
    async fn stop(self) {
        self.handle.abort();
        let _ = self.handle.await;
    }

    async fn wait(self) {
        let _ = self.handle.await;
    }
}

#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub struct SlateWarmSummary {
    /// Physical SSTs selected from the current manifest.
    pub sst_count: usize,
    /// Selected SSTs whose metadata targets warmed successfully.
    pub warmed_ssts: usize,
    /// Selected SSTs whose metadata targets failed to warm.
    pub warm_errors: u64,
    /// End-to-end elapsed milliseconds for this warm pass.
    pub warm_elapsed_ms: u64,
}

struct StartupCacheTasks {
    slate: Mutex<Option<CacheWarmTask>>,
    fts: Mutex<Option<CacheWarmTask>>,
    /// Streams vector search rows into the object-store tier after the first
    /// vector memory refresh; see [`HelixDB::warm_vector_object_store_parts`].
    vector_parts: Mutex<Option<WatchedWarmTask>>,
}

/// A startup warm that `close()` can always stop: waiters watch `finished`,
/// which closes when the task ends or is aborted, instead of taking the
/// handle away from `close()`.
struct WatchedWarmTask {
    task: CacheWarmTask,
    finished: watch::Receiver<()>,
}

impl StartupCacheTasks {
    fn new() -> Self {
        Self {
            slate: Mutex::new(None),
            fts: Mutex::new(None),
            vector_parts: Mutex::new(None),
        }
    }
}

struct HelixCaches {
    slate_db: Option<slate_cache::SlateDbCache>,
    fts: Option<Arc<search::text::FtsCache>>,
    vector_memory: VectorMemoryCache,
    startup_tasks: StartupCacheTasks,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
struct CatalogGeneration(NonZeroU64);

impl CatalogGeneration {
    const INITIAL: Self = Self(NonZeroU64::MIN);

    fn next(self) -> Self {
        let next = self
            .0
            .get()
            .checked_add(1)
            .expect("runtime catalog generation must not overflow");
        Self(NonZeroU64::new(next).expect("incremented catalog generation remains non-zero"))
    }
}

/// What a cached scope catalog was loaded against, which decides whether a
/// later request may reuse it instead of rescanning canonical records.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum CatalogObservation {
    /// Loaded by the writer under a shared catalog permit at this version.
    /// Reused while a later shared permit observes the same version.
    WriterVersion(index_lifecycle::CatalogVersion),
    /// Loaded from a reader snapshot at this sequence. Reused by any request
    /// whose snapshot has the same sequence, so the same canonical rows.
    ReaderSequence(u64),
    /// Loaded outside planning authority: at open, or by an explicit refresh
    /// that may run under an exclusive permit before its change is
    /// versioned. Never reused.
    Unverified,
}

impl CatalogObservation {
    /// Returns whether `self` was loaded from strictly newer canonical rows
    /// than `other`. Different kinds and unverified loads are not ordered.
    fn supersedes(self, other: Self) -> bool {
        match (self, other) {
            (Self::WriterVersion(newer), Self::WriterVersion(older)) => newer > older,
            (Self::ReaderSequence(newer), Self::ReaderSequence(older)) => newer > older,
            _ => false,
        }
    }
}

struct LoadedRuntimeCatalog {
    catalog: Arc<index_lifecycle::LoadedV2ScopeCatalog>,
    generation: CatalogGeneration,
    observation: CatalogObservation,
}

struct HelixRuntimeState {
    catalogs: HashMap<DataScope, LoadedRuntimeCatalog>,
    /// Writer scopes whose obsolete reader-coordination blockers this process
    /// has requeued. The current codec cannot write that blocker; only an
    /// older binary could, and writer fencing excludes it once this process
    /// owns the store. So one successful pass per scope is enough.
    legacy_blockers_repaired: HashSet<DataScope>,
}

impl HelixRuntimeState {
    fn new(scope: DataScope, catalog: index_lifecycle::LoadedV2ScopeCatalog) -> Self {
        assert_eq!(
            scope,
            catalog.scope(),
            "loaded catalog scope must match its map key"
        );
        let mut catalogs = HashMap::new();
        catalogs.insert(
            scope,
            LoadedRuntimeCatalog {
                catalog: Arc::new(catalog),
                generation: CatalogGeneration::INITIAL,
                observation: CatalogObservation::Unverified,
            },
        );
        Self {
            catalogs,
            legacy_blockers_repaired: HashSet::new(),
        }
    }

    /// Replaces one scope with a fresh configured-plus-canonical projection.
    ///
    /// Returns the published catalog so a planner can use exactly what it loaded.
    fn replace_catalog(
        &mut self,
        scope: DataScope,
        catalog: index_lifecycle::LoadedV2ScopeCatalog,
        observation: CatalogObservation,
    ) -> Arc<index_lifecycle::LoadedV2ScopeCatalog> {
        assert_eq!(
            scope,
            catalog.scope(),
            "loaded catalog scope must match its map key"
        );
        let generation = self
            .catalogs
            .get(&scope)
            .map_or(CatalogGeneration::INITIAL, |loaded| {
                loaded.generation.next()
            });
        let catalog = Arc::new(catalog);
        self.catalogs.insert(
            scope,
            LoadedRuntimeCatalog {
                catalog: Arc::clone(&catalog),
                generation,
                observation,
            },
        );
        catalog
    }

    /// Publishes a planning load unless the cached catalog came from strictly
    /// newer canonical rows, and returns the load either way.
    ///
    /// A reader request on an older snapshot can miss after a request on a
    /// newer one has published. Execution reads index definitions from the
    /// published catalog, so overwriting it would hide indexes the newer
    /// request already planned.
    fn publish_planning_catalog(
        &mut self,
        scope: DataScope,
        catalog: index_lifecycle::LoadedV2ScopeCatalog,
        observation: CatalogObservation,
    ) -> Arc<index_lifecycle::LoadedV2ScopeCatalog> {
        let cached_is_newer = self
            .catalogs
            .get(&scope)
            .is_some_and(|loaded| loaded.observation.supersedes(observation));
        if cached_is_newer {
            return Arc::new(catalog);
        }
        self.replace_catalog(scope, catalog, observation)
    }

    /// Returns the cached catalog when it was loaded against `observation`.
    ///
    /// An unverified observation never matches, even itself.
    fn reusable_catalog(
        &self,
        scope: DataScope,
        observation: CatalogObservation,
    ) -> Option<Arc<index_lifecycle::LoadedV2ScopeCatalog>> {
        if observation == CatalogObservation::Unverified {
            return None;
        }
        self.catalogs
            .get(&scope)
            .filter(|loaded| loaded.observation == observation)
            .map(|loaded| Arc::clone(&loaded.catalog))
    }

    fn catalog(&self, scope: DataScope) -> RuntimeIndexCatalog {
        self.catalogs
            .get(&scope)
            .map(|loaded| loaded.catalog.runtime())
            .cloned()
            .expect("scoped catalog must be loaded before runtime access")
    }

    fn planner_snapshot(&self, scope: DataScope) -> IndexCatalogSnapshot {
        self.catalog(scope).planner_snapshot()
    }

    #[cfg(test)]
    fn generation(&self, scope: DataScope) -> CatalogGeneration {
        self.catalogs
            .get(&scope)
            .map(|loaded| loaded.generation)
            .expect("scoped catalog must be loaded before generation access")
    }

    fn active_handles(&self, scope: DataScope) -> Vec<index_lifecycle::ActiveIndexHandle> {
        let Some(catalog) = self.catalogs.get(&scope) else {
            return Vec::new();
        };
        catalog.catalog.active_handles().cloned().collect()
    }

    /// Returns every scope whose configured catalog is available to runtime work.
    fn loaded_scopes(&self) -> Vec<DataScope> {
        let mut scopes = self.catalogs.keys().copied().collect::<Vec<_>>();
        scopes.sort_unstable();
        scopes
    }
}

/// Main database entry point.
///
/// `HelixDB` owns the SlateDB handle and exposes the narrow execution boundary
/// used by the planner-backed interpreter. Open it explicitly as a writer or a
/// read-only reader; write plans cannot be represented as valid work on reader
/// handles.
///
/// Every request owns one stable read view. A successful write commits
/// atomically, and the following writer request observes it.
///
/// # Examples
///
/// ```
/// # #![recursion_limit = "256"]
/// # tokio_test::block_on(async {
/// use db::{HelixDB, HelixDbSource};
/// use helix_ast::{batch, graph::NodeRef, query::QueryRequest, traversal, value::PropertyInput};
///
/// let db = HelixDB::open(HelixDbSource::InMemory {
///     database: "helix-db-contract-example".to_string(),
/// }).await.unwrap();
/// db.query(QueryRequest::write(
///     batch::write_batch()
///         .var_as(
///             "created",
///             traversal::g().add_n(
///                 "Document",
///                 vec![("name", PropertyInput::from("example"))],
///             ),
///         )
///         .returning(["created"]),
/// )).await.unwrap();
/// let result = db.query(QueryRequest::read(
///     batch::read_batch()
///         .var_as("count", traversal::g().n(NodeRef::all()).count())
///         .returning(["count"]),
/// )).await.unwrap();
/// assert_eq!(result["count"], 1);
/// db.close().await.unwrap();
/// # });
/// ```
pub struct HelixDB {
    inner: Arc<HelixDBInner>,
}

/// Shared runtime identity used by request handles and owned background tasks.
///
/// Every clone points at the same storage handle, caches, and planner catalog.
/// Keeping these fields together prevents background cache work from observing
/// a detached in-memory view.
struct HelixDBInner {
    storage: HelixStorageParts,
    reader_storage_compatibility: RwLock<index_lifecycle::repository::ObservedReaderCompatibility>,
    caches: HelixCaches,
    index_scope_gates: Arc<index_lifecycle::IndexScopeGates>,
    config: HelixConfig,
    runtime_state: RwLock<HelixRuntimeState>,
    index_capabilities: index_lifecycle::worker::IndexFamilyCapabilities,
    /// The vector driver of `index_capabilities`, whose builds hold memory
    /// between steps that a stopped worker must release.
    vector_driver: Arc<index_lifecycle::vector::VectorIndexDriver>,
    index_worker_wake: Option<index_lifecycle::worker::IndexWorkerWakeHandle>,
    index_worker: Mutex<Option<index_lifecycle::worker::IndexWorkerSupervisor>>,
    migration_worker: Mutex<Option<migrations::background::MigrationWorkerSupervisor>>,
    /// The retirement of dropped index generations: only on a writer that runs its
    /// compactor, from the end of its open until it closes.
    dropped_retire: Mutex<Option<index_lifecycle::dropped::retire::RetireSupervisor>>,
    index_claim_sequences: Arc<index_lifecycle::worker::ClaimSequenceAllocator>,
    index_operation_backlog: Arc<index_lifecycle::queue::backlog::IndexOperationBacklog>,
    index_queue_store: Arc<index_lifecycle::queue::storage::QueueStore>,
    index_queue_publisher: Option<Arc<index_lifecycle::queue::publication::QueuePublisher>>,
    /// What this process's vector builds report beside their records, for
    /// operation statuses.
    vector_build_reports: Arc<index_lifecycle::vector::VectorBuildReports>,
    /// Analyses of queued text that text searches reuse, shared with the
    /// publisher, which drops a generation's once nothing of it is queued.
    pending_text_analyses: Arc<search::text::pending::PendingTextAnalyses>,
    /// Strong text searches refused for unpublished text past their bound.
    strong_text_search_rejections: std::sync::atomic::AtomicU64,
    /// When such a refusal was last logged.
    strong_text_search_warned: parking_lot::Mutex<Option<Instant>>,
    /// Serializes manual secondary steps. Shared so a step that outlives its
    /// cancelled caller keeps holding it until its commit resolves.
    secondary_lifecycle_step: Arc<Mutex<()>>,
    /// Where tests make substring filters read index candidates instead of
    /// the lifecycle's Active generations.
    #[cfg(test)]
    substring_candidates:
        parking_lot::RwLock<Option<Arc<dyn execution::interpreter::SubstringCandidateSource>>>,
    /// Substring indexes tests make visible to the planner, as if Active.
    #[cfg(test)]
    substring_test_indexes: parking_lot::RwLock<Vec<helix_planner::catalog::SubstringIndexKey>>,
    /// Tests make substring filters read the index whenever it serves them.
    #[cfg(any(test, feature = "index-lifecycle-testing"))]
    substring_index_preferred: std::sync::atomic::AtomicBool,
    /// Substring filters that read index candidates.
    #[cfg(any(test, feature = "index-lifecycle-testing"))]
    substring_index_reads: std::sync::atomic::AtomicU64,
    #[cfg(feature = "index-lifecycle-testing")]
    lifecycle_test_scheduling: IndexLifecycleScheduling,
    #[cfg(feature = "index-lifecycle-testing")]
    lifecycle_metrics: Arc<index_lifecycle_testing::AutomaticLifecycleMetrics>,
    query_metrics: RwLock<Option<OssQueryMetrics>>,
    query_metrics_runtime: Mutex<Option<helix_metrics::query::transport::QueryMetricsRuntime>>,
    commit_completions: commit_completion::Tracker,
    close_state: Mutex<CloseState>,
    /// Index membership sets resolved from secondary indexes by any request.
    ///
    /// The per-row fallback keeps exactly the same rows, so only this count
    /// tells tests that a request really read a set.
    #[cfg(test)]
    resolved_index_memberships: std::sync::atomic::AtomicUsize,
    /// `$label` rows index memberships read to decide nodes, by any request.
    #[cfg(test)]
    label_domain_reads: std::sync::atomic::AtomicUsize,
    /// Read-set mark calls index memberships made for nodes they decided
    /// from `$label` rows, by any request.
    #[cfg(test)]
    membership_mark_calls: std::sync::atomic::AtomicUsize,
    /// Obsolete reader-blocker repair passes this handle has run.
    #[cfg(test)]
    legacy_blocker_repair_passes: std::sync::atomic::AtomicUsize,
    /// Secondary-set children that any concurrent set read has created and
    /// not yet finished. A child counts from the moment the bounded stream
    /// creates its read, before the read is first polled.
    #[cfg(test)]
    index_child_reads_in_flight: std::sync::atomic::AtomicUsize,
    /// The highest `index_child_reads_in_flight` seen. Tests reset it with
    /// `store(0)` before the read they measure.
    #[cfg(test)]
    peak_index_child_reads: std::sync::atomic::AtomicUsize,
}

/// Non-forgeable evidence that planning observed one exact runtime catalog.
///
/// The weak runtime identity prevents a proof from keeping a database alive or
/// being reused against a different handle. The scope prevents tenant mismatch.
/// The permit keeps the exact read snapshot and catalog authoritative until a
/// write opens its serializable snapshot and loads the mutation catalog.
pub(crate) struct CatalogRefreshProof {
    runtime: Weak<HelixDBInner>,
    scope: DataScope,
    catalog_permit: index_lifecycle::IndexScopeCatalogPermit,
    catalog: Arc<index_lifecycle::LoadedV2ScopeCatalog>,
    read_view: Box<execution::interpreter::read_view::StableRequestReadView>,
}

impl CatalogRefreshProof {
    fn into_read_parts(
        self,
    ) -> (
        Box<execution::interpreter::read_view::StableRequestReadView>,
        Arc<index_lifecycle::LoadedV2ScopeCatalog>,
        index_lifecycle::IndexScopeCatalogPermit,
    ) {
        (self.read_view, self.catalog, self.catalog_permit)
    }

    fn into_write_permit(self) -> index_lifecycle::IndexScopeCatalogPermit {
        (*self.read_view).close();
        self.catalog_permit
    }
}

/// Planner context coupled to the catalog observation that produced it.
pub(crate) struct PreparedPlannerContext {
    context: PlannerContext,
    proof: CatalogRefreshProof,
}

impl PreparedPlannerContext {
    pub(crate) const fn context(&self) -> &PlannerContext {
        &self.context
    }

    /// The catalog proof alone, for test plans built without the request's
    /// parameters; request execution takes [`Self::into_execution_inputs`].
    #[cfg(any(test, feature = "bench-internals"))]
    pub(crate) fn into_catalog_proof(self) -> CatalogRefreshProof {
        self.proof
    }

    /// Transfer the request's original parameters together with its catalog
    /// proof. Planning only borrows the shared bindings, so once it is done
    /// they move out without a copy.
    pub(crate) fn into_execution_inputs(self) -> (ParamBindings, CatalogRefreshProof) {
        (self.context.params.into_inner(), self.proof)
    }
}

/// Runtime-only scheduling selection used while constructing family capabilities.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum IndexLifecycleScheduling {
    /// Preserve the configured secondary mode and automatic vector/text scheduling.
    Configured,
    /// Install every driver while excluding every lane from background discovery.
    #[cfg(feature = "index-lifecycle-testing")]
    ExplicitOnly,
}

enum WriterOpenMode {
    Embedded,
    Managed {
        writer_epoch: NonZeroU64,
        intent: ManagedWriterOpenIntent,
    },
}

impl IndexLifecycleScheduling {
    const fn resolve(
        self,
        configured: index_lifecycle::worker::IndexDriverScheduling,
    ) -> index_lifecycle::worker::IndexDriverScheduling {
        match self {
            Self::Configured => configured,
            #[cfg(feature = "index-lifecycle-testing")]
            Self::ExplicitOnly => index_lifecycle::worker::IndexDriverScheduling::ExplicitOnly,
        }
    }
}

/// Serializes close without making an in-progress close look completed.
enum CloseState {
    Open,
    Closing { waiters: Vec<oneshot::Sender<()>> },
    Closed,
}

impl HelixDB {
    /// Preserve a runtime-open error after stopping tasks and closing storage.
    async fn close_on_open_error<T>(&self, result: Result<T>) -> Result<T> {
        match result {
            Ok(value) => Ok(value),
            Err(open_error) => {
                if let Err(close_error) = self.close().await {
                    tracing::warn!(
                        error = %close_error,
                        original_error = %open_error,
                        "failed to close database runtime after open failed"
                    );
                }
                Err(open_error)
            }
        }
    }

    /// Open a read/write database handle.
    pub async fn open(source: HelixDbSource) -> Result<Self> {
        let config = source.embedded_default_config();
        Self::open_with_config(source, config).await
    }

    /// Open a read/write database handle backed by a caller-provided object store.
    pub async fn open_with_object_store(
        database: impl Into<String>,
        object_store: Arc<dyn ObjectStore>,
    ) -> Result<Self> {
        Self::open_with_object_store_and_config(database, object_store, DbConfig::new()).await
    }

    /// Open a read/write database handle backed by a caller-provided object store and config.
    ///
    /// Garbage collection follows `config`'s SlateDB settings. A
    /// `LocalFileSystem` store needs boundary files off in them, as
    /// [`HelixDbSource::Disk`] sets, or no manifest or compactions file is
    /// ever deleted.
    pub async fn open_with_object_store_and_config(
        database: impl Into<String>,
        object_store: Arc<dyn ObjectStore>,
        config: DbConfig,
    ) -> Result<Self> {
        let db = Self::open_writer_inner(
            database.into(),
            object_store,
            GcBoundaryFiles::AsConfigured,
            config,
        )
        .await?;
        Ok(db.with_embedded_query_metrics(None).await)
    }

    /// Opens one parity-harness process over a caller-provided store, with
    /// its label identity copy published, so the store it compares is
    /// migrated in full.
    #[cfg(any(test, feature = "index-lifecycle-testing"))]
    pub async fn open_with_object_store_for_migration_parity(
        database: impl Into<String>,
        object_store: Arc<dyn ObjectStore>,
        config: DbConfig,
    ) -> Result<Self> {
        let db = Self::open_writer_inner(
            database.into(),
            object_store,
            GcBoundaryFiles::AsConfigured,
            config,
        )
        .await?;
        let finished = db.finish_label_identity_copy().await;
        db.close_on_open_error(finished).await?;
        Ok(db)
    }

    /// Waits until the label identity copy has published, taking its steps
    /// here when no background worker takes them. There is no deadline, as a
    /// fixture's clock may be paused; a fixture store copies in a few steps.
    #[cfg(any(test, feature = "index-lifecycle-testing"))]
    pub(crate) async fn finish_label_identity_copy(&self) -> Result<()> {
        let HelixStorage::Writer(writer) = self.storage() else {
            return Ok(());
        };
        if self.config().db().migrations().worker_mode() == config::MigrationWorkerMode::Disabled {
            let mut session = migrations::LabelCopySession::new();
            while migrations::copy_hash_label_rows_once(writer, &mut session)
                .await?
                .advanced()
            {}
            return Ok(());
        }
        while writer.known_label_row_writes().is_none() {
            tokio::time::sleep(Duration::from_millis(10)).await;
        }
        Ok(())
    }

    /// Open a read/write database handle with explicit tuning config.
    ///
    /// # Examples
    ///
    /// ```
    /// # tokio_test::block_on(async {
    /// use db::{DbConfig, HelixDB, HelixDbSource};
    ///
    /// let config = DbConfig::new()
    ///     .try_with_id_lease_size(20_000)
    ///     .unwrap()
    ///     .with_id_lease_refill_threshold(8_000);
    /// let db = HelixDB::open_with_config(
    ///     HelixDbSource::InMemory {
    ///         database: "custom-id-leasing".to_string(),
    ///     },
    ///     config,
    /// ).await.unwrap();
    /// db.close().await.unwrap();
    /// # });
    /// ```
    pub async fn open_with_config(source: HelixDbSource, config: DbConfig) -> Result<Self> {
        let deployment_id = source.telemetry_deployment_id();
        let (path, object_store, gc_boundary_files) = source.into_parts()?;
        let db = Self::open_writer_inner(path, object_store, gc_boundary_files, config).await?;
        Ok(db.with_embedded_query_metrics(deployment_id).await)
    }

    /// Opens a managed writer using one exact monotonic SlateDB fencing epoch.
    ///
    /// The open fails before the writer WAL fence is published when an equal
    /// or newer epoch is already durable. Callers must persist the epoch before
    /// invoking this method and must never reuse it for another open attempt.
    /// Advancing beyond `u64::MAX` is unsupported; authority must fail closed
    /// instead of wrapping or reusing an epoch.
    pub async fn open_managed_writer_with_config(
        source: HelixDbSource,
        config: DbConfig,
        writer_epoch: NonZeroU64,
        intent: ManagedWriterOpenIntent,
    ) -> Result<Self> {
        let (path, object_store, gc_boundary_files) = source.into_parts()?;
        Self::open_writer_inner_with_index_scheduling(
            path,
            object_store,
            gc_boundary_files,
            config,
            WriterOpenMode::Managed {
                writer_epoch,
                intent,
            },
            IndexLifecycleScheduling::Configured,
        )
        .await
    }

    /// Opens a database for a transport server that owns its metrics recorder.
    ///
    /// Unlike [`Self::open_with_config`], no embedded query-metrics recorder is
    /// attached; `config` selects the server's cache tiers.
    ///
    /// # Examples
    ///
    /// ```
    /// # tokio_test::block_on(async {
    /// use db::{DbConfig, HelixDB, HelixDbSource};
    ///
    /// let db = HelixDB::open_for_server(
    ///     HelixDbSource::InMemory {
    ///         database: "server-open".to_string(),
    ///     },
    ///     DbConfig::new(),
    /// )
    /// .await
    /// .unwrap();
    /// db.close().await.unwrap();
    /// # });
    /// ```
    #[doc(hidden)]
    pub async fn open_for_server(source: HelixDbSource, config: DbConfig) -> Result<Self> {
        let (path, object_store, gc_boundary_files) = source.into_parts()?;
        Self::open_writer_inner(path, object_store, gc_boundary_files, config).await
    }

    /// Opens writer storage and starts disposable cache warming.
    async fn open_writer_inner(
        path: String,
        object_store: Arc<dyn ObjectStore>,
        gc_boundary_files: GcBoundaryFiles,
        config: DbConfig,
    ) -> Result<Self> {
        Self::open_writer_inner_with_index_scheduling(
            path,
            object_store,
            gc_boundary_files,
            config,
            WriterOpenMode::Embedded,
            IndexLifecycleScheduling::Configured,
        )
        .await
    }

    /// Opens writer storage with an explicit runtime-only lifecycle scheduling policy.
    async fn open_writer_inner_with_index_scheduling(
        path: String,
        object_store: Arc<dyn ObjectStore>,
        gc_boundary_files: GcBoundaryFiles,
        config: DbConfig,
        open_mode: WriterOpenMode,
        index_scheduling: IndexLifecycleScheduling,
    ) -> Result<Self> {
        let open_started = Instant::now();
        let (open_intent, writer_epoch) = match &open_mode {
            WriterOpenMode::Embedded => ("embedded", 0),
            WriterOpenMode::Managed {
                writer_epoch,
                intent: ManagedWriterOpenIntent::Bootstrap,
            } => ("bootstrap", writer_epoch.get()),
            WriterOpenMode::Managed {
                writer_epoch,
                intent: ManagedWriterOpenIntent::Failover,
            } => ("failover", writer_epoch.get()),
            WriterOpenMode::Managed {
                writer_epoch,
                intent: ManagedWriterOpenIntent::ControlledMigration(_),
            } => ("controlled_migration", writer_epoch.get()),
        };
        let log_stage = |stage: &'static str, stage_started: Instant| {
            tracing::info!(
                stage,
                open_intent,
                writer_epoch,
                elapsed_ms = u64::try_from(stage_started.elapsed().as_millis()).unwrap_or(u64::MAX),
                total_elapsed_ms =
                    u64::try_from(open_started.elapsed().as_millis()).unwrap_or(u64::MAX),
                "HelixDB writer open stage completed"
            );
        };

        let vector_memory_settings = *config.cache().vector_memory();
        let stage_started = Instant::now();
        let slate_db_cache = build_slate_db_cache(config.cache().mode()).await?;
        log_stage("slatedb_cache_construction", stage_started);
        let write_runtime = write_runtime::WriteRuntime::start()?;
        let settings = gc_boundary_files.writer_settings(&config);
        let dropped = Arc::<index_lifecycle::dropped::Registry>::default();
        let compactor = index_lifecycle::dropped::compactor(
            &settings,
            &path,
            Arc::clone(&object_store),
            Arc::clone(&dropped),
        );
        let compaction_slots = index_lifecycle::dropped::compaction_slots(&settings);
        let builder = Db::builder(path.clone(), Arc::clone(&object_store))
            .with_merge_operator(Arc::new(merge_operator::HelixMergeOperator::new()))
            .with_settings(settings)
            .with_write_runtime(write_runtime.handle());
        let mut builder = match compactor {
            Some(compactor) => builder.with_compactor_builder(compactor),
            None => builder,
        };
        if let WriterOpenMode::Managed { writer_epoch, .. } = &open_mode {
            builder = builder.with_writer_epoch(*writer_epoch);
        }
        #[cfg(feature = "async-index-benchmark")]
        {
            builder = builder.with_metrics_recorder(benchmark::storage_recorder());
        }

        match config.cache().mode() {
            CacheMode::VectorMemoryOnly => builder = builder.with_db_cache_disabled(),
            CacheMode::Memory { .. } | CacheMode::Hybrid { .. } => {
                let Some(cache) = &slate_db_cache else {
                    return Err(HelixDbError::Config(
                        "configured SlateDB cache mode must build a cache".into(),
                    ));
                };
                builder = builder.with_db_cache(
                    Arc::clone(cache.cache()),
                    slate_cache::db_cache_id(&path, object_store.as_ref()),
                );
            }
        }
        let stage_started = Instant::now();
        let db = Arc::new(builder.build().await?);
        // Detached: the thread ends once the database is gone.
        drop(write_runtime.run_while_open(db.subscribe()));
        log_stage("slatedb_writer_open", stage_started);
        // Built before the storage checks so every failure below closes
        // storage: an unclosed Db keeps its tasks running, and polling the
        // object store, for the life of the runtime.
        let writer = HelixWriter::new(
            Arc::clone(&db),
            config.id_lease_size(),
            config.id_lease_refill_threshold(),
            dropped,
        );
        let runtime_inputs: Result<_> = async {
            let stage_started = Instant::now();
            match &open_mode {
                WriterOpenMode::Embedded => {
                    migrations::startup::bootstrap_writer(&db).await?;
                    migrations::preflight_legacy_vector_reservations(&db).await?;
                }
                WriterOpenMode::Managed {
                    intent: ManagedWriterOpenIntent::Bootstrap,
                    ..
                } => {
                    migrations::startup::bootstrap_managed_writer(&db).await?;
                    index_lifecycle::outbox::reconcile_operation_queue(&db).await?;
                }
                WriterOpenMode::Managed {
                    intent: ManagedWriterOpenIntent::Failover,
                    ..
                } => {
                    migrations::startup::require_current_managed_writer(&db).await?;
                    index_lifecycle::outbox::reconcile_operation_queue(&db).await?;
                }
                WriterOpenMode::Managed {
                    intent: ManagedWriterOpenIntent::ControlledMigration(authorization),
                    ..
                } => {
                    if authorization.target_schema_version().get()
                        != MANAGED_STORAGE_SCHEMA_VERSION
                    {
                        return Err(HelixDbError::Config(format!(
                            "managed migration operation {} targets storage schema {}, but this binary requires {}",
                            authorization.operation_id(),
                            authorization.target_schema_version(),
                            MANAGED_STORAGE_SCHEMA_VERSION,
                        )));
                    }
                    migrations::startup::bootstrap_writer(&db).await?;
                    migrations::preflight_legacy_vector_reservations(&db).await?;
                }
            }
            log_stage("storage_contract_validation", stage_started);
            let stage_started = Instant::now();
            let migration_authorized = matches!(
                &open_mode,
                WriterOpenMode::Embedded
                    | WriterOpenMode::Managed {
                        intent: ManagedWriterOpenIntent::ControlledMigration(_),
                        ..
                    }
            );
            if migration_authorized {
                migrations::run_blocking_startup_migration(&writer, config.migrations()).await?;
                // After graph-format rewrites, so every edge has its by-ID
                // record. One commit: the background worker copies the rows
                // while the writer serves, and every graph write files label
                // rows under both keys meanwhile.
                migrations::start_label_identity_copy(&db).await?;
                index_lifecycle::dropped::admit(&db).await?;
                index_lifecycle::outbox::reconcile_legacy_reader_coordination_operations(
                    &db,
                    DataScope::LegacyUnscoped,
                )
                .await?;
            }
            writer.observe_storage_version(
                migrations::startup::stored_storage_version(db.as_ref()).await?,
            );
            tracing::info!(
                stage = "startup_migration",
                open_intent,
                writer_epoch,
                migration_authorized,
                elapsed_ms = u64::try_from(stage_started.elapsed().as_millis()).unwrap_or(u64::MAX),
                total_elapsed_ms =
                    u64::try_from(open_started.elapsed().as_millis()).unwrap_or(u64::MAX),
                "HelixDB writer open stage completed"
            );
            let stage_started = Instant::now();
            index_lifecycle::outbox::reconcile_operation_queue(&db).await?;
            log_stage("operation_queue_reconciliation", stage_started);
            // The dropped-generation registry stays empty here: no entry is
            // read or cross-checked on the way to serving. An empty registry
            // discards nothing, and the retirement task's first pass, which
            // runs in the background once the writer is open, arms the
            // entries the store holds.
            let stage_started = Instant::now();
            let loaded_catalog = index_lifecycle::repository::load_scope_catalog(
                db.as_ref(),
                DataScope::LegacyUnscoped,
            )
            .await?;
            log_stage("catalog_load", stage_started);
            let stage_started = Instant::now();
            let fts_cache = build_fts_cache(&path, &object_store, &config)?;
            log_stage("fts_cache_construction", stage_started);
            Ok((migration_authorized, loaded_catalog, fts_cache))
        }
        .await;
        let (migration_authorized, loaded_catalog, fts_cache) =
            writer.close_on_open_error(runtime_inputs).await?;
        let storage = HelixStorage::Writer(Arc::new(writer));
        let stage_started = Instant::now();
        let db = Self::from_storage_with_index_scheduling(
            HelixStorageParts::new(path, object_store, storage),
            HelixConfig::new(config),
            loaded_catalog,
            slate_db_cache,
            fts_cache,
            index_scheduling,
            index_lifecycle::repository::ReaderStorageCompatibility::Current,
        );
        log_stage("runtime_construction", stage_started);
        let finish_result: Result<()> = async {
            let stage_started = Instant::now();
            if migration_authorized {
                migrations::startup::finish_writer(&db).await?;
            }
            log_stage("legacy_migration_cleanup", stage_started);
            let allow_blocking_warm = matches!(&open_mode, WriterOpenMode::Embedded);
            let stage_started = Instant::now();
            db.run_configured_startup_cache_warm(allow_blocking_warm)
                .await?;
            log_stage("startup_cache_warm", stage_started);
            let stage_started = Instant::now();
            db.run_configured_vector_memory_warm(vector_memory_settings, allow_blocking_warm)
                .await?;
            log_stage("vector_memory_warm", stage_started);
            let stage_started = Instant::now();
            db.load_index_operation_backlog().await?;
            log_stage("index_operation_backlog_load", stage_started);
            Ok(())
        }
        .await;
        db.close_on_open_error(finish_result).await?;
        // A writer that may not migrate storage still finishes the label
        // identity copy and cleanup a migrating writer before it started.
        db.start_background_migration_worker(if migration_authorized {
            migrations::background::BackgroundMigrations::All
        } else {
            migrations::background::BackgroundMigrations::LabelIdentity
        })
        .await;
        db.start_dropped_generation_retirement(compaction_slots)
            .await;
        db.stop_background_tasks_when_storage_closes();
        tracing::info!(
            open_intent,
            writer_epoch,
            elapsed_ms = u64::try_from(open_started.elapsed().as_millis()).unwrap_or(u64::MAX),
            "HelixDB writer open completed"
        );
        Ok(db)
    }

    /// Open a read-only database handle.
    pub async fn open_reader(source: HelixDbSource) -> Result<Self> {
        let config = source.embedded_default_config();
        Self::open_reader_with_config(source, config).await
    }

    /// Open a read-only database handle with explicit tuning config.
    pub async fn open_reader_with_config(source: HelixDbSource, config: DbConfig) -> Result<Self> {
        let deployment_id = source.telemetry_deployment_id();
        // A reader runs no garbage collector.
        let (path, object_store, _) = source.into_parts()?;
        let db = Self::open_reader_inner(path, object_store, config).await?;
        Ok(db.with_embedded_query_metrics(deployment_id).await)
    }

    /// Opens a read-only handle for a transport server that owns its metrics
    /// recorder.
    ///
    /// Unlike [`Self::open_reader_with_config`], no embedded query-metrics
    /// recorder is attached, so the server's queries are not also reported
    /// under the embedded source; `config` selects the server's cache tiers.
    ///
    /// # Examples
    ///
    /// ```
    /// # tokio_test::block_on(async {
    /// use db::{DbConfig, HelixDB, HelixDbSource, ProcessLocalDatabaseToken};
    ///
    /// let token = ProcessLocalDatabaseToken::new("server-reader-open").unwrap();
    /// let source = || HelixDbSource::InMemoryToken {
    ///     token: token.clone(),
    /// };
    /// HelixDB::open_for_server(source(), DbConfig::new())
    ///     .await
    ///     .unwrap()
    ///     .close()
    ///     .await
    ///     .unwrap();
    /// let reader = HelixDB::open_reader_for_server(source(), DbConfig::new())
    ///     .await
    ///     .unwrap();
    /// reader.close().await.unwrap();
    /// # });
    /// ```
    #[doc(hidden)]
    pub async fn open_reader_for_server(source: HelixDbSource, config: DbConfig) -> Result<Self> {
        // A reader runs no garbage collector.
        let (path, object_store, _) = source.into_parts()?;
        Self::open_reader_inner(path, object_store, config).await
    }

    /// Opens a read-only handle over a caller-provided object store.
    pub async fn open_reader_with_object_store(
        database: impl Into<String>,
        object_store: Arc<dyn ObjectStore>,
    ) -> Result<Self> {
        let db = Self::open_reader_inner(database.into(), object_store, DbConfig::new()).await?;
        Ok(db.with_embedded_query_metrics(None).await)
    }

    /// Opens a configured read-only handle over a caller-provided object store.
    pub async fn open_reader_with_object_store_and_config(
        database: impl Into<String>,
        object_store: Arc<dyn ObjectStore>,
        config: DbConfig,
    ) -> Result<Self> {
        let db = Self::open_reader_inner(database.into(), object_store, config).await?;
        Ok(db.with_embedded_query_metrics(None).await)
    }

    async fn open_reader_inner(
        path: String,
        object_store: Arc<dyn ObjectStore>,
        config: DbConfig,
    ) -> Result<Self> {
        let vector_memory_settings = *config.cache().vector_memory();
        let slate_db_cache = build_slate_db_cache(config.cache().mode()).await?;
        let mut builder = DbReader::builder(path.clone(), Arc::clone(&object_store))
            .with_merge_operator(Arc::new(merge_operator::HelixMergeOperator::new()))
            .with_options(
                config
                    .slate()
                    .to_reader_options(config.cache().object_store_cache()),
            );
        match config.cache().mode() {
            CacheMode::VectorMemoryOnly => builder = builder.with_db_cache_disabled(),
            CacheMode::Memory { .. } | CacheMode::Hybrid { .. } => {
                let Some(cache) = &slate_db_cache else {
                    return Err(HelixDbError::Config(
                        "configured SlateDB cache mode must build a cache".into(),
                    ));
                };
                builder = builder.with_db_cache(
                    Arc::clone(cache.cache()),
                    slate_cache::db_cache_id(&path, object_store.as_ref()),
                );
            }
        }
        #[cfg(feature = "async-index-benchmark")]
        {
            builder = builder.with_metrics_recorder(benchmark::storage_recorder());
        }
        let reader = builder.build().await?;
        let runtime_inputs: Result<_> = async {
            let compatibility =
                index_lifecycle::repository::require_reader_bootstrap_or_legacy(&reader).await?;
            // Product builds cannot select another queue layout, so only builds
            // that can pay this per-tenant-scope probe.
            #[cfg(any(test, feature = "async-index-benchmark"))]
            index_lifecycle::queue::recovery::require_layout(
                &reader,
                config.index_operation_queue().layout(),
            )
            .await?;
            let loaded_catalog =
                index_lifecycle::repository::load_scope_catalog(&reader, DataScope::LegacyUnscoped)
                    .await?;
            let fts_cache = build_fts_cache(&path, &object_store, &config)?;
            Ok((compatibility, loaded_catalog, fts_cache))
        }
        .await;
        // An unclosed reader's manifest poller polls the object store for
        // the life of the runtime. Callers retry these errors, such as a
        // reader awaiting a writer migration, so each attempt would leave
        // another poller running.
        let (compatibility, loaded_catalog, fts_cache) = match runtime_inputs {
            Ok(inputs) => inputs,
            Err(open_error) => {
                if let Err(close_error) = reader.close().await {
                    tracing::warn!(
                        error = %close_error,
                        original_error = %open_error,
                        "failed to close SlateDB after reader open failed"
                    );
                }
                return Err(open_error);
            }
        };
        let storage = HelixStorage::Reader(Arc::new(reader));
        let db = Self::from_storage(
            HelixStorageParts::new(path, object_store, storage),
            HelixConfig::new(config),
            loaded_catalog,
            slate_db_cache,
            fts_cache,
            compatibility,
        );
        let warm_result: Result<()> = async {
            db.run_configured_startup_cache_warm(true).await?;
            db.run_configured_vector_memory_warm(vector_memory_settings, true)
                .await
        }
        .await;
        db.close_on_open_error(warm_result).await?;
        db.stop_background_tasks_when_storage_closes();
        Ok(db)
    }

    fn from_storage(
        storage: HelixStorageParts,
        config: HelixConfig,
        indexes: index_lifecycle::LoadedV2ScopeCatalog,
        slate_db_cache: Option<slate_cache::SlateDbCache>,
        fts_cache: Option<Arc<search::text::FtsCache>>,
        reader_storage_compatibility: index_lifecycle::repository::ReaderStorageCompatibility,
    ) -> Self {
        Self::from_storage_with_index_scheduling(
            storage,
            config,
            indexes,
            slate_db_cache,
            fts_cache,
            IndexLifecycleScheduling::Configured,
            reader_storage_compatibility,
        )
    }

    fn from_storage_with_index_scheduling(
        storage: HelixStorageParts,
        config: HelixConfig,
        indexes: index_lifecycle::LoadedV2ScopeCatalog,
        slate_db_cache: Option<slate_cache::SlateDbCache>,
        fts_cache: Option<Arc<search::text::FtsCache>>,
        index_scheduling: IndexLifecycleScheduling,
        reader_storage_compatibility: index_lifecycle::repository::ReaderStorageCompatibility,
    ) -> Self {
        // Every vector commit on a writer passes the registry fence, while
        // readers observe commits without one and attach only exact sequences.
        let vector_memory = VectorMemoryCache::new(
            *config.db().cache().vector_memory(),
            match storage.handle() {
                HelixStorage::Writer(_) => search::vector::VectorCacheVisibility::CommitFenced,
                HelixStorage::Reader(_) => search::vector::VectorCacheVisibility::ExactSequence,
            },
        );
        let index_scope_gates = Arc::new(index_lifecycle::IndexScopeGates::default());
        let secondary_tuning = config.db().secondary_index_lifecycle();
        let lifecycle_throughput = config.db().index_lifecycle_throughput();
        let secondary_limits = config::SearchIndexBatchLimits::try_new(
            NonZeroUsize::new(secondary_tuning.batch_rows().get())
                .expect("secondary batch rows are positive"),
            secondary_tuning.max_input_bytes(),
            secondary_tuning.max_output_operations(),
            secondary_tuning.max_output_bytes(),
            NonZeroU64::new(secondary_tuning.max_output_bytes().get())
                .expect("secondary output bytes are positive"),
        )
        .expect("secondary output ceiling is a valid family batch limit");
        let secondary_driver: Arc<dyn index_lifecycle::outbox::IndexOperationDriver> = Arc::new(
            index_lifecycle::secondary::SecondaryIndexDriver::new(Arc::clone(&index_scope_gates))
                .with_scan_tuning(lifecycle_throughput.scan()),
        );
        // Created before the worker, so the drivers and the operation ledger
        // can wake it.
        let index_worker_wake = index_lifecycle::worker::IndexWorkerWakeHandle::default();
        let vector_driver = index_lifecycle::vector::VectorIndexDriver::new(
            Arc::clone(&index_scope_gates),
            Arc::clone(&vector_memory.registry),
            Arc::clone(&vector_memory.simhasher_registry),
        )
        .with_scan_tuning(lifecycle_throughput.scan())
        .with_bulk_builds(
            lifecycle_throughput.vector_bulk_build(),
            config.db().configured_memory_bytes(),
            config.db().write_buffer_bytes(),
            index_worker_wake.clone(),
        )
        .with_batch_reads(batch_reads::BatchReads::for_block_cache(
            slate_db_cache.as_ref(),
        ))
        .with_build_cache_bytes(
            config
                .db()
                .search_index_backfill()
                .vector_build_cache_bytes(),
        );
        // Queue publication plans within the budget builds retain sessions in.
        let vector_planning_cache = vector_driver.build_cache();
        let vector_build_reports = vector_driver.build_reports();
        let vector_driver = Arc::new(vector_driver);
        let vector_operation_driver: Arc<dyn index_lifecycle::outbox::IndexOperationDriver> =
            vector_driver.clone();
        let secondary_scheduling = index_scheduling.resolve(match secondary_tuning.worker_mode() {
            config::SecondaryIndexLifecycleWorkerMode::Enabled => {
                index_lifecycle::worker::IndexDriverScheduling::Automatic
            }
            config::SecondaryIndexLifecycleWorkerMode::Disabled => {
                index_lifecycle::worker::IndexDriverScheduling::ExplicitOnly
            }
        });
        let automatic_scheduling =
            index_scheduling.resolve(index_lifecycle::worker::IndexDriverScheduling::Automatic);
        let text_driver = Arc::new(
            index_lifecycle::text::driver::TextIndexDriver::with_storage(
                Arc::clone(&index_scope_gates),
                Arc::clone(storage.object_store()),
                storage.path().to_string(),
                config.db().search_index_backfill(),
            )
            .with_scan_tuning(lifecycle_throughput.scan()),
        );
        let text_operation_driver: Arc<dyn index_lifecycle::outbox::IndexOperationDriver> =
            text_driver.clone();
        let text_compactor: Arc<dyn index_lifecycle::worker::ActiveTextCompactionDriver> =
            text_driver;
        let text_capability = index_lifecycle::worker::IndexFamilyCapability::new(
            text_operation_driver,
            config.db().search_index_backfill().text_batch(),
            automatic_scheduling,
        );
        let secondary_capability = index_lifecycle::worker::IndexFamilyCapability::new(
            secondary_driver,
            secondary_limits,
            secondary_scheduling,
        );
        let vector_capability = index_lifecycle::worker::IndexFamilyCapability::new(
            vector_operation_driver,
            config.db().search_index_backfill().batch(),
            automatic_scheduling,
        );
        let index_capabilities = index_lifecycle::worker::IndexFamilyCapabilities::new(
            secondary_capability,
            vector_capability,
            text_capability,
            text_compactor,
            // A reader commits no step, so its registry is told of nothing.
            match storage.handle() {
                HelixStorage::Writer(writer) => Arc::clone(&writer.dropped),
                HelixStorage::Reader(_) => Arc::default(),
            },
        );
        #[cfg(feature = "index-lifecycle-testing")]
        let lifecycle_metrics = Arc::new(index_lifecycle_testing::AutomaticLifecycleMetrics::new());
        let index_claim_sequences =
            Arc::new(index_lifecycle::worker::ClaimSequenceAllocator::new());
        let queue_tuning = config.db().index_operation_queue();
        let index_operation_backlog = index_lifecycle::queue::backlog::IndexOperationBacklog::new(
            index_lifecycle::queue::backlog::BacklogLimits {
                max_retained_bytes: queue_tuning.max_retained_bytes().get(),
                max_members: queue_tuning.max_members().get(),
            },
            index_worker_wake.clone(),
        );
        // Publishers retain between attempts at most one logical index's
        // backlog ceiling per publication task, as much as the attempts
        // themselves may hold at once; the shared search views stay within
        // the same ceiling.
        let index_queue_store = Arc::new(index_lifecycle::queue::storage::QueueStore::new(
            queue_tuning.layout(),
            queue_tuning.max_operand_bytes().get(),
            queue_tuning.max_retained_bytes().get().saturating_mul(
                u64::try_from(lifecycle_throughput.concurrency().publication_tasks().get())
                    .unwrap_or(u64::MAX),
            ),
            index_lifecycle::queue::resolutions::ResolutionBudget::for_host(
                config::memory_ceiling_bytes(),
                queue_tuning.max_retained_bytes().get(),
            ),
        ));
        let pending_text_analyses = Arc::new(search::text::pending::PendingTextAnalyses::new(
            queue_tuning.strong_text_search_max_analysis_bytes(),
        ));
        // Every writer owns a publisher; only automatic scheduling hands it to
        // the supervisor, so explicitly stepped harnesses drive it directly.
        let index_queue_publisher = match storage.handle() {
            HelixStorage::Writer(writer) => {
                Some(index_lifecycle::queue::publication::QueuePublisher::new(
                    Arc::clone(&writer.db),
                    Arc::clone(&index_operation_backlog),
                    Arc::clone(&index_queue_store),
                    Arc::clone(&index_scope_gates),
                    index_lifecycle::queue::publication::VectorPublicationResources {
                        cache_registry: Arc::clone(&vector_memory.registry),
                        simhasher_registry: Arc::clone(&vector_memory.simhasher_registry),
                        batch_reads: batch_reads::BatchReads::for_block_cache(
                            slate_db_cache.as_ref(),
                        ),
                        planning_cache: vector_planning_cache,
                        presearch_workers: search::vector::default_presearch_workers(),
                    },
                    config.db().search_index_backfill().batch(),
                    index_lifecycle::queue::publication::TextPublicationResources {
                        object_store: Arc::clone(storage.object_store()),
                        database: storage.path().to_string(),
                        limits: config.db().search_index_backfill().active_text_mutation(),
                        pending_analyses: Arc::clone(&pending_text_analyses),
                    },
                ))
            }
            HelixStorage::Reader(_) => None,
        };
        let scheduled_publisher = match automatic_scheduling {
            index_lifecycle::worker::IndexDriverScheduling::Automatic => {
                index_queue_publisher.clone()
            }
            index_lifecycle::worker::IndexDriverScheduling::ExplicitOnly => None,
        };
        #[cfg(test)]
        if queue_tuning.starts_paused()
            && let Some(publisher) = &index_queue_publisher
        {
            publisher
                .hooks()
                .paused
                .store(true, std::sync::atomic::Ordering::SeqCst);
        }
        let index_worker = match storage.handle() {
            HelixStorage::Writer(writer) => {
                Some(index_lifecycle::worker::IndexWorkerSupervisor::start(
                    Arc::clone(&writer.db),
                    index_capabilities.clone(),
                    scheduled_publisher,
                    queue_tuning.recovery_sweep_interval(),
                    config.db().index_lifecycle_throughput().concurrency(),
                    Arc::clone(&index_claim_sequences),
                    index_worker_wake.clone(),
                    #[cfg(feature = "index-lifecycle-testing")]
                    Arc::clone(&lifecycle_metrics),
                ))
            }
            HelixStorage::Reader(_) => None,
        };
        let index_worker_wake = index_worker.is_some().then_some(index_worker_wake);
        Self {
            inner: Arc::new(HelixDBInner {
                storage,
                reader_storage_compatibility: RwLock::new(
                    index_lifecycle::repository::ObservedReaderCompatibility::opened(
                        reader_storage_compatibility,
                    ),
                ),
                caches: HelixCaches {
                    slate_db: slate_db_cache,
                    fts: fts_cache,
                    vector_memory,
                    startup_tasks: StartupCacheTasks::new(),
                },
                index_scope_gates,
                runtime_state: RwLock::new(HelixRuntimeState::new(
                    DataScope::LegacyUnscoped,
                    indexes,
                )),
                index_capabilities,
                vector_driver,
                index_worker_wake,
                index_worker: Mutex::new(index_worker),
                migration_worker: Mutex::new(None),
                dropped_retire: Mutex::new(None),
                index_claim_sequences,
                index_operation_backlog,
                index_queue_store,
                index_queue_publisher,
                vector_build_reports,
                pending_text_analyses,
                strong_text_search_rejections: std::sync::atomic::AtomicU64::new(0),
                strong_text_search_warned: parking_lot::Mutex::new(None),
                secondary_lifecycle_step: Arc::new(Mutex::new(())),
                #[cfg(test)]
                substring_candidates: parking_lot::RwLock::new(None),
                #[cfg(test)]
                substring_test_indexes: parking_lot::RwLock::new(Vec::new()),
                #[cfg(any(test, feature = "index-lifecycle-testing"))]
                substring_index_preferred: std::sync::atomic::AtomicBool::new(false),
                #[cfg(any(test, feature = "index-lifecycle-testing"))]
                substring_index_reads: std::sync::atomic::AtomicU64::new(0),
                #[cfg(feature = "index-lifecycle-testing")]
                lifecycle_test_scheduling: index_scheduling,
                #[cfg(feature = "index-lifecycle-testing")]
                lifecycle_metrics,
                query_metrics: RwLock::new(None),
                query_metrics_runtime: Mutex::new(None),
                commit_completions: commit_completion::Tracker::default(),
                close_state: Mutex::new(CloseState::Open),
                #[cfg(test)]
                resolved_index_memberships: std::sync::atomic::AtomicUsize::new(0),
                #[cfg(test)]
                label_domain_reads: std::sync::atomic::AtomicUsize::new(0),
                #[cfg(test)]
                membership_mark_calls: std::sync::atomic::AtomicUsize::new(0),
                #[cfg(test)]
                legacy_blocker_repair_passes: std::sync::atomic::AtomicUsize::new(0),
                #[cfg(test)]
                index_child_reads_in_flight: std::sync::atomic::AtomicUsize::new(0),
                #[cfg(test)]
                peak_index_child_reads: std::sync::atomic::AtomicUsize::new(0),
                config,
            }),
        }
    }

    /// Makes this handle's substring filters read an Active index whenever
    /// one serves every leaf, whatever the cost rule says: a third of the
    /// scope is verified first, and postings are read however dense the plan
    /// is. Results stay exact; only the read path changes.
    #[cfg(any(test, feature = "index-lifecycle-testing"))]
    #[doc(hidden)]
    pub fn prefer_substring_index_for_lifecycle_testing(&self) {
        self.inner
            .substring_index_preferred
            .store(true, std::sync::atomic::Ordering::Relaxed);
    }

    /// Substring filters of this handle that read index candidates.
    #[cfg(any(test, feature = "index-lifecycle-testing"))]
    #[doc(hidden)]
    pub fn substring_index_reads_for_lifecycle_testing(&self) -> u64 {
        self.inner
            .substring_index_reads
            .load(std::sync::atomic::Ordering::Relaxed)
    }

    /// Whether [`Self::prefer_substring_index_for_lifecycle_testing`] ran.
    #[cfg(any(test, feature = "index-lifecycle-testing"))]
    pub(crate) fn substring_index_preferred(&self) -> bool {
        self.inner
            .substring_index_preferred
            .load(std::sync::atomic::Ordering::Relaxed)
    }

    /// Counts one substring filter that read index candidates.
    #[cfg(any(test, feature = "index-lifecycle-testing"))]
    pub(crate) fn count_substring_index_read(&self) {
        self.inner
            .substring_index_reads
            .fetch_add(1, std::sync::atomic::Ordering::Relaxed);
    }

    /// Return the handle mode.
    pub fn mode(&self) -> HelixDbMode {
        match self.inner.storage.handle() {
            HelixStorage::Reader(_) => HelixDbMode::ReadOnly,
            HelixStorage::Writer(_) => HelixDbMode::Writer,
        }
    }

    /// Whether this handle can execute write plans.
    pub fn is_writer_mode(&self) -> bool {
        self.mode() == HelixDbMode::Writer
    }

    /// Whether this handle's storage still serves. It reads SlateDB's status
    /// without I/O, so health probes may call it as often as they like.
    ///
    /// ```
    /// # tokio_test::block_on(async {
    /// use db::{HelixDB, HelixDbSource, StorageState};
    ///
    /// let db = HelixDB::open(HelixDbSource::InMemory {
    ///     database: "storage-state-example".to_string(),
    /// }).await.unwrap();
    /// assert_eq!(db.storage_state(), StorageState::Open);
    /// db.close().await.unwrap();
    /// assert_eq!(db.storage_state(), StorageState::Closed);
    /// # });
    /// ```
    pub fn storage_state(&self) -> StorageState {
        StorageState::of(self.storage_close_reason())
    }

    /// Why SlateDB closed this handle's storage: `None` while it serves.
    fn storage_close_reason(&self) -> Option<slatedb::CloseReason> {
        let status = match self.storage() {
            HelixStorage::Reader(reader) => reader.subscribe(),
            HelixStorage::Writer(writer) => writer.db().subscribe(),
        };
        status.borrow().close_reason
    }

    /// The error of a call that needs a background task this handle does not
    /// run: `missing` while storage serves, [`HelixDbError::DatabaseClosed`]
    /// once [`Self::close`] closed it, and, once storage closed under the
    /// handle, SlateDB's closed error with its reason, the error every
    /// request then gets, so a fenced writer's calls all report the fence.
    fn background_task_missing(&self, missing: HelixDbError) -> HelixDbError {
        match self.storage_close_reason() {
            None => missing,
            Some(slatedb::CloseReason::Clean) => HelixDbError::DatabaseClosed,
            // Fenced, failed, or a reason a later SlateDB adds.
            Some(reason) => HelixDbError::Storage(slatedb::Error::closed(
                "storage closed under this handle, which stopped its background work".to_string(),
                reason,
            )),
        }
    }

    /// Once SlateDB closes this handle's storage under it (a newer writer
    /// fenced it, or a storage task failed), logs that once and stops the
    /// handle's background work, which could only fail and retry from then
    /// on. SlateDB stops its own flushes, compactions and garbage collection.
    ///
    /// Every open calls this last, after the work it stops has started, so
    /// storage that closed during the open stops it at once. [`Self::close`]
    /// stops the work itself before it closes storage cleanly. The task holds
    /// the runtime weakly and ends when storage closes or is dropped.
    fn stop_background_tasks_when_storage_closes(&self) {
        let mut status = match self.storage() {
            HelixStorage::Reader(reader) => reader.subscribe(),
            HelixStorage::Writer(writer) => writer.db().subscribe(),
        };
        let runtime = Arc::downgrade(&self.inner);
        tokio::spawn(async move {
            let state = match status
                .wait_for(|status| status.close_reason.is_some())
                .await
            {
                Ok(status) => StorageState::of(status.close_reason),
                // Storage was dropped without a close.
                Err(_) => return,
            };
            match state {
                StorageState::Fenced => tracing::error!(
                    "a newer writer opened this store and fenced this writer: it serves no \
                     more requests and stops its background work; restart it only once \
                     that writer is gone, as a restarted writer fences it in turn"
                ),
                StorageState::Failed => tracing::error!(
                    "storage closed after a storage task failed: this handle serves no more \
                     requests and stops its background work; restart it"
                ),
                StorageState::Open | StorageState::Closed => return,
            }
            let Some(inner) = runtime.upgrade() else {
                return;
            };
            HelixDB { inner }.stop_background_tasks().await;
        });
    }

    /// Stops and joins every background task the handle runs over its
    /// storage, and drops what its index builds hold in memory between steps.
    /// A task stopped already, or never started, is skipped.
    ///
    /// Each task is stopped while its slot's lock is held: the guard of an
    /// `if let` scrutinee lives through its body. So a stop that runs while
    /// another joins a task waits for that join on the slot's lock rather
    /// than finding the slot empty, and a [`Self::close`] racing the storage
    /// watcher still joins every task before it closes storage. Taking a
    /// task out of its slot before stopping it would break that.
    async fn stop_background_tasks(&self) {
        if let Some(worker) = self.inner.migration_worker.lock().await.take() {
            worker.stop().await;
        }
        if let Some(retire) = self.inner.dropped_retire.lock().await.take() {
            retire.stop().await;
        }
        if let Some(worker) = self.inner.index_worker.lock().await.take() {
            worker.stop().await;
        }
        if let Some(task) = self.inner.caches.startup_tasks.slate.lock().await.take() {
            task.stop().await;
        }
        if let Some(task) = self.inner.caches.startup_tasks.fts.lock().await.take() {
            task.stop().await;
        }
        if let Some(warm) = self
            .inner
            .caches
            .startup_tasks
            .vector_parts
            .lock()
            .await
            .take()
        {
            warm.task.stop().await;
        }
        if let Some(task) = self
            .inner
            .caches
            .vector_memory
            .refresh_task
            .lock()
            .await
            .take()
        {
            task.stop().await;
        }
        // Only the joined worker stepped the builds.
        self.inner.vector_driver.release_held_work().await;
    }

    async fn start_background_migration_worker(
        &self,
        background: migrations::background::BackgroundMigrations,
    ) {
        let tuning = self.inner.config.db().migrations();
        let HelixStorage::Writer(writer) = self.inner.storage.handle() else {
            return;
        };
        let mut worker = self.inner.migration_worker.lock().await;
        if worker.is_none() {
            *worker = migrations::background::MigrationWorkerSupervisor::start_if_enabled(
                Arc::clone(writer),
                Arc::downgrade(&self.inner),
                tuning,
                background,
            );
        }
    }

    /// Starts the background retirement of dropped index generations on a
    /// writer whose storage runs every compaction in this process, `slots`
    /// at a time; nothing on a reader, or on a writer that runs no compaction
    /// worker, which has no `slots`.
    ///
    /// The writer opened with an empty registry, so until the task's first
    /// pass, which is due at once, its compactions discard nothing.
    async fn start_dropped_generation_retirement(&self, slots: Option<usize>) {
        let HelixStorage::Writer(writer) = self.inner.storage.handle() else {
            return;
        };
        // What the handle reports of this writer's compactor, task or none.
        writer
            .dropped()
            .compacts(index_lifecycle::dropped::DroppedStorageCompactor::of(slots));
        let Some(slots) = slots else {
            return;
        };
        let mut retire = self.inner.dropped_retire.lock().await;
        if retire.is_none() {
            *retire = Some(index_lifecycle::dropped::retire::RetireSupervisor::start(
                index_lifecycle::dropped::retire::Retirer::new(
                    Arc::clone(writer),
                    self.inner.storage.path(),
                    Arc::clone(self.inner.storage.object_store()),
                    slots,
                ),
            ));
        }
    }

    /// The retirer of this writer's dropped index generations.
    async fn dropped_generation_retirer(
        &self,
    ) -> Result<Arc<index_lifecycle::dropped::retire::Retirer>> {
        let HelixStorage::Writer(_) = self.storage() else {
            return Err(HelixDbError::WriterModeRequired {
                actual: self.mode().as_str(),
            });
        };
        self.inner
            .dropped_retire
            .lock()
            .await
            .as_ref()
            .map(index_lifecycle::dropped::retire::RetireSupervisor::retirer)
            .ok_or_else(|| {
                self.background_task_missing(HelixDbError::Config(
                    "this writer runs no compaction worker, so it retires no dropped index entry \
                     and reclaims no dropped index storage"
                        .to_string(),
                ))
            })
    }

    /// Reclaims the storage of dropped indexes now, whatever it costs,
    /// instead of waiting for the compactions the scheduler picks to reach
    /// it.
    ///
    /// Dropping an index, or aborting its build, removes it from the catalog
    /// at once and leaves its rows for compactions to discard. A writer
    /// compacts for them by itself, but only the sorted runs in which the
    /// rows are a large enough part to be worth rewriting: rows it leaves in
    /// place show in [`DroppedIndexStorage::left_in_place`]. This call
    /// rewrites every sorted run that holds such rows, one at a time, and
    /// returns once that has finished or `wait` has passed. It reads and
    /// writes every byte of those runs, however few of them belong to
    /// dropped indexes, and no byte of any other run. Reads and writes
    /// proceed meanwhile. The reclaim never takes the compactor's last free
    /// slot: when a compaction of its own would, it returns
    /// [`ReclaimObstacle::Busy`] instead, as it always does on a compactor
    /// with a single slot. `wait` bounds what the call waits for: a
    /// background pass or another reclaim under way, and each compaction of
    /// its own. Once it has passed the call submits no further compaction.
    /// What the call does itself between those waits is not cut short: it
    /// reads the store as a background pass does and flushes the memtable
    /// at most once, so it can return that much later than `wait`, which
    /// slow storage makes longer. A compaction that outlives `wait` goes
    /// on, and nothing cancels it; its result shows in
    /// [`Self::dropped_index_storage`]. Background passes go on while a
    /// compaction of this call runs, however long it takes.
    ///
    /// This is a library call for a process that embeds the database as its
    /// writer. The server has no route for it.
    ///
    /// Rows are retained, and [`DroppedStorageReclaim::Retained`] returned,
    /// while a snapshot or transaction older than the drop is open.
    ///
    /// # Errors
    ///
    /// [`HelixDbError::WriterModeRequired`] on a read-only handle, and
    /// [`HelixDbError::Config`] on a writer configured without a compaction
    /// worker, which compacts nothing.
    ///
    /// # Examples
    ///
    /// ```
    /// # tokio_test::block_on(async {
    /// use std::time::Duration;
    ///
    /// use db::{DroppedStorageReclaim, HelixDB, HelixDbSource};
    ///
    /// let db = HelixDB::open(HelixDbSource::InMemory {
    ///     database: "helix-db-reclaim-example".to_string(),
    /// }).await.unwrap();
    /// // No index has been dropped, so there is nothing to compact.
    /// assert_eq!(
    ///     db.reclaim_dropped_index_storage(Duration::from_secs(60)).await.unwrap(),
    ///     DroppedStorageReclaim::Idle,
    /// );
    /// db.close().await.unwrap();
    /// # });
    /// ```
    pub async fn reclaim_dropped_index_storage(
        &self,
        wait: Duration,
    ) -> Result<DroppedStorageReclaim> {
        self.dropped_generation_retirer()
            .await?
            .reclaim(
                tokio::time::Instant::now() + wait,
                index_lifecycle::dropped::reclaim::Reclaimer::Caller,
            )
            .await
    }

    /// Deletes the entry of one dropped index generation that the catalog
    /// contradicts, on an operator's explicit request.
    ///
    /// A dropped index leaves an entry that lets compactions discard its
    /// rows. An entry the catalog contradicts, because it names an index
    /// generation that is still in use or was never built, is *quarantined*:
    /// compactions keep its rows, and [`Self::dropped_index_storage`] lists
    /// it with what contradicts it. A quarantined entry harms nothing: no
    /// index loses a row to it and no index is refused an id it names. It
    /// only stays listed. This call is for an operator who has looked at
    /// such an entry and wants it gone; `index_id` and `generation` are the
    /// ones the listing gives.
    ///
    /// The entry is cross-checked once more first, in the transaction that
    /// deletes it. Only an entry that is still quarantined is deleted; one
    /// that has become consistent, for instance because the drop of its
    /// generation completed meanwhile and stored the generation's own entry,
    /// is armed and retires by itself. The call waits no longer than `wait`
    /// for a background pass under way, which reads the store and can take a
    /// while on a large one, and returns
    /// [`QuarantinedEntryRemoval::Busy`] with nothing done if it must.
    ///
    /// # What it leaves behind
    ///
    /// Only the entry row is deleted. Left stored, for good:
    ///
    /// - every row the entry named as the generation's: those keyed by the
    ///   index id and generation, and for a vector generation those keyed by
    ///   its vector physical index ids. With the entry gone no compaction
    ///   discards them, and nothing reads them unless that generation is,
    ///   or comes to be, in use, which is what a contradiction can mean;
    /// - for a partitioned vector generation, its partition mappings;
    /// - the index record, untouched.
    ///
    /// The bytes of those rows are not reclaimed by any later compaction or
    /// reclaim. A generation number the entry named may be built again by a
    /// recreated index once the entry is gone.
    ///
    /// # Errors
    ///
    /// [`HelixDbError::WriterModeRequired`] on a read-only handle,
    /// [`HelixDbError::Config`] on a writer configured without a compaction
    /// worker, and a failed read or write.
    ///
    /// # Examples
    ///
    /// ```
    /// # tokio_test::block_on(async {
    /// use std::time::Duration;
    ///
    /// use db::{HelixDB, HelixDbSource, QuarantinedEntryRemoval};
    ///
    /// let db = HelixDB::open(HelixDbSource::InMemory {
    ///     database: "helix-db-quarantine-removal-example".to_string(),
    /// }).await.unwrap();
    /// // Nothing is quarantined, so there is nothing to remove.
    /// assert!(db.dropped_index_storage().quarantined.is_empty());
    /// assert_eq!(
    ///     db.remove_quarantined_dropped_index_entry(1, 1, Duration::from_secs(60))
    ///         .await
    ///         .unwrap(),
    ///     QuarantinedEntryRemoval::Absent,
    /// );
    /// db.close().await.unwrap();
    /// # });
    /// ```
    pub async fn remove_quarantined_dropped_index_entry(
        &self,
        index_id: u64,
        generation: u64,
        wait: Duration,
    ) -> Result<QuarantinedEntryRemoval> {
        let deadline = tokio::time::Instant::now() + wait;
        let retirer = self.dropped_generation_retirer().await?;
        let (Ok(index_id), Ok(generation)) = (
            index_lifecycle::IndexId::new(index_id),
            index_lifecycle::IndexGenerationId::new(generation),
        ) else {
            // No entry names the id zero.
            return Ok(QuarantinedEntryRemoval::Absent);
        };
        retirer
            .remove_quarantined(
                index_lifecycle::dropped::DroppedGeneration {
                    index_id,
                    generation,
                },
                deadline,
            )
            .await
    }

    /// The dropped index generations whose rows this writer still stores, as
    /// of its last background look: how many await compaction and for how
    /// long, how far the proof that their rows are gone has got, an estimate
    /// of the bytes those rows take, how much of that the writer leaves in
    /// place, and which entries the catalog contradicts. Empty on a
    /// read-only handle, which discards nothing, and on a writer that runs
    /// no compaction worker in its process, which never looks: its
    /// [`DroppedIndexStorage::compactor`] says so.
    ///
    /// # Examples
    ///
    /// ```
    /// # tokio_test::block_on(async {
    /// use db::{HelixDB, HelixDbSource};
    ///
    /// let db = HelixDB::open(HelixDbSource::InMemory {
    ///     database: "helix-db-dropped-storage-example".to_string(),
    /// }).await.unwrap();
    /// assert_eq!(db.dropped_index_storage().entries(), 0);
    /// db.close().await.unwrap();
    /// # });
    /// ```
    pub fn dropped_index_storage(&self) -> DroppedIndexStorage {
        match self.storage() {
            HelixStorage::Writer(writer) => index_lifecycle::dropped::reclaim::storage(
                writer,
                index_lifecycle::dropped::reclaim::Worth::WRITER,
            ),
            HelixStorage::Reader(_) => DroppedIndexStorage::default(),
        }
    }

    /// Reports readiness of graph, secondary, and vector operations.
    pub const fn index_runtime_readiness(&self) -> IndexRuntimeReadiness {
        IndexRuntimeReadiness::Ready
    }

    /// Whether this handle is read-only.
    pub fn is_reader_mode(&self) -> bool {
        self.mode() == HelixDbMode::ReadOnly
    }

    /// Returns the exact storage sequence selected by a fresh handle snapshot.
    pub async fn visible_sequence(&self) -> Result<DatabaseSequence> {
        let sequence = match self.storage() {
            HelixStorage::Reader(reader) => reader.snapshot().await?.seq(),
            HelixStorage::Writer(writer) => writer.db().snapshot()?.seq(),
        };
        Ok(DatabaseSequence(sequence))
    }

    /// Returns the latest SlateDB writer fencing epoch visible to this handle.
    ///
    /// Fresh storage has no writer epoch until its first writer open.
    pub fn storage_writer_epoch(&self) -> Option<NonZeroU64> {
        let epoch = match self.storage() {
            HelixStorage::Reader(reader) => reader.manifest().writer_epoch(),
            HelixStorage::Writer(writer) => writer.db().manifest().writer_epoch(),
        };
        NonZeroU64::new(epoch)
    }

    /// Flushes an acknowledged writer state for reader-replica publication.
    ///
    /// The returned sequence is measured after the flush. Read-only handles
    /// reject this writer-only operation with a typed mode error.
    pub async fn flush_writer(&self) -> Result<DatabaseSequence> {
        let HelixStorage::Writer(writer) = self.storage() else {
            return Err(HelixDbError::WriterModeRequired {
                actual: self.mode().as_str(),
            });
        };
        writer
            .db()
            .flush()
            .await
            .map_err(HelixDbError::from_storage_commit)?;
        Ok(DatabaseSequence(writer.db().snapshot()?.seq()))
    }

    /// Flushes a writer's memtable to an L0 table and moves the store's WAL
    /// replay point past it.
    ///
    /// The next writer to open the store replays every WAL written since the
    /// last L0 flush. A writer closes with this flush, but a writer handing
    /// off to another can be fenced before its close runs, and the new writer
    /// then replays the whole backlog: thousands of WAL files when writes are
    /// light. Calling this once writes have drained, before the next writer
    /// opens, leaves it only the WAL written after the flush.
    ///
    /// Read-only handles reject this writer-only operation with a typed mode
    /// error.
    pub async fn flush_writer_memtable(&self) -> Result<()> {
        let HelixStorage::Writer(writer) = self.storage() else {
            return Err(HelixDbError::WriterModeRequired {
                actual: self.mode().as_str(),
            });
        };
        writer
            .db()
            .flush_with_options(slatedb::config::FlushOptions {
                flush_type: slatedb::config::FlushType::MemTable,
            })
            .await
            .map_err(HelixDbError::from_storage_commit)
    }

    /// Waits until every write visible now is durable, without forcing a WAL
    /// upload as [`Self::flush_writer`] does.
    pub(crate) async fn await_visible_writes_durable(&self) -> Result<()> {
        let HelixStorage::Writer(writer) = self.storage() else {
            return Err(HelixDbError::WriterModeRequired {
                actual: self.mode().as_str(),
            });
        };
        let sequence = writer
            .db()
            .snapshot()
            .map_err(HelixDbError::from_storage_commit)?
            .seq();
        transaction::await_durable_through(writer.db(), sequence)
            .await
            .map_err(HelixDbError::from_storage_commit)
    }

    /// Borrow the database configuration used to open this handle.
    pub fn config(&self) -> &HelixConfig {
        &self.inner.config
    }

    /// Reads one retained index operation in exactly `scope`.
    ///
    /// A wrong scope is intentionally indistinguishable from an unknown or
    /// evicted operation ID.
    ///
    /// A writer reads its applied state, so it sees the operation a CREATE
    /// committed without waiting for durability, and a build's claims and
    /// progressed steps before their WAL upload. A crash or failover can
    /// lose those, so the status a writer reported can move back to the last
    /// durable step (see [`index_lifecycle::IndexOperationPublicProgress`]).
    /// A reader reports durable state only.
    pub async fn get_index_operation(
        &self,
        scope: DataScope,
        operation_id: index_lifecycle::IndexOperationId,
    ) -> Result<index_lifecycle::IndexOperationStatus> {
        // Read before the records: a step that finds the operation at the
        // bulk stage after this is a sighting this call has not seen, and
        // must not forget.
        let reports = &self.inner.vector_build_reports;
        let seen_before = reports.bulk_stage_sightings(operation_id);
        #[cfg(test)]
        reports.before_status_records().await;
        let operation = match self.storage() {
            HelixStorage::Reader(reader) => {
                index_lifecycle::outbox::read_operation(reader.as_ref(), scope, operation_id)
                    .await?
            }
            HelixStorage::Writer(writer) => {
                let snapshot = writer.db().snapshot()?;
                index_lifecycle::outbox::read_operation(snapshot.as_ref(), scope, operation_id)
                    .await?
            }
        };
        let Some(operation) = operation else {
            return Err(HelixDbError::IndexOperationNotFound {
                operation_id: operation_id.as_uuid().to_string(),
            });
        };
        // Only a writer's applied record can be ahead of what a restart
        // would find, and that matters only for an operation that may have
        // left a vector build's bulk stage in what this process applied and
        // not in what it uploaded. A step of this process took it off the
        // stage, which the sightings tell until the two records are the
        // same one off it; or an abort did, which takes a build off the
        // stage without a step, in any process, so the durable record of an
        // aborting vector build is read every time. Every other status
        // costs no read.
        //
        // The sightings that decide are read again here, behind the applied
        // record. A step counts itself before it commits, so the step that
        // took this record off the bulk stage is counted by now, though it
        // ran after this call began: decided on the first look, such a call
        // would skip the durable record and say the stage is gone while a
        // restart still finds it.
        let seen = reports.bulk_stage_sightings(operation_id);
        let durable = match self.storage() {
            HelixStorage::Writer(writer)
                if seen.is_some() || index_lifecycle::is_aborting_vector_build(&operation) =>
            {
                let durable = index_lifecycle::outbox::read_durable_operation_record(
                    writer.db(),
                    scope,
                    operation_id,
                )
                .await?;
                // Only the sightings of before the records are forgotten.
                match seen_before {
                    Some(sightings)
                        if durable.as_ref() == Some(&operation)
                            && !index_lifecycle::at_bulk_stage(&operation) =>
                    {
                        reports.durably_left_bulk_stage(operation_id, sightings);
                    }
                    Some(_) | None => {}
                }
                durable
            }
            HelixStorage::Writer(_) | HelixStorage::Reader(_) => None,
        };
        Ok(
            self.vector_build_report(index_lifecycle::IndexOperationStatus::from_record(
                index_lifecycle::status_record(&operation, durable.as_ref()),
            )),
        )
    }

    /// Attaches what this process's vector driver knows of `status`'s
    /// operation beside its record.
    fn vector_build_report(
        &self,
        status: index_lifecycle::IndexOperationStatus,
    ) -> index_lifecycle::IndexOperationStatus {
        let operation_id = status.common().operation_id;
        let reports = &self.inner.vector_build_reports;
        status.with_vector_build_report(reports.path(operation_id), reports.phase(operation_id))
    }

    /// Compares every label bitmap of `scope` with the rows carrying its
    /// label, at one snapshot, and changes nothing.
    ///
    /// Label scans and index builds read a label's rows through its bitmap,
    /// so a row the bitmap lacks is invisible to both; see
    /// [`index_lifecycle::LabelBitmapAudit`]. This reads every node and edge
    /// row of `scope` once.
    ///
    /// ```
    /// # #![recursion_limit = "256"]
    /// # tokio_test::block_on(async {
    /// use db::encoding::v2::keys::scope::DataScope;
    /// use db::{HelixDB, HelixDbSource};
    /// use helix_ast::{batch, query::QueryRequest, traversal, value::PropertyInput};
    ///
    /// let db = HelixDB::open(HelixDbSource::InMemory {
    ///     database: "label-bitmap-audit-example".to_string(),
    /// }).await.unwrap();
    /// db.query(QueryRequest::write(
    ///     batch::write_batch()
    ///         .var_as(
    ///             "created",
    ///             traversal::g().add_n("User", vec![("name", PropertyInput::from("Ada"))]),
    ///         )
    ///         .returning(["created"]),
    /// )).await.unwrap();
    /// let audit = db.audit_label_bitmaps(DataScope::LegacyUnscoped).await.unwrap();
    /// assert!(audit.is_complete());
    /// assert_eq!(audit.findings[0].label, "User");
    /// assert_eq!(audit.findings[0].rows, 1);
    /// db.close().await.unwrap();
    /// # });
    /// ```
    pub async fn audit_label_bitmaps(
        &self,
        scope: DataScope,
    ) -> Result<index_lifecycle::LabelBitmapAudit> {
        match self.storage() {
            HelixStorage::Reader(reader) => {
                let snapshot = reader.snapshot().await?;
                index_lifecycle::label_audit::audit(snapshot.as_ref(), scope).await
            }
            HelixStorage::Writer(writer) => {
                let snapshot = writer.db().snapshot()?;
                index_lifecycle::label_audit::audit(snapshot.as_ref(), scope).await
            }
        }
    }

    /// Advances at most one immediately eligible secondary lifecycle step.
    ///
    /// This writer-only surface is available only when secondary background
    /// scheduling is Disabled. It returns `true` after one queue or operation
    /// transition applied on the writer and `false` only after a complete
    /// queue scan finds no immediately eligible secondary work.
    ///
    /// Completion, blocked and retry transitions are durable when it returns.
    /// A claim and a progressed step do not wait for their WAL upload: a
    /// crash before it loses them, and the operation redoes the step from its
    /// last durable one.
    ///
    /// Cancelling the call while it waits behind another manual step runs
    /// nothing. Once the step starts, cancelling only stops the wait: the step
    /// finishes in the background and [`HelixDB::close`] waits for it.
    pub async fn process_secondary_index_lifecycle_once(&self) -> Result<bool> {
        let HelixStorage::Writer(writer) = self.storage() else {
            return Err(HelixDbError::WriterModeRequired {
                actual: self.mode().as_str(),
            });
        };
        if self.config().db().secondary_index_lifecycle().worker_mode()
            != config::SecondaryIndexLifecycleWorkerMode::Disabled
        {
            return Err(HelixDbError::SecondaryLifecycleSteppingRequiresDisabledMode);
        }

        let step = Arc::clone(&self.inner.secondary_lifecycle_step)
            .lock_owned()
            .await;
        if !matches!(*self.inner.close_state.lock().await, CloseState::Open) {
            return Err(self.background_task_missing(HelixDbError::DatabaseClosed));
        }
        let writer_epoch = self
            .inner
            .index_worker
            .lock()
            .await
            .as_ref()
            .map(index_lifecycle::worker::IndexWorkerSupervisor::writer_epoch)
            .ok_or_else(|| self.background_task_missing(HelixDbError::DatabaseClosed))?;
        // A step can hold the scope's exclusive lifecycle permit through its
        // commit. If the caller is cancelled mid-commit, SlateDB still applies
        // the batch; releasing the permit first would let a planner cache the
        // pre-commit catalog under the version this release advances.
        // `commit_completions` runs the step in this task and, if the caller
        // stops waiting, finishes it as a spawned task that close() drains.
        // Waiting for the step mutex above stays cancellable.
        let inner = Arc::clone(&self.inner);
        let writer = Arc::clone(writer);
        let run_step = async move {
            let _step = step;
            index_lifecycle::worker::process_secondary_once(
                writer.db(),
                &inner.index_capabilities,
                writer_epoch,
                &inner.index_claim_sequences,
            )
            .await
        };
        self.inner.commit_completions.run(run_step)?.await
    }

    /// Enqueues one request-owned CREATE, returning once its commit is as
    /// durable as `durability` asks.
    pub(crate) async fn enqueue_index_create_with_control(
        &self,
        scope: DataScope,
        spec: &ir::IndexDdlCreateSpec,
        mode: ir::IndexCreateMode,
        durability: transaction::CommitDurability,
        execution_control: &execution_control::ExecutionControl,
    ) -> Result<index_lifecycle::IndexDdlReceipt> {
        let definition = runtime_catalog::dynamic_index_definition_from_create_spec(spec)?;
        let HelixStorage::Writer(writer) = self.storage() else {
            return Err(HelixDbError::WriterModeRequired {
                actual: self.mode().as_str(),
            });
        };
        let receipt =
            index_lifecycle::lifecycle::create_index_operation_from_current_source_with_control(
                writer.db(),
                scope,
                definition,
                mode,
                durability,
                execution_control,
            )
            .await?;
        self.notify_index_worker();
        Ok(receipt)
    }

    /// Conflicted DROP or abort attempts retried before the conflict reaches
    /// the caller.
    ///
    /// A build step that commits between the command's reads and its commit
    /// wins the serializable conflict. The losing command wrote nothing, and
    /// it learns of the conflict just after a step committed, so it retries
    /// at once: the next step's whole preparation is its window.
    const DDL_CONFLICT_RETRIES: u32 = 8;

    /// Enqueues one request-owned DROP at its exact durable commit boundary.
    pub(crate) async fn enqueue_index_drop_with_control(
        &self,
        scope: DataScope,
        spec: &ir::IndexDdlDropSpec,
        execution_control: &execution_control::ExecutionControl,
    ) -> Result<index_lifecycle::IndexDdlReceipt> {
        let identity = runtime_catalog::dynamic_index_identity_from_drop_spec(spec)?;
        let HelixStorage::Writer(writer) = self.storage() else {
            return Err(HelixDbError::WriterModeRequired {
                actual: self.mode().as_str(),
            });
        };
        // The exclusive permit must stay held until the drop's commit
        // resolves. If the caller is cancelled mid-commit, SlateDB still
        // applies the batch; releasing the gate first would let a planner
        // cache the pre-drop catalog under the version this release advances.
        // `commit_completions` runs the drop in this task and, if the caller
        // stops waiting, finishes it as a spawned task that close() drains.
        // Waiting for the permit stays cancellable: a caller that gives up
        // while queued behind planning or another DROP drops nothing.
        let catalog_permit = self
            .inner
            .index_scope_gates
            .catalog_change_permit(scope)
            .await;
        let drop_index = {
            let writer = Arc::clone(writer);
            let worker = self.inner.index_worker_wake.clone();
            let spec = spec.clone();
            let execution_control = execution_control.clone();
            async move {
                let _catalog_permit = catalog_permit;
                let Some(record) =
                    index_lifecycle::repository::load_index_record(writer.db(), scope, &identity)
                        .await?
                else {
                    return Err(HelixDbError::IndexNotFound(format!("{identity:?}")));
                };
                let definition =
                    runtime_catalog::dynamic_index_definition_from_canonical_drop_spec(
                        &spec,
                        record.definition(),
                    )?;
                // A build step can commit between the drop's reads and its
                // commit. The losing drop wrote nothing and the step is already
                // visible, so it retries at once against the new state; the
                // permit excludes other drops and activation, so only step
                // progress can race it.
                let mut retries = 0;
                let receipt = loop {
                    match index_lifecycle::lifecycle::drop_index_operation_with_control(
                        writer.db(),
                        scope,
                        &definition,
                        &execution_control,
                    )
                    .await
                    {
                        Err(error)
                            if error.is_transaction_conflict()
                                && retries < Self::DDL_CONFLICT_RETRIES =>
                        {
                            retries += 1;
                            tokio::task::yield_now().await;
                        }
                        outcome => break outcome,
                    }
                }?;
                let Some(worker) = &worker else {
                    return Ok(receipt);
                };
                worker.wake();
                Ok(receipt)
            }
        };
        self.inner.commit_completions.run(drop_index)?.await
    }

    /// Convergently requeues a blocked operation at its exact checkpoint.
    pub async fn retry_index_operation(
        &self,
        scope: DataScope,
        operation_id: index_lifecycle::IndexOperationId,
    ) -> Result<index_lifecycle::IndexOperationStatus> {
        let execution_control = execution_control::ExecutionControl::unlimited();
        self.retry_index_operation_with_control(scope, operation_id, &execution_control)
            .await
    }

    /// Retries one request-owned operation at its exact durable commit boundary.
    pub(crate) async fn retry_index_operation_with_control(
        &self,
        scope: DataScope,
        operation_id: index_lifecycle::IndexOperationId,
        execution_control: &execution_control::ExecutionControl,
    ) -> Result<index_lifecycle::IndexOperationStatus> {
        let HelixStorage::Writer(writer) = self.storage() else {
            return Err(HelixDbError::WriterModeRequired {
                actual: self.mode().as_str(),
            });
        };
        let operation = index_lifecycle::outbox::retry_operation_with_control(
            writer.db(),
            scope,
            operation_id,
            execution_control,
        )
        .await?;
        if matches!(
            operation.execution_state(),
            index_lifecycle::IndexOperationExecutionState::Queued { .. }
        ) {
            self.notify_index_worker();
        }
        Ok(
            self.vector_build_report(index_lifecycle::IndexOperationStatus::from_record(
                &operation,
            )),
        )
    }

    /// Converts a constructing BUILD into cleanup, while converging on the
    /// same already-aborting or aborted BUILD.
    pub async fn abort_index_operation(
        &self,
        scope: DataScope,
        operation_id: index_lifecycle::IndexOperationId,
    ) -> Result<index_lifecycle::IndexOperationStatus> {
        let execution_control = execution_control::ExecutionControl::unlimited();
        self.abort_index_operation_with_control(scope, operation_id, &execution_control)
            .await
    }

    /// Aborts one request-owned operation at its exact durable commit boundary.
    pub(crate) async fn abort_index_operation_with_control(
        &self,
        scope: DataScope,
        operation_id: index_lifecycle::IndexOperationId,
        execution_control: &execution_control::ExecutionControl,
    ) -> Result<index_lifecycle::IndexOperationStatus> {
        let HelixStorage::Writer(writer) = self.storage() else {
            return Err(HelixDbError::WriterModeRequired {
                actual: self.mode().as_str(),
            });
        };
        // A running build's retained steps rewrite its operation back to
        // back; see [`Self::DDL_CONFLICT_RETRIES`].
        let mut retries = 0;
        let operation = loop {
            match index_lifecycle::outbox::abort_operation_with_control(
                writer.db(),
                scope,
                operation_id,
                execution_control,
            )
            .await
            {
                Err(error)
                    if error.is_transaction_conflict() && retries < Self::DDL_CONFLICT_RETRIES =>
                {
                    retries += 1;
                    tokio::task::yield_now().await;
                }
                outcome => break outcome,
            }
        }?;
        if matches!(
            operation.execution_state(),
            index_lifecycle::IndexOperationExecutionState::Queued { .. }
        ) {
            self.notify_index_worker();
        }
        Ok(
            self.vector_build_report(index_lifecycle::IndexOperationStatus::from_record(
                &operation,
            )),
        )
    }

    /// Return the database path inside the object store.
    pub fn path(&self) -> &str {
        self.inner.storage.path()
    }

    /// Borrow the object store backing this handle.
    pub fn object_store(&self) -> &Arc<dyn ObjectStore> {
        self.inner.storage.object_store()
    }

    /// Return the planner-visible index catalog snapshot.
    pub fn index_catalog_snapshot(&self) -> IndexCatalogSnapshot {
        self.runtime_catalog_snapshot()
    }

    /// Build the immutable planner context for a request, reading its
    /// statement clock ([`PlannerContext::statement_time`]).
    pub fn planner_context(&self, params: ParamBindings) -> PlannerContext {
        let indexes = self.runtime_catalog_snapshot();
        PlannerContext {
            params: params.into(),
            late_bound_params: Default::default(),
            indexes,
            stats: Default::default(),
            runtime_feedback: Default::default(),
            storage: Default::default(),
            limits: Default::default(),
            optimizer_limits: Default::default(),
            statement_time: chrono::Utc::now().timestamp_millis(),
        }
    }

    /// Build the immutable planner context for a request storage namespace,
    /// reading its statement clock ([`PlannerContext::statement_time`]).
    pub async fn planner_context_scoped(
        &self,
        params: ParamBindings,
        tenant_scope: DataScope,
    ) -> Result<PlannerContext> {
        let indexes = self.runtime_catalog_snapshot_scoped(tenant_scope).await?;
        Ok(PlannerContext {
            params: params.into(),
            late_bound_params: Default::default(),
            indexes,
            stats: Default::default(),
            runtime_feedback: Default::default(),
            storage: Default::default(),
            limits: Default::default(),
            optimizer_limits: Default::default(),
            statement_time: chrono::Utc::now().timestamp_millis(),
        })
    }

    /// Build a planner context coupled to proof of its runtime catalog view.
    ///
    /// The writer reuses its cached catalog while the scope's catalog version
    /// is unchanged; readers reuse one loaded at their snapshot's sequence.
    /// Either way the catalog matches the request's snapshot: the shared
    /// permit excludes every writer Active-set change while it is held, and a
    /// reader sequence fixes the canonical rows.
    pub(crate) async fn planner_context_scoped_prepared(
        &self,
        params: ParamBindings,
        tenant_scope: DataScope,
    ) -> Result<PreparedPlannerContext> {
        let catalog_permit = self.index_catalog_scope_permit(tenant_scope).await;
        // Repair before the request snapshot opens, so it sees the requeued
        // operations.
        match self.storage() {
            HelixStorage::Writer(writer) => {
                self.repair_legacy_reader_blockers_once(writer.db(), tenant_scope)
                    .await?;
            }
            HelixStorage::Reader(_) => {}
        }
        let read_view =
            execution::interpreter::read_view::StableRequestReadView::open(self).await?;
        let observation = match self.storage() {
            HelixStorage::Writer(_) => CatalogObservation::WriterVersion(catalog_permit.version()),
            HelixStorage::Reader(_) => {
                CatalogObservation::ReaderSequence(read_view.comparable_sequence())
            }
        };
        let catalog = self
            .planning_catalog(tenant_scope, observation, &read_view)
            .await?;
        let indexes = catalog.runtime().planner_snapshot();
        #[cfg(test)]
        let indexes = self
            .inner
            .substring_test_indexes
            .read()
            .iter()
            .cloned()
            .fold(indexes, IndexCatalogSnapshot::with_substring);
        Ok(PreparedPlannerContext {
            context: PlannerContext {
                params: params.into(),
                late_bound_params: Default::default(),
                indexes,
                stats: Default::default(),
                runtime_feedback: Default::default(),
                storage: Default::default(),
                limits: Default::default(),
                optimizer_limits: Default::default(),
                // The request's one clock read: planning folds it into
                // index bounds and execution evaluates it.
                statement_time: chrono::Utc::now().timestamp_millis(),
            },
            proof: CatalogRefreshProof {
                runtime: Arc::downgrade(&self.inner),
                scope: tenant_scope,
                catalog_permit,
                catalog,
                read_view: Box::new(read_view),
            },
        })
    }

    /// Returns the planning catalog for `scope`, loading canonical records
    /// only when no cached load matches `observation`.
    ///
    /// Misses for one scope load one at a time behind the scope's refresh
    /// permit, so requests that waited reuse the load that finished first.
    async fn planning_catalog(
        &self,
        scope: DataScope,
        observation: CatalogObservation,
        view: &execution::interpreter::read_view::StableRequestReadView,
    ) -> Result<Arc<index_lifecycle::LoadedV2ScopeCatalog>> {
        let reusable = || {
            self.inner
                .runtime_state
                .read()
                .expect("runtime state lock is not poisoned")
                .reusable_catalog(scope, observation)
        };
        let Some(catalog) = reusable() else {
            let _refresh_permit = self
                .inner
                .index_scope_gates
                .catalog_refresh_permit(scope)
                .await;
            let Some(catalog) = reusable() else {
                let loaded = index_lifecycle::repository::load_scope_catalog(view, scope).await?;
                return Ok(self
                    .inner
                    .runtime_state
                    .write()
                    .expect("runtime state lock is not poisoned")
                    .publish_planning_catalog(scope, loaded, observation));
            };
            #[cfg(test)]
            self.assert_cached_catalog_is_current(scope, &catalog, view)
                .await?;
            return Ok(catalog);
        };
        #[cfg(test)]
        self.assert_cached_catalog_is_current(scope, &catalog, view)
            .await?;
        Ok(catalog)
    }

    /// Test-only guard: a reused catalog must equal a fresh canonical load.
    ///
    /// Every test that plans through a cache hit runs this, so any path that
    /// changes the Active set without an exclusive catalog permit fails loudly.
    #[cfg(test)]
    async fn assert_cached_catalog_is_current(
        &self,
        scope: DataScope,
        cached: &index_lifecycle::LoadedV2ScopeCatalog,
        view: &execution::interpreter::read_view::StableRequestReadView,
    ) -> Result<()> {
        let fresh = index_lifecycle::repository::load_scope_catalog(view, scope).await?;
        assert!(
            cached.same_active_handles(&fresh),
            "cached planning catalog for {scope:?} diverged from canonical storage"
        );
        Ok(())
    }

    /// Requeues obsolete reader-coordination blockers in `scope` at most once
    /// per process. A failed pass is retried by the next caller.
    ///
    /// Concurrent first requests in a scope run one pass: the scope's refresh
    /// permit serializes them and each re-checks after acquiring it. Callers
    /// must not already hold that permit.
    async fn repair_legacy_reader_blockers_once(
        &self,
        db: &slatedb::Db,
        scope: DataScope,
    ) -> Result<()> {
        let repaired = || {
            self.inner
                .runtime_state
                .read()
                .expect("runtime state lock is not poisoned")
                .legacy_blockers_repaired
                .contains(&scope)
        };
        if repaired() {
            return Ok(());
        }
        let _refresh_permit = self
            .inner
            .index_scope_gates
            .catalog_refresh_permit(scope)
            .await;
        if repaired() {
            return Ok(());
        }
        #[cfg(test)]
        self.inner
            .legacy_blocker_repair_passes
            .fetch_add(1, std::sync::atomic::Ordering::Relaxed);
        let repaired =
            index_lifecycle::outbox::reconcile_legacy_reader_coordination_operations(db, scope)
                .await?;
        if repaired > 0 {
            self.notify_index_worker();
        }
        self.inner
            .runtime_state
            .write()
            .expect("runtime state lock is not poisoned")
            .legacy_blockers_repaired
            .insert(scope);
        Ok(())
    }

    /// Execute a physical plan exactly as emitted by the planner.
    pub async fn execute(
        &self,
        plan: &exec::ExecutablePlan,
        params: ParamBindings,
    ) -> Result<ExecutionResult> {
        self.execute_scoped(plan, params, DataScope::LegacyUnscoped)
            .await
    }

    /// Execute a physical plan in a request storage namespace.
    pub async fn execute_scoped(
        &self,
        plan: &exec::ExecutablePlan,
        params: ParamBindings,
        tenant_scope: DataScope,
    ) -> Result<ExecutionResult> {
        self.execute_scoped_controlled(
            plan,
            params,
            tenant_scope,
            execution_control::ExecutionControl::unlimited(),
        )
        .await
    }

    /// Execute a physical plan with request-scoped monotonic cancellation.
    pub async fn execute_scoped_controlled(
        &self,
        plan: &exec::ExecutablePlan,
        params: ParamBindings,
        tenant_scope: DataScope,
        execution_control: execution_control::ExecutionControl,
    ) -> Result<ExecutionResult> {
        Interpreter::new_scoped_controlled(self, params, tenant_scope, execution_control)
            .execute(plan)
            .await
    }

    /// Execute a plan with the non-forgeable catalog observation used to plan
    /// it, keeping the whole interpreter result for test and benchmark
    /// inspection.
    #[cfg(any(test, feature = "bench-internals"))]
    #[allow(clippy::too_many_arguments)]
    pub(crate) async fn execute_prepared_scoped_controlled(
        &self,
        plan: &exec::ExecutablePlan,
        params: ParamBindings,
        tenant_scope: DataScope,
        execution_control: execution_control::ExecutionControl,
        proof: CatalogRefreshProof,
        search_consistency: helix_ast::query::SearchConsistency,
        commit_durability: transaction::CommitDurability,
    ) -> Result<ExecutionResult> {
        Interpreter::new_scoped_controlled_prepared(
            self,
            params,
            tenant_scope,
            execution_control,
            proof,
        )
        .with_search_consistency(search_consistency)
        .with_commit_durability(commit_durability)
        .execute(plan)
        .await
    }

    /// Execute a prepared plan, keeping only its requested returns moved out
    /// of the interpreter without copies, and the time it spent committing.
    /// The query service encodes nothing else.
    #[allow(clippy::too_many_arguments)]
    pub(crate) async fn execute_prepared_returns_scoped_controlled(
        &self,
        plan: &exec::ExecutablePlan,
        params: ParamBindings,
        tenant_scope: DataScope,
        execution_control: execution_control::ExecutionControl,
        proof: CatalogRefreshProof,
        search_consistency: helix_ast::query::SearchConsistency,
        commit_durability: transaction::CommitDurability,
    ) -> Result<(
        execution::interpreter::ReturnedValues,
        query_resources::CommitTimings,
    )> {
        Interpreter::new_scoped_controlled_prepared(
            self,
            params,
            tenant_scope,
            execution_control,
            proof,
        )
        .with_search_consistency(search_consistency)
        .with_commit_durability(commit_durability)
        .execute_returns(plan)
        .await
    }

    /// Execute an SDK-built query request.
    pub async fn query(&self, request: QueryRequest) -> Result<JsonValue> {
        let query_metrics = self.embedded_query_metrics();
        query_service::execute_query_on_observed::<JsonValue>(
            self,
            request,
            query_service::QueryMode::Execute,
            Default::default(),
            query_metrics.as_ref(),
        )
        .await
        .map(query_service::QueryResponse::into_value)
        .map_err(HelixDbError::from)
    }

    /// Execute an SDK-built query request in a request storage namespace.
    pub async fn query_scoped(
        &self,
        request: QueryRequest,
        tenant_scope: DataScope,
    ) -> Result<JsonValue> {
        let query_metrics = self.embedded_query_metrics();
        query_service::execute_query_on_scoped_observed::<JsonValue>(
            self,
            request,
            query_service::QueryMode::Execute,
            tenant_scope,
            Default::default(),
            query_metrics.as_ref(),
            execution_control::ExecutionControl::unlimited(),
        )
        .await
        .map(query_service::QueryResponse::into_value)
        .map_err(HelixDbError::from)
    }

    /// Execute an SDK-built query encoded as JSON bytes.
    pub async fn query_json(&self, request_json: &[u8]) -> Result<Vec<u8>> {
        self.query_json_scoped(request_json, DataScope::LegacyUnscoped)
            .await
    }

    /// Execute an SDK-built query encoded as JSON bytes in a request storage namespace.
    pub async fn query_json_scoped(
        &self,
        request_json: &[u8],
        tenant_scope: DataScope,
    ) -> Result<Vec<u8>> {
        let request = QueryRequest::from_json_slice(request_json)
            .map_err(|error| HelixDbError::InvalidQueryJson(error.to_string()))?;
        let query_metrics = self.embedded_query_metrics();
        query_service::execute_query_on_scoped_observed::<Vec<u8>>(
            self,
            request,
            query_service::QueryMode::Execute,
            tenant_scope,
            Default::default(),
            query_metrics.as_ref(),
            execution_control::ExecutionControl::unlimited(),
        )
        .await
        .map(query_service::QueryResponse::into_json_bytes)
        .map_err(HelixDbError::from)
    }

    /// Cancels owned tasks and idempotently closes the underlying storage.
    ///
    /// Concurrent callers elect one owned close task or wait for that attempt.
    /// Dropping a caller does not interrupt shutdown. Started commits finish
    /// before migration/outbox workers are joined and storage or caches close.
    /// The finite close task retains no handle in the runtime it owns. A
    /// memory cache closes with storage; a hybrid cache, shared by every
    /// handle on its disk root, writes its memory tier to disk and stays open.
    pub async fn close(&self) -> Result<()> {
        loop {
            let wait = {
                let mut state = self.inner.close_state.lock().await;
                match &mut *state {
                    CloseState::Open => {
                        *state = CloseState::Closing {
                            waiters: Vec::new(),
                        };
                        None
                    }
                    CloseState::Closing { waiters } => {
                        let (sender, receiver) = oneshot::channel();
                        waiters.push(sender);
                        Some(receiver)
                    }
                    CloseState::Closed => return Ok(()),
                }
            };
            let Some(wait) = wait else {
                break;
            };
            let _ = wait.await;
        }

        self.inner.commit_completions.seal();
        let db = Self {
            inner: Arc::clone(&self.inner),
        };
        tokio::spawn(async move { db.finish_close().await })
            .await
            .map_err(|error| {
                HelixDbError::InvariantViolation(format!(
                    "database shutdown task terminated: {error}"
                ))
            })?
    }

    /// Complete the elected shutdown even when its original waiter is dropped.
    async fn finish_close(&self) -> Result<()> {
        let result = async {
            // Started commits own mutation permits and cache fences even if their
            // request was dropped. Finish them before closing shared resources.
            self.inner.commit_completions.seal_and_wait().await;
            let _secondary_step = self.inner.secondary_lifecycle_step.lock().await;
            self.inner
                .query_metrics
                .write()
                .expect("query metrics lock is not poisoned")
                .take();
            if let Some(runtime) = self.inner.query_metrics_runtime.lock().await.take() {
                runtime.shutdown().await;
            }
            self.stop_background_tasks().await;
            if let Some(cache) = &self.inner.caches.fts {
                cache.close().await;
            }
            match self.inner.storage.handle() {
                HelixStorage::Reader(reader) => reader.close().await?,
                HelixStorage::Writer(writer) => writer.close().await?,
            }
            if let Some(cache) = &self.inner.caches.slate_db {
                cache.close().await?;
            }
            Ok(())
        }
        .await;

        let waiters = {
            let mut state = self.inner.close_state.lock().await;
            let CloseState::Closing { waiters } = std::mem::replace(
                &mut *state,
                if result.is_ok() {
                    CloseState::Closed
                } else {
                    CloseState::Open
                },
            ) else {
                unreachable!("only the elected close caller may finish the close protocol");
            };
            waiters
        };
        for waiter in waiters {
            let _ = waiter.send(());
        }
        result
    }

    /// Starts embedded query telemetry. `deployment_id` is derived from the
    /// opened storage; caller-provided object stores have none.
    async fn with_embedded_query_metrics(
        self,
        deployment_id: Option<helix_metrics::attribution::DeploymentId>,
    ) -> Self {
        if cfg!(test)
            || self.inner.config.db().query_telemetry() == config::QueryTelemetry::Disabled
        {
            return self;
        }
        match helix_metrics::query::transport::start_oss_from_env(
            telemetry::Source::Embedded,
            env!("CARGO_PKG_VERSION"),
            deployment_id,
        ) {
            Ok(Some(started)) => {
                *self
                    .inner
                    .query_metrics
                    .write()
                    .expect("query metrics lock is not poisoned") = Some(started.recorder);
                *self.inner.query_metrics_runtime.lock().await = Some(started.runtime);
            }
            Ok(None) => {}
            Err(error) => {
                tracing::warn!(%error, "embedded query metrics are disabled");
            }
        }
        self
    }

    fn embedded_query_metrics(&self) -> Option<OssQueryMetrics> {
        self.inner
            .query_metrics
            .read()
            .expect("query metrics lock is not poisoned")
            .clone()
    }

    /// Refresh descriptor-bound vector caches from canonical Active generations.
    ///
    /// Writer and reader storage both hydrate from SlateDB snapshots whose
    /// sequence is the one request read views report, so a published store is
    /// attached only to request snapshots it is proven current for.
    ///
    /// On a reader node this returns [`HelixDbError::RequestReadViewChanged`]
    /// when the reader applied newer state during a scope's catalog read or a
    /// store's load: that scope or store was skipped, every other one was
    /// refreshed, and a retry refreshes the rest.
    pub async fn refresh_vector_memory_cache(&self) -> Result<()> {
        match self
            .refresh_loaded_vector_memory_caches(
                self.inner.config.db().cache().vector_memory().budget(),
                None,
            )
            .await?
        {
            search::vector::VectorCacheHydrationOutcome::Settled => Ok(()),
            search::vector::VectorCacheHydrationOutcome::Outrun => {
                Err(HelixDbError::RequestReadViewChanged)
            }
        }
    }

    /// Snapshot shared FTS split-cache state.
    pub async fn fts_cache_state(&self) -> Result<search::text::FtsCacheStateSnapshot> {
        match &self.inner.caches.fts {
            Some(cache) => Ok(cache.snapshot()),
            None => Ok(search::text::FtsCacheStateSnapshot::default()),
        }
    }

    /// Return a synchronous cache snapshot suitable for heartbeat sampling.
    ///
    /// The snapshot reads only bounded in-memory state and atomics.
    pub fn cache_stats(&self) -> DatabaseCacheStats {
        let slate = self.inner.storage.cache_usage_snapshot();
        let (fts_memory, fts_disk) = self.inner.caches.fts.as_ref().map_or_else(
            || {
                (
                    CacheTierSnapshot::disabled(CacheUsageSemantics::WeightedResident),
                    CacheTierSnapshot::disabled(CacheUsageSemantics::PhysicalFiles),
                )
            },
            |cache| {
                let snapshot = cache.snapshot();
                (
                    CacheTierSnapshot::ready(
                        CacheUsageSemantics::WeightedResident,
                        snapshot.retained_split_bytes,
                        Some(snapshot.resolved_memory_budget_bytes),
                    ),
                    if snapshot.resolved_disk_budget_bytes == 0 {
                        CacheTierSnapshot::disabled(CacheUsageSemantics::PhysicalFiles)
                    } else {
                        CacheTierSnapshot::ready(
                            CacheUsageSemantics::PhysicalFiles,
                            snapshot.disk_artifact_bytes,
                            Some(snapshot.resolved_disk_budget_bytes),
                        )
                    },
                )
            },
        );
        DatabaseCacheStats {
            slate_memory: CacheTierSnapshot::from_slate(
                CacheUsageSemantics::WeightedResident,
                slate.db_cache.memory,
            ),
            slate_object_store_disk: CacheTierSnapshot::from_slate(
                CacheUsageSemantics::PhysicalFiles,
                slate.object_store,
            ),
            foyer_hybrid_disk: if matches!(
                self.inner.config.db().cache().mode(),
                CacheMode::Hybrid { .. }
            ) {
                CacheTierSnapshot::from_slate(
                    CacheUsageSemantics::AllocatedBlocks,
                    slate.db_cache.disk,
                )
            } else {
                CacheTierSnapshot::disabled(CacheUsageSemantics::AllocatedBlocks)
            },
            fts_memory,
            fts_disk,
            vector_memory: CacheTierSnapshot::ready(
                CacheUsageSemantics::EstimatedResident,
                self.inner.caches.vector_memory.registry.estimated_bytes(),
                self.inner
                    .config
                    .db()
                    .cache()
                    .vector_memory()
                    .budget()
                    .bytes(),
            ),
        }
    }

    /// Warm index, filter, and stats entries for the newest live physical SSTs.
    pub async fn warm_slate_cache(&self) -> Result<SlateWarmSummary> {
        let Some(config) = self.inner.config.db().cache().slate_warm() else {
            return Ok(SlateWarmSummary::default());
        };
        if config.mode() == config::CacheWarmMode::Off {
            return Ok(SlateWarmSummary::default());
        }
        let summary = match self.storage() {
            HelixStorage::Writer(writer) => {
                warm_slate_metadata(
                    writer.db(),
                    config.concurrency(),
                    config.startup_sst_limit(),
                )
                .await
            }
            HelixStorage::Reader(reader) => {
                warm_slate_metadata(
                    reader.as_ref(),
                    config.concurrency(),
                    config.startup_sst_limit(),
                )
                .await
            }
        };
        Ok(summary)
    }

    /// Wait for owned startup warm tasks and the initial vector refresh to finish.
    ///
    /// With FTS warming off, the FTS task trims a disk tier to its budget.
    pub async fn wait_for_startup_cache_warm(&self) {
        if let Some(task) = self.inner.caches.startup_tasks.slate.lock().await.take() {
            task.wait().await;
        }
        if let Some(task) = self.inner.caches.startup_tasks.fts.lock().await.take() {
            task.wait().await;
        }
        let initial_vector_refresh = self
            .inner
            .caches
            .vector_memory
            .refresh_task
            .lock()
            .await
            .as_ref()
            .map(|task| task.initial_refresh.clone());
        let Some(mut initial_vector_refresh) = initial_vector_refresh else {
            return;
        };
        while !*initial_vector_refresh.borrow() {
            if initial_vector_refresh.changed().await.is_err() {
                break;
            }
        }
        let vector_parts = self
            .inner
            .caches
            .startup_tasks
            .vector_parts
            .lock()
            .await
            .as_ref()
            .map(|warm| warm.finished.clone());
        let Some(mut finished) = vector_parts else {
            return;
        };
        // Nothing is ever sent: the channel closes when the warm ends.
        while finished.changed().await.is_ok() {}
    }

    /// Best-effort warm of currently loaded Active V2 text splits from one snapshot.
    pub async fn warm_fts_cache(&self) -> Result<search::text::FtsWarmSummary> {
        let Some(cache) = &self.inner.caches.fts else {
            return Ok(search::text::FtsWarmSummary::default());
        };
        // Retain one guard for the complete runtime snapshot. Reacquiring a
        // read lock after a writer queues can deadlock on writer-preferring
        // `RwLock` implementations. Drop the guard before async warm I/O.
        let mut handles = {
            let runtime_state = self
                .inner
                .runtime_state
                .read()
                .expect("runtime state lock is not poisoned");
            runtime_state
                .loaded_scopes()
                .into_iter()
                .flat_map(|scope| runtime_state.active_handles(scope))
                .filter(|handle| matches!(handle, index_lifecycle::ActiveIndexHandle::Text { .. }))
                .collect::<Vec<_>>()
        };
        handles.sort_by_key(|handle| (handle.scope(), handle.index_id(), handle.generation()));
        if let Some(limit) = self
            .inner
            .config
            .db()
            .cache()
            .fts_startup_generation_limit()
        {
            handles.truncate(limit);
        }

        let snapshot = match self.storage() {
            HelixStorage::Writer(writer) => writer.db().snapshot()?,
            HelixStorage::Reader(reader) => reader.snapshot().await?,
        };
        Ok(self
            .warm_fts_for_reader(snapshot.as_ref(), cache, handles)
            .await)
    }

    async fn warm_fts_for_reader(
        &self,
        reader: &(impl slatedb::DbReadOps + Sync),
        cache: &Arc<search::text::FtsCache>,
        handles: Vec<index_lifecycle::ActiveIndexHandle>,
    ) -> search::text::FtsWarmSummary {
        let started = std::time::Instant::now();
        let generation_count = handles.len();
        let mut summary = search::text::FtsWarmSummary {
            generation_count,
            ..Default::default()
        };
        for handle in handles {
            let warmed: Result<search::text::FtsWarmSummary> = async {
                let authority =
                    index_lifecycle::text::serving::ActiveTextServingAuthority::try_from_active(
                        &handle,
                    )?;
                let roots =
                    index_lifecycle::text::serving::load_active_manifest_roots(reader, &authority)
                        .await?;
                let mut splits = Vec::new();
                for root in roots {
                    for page in 0..root.page_count() {
                        for split in index_lifecycle::text::serving::load_active_manifest_page(
                            reader, &root, page,
                        )
                        .await?
                        {
                            splits.push(search::text::TextSplitRef {
                                blob: search::text::TextBlobRef {
                                    sha256: *split.blob().hash(),
                                    size_bytes: split.blob().size(),
                                },
                                footer_offset: split.footer_offset(),
                                footer_len: split.footer_length(),
                                hotcache_len: split.hot_cache_length(),
                                total_size_bytes: split.total_size(),
                            });
                        }
                    }
                }
                let warmed = cache.warm_splits(1, splits).await;
                Ok(warmed)
            }
            .await;
            match warmed {
                Ok(warmed) => {
                    summary.split_count += warmed.split_count;
                    summary.opened_splits += warmed.opened_splits;
                    summary.hydrated_splits += warmed.hydrated_splits;
                    summary.hydrated_bytes += warmed.hydrated_bytes;
                    summary.warm_errors += warmed.warm_errors;
                }
                Err(error) => {
                    summary.warm_errors += 1;
                    tracing::warn!(%error, "FTS warm generation failed");
                }
            }
        }
        summary.warm_elapsed_ms = started.elapsed().as_millis() as u64;
        summary
    }

    /// Refreshes every loaded runtime scope from a fresh Active inventory.
    ///
    /// A bounded global budget is divided deterministically across scopes before
    /// per-index admission. The inventory is reread on every pass, so tenant
    /// scopes loaded after task startup participate without restarting the
    /// worker. A reader that advances during one scope's catalog read skips
    /// only that scope, and the pass reports it as outrun.
    async fn refresh_loaded_vector_memory_caches(
        &self,
        budget: config::VectorMemoryBudget,
        mut shutdown: Option<&mut watch::Receiver<bool>>,
    ) -> Result<search::vector::VectorCacheHydrationOutcome> {
        let scopes = self
            .inner
            .runtime_state
            .read()
            .expect("runtime state lock is not poisoned")
            .loaded_scopes();
        let scope_count = u64::try_from(scopes.len()).map_err(|_| {
            HelixDbError::InvariantViolation(
                "vector memory loaded scope count exceeds u64".to_string(),
            )
        })?;
        let mut outcome = search::vector::VectorCacheHydrationOutcome::Settled;
        for (ordinal, scope) in scopes.into_iter().enumerate() {
            if shutdown.as_ref().is_some_and(|rx| *rx.borrow()) {
                break;
            }
            let scope_budget = match budget.bytes() {
                Some(bytes) => {
                    let ordinal = u64::try_from(ordinal).map_err(|_| {
                        HelixDbError::InvariantViolation(
                            "vector memory scope ordinal exceeds u64".to_string(),
                        )
                    })?;
                    let equal = bytes / scope_count;
                    let remainder = bytes % scope_count;
                    Some(equal + u64::from(ordinal < remainder))
                }
                None => None,
            };
            outcome = outcome.max(
                self.refresh_one_vector_memory_scope(
                    scope,
                    search::vector::VectorCacheHydrationBudget::from_optional_bytes(scope_budget),
                    shutdown.as_deref_mut(),
                )
                .await?,
            );
        }
        Ok(outcome)
    }

    /// Hydrates one scope from exact Active handles and this node's snapshots.
    async fn refresh_one_vector_memory_scope(
        &self,
        scope: DataScope,
        budget: search::vector::VectorCacheHydrationBudget,
        shutdown: Option<&mut watch::Receiver<bool>>,
    ) -> Result<search::vector::VectorCacheHydrationOutcome> {
        // The writer refreshes through the planning cache under a shared
        // catalog permit, so a hydration pass never discards a reusable load.
        let refreshed = match self.storage() {
            HelixStorage::Writer(_) => {
                let permit = self.index_catalog_scope_permit(scope).await;
                self.refresh_runtime_catalog_under(scope, &permit).await
            }
            HelixStorage::Reader(_) => self.refresh_runtime_catalog(scope).await,
        };
        match refreshed {
            Ok(()) => {}
            // The reader applied newer state during the catalog read, so the
            // scope keeps its stores until a later pass.
            Err(HelixDbError::RequestReadViewChanged) => {
                return Ok(search::vector::VectorCacheHydrationOutcome::Outrun);
            }
            Err(error) => return Err(error),
        }
        let active = self.active_index_handles_loaded(scope);
        let source = match self.storage() {
            HelixStorage::Reader(reader) => {
                search::vector::VectorCacheSnapshotSource::Reader(reader.as_ref())
            }
            HelixStorage::Writer(writer) => {
                search::vector::VectorCacheSnapshotSource::Writer(writer.db())
            }
        };
        search::vector::hydrate_active_generations(
            source,
            scope,
            active,
            &self.inner.caches.vector_memory.registry,
            budget,
            shutdown,
        )
        .await
    }

    async fn run_configured_vector_memory_warm(
        &self,
        settings: config::VectorMemorySettings,
        allow_blocking: bool,
    ) -> Result<()> {
        match settings.hydration() {
            config::VectorMemoryHydrationMode::BlockingThenBackground { .. } if allow_blocking => {
                match self.refresh_vector_memory_cache().await {
                    Ok(()) => {}
                    // A reader poller advanced during a catalog read or a
                    // load; the background loop refreshes what was skipped.
                    Err(HelixDbError::RequestReadViewChanged) => {
                        tracing::debug!("reader advanced during blocking vector memory warm");
                    }
                    Err(error) => return Err(error),
                }
            }
            config::VectorMemoryHydrationMode::BlockingThenBackground { .. }
            | config::VectorMemoryHydrationMode::Background { .. } => {}
        }

        let runtime = Arc::downgrade(&self.inner);
        let budget = settings.budget();
        let interval = Duration::from_secs(settings.poll_interval_secs());
        let (shutdown, shutdown_rx) = watch::channel(false);
        let (initial_refresh_tx, initial_refresh) = watch::channel(false);
        let pass_shutdown = shutdown_rx.clone();
        // A pass holds the database only while it runs, so a waiting loop
        // never keeps a closed database alive.
        let refresh = move || {
            let runtime = runtime.clone();
            let mut shutdown = pass_shutdown.clone();
            async move {
                let database = HelixDB {
                    inner: runtime.upgrade()?,
                };
                Some(
                    match database
                        .refresh_loaded_vector_memory_caches(budget, Some(&mut shutdown))
                        .await
                    {
                        Ok(outcome) => outcome,
                        Err(error) => {
                            tracing::warn!(%error, "failed to refresh vector memory stores");
                            search::vector::VectorCacheHydrationOutcome::Settled
                        }
                    },
                )
            }
        };
        let handle = match self.storage() {
            // Reader snapshots advance only when the poller applies new WAL or
            // manifest state, and exact-sequence stores attach only at that
            // state, so readers refresh after each advance, paced by how long
            // their passes run.
            HelixStorage::Reader(reader) => tokio::spawn(search::vector::run_reader_refreshes(
                reader.subscribe(),
                |status: &slatedb::DbStatus| status.durable_seq,
                interval,
                shutdown_rx,
                initial_refresh_tx,
                refresh,
            )),
            // Commit-fenced writer stores stay attached across sequences, so
            // the writer refreshes on its interval.
            HelixStorage::Writer(_) => {
                let mut shutdown_rx = shutdown_rx;
                tokio::spawn(async move {
                    loop {
                        // Checked on its own so the flag's guard is released
                        // before the pass awaits.
                        if *shutdown_rx.borrow() {
                            break;
                        }
                        if refresh().await.is_none() {
                            break;
                        }
                        initial_refresh_tx
                            .send_if_modified(|refreshed| !std::mem::replace(refreshed, true));
                        tokio::select! {
                            changed = shutdown_rx.changed() => {
                                if changed.is_err() || *shutdown_rx.borrow() {
                                    break;
                                }
                            }
                            () = tokio::time::sleep(interval) => {}
                        }
                    }
                })
            }
        };
        let mut first_refresh = initial_refresh.clone();
        *self.inner.caches.vector_memory.refresh_task.lock().await =
            Some(VectorMemoryRefreshTask {
                shutdown,
                initial_refresh,
                handle,
            });

        // Only when configured, which the server does in front of S3 unless
        // told not to warm: a local store serves cold reads itself.
        let Some(tier) = self
            .inner
            .config
            .db()
            .cache()
            .object_store_cache()
            .filter(|tier| matches!(tier.vector_part_warm(), config::VectorPartWarm::Background))
            .cloned()
        else {
            return Ok(());
        };
        // Half the tier, so the warm never evicts everything else.
        let budget = tier.max_cache_size_bytes().map_or(u64::MAX, |bytes| {
            u64::try_from(bytes / 2).unwrap_or(u64::MAX)
        });
        let runtime = Arc::downgrade(&self.inner);
        let (finished_tx, finished) = watch::channel(());
        let handle = tokio::spawn(async move {
            // Dropped when the task ends or is aborted, closing `finished`.
            let _finished = finished_tx;
            // After the first refresh, so the resident rows load first.
            while !*first_refresh.borrow() {
                if first_refresh.changed().await.is_err() {
                    return;
                }
            }
            let Some(inner) = runtime.upgrade() else {
                return;
            };
            let started = Instant::now();
            let (failed_scopes, summary) = (HelixDB { inner })
                .warm_vector_object_store_parts(tier.part_size_bytes(), budget)
                .await;
            tracing::info!(
                warmed_targets = summary.warmed_targets,
                failed_targets = summary.failed_targets,
                failed_scopes,
                charged = ?summary.read,
                elapsed_ms = u64::try_from(started.elapsed().as_millis()).unwrap_or(u64::MAX),
                "vector search rows warmed into the object-store cache"
            );
        });
        *self.inner.caches.startup_tasks.vector_parts.lock().await = Some(WatchedWarmTask {
            task: CacheWarmTask { handle },
            finished,
        });
        Ok(())
    }

    /// Streams the search rows of every loaded scope's Active vector
    /// generations through the object-store cache tier once, reading at most
    /// `budget` key and value bytes, with `read_ahead` bytes (one part) read
    /// ahead of each scan.
    ///
    /// Generations are enumerated from one snapshot; the rows are read
    /// through the live handle. See [`search::vector::warm_object_store_parts`]
    /// for what is warmed and its limits. Best effort: a scope whose
    /// generations cannot be enumerated is logged and skipped, and the count
    /// of such scopes is returned with the summary.
    async fn warm_vector_object_store_parts(
        &self,
        read_ahead: usize,
        budget: u64,
    ) -> (usize, search::vector::VectorPartWarmSummary) {
        let scopes = self
            .inner
            .runtime_state
            .read()
            .expect("runtime state lock is not poisoned")
            .loaded_scopes();
        let inventory = match self.storage() {
            HelixStorage::Writer(writer) => writer.db().snapshot(),
            HelixStorage::Reader(reader) => reader.snapshot().await,
        };
        let mut targets = Vec::new();
        let mut failed_scopes = 0;
        match inventory {
            Ok(inventory) => {
                for scope in scopes {
                    let active = self.active_index_handles_loaded(scope);
                    match search::vector::active_vector_targets(inventory.as_ref(), scope, active)
                        .await
                    {
                        Ok(scope_targets) => targets.extend(scope_targets),
                        Err(error) => {
                            tracing::warn!(
                                ?scope,
                                %error,
                                "skipping a scope the object-store warm could not enumerate"
                            );
                            failed_scopes += 1;
                        }
                    }
                }
            }
            Err(error) => {
                tracing::warn!(%error, "the object-store warm could not snapshot the catalog");
                failed_scopes = scopes.len();
            }
        }
        let summary = match self.storage() {
            HelixStorage::Writer(writer) => {
                search::vector::warm_object_store_parts(writer.db(), &targets, read_ahead, budget)
                    .await
            }
            HelixStorage::Reader(reader) => {
                search::vector::warm_object_store_parts(
                    reader.as_ref(),
                    &targets,
                    read_ahead,
                    budget,
                )
                .await
            }
        };
        (failed_scopes, summary)
    }

    async fn run_configured_startup_cache_warm(&self, allow_blocking: bool) -> Result<()> {
        match self
            .inner
            .config
            .db()
            .cache()
            .slate_warm()
            .map(config::SlateWarmConfig::mode)
        {
            Some(config::CacheWarmMode::Blocking) if allow_blocking => {
                if let Err(error) = self.warm_slate_cache().await {
                    tracing::warn!(%error, "SlateDB blocking startup cache warm failed");
                }
            }
            Some(config::CacheWarmMode::Blocking | config::CacheWarmMode::Background) => {
                let runtime = Arc::downgrade(&self.inner);
                let handle = tokio::spawn(async move {
                    let Some(inner) = runtime.upgrade() else {
                        return;
                    };
                    let database = HelixDB { inner };
                    if let Err(error) = database.warm_slate_cache().await {
                        tracing::warn!(%error, "SlateDB startup cache warm failed");
                    }
                });
                *self.inner.caches.startup_tasks.slate.lock().await =
                    Some(CacheWarmTask { handle });
            }
            Some(config::CacheWarmMode::Off) | None => {}
        }

        match self.inner.config.db().cache().fts_warm_mode() {
            config::CacheWarmMode::Blocking if allow_blocking => {
                if let Err(error) = self.warm_fts_cache().await {
                    tracing::warn!(%error, "FTS blocking startup cache warm failed");
                }
            }
            config::CacheWarmMode::Blocking | config::CacheWarmMode::Background => {
                let runtime = Arc::downgrade(&self.inner);
                let handle = tokio::spawn(async move {
                    let Some(inner) = runtime.upgrade() else {
                        return;
                    };
                    let database = HelixDB { inner };
                    if let Err(error) = database.warm_fts_cache().await {
                        tracing::warn!(%error, "FTS startup cache warm failed");
                    }
                });
                *self.inner.caches.startup_tasks.fts.lock().await = Some(CacheWarmTask { handle });
            }
            // Without a warm, a disk tier is otherwise trimmed only after a
            // search admits a split. Trimming it once here makes a budget
            // smaller than the previous run's apply from startup.
            config::CacheWarmMode::Off => {
                let (CacheMode::Hybrid { fts: Some(_), .. }, Some(cache)) = (
                    self.inner.config.db().cache().mode(),
                    &self.inner.caches.fts,
                ) else {
                    return Ok(());
                };
                let cache = Arc::downgrade(cache);
                let handle = tokio::spawn(async move {
                    let Some(cache) = cache.upgrade() else {
                        return;
                    };
                    if let Err(error) = cache.cleanup_disk().await {
                        tracing::warn!(%error, "FTS startup disk cleanup failed");
                    }
                });
                *self.inner.caches.startup_tasks.fts.lock().await = Some(CacheWarmTask { handle });
            }
        }
        Ok(())
    }

    pub(crate) fn storage(&self) -> &HelixStorage {
        self.inner.storage.handle()
    }

    /// Records the compatibility a reader snapshot at `sequence` validated.
    pub(crate) fn observe_reader_storage_compatibility(
        &self,
        observed: index_lifecycle::repository::ReaderStorageCompatibility,
        sequence: u64,
    ) -> Result<()> {
        self.inner
            .reader_storage_compatibility
            .write()
            .expect("reader storage compatibility lock is not poisoned")
            .observe(observed, sequence)
    }

    pub(crate) fn fts_cache(&self) -> Option<&Arc<search::text::FtsCache>> {
        self.inner.caches.fts.as_ref()
    }

    /// Acquires shared mutation authority before a request-owned write snapshot.
    pub(crate) async fn index_mutation_scope_permit(
        &self,
        scope: DataScope,
    ) -> index_lifecycle::IndexScopeMutationPermit {
        self.inner.index_scope_gates.mutation_permit(scope).await
    }

    /// Acquires shared catalog authority across planning and write-view open.
    pub(crate) async fn index_catalog_scope_permit(
        &self,
        scope: DataScope,
    ) -> index_lifecycle::IndexScopeCatalogPermit {
        self.inner.index_scope_gates.catalog_permit(scope).await
    }

    /// Returns the queue storage layout shared by producers, the publisher,
    /// and search overlays.
    pub(crate) fn index_queue_store(&self) -> &index_lifecycle::queue::storage::QueueStore {
        &self.inner.index_queue_store
    }

    /// Returns the retained index-operation admission ledger.
    pub(crate) fn index_operation_backlog(
        &self,
    ) -> &Arc<index_lifecycle::queue::backlog::IndexOperationBacklog> {
        &self.inner.index_operation_backlog
    }

    /// Returns asynchronous vector/text index backlog and publication counters.
    ///
    /// Reads in-memory state only: atomics plus one scan of retained charges
    /// under the ledger lock, so sample it periodically rather than per
    /// request. Reader handles own no ledger or publisher, so every field but
    /// `strong_text_search_rejections` reads zero.
    pub fn index_operation_queue_stats(&self) -> IndexOperationQueueStats {
        let backlog = self.inner.index_operation_backlog.totals();
        let (shared_view_bytes, search_queue_reads) = self.inner.index_queue_store.shared().stats();
        let stats = IndexOperationQueueStats {
            shared_view_bytes,
            search_queue_reads,
            retained_bytes: backlog.usage.retained_bytes,
            pending_members: backlog.usage.members,
            pending_operations: backlog.usage.operations,
            uncertain_operations: backlog.usage.uncertain_operations,
            committed_operations: backlog.outcomes.committed,
            discovered_operations: backlog.outcomes.discovered,
            acknowledged_operations: backlog.outcomes.acknowledged,
            censored_acknowledgements: backlog.outcomes.acknowledged_censored,
            oldest_pending_micros: backlog.oldest_committed_pending_micros,
            strong_text_search_rejections: self
                .inner
                .strong_text_search_rejections
                .load(std::sync::atomic::Ordering::Relaxed),
            ..IndexOperationQueueStats::default()
        };
        let Some(publisher) = &self.inner.index_queue_publisher else {
            return stats;
        };
        let metrics = publisher.metrics();
        let load = |counter: &std::sync::atomic::AtomicU64| {
            counter.load(std::sync::atomic::Ordering::Relaxed)
        };
        IndexOperationQueueStats {
            published_operations: load(&metrics.published_operations),
            published_entities: load(&metrics.published_entities),
            committed_batches: load(&metrics.committed_batches),
            commit_conflicts: load(&metrics.commit_conflicts),
            uncertain_commits: load(&metrics.uncertain_commits),
            output_retries: load(&metrics.output_retries),
            blocked_attempts: load(&metrics.blocked_attempts),
            blocked_entities: publisher.blocked_entity_count() as u64,
            discarded_operations: load(&metrics.discarded_operations),
            drained_queue_deletes: load(&metrics.drained_queue_deletes),
            open_drained_queue_tombstones: load(&metrics.open_drained_queue_tombstones),
            queue_reads: load(&metrics.queue_reads),
            queue_read_bytes: load(&metrics.queue_read_bytes),
            queue_read_micros: load(&metrics.queue_read_micros),
            publication_attempts: load(&metrics.attempts),
            publication_attempt_micros: load(&metrics.attempt_micros),
            publication_retries: load(&metrics.retry_attempts),
            publication_error_retries: load(&metrics.error_retries),
            deferred_attempts: load(&metrics.deferred_attempts),
            ..stats
        }
    }

    /// Returns how many entities this writer's publisher holds back, without
    /// listing them: what [`Self::blocked_index_entities`] would list. Zero on
    /// a reader.
    pub fn blocked_index_entity_count(&self) -> u64 {
        self.inner
            .index_queue_publisher
            .as_ref()
            .map_or(0, |publisher| publisher.blocked_entity_count() as u64)
    }

    /// Returns the entities whose queued vector/text work this writer's
    /// publisher holds back, in ascending order.
    ///
    /// Each one has an operation that alone can never fit a publication under
    /// the current limits, or one whose planning failed deterministically;
    /// see [`BlockedIndexEntity`] for what that means for writes and
    /// searches, including strong text searches that fail with backpressure
    /// no publication clears. The list is the publisher's process memory: it
    /// is empty on a reader and is rebuilt after a restart as publication
    /// blocks again.
    pub fn blocked_index_entities(&self) -> Vec<BlockedIndexEntity> {
        let Some(publisher) = &self.inner.index_queue_publisher else {
            return Vec::new();
        };
        let mut blocked = publisher
            .blocked_entities()
            .into_iter()
            .map(|(target, entity)| BlockedIndexEntity {
                scope: target.scope,
                index_id: target.index_id,
                generation: target.generation,
                kind: entity.kind,
                id: entity.id,
            })
            .collect::<Vec<_>>();
        blocked.sort_unstable();
        blocked
    }

    /// Returns the cumulative publication lag of operations committed and
    /// acknowledged through this handle, joined by exact operation ID.
    ///
    /// Operations without an observed commit instant are counted in
    /// [`IndexOperationQueueStats::censored_acknowledgements`] instead.
    pub fn index_operation_publication_lag(&self) -> PublicationLagHistogram {
        self.inner.index_operation_backlog.lag()
    }

    /// Publishes every outstanding vector/text queue for an explicitly
    /// stepped harness, returning the operations published or discarded.
    ///
    /// Only for explicit scheduling: no automatic worker may publish at the
    /// same time, since two attempts for one generation must never overlap.
    #[cfg(feature = "index-lifecycle-testing")]
    #[doc(hidden)]
    pub async fn publish_index_queues_for_lifecycle_testing(&self) -> Result<u64> {
        use index_lifecycle::queue::publication::PublicationOutcome;
        let Some(publisher) = self.inner.index_queue_publisher.as_ref() else {
            return Err(HelixDbError::WriterModeRequired {
                actual: self.mode().as_str(),
            });
        };
        let mut released = 0;
        for target in self.inner.index_operation_backlog.outstanding_targets() {
            let mut retries = 0_u32;
            loop {
                match publisher.publish_once(target).await? {
                    PublicationOutcome::Published { operations, .. }
                    | PublicationOutcome::Discarded { operations } => released += operations,
                    PublicationOutcome::Trimmed | PublicationOutcome::Blocked => {}
                    PublicationOutcome::Empty => break,
                    PublicationOutcome::Retry if retries < 100 => retries += 1,
                    outcome @ (PublicationOutcome::Retry
                    | PublicationOutcome::Deferred
                    | PublicationOutcome::Stalled) => {
                        return Err(HelixDbError::InvariantViolation(format!(
                            "queued publication stalled for index {}: {outcome:?}",
                            target.index_id.get()
                        )));
                    }
                }
            }
        }
        Ok(released)
    }

    /// Returns the per-transaction queue operand ceiling in bytes.
    pub(crate) fn index_operand_limit(&self) -> u64 {
        self.inner.index_queue_store.max_operand_bytes()
    }

    /// Returns the analyses of queued text that text searches reuse.
    pub(crate) fn pending_text_analyses(&self) -> &Arc<search::text::pending::PendingTextAnalyses> {
        &self.inner.pending_text_analyses
    }

    /// Counts a strong text search that `error` refused because its
    /// partition's unpublished text exceeded the strong text search bound,
    /// and logs a warning at most once a minute; any other error is ignored.
    pub(crate) fn record_strong_text_search_rejection(&self, error: &HelixDbError) {
        const QUIET: Duration = Duration::from_secs(60);
        let HelixDbError::IndexBackpressure {
            scope,
            index_id,
            resource: error::IndexBackpressureResource::PendingTextAnalysisBytes,
            requested,
            limit,
        } = error
        else {
            return;
        };
        let rejections = self
            .inner
            .strong_text_search_rejections
            .fetch_add(1, std::sync::atomic::Ordering::Relaxed)
            + 1;
        {
            let mut warned = self.inner.strong_text_search_warned.lock();
            if warned.is_some_and(|warned| warned.elapsed() < QUIET) {
                return;
            }
            *warned = Some(Instant::now());
        }
        tracing::warn!(
            ?scope,
            index_id,
            requested,
            limit,
            rejections,
            "strong text search refused: unpublished text in its partition exceeds \
             IndexOperationQueueTuning::strong_text_search_max_analysis_bytes \
             (HELIX_STRONG_TEXT_SEARCH_MAX_ANALYSIS_BYTES on a server); it succeeds once the \
             index worker publishes the backlog. Search with eventual consistency during \
             heavy ingest, or raise the bound"
        );
    }

    /// Returns the limits queued text publication applies to one entity.
    pub(crate) fn active_text_mutation_limits(&self) -> config::ActiveTextMutationLimits {
        self.inner
            .config
            .db()
            .search_index_backfill()
            .active_text_mutation()
    }

    /// Rebuilds retained-operation accounting from durable queues.
    ///
    /// Writers run this before returning from open so the first graph write is
    /// admitted against exact durable usage.
    async fn load_index_operation_backlog(&self) -> Result<()> {
        use index_lifecycle::queue::recovery::{self, DrainedTombstones};
        let HelixStorage::Writer(writer) = self.storage() else {
            return Ok(());
        };
        let loaded = recovery::load_backlog(
            writer.db(),
            &self.inner.index_queue_store,
            &self.inner.index_operation_backlog,
        )
        .await?;
        let summary = loaded.summary;
        tracing::info!(
            queues = summary.queues,
            operations = summary.operations,
            "HelixDB index operation backlog loaded"
        );
        // Before any graph write is admitted, so no producer can race it, and
        // before any search, so no shared queue view needs it recorded (see
        // `index_lifecycle::queue::shared`, "Deleting a queue key").
        assert!(
            !self.inner.index_queue_store.shared().searched(),
            "drained index operation queues are tombstoned before any search"
        );
        match loaded
            .tombstone_drained(writer.db(), &self.inner.index_operation_backlog)
            .await?
        {
            DrainedTombstones::NothingDrained => {}
            DrainedTombstones::Committed { queues } => {
                self.inner
                    .index_queue_publisher
                    .iter()
                    .for_each(|publisher| {
                        publisher
                            .metrics()
                            .open_drained_queue_tombstones
                            .fetch_add(queues, std::sync::atomic::Ordering::Relaxed);
                    });
                tracing::info!(queues, "HelixDB deleted drained index operation queues");
            }
            DrainedTombstones::Conflicted { queues } => {
                tracing::info!(
                    queues,
                    "HelixDB left drained index operation queues to a later open: a write \
                     to one committed during the load"
                );
            }
        }
        if summary.operations > 0 {
            self.notify_index_worker();
        }
        Ok(())
    }

    /// Wakes the parent-owned lifecycle worker after migration enqueues work.
    pub(crate) async fn wake_index_worker(&self) {
        self.notify_index_worker();
    }

    /// Notifies the lifecycle worker without borrowing supervisor ownership.
    fn notify_index_worker(&self) {
        let Some(worker) = &self.inner.index_worker_wake else {
            return;
        };
        worker.wake();
    }

    pub(crate) async fn index_worker_epoch(&self) -> Result<index_lifecycle::WriterEpoch> {
        self.inner
            .index_worker
            .lock()
            .await
            .as_ref()
            .map(index_lifecycle::worker::IndexWorkerSupervisor::writer_epoch)
            .ok_or_else(|| self.background_task_missing(HelixDbError::DatabaseClosed))
    }

    #[cfg(any(test, feature = "bench-internals"))]
    pub(crate) async fn install_index_for_tests(
        &self,
        definition: ValidatedDynamicIndexDefinition,
    ) -> Result<()> {
        self.install_index_in_scope_for_tests(DataScope::LegacyUnscoped, definition)
            .await
    }

    /// Creates `definition` in `scope` and waits until it is Active.
    #[cfg(any(test, feature = "bench-internals"))]
    pub(crate) async fn install_index_in_scope_for_tests(
        &self,
        scope: DataScope,
        definition: ValidatedDynamicIndexDefinition,
    ) -> Result<()> {
        let HelixStorage::Writer(writer) = self.storage() else {
            return Err(HelixDbError::WriterModeRequired {
                actual: self.mode().as_str(),
            });
        };
        let receipt = index_lifecycle::lifecycle::create_index_operation_from_current_source(
            writer.db(),
            scope,
            definition,
            ir::IndexCreateMode::IfNotExists,
        )
        .await?;
        let Some(operation_id) = receipt.operation_id() else {
            self.refresh_runtime_catalog(scope).await?;
            return Ok(());
        };
        self.wake_index_worker().await;
        tokio::time::timeout(std::time::Duration::from_secs(60), async {
            loop {
                match self.get_index_operation(scope, operation_id).await? {
                    index_lifecycle::IndexOperationStatus::Succeeded { .. } => break,
                    index_lifecycle::IndexOperationStatus::Blocked { .. }
                    | index_lifecycle::IndexOperationStatus::Aborted { .. } => {
                        return Err(HelixDbError::InvariantViolation(
                            "test index lifecycle did not succeed".to_string(),
                        ));
                    }
                    index_lifecycle::IndexOperationStatus::Queued { .. }
                    | index_lifecycle::IndexOperationStatus::Running { .. } => {
                        tokio::task::yield_now().await;
                    }
                }
            }
            Result::<()>::Ok(())
        })
        .await
        .map_err(|_| {
            HelixDbError::InvariantViolation("test index lifecycle timed out".to_string())
        })??;
        self.refresh_runtime_catalog(scope).await
    }

    /// Returns the descriptor-bound managed vector cache registry.
    ///
    /// Hydration, managed reads, mutation publication, and cleanup share this
    /// owner so exact-generation retirement cannot race a detached cache map.
    pub(crate) fn vector_cache_registry(&self) -> &search::vector::VectorCacheRegistry {
        &self.inner.caches.vector_memory.registry
    }

    /// Returns the runtime-owned bounded SimHasher projection registry.
    pub(crate) fn simhasher_registry(&self) -> &Arc<search::vector::SimHasherRegistry> {
        &self.inner.caches.vector_memory.simhasher_registry
    }

    /// Returns how this node's reads resolve batches of point reads: runs of
    /// sorted keys overlap their cold block fetches only when a SlateDB block
    /// cache serves the filter and index reads each run repeats.
    pub(crate) fn batch_reads(&self) -> batch_reads::BatchReads {
        batch_reads::BatchReads::for_block_cache(self.inner.caches.slate_db.as_ref())
    }

    pub(crate) fn runtime_config_snapshot_loaded(&self, scope: DataScope) -> RuntimeIndexCatalog {
        self.inner
            .runtime_state
            .read()
            .expect("runtime state lock is not poisoned")
            .catalog(scope)
    }

    pub(crate) fn runtime_catalog_snapshot(&self) -> IndexCatalogSnapshot {
        self.inner
            .runtime_state
            .read()
            .expect("runtime state lock is not poisoned")
            .planner_snapshot(DataScope::LegacyUnscoped)
    }

    pub(crate) async fn runtime_catalog_snapshot_scoped(
        &self,
        scope: DataScope,
    ) -> Result<IndexCatalogSnapshot> {
        self.refresh_runtime_catalog(scope).await?;
        Ok(self
            .inner
            .runtime_state
            .read()
            .expect("runtime state lock is not poisoned")
            .planner_snapshot(scope))
    }

    /// Returns whether a proof and its exact read view belong to this scope.
    pub(crate) fn catalog_refresh_proof_belongs_to(
        &self,
        proof: &CatalogRefreshProof,
        scope: DataScope,
    ) -> bool {
        proof
            .runtime
            .upgrade()
            .is_some_and(|runtime| Arc::ptr_eq(&runtime, &self.inner) && proof.scope == scope)
    }

    /// Transfers catalog authority while its gate still excludes durable publication.
    pub(crate) fn consume_catalog_refresh_proof(
        &self,
        proof: CatalogRefreshProof,
        scope: DataScope,
    ) -> Option<index_lifecycle::IndexScopeCatalogPermit> {
        if !self.catalog_refresh_proof_belongs_to(&proof, scope) {
            return None;
        }
        Some(proof.into_write_permit())
    }

    /// Rebuilds one planner catalog from persisted Active rows.
    ///
    /// The per-scope refresh permit prevents an older overlapping scan from
    /// publishing after a newer scan. Writer scans use a SlateDB snapshot;
    /// read-only scans reject a concurrently advancing reader view.
    ///
    /// A writer refresh is never reused by planning: callers may hold an
    /// exclusive permit whose change is versioned only when that permit is
    /// released. Callers holding a shared permit use
    /// [`Self::refresh_runtime_catalog_under`].
    pub(crate) async fn refresh_runtime_catalog(&self, scope: DataScope) -> Result<()> {
        // The repair takes the refresh permit itself, so it runs first.
        match self.storage() {
            HelixStorage::Writer(writer) => {
                self.repair_legacy_reader_blockers_once(writer.db(), scope)
                    .await?;
            }
            HelixStorage::Reader(_) => {}
        }
        let _refresh_permit = self
            .inner
            .index_scope_gates
            .catalog_refresh_permit(scope)
            .await;
        match self.storage() {
            HelixStorage::Reader(reader) => {
                let observed = reader.status();
                let snapshot = reader.snapshot().await?;
                let compatibility =
                    index_lifecycle::repository::require_reader_bootstrap_or_legacy(
                        snapshot.as_ref(),
                    )
                    .await?;
                let loaded =
                    index_lifecycle::repository::load_scope_catalog(snapshot.as_ref(), scope)
                        .await?;
                if reader.status() != observed {
                    return Err(HelixDbError::RequestReadViewChanged);
                }
                self.observe_reader_storage_compatibility(compatibility, snapshot.seq())?;
                // A reader load is exact for its snapshot sequence, so it is
                // reusable and ordered like a planning load.
                self.inner
                    .runtime_state
                    .write()
                    .expect("runtime state lock is not poisoned")
                    .publish_planning_catalog(
                        scope,
                        loaded,
                        CatalogObservation::ReaderSequence(snapshot.seq()),
                    );
            }
            HelixStorage::Writer(writer) => {
                let snapshot = writer.db().snapshot()?;
                let loaded =
                    index_lifecycle::repository::load_scope_catalog(snapshot.as_ref(), scope)
                        .await?;
                self.inner
                    .runtime_state
                    .write()
                    .expect("runtime state lock is not poisoned")
                    .replace_catalog(scope, loaded, CatalogObservation::Unverified);
            }
        }
        Ok(())
    }

    /// Refreshes the writer's catalog under a shared catalog permit the
    /// caller already holds, reusing the cached load while the permit's
    /// version matches it.
    pub(crate) async fn refresh_runtime_catalog_under(
        &self,
        scope: DataScope,
        permit: &index_lifecycle::IndexScopeCatalogPermit,
    ) -> Result<()> {
        let HelixStorage::Writer(writer) = self.storage() else {
            return Err(HelixDbError::WriterModeRequired {
                actual: self.mode().as_str(),
            });
        };
        self.repair_legacy_reader_blockers_once(writer.db(), scope)
            .await?;
        let observation = CatalogObservation::WriterVersion(permit.version());
        // A reused catalog needs no storage view; only a miss opens one.
        if self
            .inner
            .runtime_state
            .read()
            .expect("runtime state lock is not poisoned")
            .reusable_catalog(scope, observation)
            .is_some()
        {
            return Ok(());
        }
        let view = execution::interpreter::read_view::StableRequestReadView::open(self).await?;
        let loaded = self.planning_catalog(scope, observation, &view).await;
        view.close();
        loaded.map(drop)
    }

    pub(crate) fn active_index_handles_loaded(
        &self,
        scope: DataScope,
    ) -> Vec<index_lifecycle::ActiveIndexHandle> {
        self.inner
            .runtime_state
            .read()
            .expect("runtime state lock is not poisoned")
            .active_handles(scope)
    }
}

async fn warm_slate_metadata<T>(
    database: &T,
    concurrency: usize,
    startup_sst_limit: usize,
) -> SlateWarmSummary
where
    T: DbCacheManagerOps + DbMetadataOps + Sync + ?Sized,
{
    let started = std::time::Instant::now();
    let manifest = database.manifest();
    let mut sst_ids = manifest
        .l0()
        .iter()
        .flat_map(|view| std::iter::once(view.sst.id))
        .chain(
            manifest
                .compacted()
                .iter()
                .flat_map(|run| run.sst_views().iter().map(|view| view.sst.id)),
        )
        .chain(manifest.segments().iter().flat_map(|segment| {
            segment
                .l0()
                .iter()
                .flat_map(|view| std::iter::once(view.sst.id))
                .chain(
                    segment
                        .compacted()
                        .iter()
                        .flat_map(|run| run.sst_views().iter().map(|view| view.sst.id)),
                )
        }))
        .collect::<Vec<_>>();
    sst_ids.sort_unstable_by(|left, right| right.cmp(left));
    sst_ids.dedup();
    sst_ids.truncate(startup_sst_limit);

    let outcomes = stream::iter(sst_ids.iter().copied())
        .map(|sst_id| async move {
            database
                .warm_sst(
                    sst_id,
                    &[CacheTarget::Index, CacheTarget::Filters, CacheTarget::Stats],
                )
                .await
        })
        .buffer_unordered(concurrency)
        .collect::<Vec<_>>()
        .await;
    let warm_errors = outcomes.iter().filter(|outcome| outcome.is_err()).count() as u64;
    for error in outcomes.into_iter().filter_map(|outcome| outcome.err()) {
        tracing::warn!(%error, "SlateDB SST metadata warm failed");
    }
    SlateWarmSummary {
        sst_count: sst_ids.len(),
        warmed_ssts: sst_ids.len().saturating_sub(warm_errors as usize),
        warm_errors,
        warm_elapsed_ms: started.elapsed().as_millis() as u64,
    }
}

fn build_fts_cache(
    path: &str,
    object_store: &Arc<dyn ObjectStore>,
    config: &DbConfig,
) -> Result<Option<Arc<search::text::FtsCache>>> {
    let cache_config = match config.cache().mode() {
        CacheMode::Memory { fts: Some(fts), .. } => {
            search::text::FtsCacheConfig::Memory(fts.clone())
        }
        CacheMode::Hybrid { fts: Some(fts), .. } => {
            search::text::FtsCacheConfig::Hybrid(fts.clone())
        }
        CacheMode::VectorMemoryOnly
        | CacheMode::Memory { fts: None, .. }
        | CacheMode::Hybrid { fts: None, .. } => return Ok(None),
    };
    search::text::FtsCache::new(path, Arc::clone(object_store), cache_config)
        .map(Arc::new)
        .map(Some)
}

async fn build_slate_db_cache(config: &CacheMode) -> Result<Option<slate_cache::SlateDbCache>> {
    match config {
        CacheMode::VectorMemoryOnly => Ok(None),
        CacheMode::Memory { slate_db, .. } => {
            let block_cache: Arc<dyn DbCache> =
                Arc::new(FoyerCache::new_with_opts(FoyerCacheOptions {
                    max_capacity: slate_db.block_bytes(),
                    ..Default::default()
                }));
            let metadata_cache: Arc<dyn DbCache> =
                Arc::new(FoyerCache::new_with_opts(FoyerCacheOptions {
                    max_capacity: slate_db.metadata_bytes(),
                    ..Default::default()
                }));
            Ok(Some(slate_cache::SlateDbCache::Memory(Arc::new(
                SplitCache::new()
                    .with_block_cache(Some(block_cache))
                    .with_meta_cache(Some(metadata_cache))
                    .build(),
            ))))
        }
        CacheMode::Hybrid { slate_db, .. } => slate_cache::shared_hybrid(slate_db).await.map(Some),
    }
}

#[cfg(test)]
mod tests;

#[cfg(test)]
#[path = "../tests/unit/fenced_writer.rs"]
mod fenced_writer_tests;
