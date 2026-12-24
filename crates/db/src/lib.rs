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

pub mod backup;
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
pub mod id_allocator;
pub mod index_lifecycle;
#[cfg(feature = "index-lifecycle-testing")]
pub mod index_lifecycle_testing;
mod merge_operator;
#[cfg(any(test, feature = "index-lifecycle-testing"))]
pub mod migration_parity;
pub mod migrations;
pub mod object_store_check;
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
        SecondaryEqualityLookupInspection, SecondaryEqualityMillionBitmapSample,
        SecondaryEqualityReadMode, SecondaryEqualityReadSample,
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

    /// Exact workload revision authorized to run this migration.
    pub fn target_revision(&self) -> &str {
        &self.target_revision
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

    pub const fn is_publishable(self) -> bool {
        !matches!(self.state, CacheTierState::Unavailable)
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

impl DatabaseCacheStats {
    pub const fn is_publishable(self) -> bool {
        self.slate_memory.is_publishable()
            && self.slate_object_store_disk.is_publishable()
            && self.foyer_hybrid_disk.is_publishable()
            && self.fts_memory.is_publishable()
            && self.fts_disk.is_publishable()
            && self.vector_memory.is_publishable()
    }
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
    /// Returns the empty-database sequence.
    pub const fn initial() -> Self {
        Self(0)
    }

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
    /// An object store the caller built: its own credentials, a wrapper, or a
    /// test store.
    ///
    /// Writers advance GC boundary files as their settings say, so the store
    /// must support conditional overwrites (`PutMode::Update`), as S3, GCS,
    /// Azure and the in-memory store do. Opens get the general runtime
    /// defaults, as [`Self::ObjectStorage`] does.
    ///
    /// ```
    /// use std::sync::Arc;
    ///
    /// use db::{HelixDB, HelixDbSource};
    /// use slatedb::object_store::{memory::InMemory, ObjectStore};
    ///
    /// # tokio_test::block_on(async {
    /// let store: Arc<dyn ObjectStore> = Arc::new(InMemory::new());
    /// let source = || HelixDbSource::ObjectStore {
    ///     database: "db".to_string(),
    ///     store: Arc::clone(&store),
    /// };
    /// let writer = HelixDB::open(source()).await.unwrap();
    /// writer.close().await.unwrap();
    /// // The database lives in the caller's store, where a second handle finds it.
    /// let reader = HelixDB::open_reader(source()).await.unwrap();
    /// reader.close().await.unwrap();
    /// assert!(source().telemetry_deployment_id().is_none());
    /// # });
    /// ```
    ObjectStore {
        /// Logical database path inside the store.
        database: String,
        /// The store that holds the database.
        store: Arc<dyn ObjectStore>,
    },
}

/// Reads the writer epoch a database's newest manifest records, without
/// opening a handle, through one object store built by
/// [`HelixDbSource::stored_writer_epoch_reader`].
///
/// Each [`Self::read`] is one LIST of the manifest directory and one GET. It
/// writes nothing, takes no fence and starts no background task, so it is safe
/// beside a live writer and on storage that needs a writer migration before a
/// handle can open.
pub struct StoredWriterEpochReader(slatedb::admin::Admin);

impl std::fmt::Debug for StoredWriterEpochReader {
    fn fmt(&self, formatter: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        formatter
            .debug_struct("StoredWriterEpochReader")
            .finish_non_exhaustive()
    }
}

impl StoredWriterEpochReader {
    /// The writer epoch of the newest manifest; `None` until a writer first
    /// opens the database.
    ///
    /// Epochs only grow, and a writer may open right after the read, so the
    /// answer is a lower bound on the current epoch.
    ///
    /// ```
    /// use db::HelixDbSource;
    ///
    /// # tokio_test::block_on(async {
    /// let root = tempfile::tempdir().unwrap();
    /// let reader = HelixDbSource::Disk {
    ///     root: root.path().to_path_buf(),
    ///     database: "db".to_string(),
    /// }
    /// .stored_writer_epoch_reader()
    /// .unwrap();
    /// // Reading creates nothing, so fresh storage stays fresh.
    /// assert_eq!(reader.read().await.unwrap(), None);
    /// assert_eq!(reader.read().await.unwrap(), None);
    /// assert_eq!(std::fs::read_dir(root.path()).unwrap().count(), 0);
    /// # });
    /// ```
    ///
    /// # Errors
    ///
    /// The store refuses a request with a permanent error. `SlateDB` retries
    /// transient store errors without limit, so against a store that never
    /// recovers the call never returns: callers bound it with a timeout.
    pub async fn read(&self) -> Result<Option<NonZeroU64>> {
        let manifest = self.0.read_manifest(None).await?;
        Ok(manifest.and_then(|manifest| NonZeroU64::new(manifest.writer_epoch())))
    }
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
            Self::InMemory { .. }
            | Self::InMemoryToken { .. }
            | Self::Disk { .. }
            | Self::ObjectStore { .. } => None,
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
            Self::ObjectStorage { .. } | Self::ObjectStore { .. } => DbConfig::new(),
        }
    }

    /// A reader of the writer epoch this source's newest manifest records,
    /// which needs no handle ([`StoredWriterEpochReader`]).
    ///
    /// Builds the source's object store now, once: every
    /// [`StoredWriterEpochReader::read`] reuses its client, so a caller that
    /// polls keeps one credential cache and one connection pool instead of
    /// building them for each read. [`Self::InMemory`] builds a store no one
    /// else holds, so its reader always reads `None`; share one in-memory
    /// store through [`Self::InMemoryToken`].
    ///
    /// ```
    /// use std::num::NonZeroU64;
    ///
    /// use db::{DbConfig, HelixDB, HelixDbSource, ManagedWriterOpenIntent, ProcessLocalDatabaseToken};
    ///
    /// # tokio_test::block_on(async {
    /// let token = ProcessLocalDatabaseToken::new("db").unwrap();
    /// let source = || HelixDbSource::InMemoryToken { token: token.clone() };
    /// let reader = source().stored_writer_epoch_reader().unwrap();
    /// assert_eq!(reader.read().await.unwrap(), None);
    ///
    /// let epoch = NonZeroU64::new(7).unwrap();
    /// let writer = HelixDB::open_managed_writer_with_config(
    ///     source(),
    ///     DbConfig::new(),
    ///     epoch,
    ///     ManagedWriterOpenIntent::Bootstrap,
    /// )
    /// .await
    /// .unwrap();
    /// assert_eq!(reader.read().await.unwrap(), Some(epoch));
    /// writer.close().await.unwrap();
    /// # });
    /// ```
    ///
    /// # Errors
    ///
    /// Building the object store fails: a [`Self::Disk`] root that does not
    /// exist, say, or an [`Self::ObjectStorage`] configuration its builder
    /// rejects.
    pub fn stored_writer_epoch_reader(self) -> Result<StoredWriterEpochReader> {
        let (path, store, _) = self.into_parts()?;
        Ok(StoredWriterEpochReader(
            slatedb::admin::Admin::builder(path, store).build(),
        ))
    }

    /// The database path, its object store, and whether a writer's garbage
    /// collector may advance boundary files on that store.
    fn into_parts(self) -> Result<(String, Arc<dyn ObjectStore>, GcBoundaryFiles)> {
        // LocalFileSystem cannot advance GC boundary files: it has no conditional overwrite.
        let gc_boundary_files = match &self {
            Self::Disk { .. } => GcBoundaryFiles::Off,
            Self::InMemory { .. }
            | Self::InMemoryToken { .. }
            | Self::ObjectStorage { .. }
            | Self::ObjectStore { .. } => GcBoundaryFiles::AsConfigured,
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
            Self::ObjectStorage { database, bucket } => (database, bucket.object_store()?),
            Self::ObjectStore { database, store } => (database, store),
        };
        Ok((path, object_store, gc_boundary_files))
    }
}

impl ObjectStorageBucket {
    /// A client for this bucket, the same one [`HelixDB`] opens it with, with
    /// credentials from the environment as each variant documents. Building
    /// it makes no request.
    ///
    /// ```
    /// use db::ObjectStorageBucket;
    ///
    /// let bucket = ObjectStorageBucket::S3 {
    ///     name: "acme-data".to_string(),
    ///     region: "us-east-2".to_string(),
    ///     endpoint: Some("http://minio:9000".to_string()),
    ///     allow_http: true,
    /// };
    /// assert!(bucket.object_store().is_ok());
    /// ```
    ///
    /// # Errors
    ///
    /// The service's builder error, such as malformed credentials.
    pub fn object_store(self) -> Result<Arc<dyn ObjectStore>> {
        Ok(match self {
            Self::S3 {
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
                let builder = builder.with_http_connector(benchmark::io::Connector::default());
                Arc::new(builder.build()?)
            }
            Self::Gcs { name } => {
                let builder = GoogleCloudStorageBuilder::from_env().with_bucket_name(name);
                #[cfg(feature = "async-index-benchmark")]
                let builder = builder.with_http_connector(benchmark::io::Connector::default());
                Arc::new(builder.build()?)
            }
            Self::Azure { account, container } => {
                let builder = MicrosoftAzureBuilder::from_env()
                    .with_account(account)
                    .with_container_name(container);
                #[cfg(feature = "async-index-benchmark")]
                let builder = builder.with_http_connector(benchmark::io::Connector::default());
                Arc::new(builder.build()?)
            }
        })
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
    /// Single-flight foreground WAL flusher when `WalFlushMode::Coalesced` is enabled.
    foreground_wal_flush: Option<transaction::wal_flush::ForegroundWalFlusher>,
}

impl HelixWriter {
    /// Writer state over `db`. `dropped` is the registry behind the
    /// compaction filter supplier `db` was built with, or a fresh one when
    /// `db` runs no compactor of this process.
    #[cfg(any(test, feature = "production-scale"))]
    pub(crate) fn new(
        db: Arc<Db>,
        lease_size: u64,
        refill_threshold: u64,
        dropped: Arc<index_lifecycle::dropped::Registry>,
    ) -> Self {
        Self::new_with_wal_flush_mode(
            db,
            lease_size,
            refill_threshold,
            dropped,
            config::WalFlushMode::Interval,
        )
    }

    pub(crate) fn new_with_wal_flush_mode(
        db: Arc<Db>,
        lease_size: u64,
        refill_threshold: u64,
        dropped: Arc<index_lifecycle::dropped::Registry>,
        wal_flush_mode: config::WalFlushMode,
    ) -> Self {
        let foreground_wal_flush = match wal_flush_mode {
            config::WalFlushMode::Interval => None,
            config::WalFlushMode::Coalesced => {
                Some(transaction::wal_flush::ForegroundWalFlusher::start(&db))
            }
        };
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
            foreground_wal_flush,
        }
    }

    pub(crate) fn db(&self) -> &Db {
        self.db.as_ref()
    }

    /// Waits until every commit at or below `sequence` is durable, coalescing
    /// a foreground WAL flush request first when `WalFlushMode::Coalesced` is
    /// active. Always checks SlateDB's `durable_seq` and `close_reason`.
    pub(crate) async fn await_durable_through(
        &self,
        sequence: u64,
    ) -> std::result::Result<(), slatedb::Error> {
        if sequence > 0
            && self.db.status().durable_seq < sequence
            && let Some(flusher) = &self.foreground_wal_flush
        {
            flusher.request_flush_through(sequence);
        }
        transaction::await_durable_through(self.db(), sequence).await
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
        if let Some(flusher) = &self.foreground_wal_flush {
            flusher.begin_shutdown();
        }
        tokio::join!(self.node_ids.shutdown(), self.edge_ids.shutdown());
        let close_result = self.db.close().await;
        if let Some(flusher) = &self.foreground_wal_flush {
            flusher.join().await;
        }
        close_result?;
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

#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub struct SlateCacheStateSnapshot {
    /// Whether SlateDB proactive metadata warming is configured.
    pub enabled: bool,
    /// Configured startup warm mode, if warming is enabled.
    pub warm_mode: Option<config::CacheWarmMode>,
    /// Most recently completed warm pass in this process.
    pub last_warm: Option<SlateWarmSummary>,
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
    slate_last_warm: Mutex<Option<SlateWarmSummary>>,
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

    #[cfg(test)]
    pub(crate) async fn open_with_object_store_for_tests(
        database: impl Into<String>,
        object_store: Arc<dyn ObjectStore>,
    ) -> Result<Self> {
        Self::open_with_object_store_for_tests_inner(database, object_store).await
    }

    /// Opens a process-local test database from its non-forgeable identity.
    #[cfg(test)]
    pub(crate) async fn open_with_process_local_token_for_tests(
        token: ProcessLocalDatabaseToken,
    ) -> Result<Self> {
        Self::open_with_object_store_for_tests_inner(
            token.database().to_string(),
            token.object_store(),
        )
        .await
    }

    /// Waits until the background migration worker has finished every job:
    /// the migration jobs, the label identity copy and its hash row cleanup,
    /// and the datetime string conversion.
    ///
    /// The datetime string job keeps scanning rows written after open until it
    /// catches up, committing a progress row per batch, and the label steps
    /// commit their own progress, so a fixture that compares stored rows
    /// across writes waits here before writing. A handle without a worker
    /// returns at once. There is no deadline: fixtures with paused clocks
    /// would fire one early, and a fresh store's jobs finish in a few batches.
    #[cfg(test)]
    pub(crate) async fn wait_for_background_migrations(&self) {
        let worker = self.inner.migration_worker.lock().await.take();
        let Some(worker) = worker else {
            return;
        };
        worker.join().await;
    }

    #[cfg(test)]
    async fn open_with_object_store_for_tests_inner(
        database: impl Into<String>,
        object_store: Arc<dyn ObjectStore>,
    ) -> Result<Self> {
        let path = database.into();
        let config = DbConfig::new();
        let settings = config
            .slate()
            .to_writer_settings(config.cache().object_store_cache());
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
            .with_settings(settings);
        let db = Arc::new(
            match compactor {
                Some(compactor) => builder.with_compactor_builder(compactor),
                None => builder,
            }
            .build()
            .await?,
        );
        let writer = migrations::startup::prepare_writer(Arc::clone(&db), &config, dropped).await?;
        let runtime_inputs: Result<_> = async {
            let loaded_catalog = index_lifecycle::repository::load_scope_catalog(
                db.as_ref(),
                DataScope::LegacyUnscoped,
            )
            .await?;
            let fts_cache = build_fts_cache(&path, &object_store, &config)?;
            Ok((loaded_catalog, fts_cache))
        }
        .await;
        let (loaded_catalog, fts_cache) = writer.close_on_open_error(runtime_inputs).await?;
        let storage = HelixStorage::Writer(Arc::new(writer));
        let db = Self::from_storage(
            HelixStorageParts::new(path, object_store, storage),
            HelixConfig::new(config),
            loaded_catalog,
            None,
            fts_cache,
            index_lifecycle::repository::ReaderStorageCompatibility::Current,
        );
        let finish_result: Result<()> = async {
            migrations::startup::finish_writer(&db).await?;
            db.load_index_operation_backlog().await
        }
        .await;
        db.close_on_open_error(finish_result).await?;
        db.start_background_migration_worker(migrations::background::BackgroundMigrations::All)
            .await;
        db.start_dropped_generation_retirement(compaction_slots)
            .await;
        db.stop_background_tasks_when_storage_closes();
        Ok(db)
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
        let mut settings = gc_boundary_files.writer_settings(&config);
        let dropped = Arc::<index_lifecycle::dropped::Registry>::default();
        let compactor = index_lifecycle::dropped::compactor(
            &settings,
            &path,
            Arc::clone(&object_store),
            Arc::clone(&dropped),
        );
        let compaction_slots = index_lifecycle::dropped::compaction_slots(&settings);
        // A filter needs its own collector builder, which SlateDB then prefers
        // to the settings' collector options: move the options into the
        // builder so the collector runs exactly as the settings say, and only
        // when they enable one (SlateDB skips empty options the same way).
        let gc_builder = config.gc_filter().and_then(|filter| {
            let options = settings
                .garbage_collector_options
                .take_if(|options| !options.is_empty())?;
            Some(
                slatedb::GarbageCollectorBuilder::new(path.clone(), Arc::clone(&object_store))
                    .with_options(options)
                    .with_gc_filter(Arc::clone(filter)),
            )
        });
        let builder = Db::builder(path.clone(), Arc::clone(&object_store))
            .with_merge_operator(Arc::new(merge_operator::HelixMergeOperator::new()))
            .with_settings(settings)
            .with_write_runtime(write_runtime.handle());
        let builder = match compactor {
            Some(compactor) => builder.with_compactor_builder(compactor),
            None => builder,
        };
        let mut builder = match gc_builder {
            Some(gc_builder) => builder.with_gc_builder(gc_builder),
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
        let writer = HelixWriter::new_with_wal_flush_mode(
            Arc::clone(&db),
            config.id_lease_size(),
            config.id_lease_refill_threshold(),
            dropped,
            config.wal_flush_mode(),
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

    #[cfg(test)]
    pub(crate) async fn open_reader_with_object_store_for_tests(
        database: impl Into<String>,
        object_store: Arc<dyn ObjectStore>,
    ) -> Result<Self> {
        Self::open_reader_with_object_store_for_tests_inner(database, object_store).await
    }

    #[cfg(test)]
    async fn open_reader_with_object_store_for_tests_inner(
        database: impl Into<String>,
        object_store: Arc<dyn ObjectStore>,
    ) -> Result<Self> {
        let path = database.into();
        let config = DbConfig::new();
        let mut reader_options = config
            .slate()
            .to_reader_options(config.cache().object_store_cache());
        reader_options.manifest_poll_interval = Duration::from_millis(10);
        let reader = DbReader::builder(path.clone(), Arc::clone(&object_store))
            .with_merge_operator(Arc::new(merge_operator::HelixMergeOperator::new()))
            .with_options(reader_options)
            .build()
            .await?;
        let compatibility =
            index_lifecycle::repository::require_reader_bootstrap_or_legacy(&reader).await?;
        index_lifecycle::queue::recovery::require_layout(
            &reader,
            config.index_operation_queue().layout(),
        )
        .await?;
        let loaded_catalog =
            index_lifecycle::repository::load_scope_catalog(&reader, DataScope::LegacyUnscoped)
                .await?;
        let storage = HelixStorage::Reader(Arc::new(reader));
        let fts_cache = build_fts_cache(&path, &object_store, &config)?;
        let db = Self::from_storage(
            HelixStorageParts::new(path, object_store, storage),
            HelixConfig::new(config),
            loaded_catalog,
            None,
            fts_cache,
            compatibility,
        );
        db.stop_background_tasks_when_storage_closes();
        Ok(db)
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
                    slate_last_warm: Mutex::new(None),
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

    /// The substring candidate source a test installed, if any.
    #[cfg(test)]
    pub(crate) fn substring_candidate_source(
        &self,
    ) -> Option<Arc<dyn execution::interpreter::SubstringCandidateSource>> {
        self.inner.substring_candidates.read().clone()
    }

    /// Serve substring candidates from `source`, and plan with `keys` as
    /// Active substring indexes.
    #[cfg(test)]
    pub(crate) fn install_substring_test_indexes(
        &self,
        source: Arc<dyn execution::interpreter::SubstringCandidateSource>,
        keys: impl IntoIterator<Item = helix_planner::catalog::SubstringIndexKey>,
    ) {
        *self.inner.substring_candidates.write() = Some(source);
        *self.inner.substring_test_indexes.write() = keys.into_iter().collect();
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
        writer
            .await_durable_through(sequence)
            .await
            .map_err(HelixDbError::from_storage_commit)
    }

    /// Borrow the database configuration used to open this handle.
    pub fn config(&self) -> &HelixConfig {
        &self.inner.config
    }

    /// Recover a lost create receipt without enqueuing DDL. A shared property
    /// key alone is insufficient to identify a build after a schema change.
    async fn get_index_build(
        &self,
        scope: DataScope,
        spec: &ir::IndexDdlCreateSpec,
    ) -> Result<index_lifecycle::IndexOperationStatus> {
        use index_lifecycle::{repository::load_index_record, IndexStateV2};

        let definition = runtime_catalog::dynamic_index_definition_from_create_spec(spec)?;
        let identity = definition.identity();
        let record = match self.storage() {
            HelixStorage::Reader(reader) => {
                load_index_record(reader.as_ref(), scope, &identity).await?
            }
            HelixStorage::Writer(writer) => {
                let snapshot = writer.db().snapshot()?;
                load_index_record(snapshot.as_ref(), scope, &identity).await?
            }
        };
        let missing = || HelixDbError::IndexNotFound(format!("{identity:?}"));
        let record = record
            .filter(|index| index.definition() == &definition)
            .ok_or_else(missing)?;
        let id = match record.state() {
            IndexStateV2::Building {
                build_operation_id, ..
            }
            | IndexStateV2::Aborting {
                build_operation_id, ..
            } => *build_operation_id,
            IndexStateV2::Active {
                completed_build_operation_id,
                ..
            } => *completed_build_operation_id,
            IndexStateV2::Dropping { .. } | IndexStateV2::Dropped { .. } => return Err(missing()),
        };
        self.get_index_operation(scope, id).await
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
    /// [`index_lifecycle::LabelBitmapAudit`]. [`index_lifecycle::LabelAuditScan::Full`]
    /// reads every node and edge row of `scope` once;
    /// [`index_lifecycle::LabelAuditScan::Sampled`] reads bounded windows of
    /// them and every label bitmap once, so its time stays flat with the
    /// store's size.
    ///
    /// ```
    /// # #![recursion_limit = "256"]
    /// # tokio_test::block_on(async {
    /// use db::encoding::v2::keys::scope::DataScope;
    /// use db::index_lifecycle::{LabelAuditSample, LabelAuditScan};
    /// use db::{HelixDB, HelixDbSource};
    /// use helix_ast::{batch, query::QueryRequest, traversal, value::PropertyInput};
    /// use std::num::{NonZeroU32, NonZeroU64};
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
    /// let audit = db
    ///     .audit_label_bitmaps(DataScope::LegacyUnscoped, LabelAuditScan::Full)
    ///     .await
    ///     .unwrap();
    /// assert!(audit.is_complete());
    /// assert_eq!(audit.findings[0].label, "User");
    /// assert_eq!((audit.findings[0].rows, audit.findings[0].members), (1, 1));
    ///
    /// // A sampled audit of so small a store reads every row too.
    /// let sample = LabelAuditSample {
    ///     seed: 1,
    ///     windows: NonZeroU32::new(4).unwrap(),
    ///     window_rows: NonZeroU32::new(64).unwrap(),
    ///     window_bytes: NonZeroU64::new(1 << 20).unwrap(),
    /// };
    /// let sampled = db
    ///     .audit_label_bitmaps(DataScope::LegacyUnscoped, LabelAuditScan::Sampled(sample))
    ///     .await
    ///     .unwrap();
    /// assert!(sampled.is_complete());
    /// assert_eq!(sampled.scan, LabelAuditScan::Sampled(sample));
    /// assert_eq!((sampled.findings[0].rows, sampled.findings[0].members), (1, 1));
    /// db.close().await.unwrap();
    /// # });
    /// ```
    pub async fn audit_label_bitmaps(
        &self,
        scope: DataScope,
        scan: index_lifecycle::LabelAuditScan,
    ) -> Result<index_lifecycle::LabelBitmapAudit> {
        match self.storage() {
            HelixStorage::Reader(reader) => {
                let snapshot = reader.snapshot().await?;
                index_lifecycle::label_audit::audit(snapshot.as_ref(), scope, scan).await
            }
            HelixStorage::Writer(writer) => {
                let snapshot = writer.db().snapshot()?;
                index_lifecycle::label_audit::audit(snapshot.as_ref(), scope, scan).await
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

    /// Validates and atomically enqueues one public CREATE against the current source cut.
    #[cfg(test)]
    pub(crate) async fn enqueue_index_create(
        &self,
        scope: DataScope,
        spec: &ir::IndexDdlCreateSpec,
        mode: ir::IndexCreateMode,
    ) -> Result<index_lifecycle::IndexDdlReceipt> {
        let execution_control = execution_control::ExecutionControl::unlimited();
        self.enqueue_index_create_with_control(
            scope,
            spec,
            mode,
            transaction::CommitDurability::Durable,
            &execution_control,
        )
        .await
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
        let family = match definition.family() {
            index_lifecycle::IndexDefinitionFamily::Secondary => error::IndexFamily::Secondary,
            index_lifecycle::IndexDefinitionFamily::Vector => error::IndexFamily::Vector,
            index_lifecycle::IndexDefinitionFamily::Text => error::IndexFamily::Text,
        };
        if let Some(reason) = self.index_lifecycle_unavailable_reason(family) {
            return Err(HelixDbError::IndexLifecycleUnavailable { family, reason });
        }
        let HelixStorage::Writer(writer) = self.storage() else {
            return Err(HelixDbError::WriterModeRequired {
                actual: self.mode().as_str(),
            });
        };
        let create = index_lifecycle::lifecycle::stage_index_create_from_current_source(
            writer.db(),
            scope,
            definition,
            mode,
            execution_control,
        )
        .await?;
        self.commit_and_wake_index_worker(create, durability).await
    }

    /// Commits one request's lifecycle change and wakes the worker for it. A
    /// settled change wakes the worker too, which costs one queue scan.
    ///
    /// Cancelling the request before this call commits nothing. From here the
    /// commit can land even if the caller stops waiting, and nothing else is
    /// certain to wake an idle worker, so `commit_completions` finishes both
    /// as a spawned task that [`Self::close`] waits for.
    async fn commit_and_wake_index_worker<T: Send + 'static>(
        &self,
        change: index_lifecycle::outbox::LifecycleChange<T>,
        durability: transaction::CommitDurability,
    ) -> Result<T> {
        let worker = self.inner.index_worker_wake.clone();
        let commit = async move {
            let outcome = change.commit(durability).await?;
            let Some(worker) = &worker else {
                return Ok(outcome);
            };
            worker.wake();
            Ok(outcome)
        };
        self.inner.commit_completions.run(commit)?.await
    }

    /// Resolves canonical settings and atomically enqueues one public DROP or abort.
    #[cfg(test)]
    pub(crate) async fn enqueue_index_drop(
        &self,
        scope: DataScope,
        spec: &ir::IndexDdlDropSpec,
    ) -> Result<index_lifecycle::IndexDdlReceipt> {
        let execution_control = execution_control::ExecutionControl::unlimited();
        self.enqueue_index_drop_with_control(scope, spec, &execution_control)
            .await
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
        let family = match identity.family() {
            index_lifecycle::IndexIdentityFamily::SecondaryEquality
            | index_lifecycle::IndexIdentityFamily::SecondaryRange => error::IndexFamily::Secondary,
            index_lifecycle::IndexIdentityFamily::Vector => error::IndexFamily::Vector,
            index_lifecycle::IndexIdentityFamily::Text
            | index_lifecycle::IndexIdentityFamily::Substring => error::IndexFamily::Text,
        };
        if let Some(reason) = self.index_lifecycle_unavailable_reason(family) {
            return Err(HelixDbError::IndexLifecycleUnavailable { family, reason });
        }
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
        let retry = index_lifecycle::outbox::stage_operation_retry(
            writer.db(),
            scope,
            operation_id,
            execution_control,
        )
        .await?;
        let operation = self
            .commit_and_wake_index_worker(retry, transaction::CommitDurability::Durable)
            .await?;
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
            let abort = index_lifecycle::outbox::stage_operation_abort(
                writer.db(),
                scope,
                operation_id,
                execution_control,
            )
            .await?;
            match self
                .commit_and_wake_index_worker(abort, transaction::CommitDurability::Durable)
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

    #[cfg(test)]
    pub(crate) fn inner_db(&self) -> Arc<Db> {
        match self.inner.storage.handle() {
            HelixStorage::Writer(writer) => Arc::clone(&writer.db),
            HelixStorage::Reader(_) => panic!("read-only handles do not expose writer storage"),
        }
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
                self.repair_legacy_reader_blockers_once(writer, tenant_scope)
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
    ///
    /// Every requeue a pass commits wakes the worker, even if the pass then
    /// fails or its caller is cancelled: the next pass finds nothing to requeue.
    async fn repair_legacy_reader_blockers_once(
        &self,
        writer: &Arc<HelixWriter>,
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
        let refresh_permit = self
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
        let db = Self {
            inner: Arc::clone(&self.inner),
        };
        let writer = Arc::clone(writer);
        let repair = async move {
            let _refresh_permit = refresh_permit;
            let repaired =
                index_lifecycle::outbox::reconcile_legacy_reader_coordination_operations(
                    writer.db(),
                    scope,
                )
                .await;
            // Each requeue commits on its own, so a failed pass may have
            // committed some.
            if !matches!(repaired, Ok(0)) {
                db.notify_index_worker();
            }
            repaired?;
            db.inner
                .runtime_state
                .write()
                .expect("runtime state lock is not poisoned")
                .legacy_blockers_repaired
                .insert(scope);
            Ok(())
        };
        self.inner.commit_completions.run(repair)?.await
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

    #[cfg(test)]
    fn set_embedded_query_metrics_for_tests(&self, query_metrics: OssQueryMetrics) {
        *self
            .inner
            .query_metrics
            .write()
            .expect("query metrics lock is not poisoned") = Some(query_metrics);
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

    /// Snapshot SlateDB metadata-warm state.
    pub async fn slate_cache_state(&self) -> SlateCacheStateSnapshot {
        let warm = self.inner.config.db().cache().slate_warm();
        SlateCacheStateSnapshot {
            enabled: warm.is_some_and(|warm| warm.mode() != config::CacheWarmMode::Off),
            warm_mode: warm.map(config::SlateWarmConfig::mode),
            last_warm: self.inner.caches.slate_last_warm.lock().await.clone(),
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
        *self.inner.caches.slate_last_warm.lock().await = Some(summary.clone());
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

    #[cfg(test)]
    pub(crate) fn reader_storage_compatibility_for_tests(
        &self,
    ) -> index_lifecycle::repository::ReaderStorageCompatibility {
        self.inner
            .reader_storage_compatibility
            .read()
            .expect("reader storage compatibility lock is not poisoned")
            .newest()
    }

    /// Returns why one family cannot cross the public lifecycle boundary.
    pub(crate) fn index_lifecycle_unavailable_reason(
        &self,
        family: error::IndexFamily,
    ) -> Option<error::IndexLifecycleUnavailableReason> {
        match family {
            error::IndexFamily::Secondary
            | error::IndexFamily::Vector
            | error::IndexFamily::Text => None,
            error::IndexFamily::DynamicIndexes => {
                Some(error::IndexLifecycleUnavailableReason::MutationMaintenanceUnavailable)
            }
        }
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

    /// Returns this writer's queued-publication runtime.
    #[cfg(test)]
    pub(crate) fn index_queue_publisher(
        &self,
    ) -> Option<&Arc<index_lifecycle::queue::publication::QueuePublisher>> {
        self.inner.index_queue_publisher.as_ref()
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

    #[cfg(test)]
    /// Advances every pending background migration by one bounded step, as
    /// one turn of the background worker does, except the datetime string
    /// conversion, which tests step on its own; see
    /// [`migrations::background::process_background_step`].
    ///
    /// This writer-only surface is available only when the migration worker is
    /// Disabled so automatic and explicit controllers cannot race for a step.
    pub async fn process_migration_once(&self) -> Result<bool> {
        let HelixStorage::Writer(writer) = self.storage() else {
            return Err(HelixDbError::WriterModeRequired {
                actual: self.mode().as_str(),
            });
        };
        if self.config().db().migrations().worker_mode() != config::MigrationWorkerMode::Disabled {
            return Err(HelixDbError::MigrationSteppingRequiresDisabledMode);
        }
        // No database handle: the datetime string conversion keeps its own
        // stepping surface, so a step here takes the jobs it took before. A
        // fresh backoff takes every migration, so this step returns its first
        // failure after all have run, as the worker logs each.
        match migrations::background::process_background_step(
            writer,
            &std::sync::Weak::new(),
            self.config().db().migrations(),
            migrations::background::BackgroundMigrations::All,
            &mut migrations::LabelCopySession::new(),
            &mut migrations::background::MigrationRetries::default(),
            tokio::time::Instant::now,
        )
        .await
        {
            migrations::background::BackgroundStep::Active {
                failure: Some(error),
            }
            | migrations::background::BackgroundStep::RetryAt {
                failure: Some(error),
                ..
            } => Err(error),
            // A fresh backoff waits on nothing, so only a failure retries.
            migrations::background::BackgroundStep::Active { failure: None }
            | migrations::background::BackgroundStep::RetryAt { failure: None, .. } => Ok(true),
            migrations::background::BackgroundStep::Finished => Ok(false),
        }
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

    #[cfg(test)]
    pub(crate) fn runtime_catalog_generation_for_tests(&self, scope: DataScope) -> u64 {
        self.inner
            .runtime_state
            .read()
            .expect("runtime state lock is not poisoned")
            .generation(scope)
            .0
            .get()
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
                self.repair_legacy_reader_blockers_once(writer, scope)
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
        self.repair_legacy_reader_blockers_once(writer, scope)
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
mod tests {
    use super::*;
    use crate::encoding::keys::scope::TenantId;
    use crate::search::vector::gated_wal::{GatedWalStore, WalUploads};
    use helix_ast::batch::{read_batch, write_batch};
    use helix_ast::graph::NodeRef;
    use helix_ast::query::QueryRequest;
    use helix_ast::traversal::g;
    use helix_ast::value::PropertyInput;
    use index_lifecycle::outbox::step_pause::StepPause;

    fn tenant_scope(value: &str) -> DataScope {
        DataScope::Tenant(TenantId::from_ulid_str(value).expect("valid tenant"))
    }

    /// A writer dropped without `close()` leaves its storage writing for
    /// whoever still holds it, as background tasks do: the thread that applies
    /// its commits runs until the database itself is gone.
    #[tokio::test]
    async fn storage_outliving_an_unclosed_writer_still_commits() {
        let db = HelixDB::open(HelixDbSource::InMemory {
            database: "unclosed-writer-storage-commits".to_string(),
        })
        .await
        .expect("writer opens");
        let storage = db.inner_db();
        drop(db);
        tokio::time::timeout(
            std::time::Duration::from_secs(10),
            storage.put(b"after-drop", b"applied"),
        )
        .await
        .expect("the batch writer still applies commits")
        .expect("the write commits");
        storage.close().await.expect("storage closes");
    }

    /// The object-store warm runs only when the tier enables it, whether or
    /// not the tier caches written SSTs: memory caches and a tier left at
    /// [`config::VectorPartWarm::Off`] start no warm. A started warm is
    /// waited for by `wait_for_startup_cache_warm` without being taken from
    /// `close()`, which stops it.
    #[tokio::test]
    async fn object_store_warm_starts_only_when_the_tier_enables_it() {
        use crate::config::{
            ObjectStoreWarmLevel, SlateHybridCacheConfig, SlateObjectStoreCacheSettings,
            SlateWarmConfig, VectorPartWarm,
        };

        let hybrid = |root: &std::path::Path, cache_puts: bool, warm: VectorPartWarm| {
            DbConfig::new().with_cache(config::CacheConfig::new(
                config::VectorMemorySettings::default(),
                CacheMode::Hybrid {
                    slate_db: SlateHybridCacheConfig::try_new(
                        1024 * 1024,
                        root.join("foyer"),
                        16 * 1024 * 1024,
                    )
                    .expect("valid Slate hybrid cache"),
                    object_store: SlateObjectStoreCacheSettings::try_new(
                        root.join("object-store"),
                        Some(16 * 1024 * 1024),
                        4096,
                        cache_puts,
                        ObjectStoreWarmLevel::Off,
                        None,
                        8,
                    )
                    .expect("valid object-store cache")
                    .with_vector_part_warm(warm),
                    slate_warm: SlateWarmConfig::Off,
                    fts: None,
                },
            ))
        };
        let warm_started = |db: &HelixDB| {
            db.inner
                .caches
                .startup_tasks
                .vector_parts
                .try_lock()
                .expect("no one holds the warm slot")
                .is_some()
        };
        let root = tempfile::tempdir().expect("temporary cache root");
        for (config, started) in [
            (DbConfig::new(), false),
            (
                hybrid(&root.path().join("local"), false, VectorPartWarm::Off),
                false,
            ),
            (
                hybrid(&root.path().join("remote-off"), true, VectorPartWarm::Off),
                false,
            ),
            (
                hybrid(
                    &root.path().join("remote"),
                    true,
                    VectorPartWarm::Background,
                ),
                true,
            ),
            (
                hybrid(
                    &root.path().join("local-on"),
                    false,
                    VectorPartWarm::Background,
                ),
                true,
            ),
        ] {
            let db = HelixDB::open_with_object_store_and_config(
                "object-store-warm-gate",
                Arc::new(InMemory::new()),
                config,
            )
            .await
            .expect("writer opens");
            assert_eq!(warm_started(&db), started);
            db.wait_for_startup_cache_warm().await;
            assert_eq!(
                warm_started(&db),
                started,
                "waiting leaves the warm to close()"
            );
            db.close().await.expect("writer closes");
            assert!(!warm_started(&db), "close() stops the warm");
        }

        // close() stops a warm that has not finished, without waiting for it.
        let db = HelixDB::open_with_object_store_and_config(
            "object-store-warm-close",
            Arc::new(InMemory::new()),
            hybrid(
                &root.path().join("closing"),
                true,
                VectorPartWarm::Background,
            ),
        )
        .await
        .expect("writer opens");
        tokio::time::timeout(Duration::from_secs(10), db.close())
            .await
            .expect("close() does not wait for the warm")
            .expect("writer closes");
    }

    #[tokio::test]
    async fn slate_hybrid_cache_uses_bounded_foyer_partitions() {
        use crate::config::{
            ObjectStoreWarmLevel, SlateHybridCacheConfig, SlateObjectStoreCacheSettings,
            SlateWarmConfig,
        };

        let root = tempfile::tempdir().expect("temporary cache root");
        let foyer_root = root.path().join("foyer");
        let slate_db = SlateHybridCacheConfig::try_new(1024 * 1024, &foyer_root, 16 * 1024 * 1024)
            .expect("valid Slate hybrid cache");
        let expected_partitions = slate_db.disk_partitions();
        let mode = CacheMode::Hybrid {
            slate_db,
            object_store: SlateObjectStoreCacheSettings::try_new(
                root.path().join("object-store"),
                Some(1024 * 1024),
                4096,
                false,
                ObjectStoreWarmLevel::Off,
                None,
                1,
            )
            .expect("valid object-store cache"),
            slate_warm: SlateWarmConfig::Off,
            fts: None,
        };

        build_slate_db_cache(&mode)
            .await
            .expect("Foyer cache builds")
            .expect("hybrid mode enables Foyer");
        let partition_count = std::fs::read_dir(&foyer_root)
            .expect("Foyer cache directory exists")
            .filter_map(std::result::Result::ok)
            .filter(|entry| {
                entry
                    .file_name()
                    .to_string_lossy()
                    .starts_with(slate_cache::FOYER_PARTITION_FILE_PREFIX)
            })
            .count();
        assert_eq!(partition_count, expected_partitions);
    }

    /// A root a larger budget used, in an earlier process, keeps only the
    /// partitions the new device owns.
    #[tokio::test]
    async fn slate_hybrid_cache_removes_partitions_beyond_a_smaller_budget() {
        use crate::config::{
            ObjectStoreWarmLevel, SlateHybridCacheConfig, SlateObjectStoreCacheSettings,
            SlateWarmConfig,
        };

        let root = tempfile::tempdir().expect("temporary cache root");
        let foyer_root = root.path().join("foyer");
        let earlier = SlateHybridCacheConfig::try_new(1024 * 1024, &foyer_root, 16 * 1024 * 1024)
            .expect("valid Slate hybrid cache");
        std::fs::create_dir_all(&foyer_root).expect("cache root");
        for index in 0..earlier.disk_partitions() {
            std::fs::File::create(foyer_root.join(format!(
                "{}{index:08}",
                slate_cache::FOYER_PARTITION_FILE_PREFIX
            )))
            .and_then(|file| file.set_len(earlier.disk_block_bytes() as u64))
            .expect("earlier partition file");
        }

        let slate_db = SlateHybridCacheConfig::try_new(1024 * 1024, &foyer_root, 8 * 1024 * 1024)
            .expect("valid Slate hybrid cache");
        assert_eq!(slate_db.disk_block_bytes(), earlier.disk_block_bytes());
        let partitions = slate_db.disk_partitions();
        let mode = CacheMode::Hybrid {
            slate_db,
            object_store: SlateObjectStoreCacheSettings::try_new(
                root.path().join("object-store"),
                Some(1024 * 1024),
                4096,
                false,
                ObjectStoreWarmLevel::Off,
                None,
                1,
            )
            .expect("valid object-store cache"),
            slate_warm: SlateWarmConfig::Off,
            fts: None,
        };
        build_slate_db_cache(&mode)
            .await
            .expect("Foyer cache builds")
            .expect("hybrid mode enables Foyer");
        let mut indexes = std::fs::read_dir(&foyer_root)
            .expect("Foyer cache directory exists")
            .map(|entry| {
                entry
                    .expect("readable cache entry")
                    .file_name()
                    .to_string_lossy()
                    .strip_prefix(slate_cache::FOYER_PARTITION_FILE_PREFIX)
                    .expect("only partition files")
                    .parse::<usize>()
                    .expect("numbered partition")
            })
            .collect::<Vec<_>>();
        indexes.sort_unstable();
        assert_eq!(indexes, (0..partitions).collect::<Vec<_>>());
    }

    #[test]
    fn embedded_sources_select_bounded_local_defaults() {
        for (source, flush_interval, block_bytes, metadata_bytes) in [
            (
                HelixDbSource::InMemory {
                    database: "memory-defaults".to_string(),
                },
                Duration::from_millis(1),
                16 * 1024 * 1024,
                8 * 1024 * 1024,
            ),
            (
                HelixDbSource::Disk {
                    root: PathBuf::from("/tmp/helix-embedded-default-contract"),
                    database: "disk-defaults".to_string(),
                },
                Duration::from_millis(3),
                48 * 1024 * 1024,
                16 * 1024 * 1024,
            ),
        ] {
            let config = source.embedded_default_config();
            let slate = config.slate().to_writer_settings(None);
            assert_eq!(slate.flush_interval, Some(flush_interval));
            assert_eq!(slate.l0_sst_size_bytes, 16 * 1024 * 1024);
            assert_eq!(slate.max_unflushed_bytes, 64 * 1024 * 1024);
            assert_eq!(
                config.cache().vector_memory().budget().bytes(),
                Some(64 * 1024 * 1024)
            );
            assert_eq!(
                config.cache().vector_memory().simhasher_cache().bytes(),
                8 * 1024 * 1024
            );
            let CacheMode::Memory {
                slate_db,
                slate_warm,
                fts: Some(fts),
            } = config.cache().mode()
            else {
                panic!("embedded local defaults must use bounded memory caches");
            };
            assert_eq!(slate_db.block_bytes(), block_bytes);
            assert_eq!(slate_db.metadata_bytes(), metadata_bytes);
            assert_eq!(slate_warm, &crate::config::SlateWarmConfig::Off);
            assert_eq!(fts.memory_bytes(), 16 * 1024 * 1024);
            assert_eq!(fts.warm(), &crate::config::FtsWarmConfig::Off);
        }

        let object_storage = HelixDbSource::ObjectStorage {
            database: "remote-defaults".to_string(),
            bucket: ObjectStorageBucket::S3 {
                name: "bucket".to_string(),
                region: "region".to_string(),
                endpoint: None,
                allow_http: false,
            },
        }
        .embedded_default_config();
        let gcs = HelixDbSource::ObjectStorage {
            database: "remote-defaults".to_string(),
            bucket: ObjectStorageBucket::Gcs {
                name: "bucket".to_string(),
            },
        }
        .embedded_default_config();
        let azure = HelixDbSource::ObjectStorage {
            database: "remote-defaults".to_string(),
            bucket: ObjectStorageBucket::Azure {
                account: "account".to_string(),
                container: "container".to_string(),
            },
        }
        .embedded_default_config();
        // Every object storage service keeps the remote profile.
        for config in [&gcs, &azure] {
            assert_eq!(
                config.slate().to_writer_settings(None).flush_interval,
                Some(Duration::from_millis(100))
            );
            assert_eq!(
                config.cache().vector_memory().budget().bytes(),
                Some(256 * 1024 * 1024)
            );
        }
        assert_eq!(
            object_storage
                .slate()
                .to_writer_settings(None)
                .flush_interval,
            Some(Duration::from_millis(100))
        );
        assert_eq!(
            object_storage.cache().vector_memory().budget().bytes(),
            Some(256 * 1024 * 1024)
        );
        let CacheMode::Memory { slate_db, .. } = object_storage.cache().mode() else {
            panic!("object storage retains the general memory-cache profile");
        };
        assert_eq!(slate_db.block_bytes(), 512 * 1024 * 1024);
        assert_eq!(slate_db.metadata_bytes(), 128 * 1024 * 1024);
    }

    #[test]
    fn disk_source_fsyncs_every_write() {
        let root = tempfile::tempdir().expect("disk root");
        let (database, object_store, _) = HelixDbSource::Disk {
            root: root.path().to_path_buf(),
            database: "disk-fsync".to_owned(),
        }
        .into_parts()
        .expect("disk object store");
        assert_eq!(database, "disk-fsync");
        // LocalFileSystem shows its fsync setting only through Debug.
        assert!(format!("{object_store:?}").contains("fsync: true"));
    }

    #[test]
    fn only_disk_writers_collect_garbage_without_boundary_files() {
        let root = tempfile::tempdir().expect("disk root");
        let boundary_files = |source: HelixDbSource, config: &DbConfig| {
            let (_, _, gc_boundary_files) = source.into_parts().expect("source builds");
            gc_boundary_files
                .writer_settings(config)
                .garbage_collector_options
                .map(|gc| gc.boundary_files_enabled)
        };
        let disk = || HelixDbSource::Disk {
            root: root.path().to_path_buf(),
            database: "disk-gc".to_owned(),
        };
        let object_storage = || HelixDbSource::ObjectStorage {
            database: "object-storage-gc".to_owned(),
            bucket: ObjectStorageBucket::S3 {
                name: "test-bucket".to_owned(),
                region: "us-east-1".to_owned(),
                endpoint: Some("http://127.0.0.1:9000".to_owned()),
                allow_http: true,
            },
        };
        let gcs = || HelixDbSource::ObjectStorage {
            database: "gcs-gc".to_owned(),
            bucket: ObjectStorageBucket::Gcs {
                name: "test-bucket".to_owned(),
            },
        };
        let azure = || HelixDbSource::ObjectStorage {
            database: "azure-gc".to_owned(),
            bucket: ObjectStorageBucket::Azure {
                account: "testaccount".to_owned(),
                container: "test-container".to_owned(),
            },
        };
        let memory = || HelixDbSource::InMemory {
            database: "memory-gc".to_owned(),
        };

        // LocalFileSystem cannot advance a boundary file; object storage can,
        // and keeps SlateDB's default.
        let defaults = DbConfig::new();
        assert_eq!(boundary_files(disk(), &defaults), Some(false));
        assert_eq!(boundary_files(object_storage(), &defaults), Some(true));
        assert_eq!(boundary_files(gcs(), &defaults), Some(true));
        assert_eq!(boundary_files(azure(), &defaults), Some(true));
        assert_eq!(boundary_files(memory(), &defaults), Some(true));
        let embedded_disk = disk().embedded_default_config();
        assert_eq!(boundary_files(disk(), &embedded_disk), Some(false));

        // Disk turns them off even where the settings ask for them, and
        // object storage keeps settings that turned them off.
        let gc_config = |boundary_files_enabled| {
            DbConfig::new().with_slate_settings(slatedb::Settings {
                garbage_collector_options: Some(slatedb::config::GarbageCollectorOptions {
                    boundary_files_enabled,
                    ..slatedb::config::GarbageCollectorOptions::default()
                }),
                ..slatedb::Settings::default()
            })
        };
        assert_eq!(boundary_files(disk(), &gc_config(true)), Some(false));
        assert_eq!(
            boundary_files(object_storage(), &gc_config(false)),
            Some(false)
        );
        assert_eq!(boundary_files(gcs(), &gc_config(false)), Some(false));
        assert_eq!(boundary_files(azure(), &gc_config(false)), Some(false));

        // Without a garbage collector there is nothing to turn off.
        let no_gc = DbConfig::new().with_slate_settings(slatedb::Settings {
            garbage_collector_options: None,
            ..slatedb::Settings::default()
        });
        assert_eq!(boundary_files(disk(), &no_gc), None);

        // Only the boundary setting changes: the rest is the configuration's.
        let settings = GcBoundaryFiles::Off.writer_settings(&embedded_disk);
        assert_eq!(settings.flush_interval, Some(Duration::from_millis(3)));
        assert_eq!(settings.l0_sst_size_bytes, 16 * 1024 * 1024);
        let gc = settings
            .garbage_collector_options
            .expect("writers collect garbage by default");
        let gc_defaults = slatedb::config::GarbageCollectorOptions::default();
        assert_eq!(
            format!("{gc:?}"),
            format!(
                "{:?}",
                slatedb::config::GarbageCollectorOptions {
                    boundary_files_enabled: false,
                    ..gc_defaults
                }
            )
        );
    }

    #[tokio::test]
    async fn cache_stats_are_publishable_without_cache_io() {
        let db = HelixDB::open(HelixDbSource::InMemory {
            database: "cache-stats-contract".to_owned(),
        })
        .await
        .expect("open database");

        let snapshot = db.cache_stats();
        assert!(snapshot.is_publishable());
        assert_eq!(
            snapshot.foyer_hybrid_disk,
            CacheTierSnapshot::disabled(CacheUsageSemantics::AllocatedBlocks)
        );
        assert!(matches!(
            snapshot.slate_memory.state,
            CacheTierState::Ready {
                capacity_bytes: Some(25_165_824),
                ..
            }
        ));
        assert!(matches!(
            snapshot.fts_memory.state,
            CacheTierState::Ready {
                used_bytes: 0,
                capacity_bytes: Some(16_777_216),
            }
        ));
        assert!(matches!(
            snapshot.vector_memory.state,
            CacheTierState::Ready {
                used_bytes: 0,
                capacity_bytes: Some(67_108_864),
            }
        ));
        db.close().await.expect("close database");

        let root = tempfile::tempdir().expect("disk cache-stats root");
        let db = HelixDB::open(HelixDbSource::Disk {
            root: root.path().to_path_buf(),
            database: "disk-cache-stats-contract".to_string(),
        })
        .await
        .expect("open disk database");
        assert!(matches!(
            db.cache_stats().slate_memory.state,
            CacheTierState::Ready {
                capacity_bytes: Some(67_108_864),
                ..
            }
        ));
        db.close().await.expect("close disk database");
    }

    #[tokio::test]
    async fn embedded_query_entrypoints_emit_exactly_once() {
        use helix_metrics::query::{transport, InstallationId, OssIdentity};
        use helix_metrics::telemetry;

        let db = HelixDB::open(HelixDbSource::InMemory {
            database: "embedded-query-metrics".to_owned(),
        })
        .await
        .expect("open database");
        let identity = OssIdentity::new(InstallationId::now(), None);
        let started = transport::start(
            telemetry::Source::Embedded,
            "test",
            &identity,
            "http://127.0.0.1:9",
        )
        .expect("test metrics config");
        let recorder = started.recorder.clone();
        db.set_embedded_query_metrics_for_tests(recorder.clone());

        let request = QueryRequest::read(
            read_batch()
                .var_as("count", g().n(NodeRef::id(999)).count())
                .returning(["count"]),
        );
        db.query(request.clone()).await.expect("query");
        db.query_scoped(request.clone(), DataScope::LegacyUnscoped)
            .await
            .expect("scoped query");
        let encoded = simd_json::to_vec(&request).expect("encode request");
        db.query_json(&encoded).await.expect("JSON query");
        db.query_json_scoped(&encoded, DataScope::LegacyUnscoped)
            .await
            .expect("scoped JSON query");

        assert_eq!(recorder.counters().emitted_events, 4);
        drop(started.runtime);
        db.close().await.expect("close database");
    }

    #[test]
    fn object_storage_source_is_constructed_without_io() {
        let (path, store, _) = HelixDbSource::ObjectStorage {
            database: "facade-object-storage".into(),
            bucket: ObjectStorageBucket::S3 {
                name: "test-bucket".into(),
                region: "us-east-1".into(),
                endpoint: Some("http://127.0.0.1:9000".into()),
                allow_http: true,
            },
        }
        .into_parts()
        .expect("object storage source builds without a request");
        assert_eq!(path, "facade-object-storage");
        assert_eq!(store.to_string(), "AmazonS3(test-bucket)");

        // The GCS client resolves credentials on its first request, so it
        // builds without any in the environment.
        let (path, store, _) = HelixDbSource::ObjectStorage {
            database: "facade-gcs".into(),
            bucket: ObjectStorageBucket::Gcs {
                name: "test-bucket".into(),
            },
        }
        .into_parts()
        .expect("GCS source builds without a request");
        assert_eq!(path, "facade-gcs");
        assert_eq!(store.to_string(), "GoogleCloudStorage(test-bucket)");

        // Without credentials in the environment the Azure client falls back
        // to the managed identity, which it also asks on its first request.
        let (path, store, _) = HelixDbSource::ObjectStorage {
            database: "facade-azure".into(),
            bucket: ObjectStorageBucket::Azure {
                account: "testaccount".into(),
                container: "test-container".into(),
            },
        }
        .into_parts()
        .expect("Azure source builds without a request");
        assert_eq!(path, "facade-azure");
        assert_eq!(
            store.to_string(),
            "MicrosoftAzure { account: testaccount, container: test-container }"
        );
    }

    #[tokio::test]
    async fn default_cache_warm_tasks_are_owned_and_observable() {
        let db = HelixDB::open(HelixDbSource::InMemory {
            database: "facade-default-cache-warm".to_string(),
        })
        .await
        .expect("writer opens");

        db.wait_for_startup_cache_warm().await;
        let fts = db.fts_cache_state().await.expect("FTS cache state");
        assert!(fts.enabled);
        assert_eq!(fts.resolved_memory_budget_bytes, 16 * 1024 * 1024);
        let slate = db.slate_cache_state().await;
        assert!(!slate.enabled);
        assert_eq!(slate.warm_mode, Some(config::CacheWarmMode::Off));
        assert!(slate.last_warm.is_none());
        assert_eq!(
            db.warm_fts_cache()
                .await
                .expect("empty FTS warm succeeds")
                .generation_count,
            0
        );

        db.close().await.expect("writer closes");
    }
    #[tokio::test]
    async fn process_local_token_routes_share_one_in_memory_store() {
        let token = ProcessLocalDatabaseToken::new("facade-process-local-token").unwrap();
        let expected_store = token.object_store();

        let writer = HelixDB::open(HelixDbSource::InMemoryToken {
            token: token.clone(),
        })
        .await
        .unwrap();
        assert!(Arc::ptr_eq(writer.object_store(), &expected_store,));
        writer.close().await.unwrap();

        let reader = HelixDB::open_reader(HelixDbSource::InMemoryToken { token })
            .await
            .unwrap();
        assert!(Arc::ptr_eq(reader.object_store(), &expected_store,));
        reader.close().await.unwrap();
    }

    #[test]
    fn managed_migration_authorization_rejects_incomplete_identity() {
        assert!(matches!(
            ManagedMigrationAuthorization::new(
                "   ",
                "v2",
                NonZeroU32::new(MANAGED_STORAGE_SCHEMA_VERSION).unwrap(),
            ),
            Err(HelixDbError::Config(_))
        ));
        assert!(matches!(
            ManagedMigrationAuthorization::new(
                " migration-a",
                "v2",
                NonZeroU32::new(MANAGED_STORAGE_SCHEMA_VERSION).unwrap(),
            ),
            Err(HelixDbError::Config(_))
        ));
        assert!(matches!(
            ManagedMigrationAuthorization::new(
                "migration-a",
                " ",
                NonZeroU32::new(MANAGED_STORAGE_SCHEMA_VERSION).unwrap(),
            ),
            Err(HelixDbError::Config(_))
        ));
    }

    #[tokio::test]
    async fn managed_bootstrap_is_explicit_and_failover_is_recovery_only() {
        let token = ProcessLocalDatabaseToken::new("facade-managed-open-intents").unwrap();
        let source = || HelixDbSource::InMemoryToken {
            token: token.clone(),
        };

        let Err(error) = HelixDB::open_managed_writer_with_config(
            source(),
            DbConfig::new(),
            NonZeroU64::new(1).unwrap(),
            ManagedWriterOpenIntent::Failover,
        )
        .await
        else {
            panic!("failover must not initialize pristine storage")
        };
        assert!(matches!(
            error,
            HelixDbError::WriterMigrationRequired {
                requirement: crate::error::WriterMigrationRequirement::IncompleteStorageSchema,
            }
        ));

        let bootstrap = HelixDB::open_managed_writer_with_config(
            source(),
            DbConfig::new(),
            NonZeroU64::new(2).unwrap(),
            ManagedWriterOpenIntent::Bootstrap,
        )
        .await
        .expect("explicit bootstrap initializes current storage");
        // A pristine managed store starts at the current storage version:
        // it has no rows of any earlier layout to move.
        assert_eq!(
            migrations::startup::storage_version(bootstrap.inner_db().as_ref())
                .await
                .expect("the storage version reads"),
            index_lifecycle::IndexStorageVersion::CURRENT
        );
        let prefix = migrations::migration_job_scan_prefix_scoped(DataScope::LegacyUnscoped);
        let mut jobs = bootstrap
            .inner_db()
            .scan_prefix(prefix.clone(), ..)
            .await
            .unwrap();
        assert!(jobs.next().await.unwrap().is_none());
        bootstrap.close().await.expect("bootstrap writer closes");

        let recovered = HelixDB::open_managed_writer_with_config(
            source(),
            DbConfig::new(),
            NonZeroU64::new(3).unwrap(),
            ManagedWriterOpenIntent::Failover,
        )
        .await
        .expect("current storage recovers without migration");
        assert_eq!(
            migrations::startup::storage_version(recovered.inner_db().as_ref())
                .await
                .expect("the storage version reads"),
            index_lifecycle::IndexStorageVersion::CURRENT
        );
        let mut jobs = recovered.inner_db().scan_prefix(prefix, ..).await.unwrap();
        assert!(jobs.next().await.unwrap().is_none());
        recovered.close().await.expect("recovered writer closes");
    }

    #[tokio::test]
    async fn managed_failover_does_not_repair_incomplete_storage() {
        let token = ProcessLocalDatabaseToken::new("facade-managed-incomplete-failover").unwrap();
        let source = || HelixDbSource::InMemoryToken {
            token: token.clone(),
        };
        let bootstrap = HelixDB::open_managed_writer_with_config(
            source(),
            DbConfig::new(),
            NonZeroU64::new(1).unwrap(),
            ManagedWriterOpenIntent::Bootstrap,
        )
        .await
        .expect("managed bootstrap succeeds");
        bootstrap
            .inner_db()
            .delete(migrations::storage_schema_complete_key_for_tests(
                DataScope::LegacyUnscoped,
            ))
            .await
            .expect("schema completion marker is removed");
        bootstrap.close().await.expect("bootstrap closes");

        let Err(error) = HelixDB::open_managed_writer_with_config(
            source(),
            DbConfig::new(),
            NonZeroU64::new(2).unwrap(),
            ManagedWriterOpenIntent::Failover,
        )
        .await
        else {
            panic!("failover must fail closed on incomplete storage")
        };
        assert!(matches!(
            error,
            HelixDbError::WriterMigrationRequired {
                requirement: crate::error::WriterMigrationRequirement::IncompleteStorageSchema,
            }
        ));

        let raw = DbReader::builder(token.database().to_string(), token.object_store())
            .with_merge_operator(Arc::new(merge_operator::HelixMergeOperator::new()))
            .build()
            .await
            .expect("raw reader opens");
        assert!(
            raw.get(migrations::storage_schema_complete_key_for_tests(
                DataScope::LegacyUnscoped,
            ))
            .await
            .unwrap()
            .is_none(),
            "recovery-only failover must not publish migration markers"
        );
        raw.close().await.expect("raw reader closes");
    }

    #[test]
    fn storage_version_four_reopens_without_membership_activation() {
        // Public cascade queries have large debug futures. Use the same dedicated
        // stack as the production deletion contracts; do not change runtime limits.
        std::thread::Builder::new()
            .name("default-membership-reopen".to_string())
            .stack_size(16 * 1024 * 1024)
            .spawn(|| {
                tokio::runtime::Builder::new_current_thread()
                    .enable_all()
                    .build()
                    .unwrap()
                    .block_on(async {
                        use crate::encoding::v2::{keys, values};
                        use crate::index_lifecycle::{IndexStorageVersion, IndexV2MetadataValue};

                        let token =
                            ProcessLocalDatabaseToken::new("facade-default-membership").unwrap();
                        let write = || {
                            QueryRequest::write(
                                write_batch()
                                    .var_as(
                                        "created",
                                        g().add_n(
                                            "User",
                                            vec![("name", PropertyInput::from("Ada"))],
                                        )
                                        .count(),
                                    )
                                    .returning(["created"]),
                            )
                        };
                        let read = || {
                            QueryRequest::read(
                                read_batch()
                                    .var_as("users", g().n_with_label("User").count())
                                    .returning(["users"]),
                            )
                        };
                        let version_key = keys::ManagedIndexKey::Global {
                            kind: keys::GlobalKey::StorageVersion,
                        }
                        .to_bytes();
                        let writer = HelixDB::open(HelixDbSource::InMemoryToken {
                            token: token.clone(),
                        })
                        .await
                        .unwrap();
                        writer.query(write()).await.unwrap();
                        writer.query(write()).await.unwrap();
                        assert_eq!(writer.query(read()).await.unwrap()["users"], 2);
                        assert_eq!(
                            values::decode_metadata_value(
                                &writer.inner_db().get(&version_key).await.unwrap().unwrap()
                            )
                            .unwrap(),
                            IndexV2MetadataValue::StorageVersion(IndexStorageVersion::CURRENT)
                        );
                        writer.inner_db().flush().await.unwrap();
                        writer.close().await.unwrap();

                        let reader = HelixDB::open_reader(HelixDbSource::InMemoryToken {
                            token: token.clone(),
                        })
                        .await
                        .expect("a reader accepts default storage without activation");
                        assert_eq!(reader.query(read()).await.unwrap()["users"], 2);
                        reader.close().await.unwrap();

                        let writer = HelixDB::open(HelixDbSource::InMemoryToken {
                            token: token.clone(),
                        })
                        .await
                        .expect("a writer reopens without format activation");
                        assert_eq!(writer.query(read()).await.unwrap()["users"], 2);
                        writer.query(write()).await.unwrap();
                        assert_eq!(writer.query(read()).await.unwrap()["users"], 3);
                        writer.flush_writer().await.unwrap();
                        let reader = HelixDB::open_reader(HelixDbSource::InMemoryToken {
                            token: token.clone(),
                        })
                        .await
                        .unwrap();
                        assert_eq!(reader.query(read()).await.unwrap()["users"], 3);
                        // Keep the ordinary reader open while the membership row becomes empty
                        // and is recreated. Allow three default manifest polling intervals.
                        for expected in [0, 1] {
                            if expected == 0 {
                                writer
                                    .query(QueryRequest::write(
                                        write_batch()
                                            .var_as("deleted", g().n_with_label("User").drop())
                                            .returning(Vec::<String>::new()),
                                    ))
                                    .await
                                    .unwrap();
                            } else {
                                writer.query(write()).await.unwrap();
                            }
                            assert_eq!(writer.query(read()).await.unwrap()["users"], expected);
                            let published = writer.flush_writer().await.unwrap();
                            let replay = tokio::time::timeout(Duration::from_secs(30), async {
                                while reader.visible_sequence().await.unwrap() < published {
                                    tokio::time::sleep(Duration::from_millis(10)).await;
                                }
                            })
                            .await;
                            assert!(
                                replay.is_ok(),
                                "reader sequence {:?}, published {:?}, rows {:?}",
                                reader.visible_sequence().await.unwrap(),
                                published,
                                reader.query(read()).await.unwrap()
                            );
                            assert_eq!(reader.query(read()).await.unwrap()["users"], expected);
                        }
                        reader.close().await.unwrap();
                        assert_eq!(
                            values::decode_metadata_value(
                                &writer.inner_db().get(&version_key).await.unwrap().unwrap()
                            )
                            .unwrap(),
                            IndexV2MetadataValue::StorageVersion(IndexStorageVersion::CURRENT)
                        );
                        writer.close().await.unwrap();
                        let reopened = HelixDB::open(HelixDbSource::InMemoryToken { token })
                            .await
                            .unwrap();
                        assert_eq!(reopened.query(read()).await.unwrap()["users"], 1);
                        reopened.close().await.unwrap();
                    });
            })
            .unwrap()
            .join()
            .unwrap();
    }

    #[tokio::test]
    async fn storage_version_after_max_supported_is_rejected_without_downgrade() {
        use crate::encoding::v2::{keys, values};
        use crate::index_lifecycle::{IndexStorageVersion, IndexV2MetadataValue};

        // Exercise each public startup role against its own persisted store.
        for role in [
            "reader",
            "embedded",
            "managed-bootstrap",
            "managed-failover",
        ] {
            let token =
                ProcessLocalDatabaseToken::new(format!("reject-next-version-{role}")).unwrap();
            let source = || HelixDbSource::InMemoryToken {
                token: token.clone(),
            };
            let writer = HelixDB::open(source()).await.unwrap();
            let key = keys::ManagedIndexKey::Global {
                kind: keys::GlobalKey::StorageVersion,
            }
            .to_bytes();
            let marker = values::encode_metadata_value(&IndexV2MetadataValue::StorageVersion(
                IndexStorageVersion::new(IndexStorageVersion::MAX_SUPPORTED.get() + 1).unwrap(),
            ));
            writer.inner_db().put(&key, marker.clone()).await.unwrap();
            writer.inner_db().flush().await.unwrap();
            writer.close().await.unwrap();

            let result = match role {
                "reader" => HelixDB::open_reader(source()).await,
                "embedded" => HelixDB::open(source()).await,
                "managed-bootstrap" | "managed-failover" => {
                    HelixDB::open_managed_writer_with_config(
                        source(),
                        DbConfig::new(),
                        NonZeroU64::new(10).unwrap(),
                        if role == "managed-bootstrap" {
                            ManagedWriterOpenIntent::Bootstrap
                        } else {
                            ManagedWriterOpenIntent::Failover
                        },
                    )
                    .await
                }
                _ => unreachable!("all startup roles are listed above"),
            };
            let Err(error) = result else {
                panic!("{role} accepted a version after the supported maximum");
            };
            if role == "managed-bootstrap" {
                // Bootstrap is only valid for a pristine store, regardless of its version.
                assert!(
                    matches!(
                        error,
                        HelixDbError::WriterMigrationRequired {
                            requirement:
                                crate::error::WriterMigrationRequirement::IncompleteStorageSchema,
                        }
                    ),
                    "{error}"
                );
            } else {
                assert!(
                    matches!(
                        error,
                        HelixDbError::UnsupportedIndexStorageVersion {
                            found: 11,
                            supported: 10,
                        }
                    ),
                    "{role}: {error}"
                );
            }
            let raw = DbReader::builder(token.database().to_string(), token.object_store())
                .with_merge_operator(Arc::new(merge_operator::HelixMergeOperator::new()))
                .build()
                .await
                .unwrap();
            assert_eq!(
                raw.get(&key).await.unwrap(),
                Some(marker),
                "{role} changed the marker"
            );
            raw.close().await.unwrap();
        }
    }

    #[tokio::test]
    async fn version_four_store_upgrades_by_rewriting_only_its_marker() {
        use crate::encoding::v2::{keys, values};
        use crate::index_lifecycle::{IndexStorageVersion, IndexV2MetadataValue};

        async fn raw_rows(token: &ProcessLocalDatabaseToken) -> Vec<(bytes::Bytes, bytes::Bytes)> {
            let raw = DbReader::builder(token.database().to_string(), token.object_store())
                .with_merge_operator(Arc::new(merge_operator::HelixMergeOperator::new()))
                .build()
                .await
                .unwrap();
            let mut rows = raw.scan(..).await.unwrap();
            let mut collected = Vec::new();
            while let Some(row) = rows.next().await.unwrap() {
                collected.push((row.key, row.value));
            }
            raw.close().await.unwrap();
            collected
        }

        let token = ProcessLocalDatabaseToken::new("upgrade-version-four").unwrap();
        let source = || HelixDbSource::InMemoryToken {
            token: token.clone(),
        };
        let key = keys::ManagedIndexKey::Global {
            kind: keys::GlobalKey::StorageVersion,
        }
        .to_bytes();
        let marker = |version: IndexStorageVersion| {
            values::encode_metadata_value(&IndexV2MetadataValue::StorageVersion(version))
        };
        // Without the background worker, whose steps record their own
        // progress later, only the startup migrations write.
        let embedded = || {
            HelixDB::open_with_config(
                source(),
                DbConfig::new().with_migration_tuning(
                    config::MigrationTuning::default()
                        .with_worker_mode(config::MigrationWorkerMode::Disabled),
                ),
            )
        };

        // A store as the last version-4 release leaves it: fully initialized,
        // with the V4 cleanup and tenant-envelope markers set.
        let writer = embedded().await.unwrap();
        writer
            .inner_db()
            .put(&key, marker(IndexStorageVersion::EQUALITY_BITMAPS))
            .await
            .unwrap();
        writer.inner_db().flush().await.unwrap();
        writer.close().await.unwrap();
        let before = raw_rows(&token).await;

        // Readers serve it before its writer upgrades.
        let reader = HelixDB::open_reader(source()).await.unwrap();
        reader.close().await.unwrap();

        // Recovery-only managed failover never migrates.
        let Err(error) = HelixDB::open_managed_writer_with_config(
            source(),
            DbConfig::new(),
            NonZeroU64::new(10).unwrap(),
            ManagedWriterOpenIntent::Failover,
        )
        .await
        else {
            panic!("managed failover upgraded a version-four store");
        };
        assert!(
            matches!(
                error,
                HelixDbError::WriterMigrationRequired {
                    requirement: crate::error::WriterMigrationRequirement::StorageVersion {
                        found: 4,
                        target: 8,
                    },
                }
            ),
            "{error}"
        );
        assert_eq!(raw_rows(&token).await, before, "failover changed storage");

        // An embedded writer publishes the current marker and nothing else.
        let writer = embedded().await.unwrap();
        writer.close().await.unwrap();
        let after = raw_rows(&token).await;
        let expected = before
            .iter()
            .map(|(row_key, value)| {
                if row_key.as_ref() == key.as_ref() {
                    (row_key.clone(), marker(IndexStorageVersion::CURRENT))
                } else {
                    (row_key.clone(), value.clone())
                }
            })
            .collect::<Vec<_>>();
        assert_eq!(after, expected);

        // Reopening a current store rewrites nothing.
        let writer = embedded().await.unwrap();
        writer.close().await.unwrap();
        assert_eq!(raw_rows(&token).await, after);
    }

    #[tokio::test]
    async fn managed_writer_epoch_rejects_equal_and_lower_claims() {
        let token = ProcessLocalDatabaseToken::new("facade-managed-writer-stale-claims").unwrap();
        let source = || HelixDbSource::InMemoryToken {
            token: token.clone(),
        };

        let writer = HelixDB::open_managed_writer_with_config(
            source(),
            DbConfig::new(),
            NonZeroU64::new(11).unwrap(),
            ManagedWriterOpenIntent::Bootstrap,
        )
        .await
        .expect("epoch 11 writer opens");
        assert_eq!(writer.storage_writer_epoch().map(NonZeroU64::get), Some(11));

        for stale_epoch in [10, 11] {
            let Err(error) = HelixDB::open_managed_writer_with_config(
                source(),
                DbConfig::new(),
                NonZeroU64::new(stale_epoch).unwrap(),
                ManagedWriterOpenIntent::Failover,
            )
            .await
            else {
                panic!("equal and lower epochs must be rejected")
            };
            let HelixDbError::Storage(error) = error else {
                panic!("stale epoch must fail at the SlateDB fence boundary")
            };
            assert_eq!(
                error.kind(),
                slatedb::ErrorKind::Closed(slatedb::CloseReason::Fenced)
            );
            assert_eq!(writer.storage_writer_epoch().map(NonZeroU64::get), Some(11));
        }

        let transaction = writer
            .inner_db()
            .begin(slatedb::IsolationLevel::Snapshot)
            .expect("current writer remains open after rejected claims");
        transaction
            .put(b"current-writer", b"still-authoritative")
            .expect("current writer stages after rejected claims");
        transaction
            .commit()
            .await
            .expect("rejected stale claims do not fence the current writer");
        writer.close().await.expect("epoch 11 writer closes");
    }

    #[tokio::test]
    async fn managed_writer_epoch_fences_an_inflight_old_transaction() {
        let token = ProcessLocalDatabaseToken::new("facade-managed-writer-inflight-fence").unwrap();
        let source = || HelixDbSource::InMemoryToken {
            token: token.clone(),
        };

        let old_writer = HelixDB::open_managed_writer_with_config(
            source(),
            DbConfig::new(),
            NonZeroU64::new(20).unwrap(),
            ManagedWriterOpenIntent::Bootstrap,
        )
        .await
        .expect("epoch 20 writer opens");
        let old_transaction = old_writer
            .inner_db()
            .begin(slatedb::IsolationLevel::Snapshot)
            .expect("old transaction begins before fencing");
        old_transaction
            .put(b"old-writer", b"must-not-commit")
            .expect("old transaction stages before fencing");

        let new_writer = HelixDB::open_managed_writer_with_config(
            source(),
            DbConfig::new(),
            NonZeroU64::new(21).unwrap(),
            ManagedWriterOpenIntent::Failover,
        )
        .await
        .expect("epoch 21 writer fences epoch 20");
        let new_transaction = new_writer
            .inner_db()
            .begin(slatedb::IsolationLevel::Snapshot)
            .expect("new writer transaction begins");
        new_transaction
            .put(b"new-writer", b"committed")
            .expect("new writer stages a write");
        new_transaction
            .commit()
            .await
            .expect("new writer commits after its fence");

        let old_error = old_transaction
            .commit()
            .await
            .expect_err("old transaction must not commit after epoch 21 opens");
        assert_eq!(
            old_error.kind(),
            slatedb::ErrorKind::Closed(slatedb::CloseReason::Fenced)
        );
        assert!(matches!(
            HelixDbError::from_storage_commit(old_error),
            HelixDbError::WriterFencedCommitOutcomeUnknown
        ));

        let Err(delayed) = HelixDB::open_managed_writer_with_config(
            source(),
            DbConfig::new(),
            NonZeroU64::new(20).unwrap(),
            ManagedWriterOpenIntent::Failover,
        )
        .await
        else {
            panic!("delayed epoch 20 open cannot fence epoch 21")
        };
        let HelixDbError::Storage(delayed) = delayed else {
            panic!("delayed stale open must fail at the SlateDB fence boundary")
        };
        assert_eq!(
            delayed.kind(),
            slatedb::ErrorKind::Closed(slatedb::CloseReason::Fenced)
        );

        new_writer
            .flush_writer()
            .await
            .expect("new writer publishes committed data");
        new_writer.close().await.expect("epoch 21 writer closes");
        old_writer
            .close()
            .await
            .expect("fenced old writer closes idempotently");

        let reader = HelixDB::open_reader(source())
            .await
            .expect("reader observes latest epoch");
        assert_eq!(reader.storage_writer_epoch().map(NonZeroU64::get), Some(21));
        let HelixStorage::Reader(raw_reader) = reader.storage() else {
            panic!("reader open returns reader storage")
        };
        assert_eq!(
            raw_reader.get(b"new-writer").await.unwrap().as_deref(),
            Some(b"committed".as_slice())
        );
        assert_eq!(raw_reader.get(b"old-writer").await.unwrap(), None);
        reader.close().await.expect("reader closes");
    }

    /// A writer that flushes its memtable before a handoff leaves the next
    /// writer only the WAL written after the flush and keeps every committed
    /// row. A reader cannot flush at all.
    #[tokio::test]
    async fn flushing_the_writer_memtable_moves_the_replay_point_past_its_rows() {
        let token = ProcessLocalDatabaseToken::new("facade-flush-writer-memtable").unwrap();
        let source = || HelixDbSource::InMemoryToken {
            token: token.clone(),
        };
        let old_writer = HelixDB::open_managed_writer_with_config(
            source(),
            DbConfig::new(),
            NonZeroU64::new(1).unwrap(),
            ManagedWriterOpenIntent::Bootstrap,
        )
        .await
        .expect("epoch 1 writer opens");
        let storage = old_writer.inner_db();
        for index in 0..3_u8 {
            let transaction = storage
                .begin(slatedb::IsolationLevel::Snapshot)
                .expect("writer begins");
            transaction
                .put([b'k', index], b"committed")
                .expect("writer stages");
            transaction.commit().await.expect("writer commits");
            old_writer
                .flush_writer()
                .await
                .expect("each commit gets a WAL");
        }
        let before = storage.manifest();
        assert!(before.l0().is_empty(), "the commits are only in the WAL");

        old_writer
            .flush_writer_memtable()
            .await
            .expect("an open writer flushes its memtable");
        let after = storage.manifest();
        assert!(
            after.replay_after_wal_id() >= before.replay_after_wal_id() + 3,
            "the replay point moves past the WAL of every commit: {} then {}",
            before.replay_after_wal_id(),
            after.replay_after_wal_id()
        );
        assert!(!after.l0().is_empty(), "the memtable became an L0 table");

        let new_writer = HelixDB::open_managed_writer_with_config(
            source(),
            DbConfig::new(),
            NonZeroU64::new(2).unwrap(),
            ManagedWriterOpenIntent::Failover,
        )
        .await
        .expect("epoch 2 writer fences the flushed writer");
        assert_eq!(
            new_writer.inner_db().manifest().replay_after_wal_id(),
            after.replay_after_wal_id(),
            "the new writer replays only the WAL written after the flush"
        );
        for index in 0..3_u8 {
            assert_eq!(
                new_writer
                    .inner_db()
                    .get([b'k', index])
                    .await
                    .unwrap()
                    .as_deref(),
                Some(b"committed".as_slice())
            );
        }

        new_writer.close().await.expect("epoch 2 writer closes");
        old_writer.close().await.expect("fenced writer closes");

        let reader = HelixDB::open_reader(source()).await.expect("reader opens");
        assert!(matches!(
            reader.flush_writer_memtable().await,
            Err(HelixDbError::WriterModeRequired { .. })
        ));
        reader.close().await.expect("reader closes");
    }

    #[tokio::test]
    async fn concurrent_managed_writer_epoch_claim_has_one_winner() {
        let token =
            ProcessLocalDatabaseToken::new("facade-managed-writer-concurrent-claim").unwrap();
        let source = || HelixDbSource::InMemoryToken {
            token: token.clone(),
        };
        let epoch = NonZeroU64::new(30).unwrap();

        let (left, right) = tokio::join!(
            HelixDB::open_managed_writer_with_config(
                source(),
                DbConfig::new(),
                epoch,
                ManagedWriterOpenIntent::Bootstrap,
            ),
            HelixDB::open_managed_writer_with_config(
                source(),
                DbConfig::new(),
                epoch,
                ManagedWriterOpenIntent::Bootstrap,
            ),
        );
        let (writer, error) = match (left, right) {
            (Ok(writer), Err(error)) | (Err(error), Ok(writer)) => (writer, error),
            (Ok(_), Ok(_)) => panic!("equal concurrent epochs cannot both open"),
            (Err(_), Err(_)) => panic!("one exact epoch claimant must win"),
        };
        let HelixDbError::Storage(error) = error else {
            panic!("losing equal claim must fail at the SlateDB fence boundary")
        };
        assert_eq!(
            error.kind(),
            slatedb::ErrorKind::Closed(slatedb::CloseReason::Fenced)
        );
        assert_eq!(writer.storage_writer_epoch().map(NonZeroU64::get), Some(30));
        writer.close().await.expect("winning writer closes");
    }

    /// The managed writer runs the equality-bitmap migration, whose failpoints
    /// other tests arm process-wide, so this contract runs in its own process.
    #[test]
    fn old_storage_reader_stays_available_until_managed_writer_migrates() {
        crate::test_isolation::in_own_process(|| {
            tokio::runtime::Builder::new_current_thread()
                .enable_all()
                .build()
                .expect("contract runtime builds")
                .block_on(old_storage_reader_contract());
        });
    }

    async fn old_storage_reader_contract() {
        let token =
            ProcessLocalDatabaseToken::new("facade-reader-before-writer-migration").unwrap();
        let source = || HelixDbSource::InMemoryToken {
            token: token.clone(),
        };
        let fixture = HelixDB::open(source()).await.expect("fixture writer opens");
        fixture
            .migration_parity_make_storage_v2_fixture()
            .await
            .expect("fixture becomes exact storage version two");
        fixture
            .migration_parity_inner_db()
            .unwrap()
            .delete(b"\xFFkv_migration_ready:index_storage_v4_cleanup")
            .await
            .expect("version four cleanup marker is removed");
        fixture.close().await.expect("fixture writer closes");

        let reader = HelixDB::open_reader(source())
            .await
            .expect("compatible old storage remains readable");
        assert_eq!(reader.mode(), HelixDbMode::ReadOnly);
        reader.close().await.expect("old-storage reader closes");

        let Err(error) = HelixDB::open_managed_writer_with_config(
            source(),
            DbConfig::new(),
            NonZeroU64::new(2).unwrap(),
            ManagedWriterOpenIntent::Failover,
        )
        .await
        else {
            panic!("recovery-only failover must not migrate old storage")
        };
        assert!(matches!(
            error,
            HelixDbError::WriterMigrationRequired {
                requirement: crate::error::WriterMigrationRequirement::StorageVersion {
                    found: 2,
                    target: 8,
                },
            }
        ));

        let authorization = ManagedMigrationAuthorization::new(
            "controlled-v2-to-v4",
            "v2",
            NonZeroU32::new(MANAGED_STORAGE_SCHEMA_VERSION).unwrap(),
        )
        .expect("valid controlled migration authorization");
        let writer = HelixDB::open_managed_writer_with_config(
            source(),
            DbConfig::new(),
            NonZeroU64::new(3).unwrap(),
            ManagedWriterOpenIntent::ControlledMigration(authorization),
        )
        .await
        .expect("authorized managed writer owns and completes migration");
        writer.close().await.expect("migrated writer closes");
        let reader = HelixDB::open_reader(source())
            .await
            .expect("reader reopens after migration");
        reader.close().await.expect("migrated reader closes");
    }

    #[tokio::test]
    async fn incomplete_tenant_envelope_rejects_production_and_test_reader_opens() {
        let token = ProcessLocalDatabaseToken::new("facade-incomplete-tenant-reader").unwrap();
        let source = || HelixDbSource::InMemoryToken {
            token: token.clone(),
        };
        let writer = HelixDB::open(source()).await.expect("fixture writer opens");
        writer
            .inner_db()
            .delete(b"\xFFkv_migration_ready:tenant_key_envelope_v1")
            .await
            .expect("tenant readiness marker is removed");
        writer
            .inner_db()
            .flush()
            .await
            .expect("incomplete migration state becomes reader-visible");
        writer.close().await.expect("fixture writer closes");

        for result in [
            HelixDB::open_reader(source()).await,
            HelixDB::open_reader_with_object_store_for_tests(
                token.database().to_string(),
                token.object_store(),
            )
            .await,
        ] {
            assert!(matches!(
                result,
                Err(HelixDbError::WriterMigrationRequired {
                    requirement: crate::error::WriterMigrationRequirement::IncompleteStorageSchema,
                })
            ));
        }
    }

    #[tokio::test]
    async fn reader_catalog_refresh_observes_remote_activation_and_drop_without_reopen() {
        let token = ProcessLocalDatabaseToken::new("facade-catalog-refresh").unwrap();
        let writer = HelixDB::open(HelixDbSource::InMemoryToken {
            token: token.clone(),
        })
        .await
        .expect("writer opens");
        writer
            .inner_db()
            .flush()
            .await
            .expect("bootstrap becomes reader-visible");
        let reader = HelixDB::open_reader(HelixDbSource::InMemoryToken {
            token: token.clone(),
        })
        .await
        .expect("reader opens before lifecycle changes");
        let scope = DataScope::LegacyUnscoped;
        let key = helix_planner::catalog::ScopedPropertyKey::try_new("User", "email")
            .expect("valid index key");
        let receipt = writer
            .enqueue_index_create(
                scope,
                &ir::IndexDdlCreateSpec::NodeEquality {
                    key: key.clone(),
                    uniqueness: helix_planner::catalog::IndexUniqueness::NonUnique,
                },
                ir::IndexCreateMode::ErrorIfExists,
            )
            .await
            .expect("create is enqueued");
        let index_lifecycle::IndexDdlReceipt::Accepted {
            operation_id: create_operation,
            ..
        } = receipt
        else {
            panic!("new CREATE must return an accepted receipt");
        };
        tokio::time::timeout(Duration::from_secs(10), async {
            loop {
                match writer
                    .get_index_operation(scope, create_operation)
                    .await
                    .expect("create status loads")
                {
                    index_lifecycle::IndexOperationStatus::Succeeded { .. } => break,
                    index_lifecycle::IndexOperationStatus::Blocked { .. }
                    | index_lifecycle::IndexOperationStatus::Aborted { .. } => {
                        panic!("empty secondary build must succeed")
                    }
                    index_lifecycle::IndexOperationStatus::Queued { .. }
                    | index_lifecycle::IndexOperationStatus::Running { .. } => {
                        tokio::time::sleep(Duration::from_millis(10)).await;
                    }
                }
            }
        })
        .await
        .expect("create worker converges");
        writer
            .inner_db()
            .flush()
            .await
            .expect("activation becomes reader-visible");
        tokio::time::timeout(Duration::from_secs(10), async {
            loop {
                match reader.refresh_runtime_catalog(scope).await {
                    Ok(())
                        if reader
                            .runtime_config_snapshot_loaded(scope)
                            .has_scoped_equality_index("User", "email") =>
                    {
                        break;
                    }
                    Ok(()) | Err(HelixDbError::RequestReadViewChanged) => {
                        tokio::time::sleep(Duration::from_millis(10)).await;
                    }
                    Err(error) => panic!("reader activation refresh failed: {error}"),
                }
            }
        })
        .await
        .expect("already-open reader observes activation");

        let receipt = writer
            .enqueue_index_drop(
                scope,
                &ir::IndexDdlDropSpec::NodeEquality {
                    key,
                    uniqueness: helix_planner::catalog::IndexUniqueness::NonUnique,
                },
            )
            .await
            .expect("drop is enqueued");
        let index_lifecycle::IndexDdlReceipt::Accepted {
            operation_id: drop_operation,
            ..
        } = receipt
        else {
            panic!("new DROP must return an accepted receipt");
        };
        tokio::time::timeout(Duration::from_secs(10), async {
            loop {
                match writer
                    .get_index_operation(scope, drop_operation)
                    .await
                    .expect("drop status loads")
                {
                    index_lifecycle::IndexOperationStatus::Succeeded { .. } => break,
                    index_lifecycle::IndexOperationStatus::Blocked { .. }
                    | index_lifecycle::IndexOperationStatus::Aborted { .. } => {
                        panic!("unleased empty secondary drop must succeed")
                    }
                    index_lifecycle::IndexOperationStatus::Queued { .. }
                    | index_lifecycle::IndexOperationStatus::Running { .. } => {
                        tokio::time::sleep(Duration::from_millis(10)).await;
                    }
                }
            }
        })
        .await
        .expect("drop worker converges");
        writer
            .inner_db()
            .flush()
            .await
            .expect("drop becomes reader-visible");
        tokio::time::timeout(Duration::from_secs(10), async {
            loop {
                match reader.refresh_runtime_catalog(scope).await {
                    Ok(())
                        if !reader
                            .runtime_config_snapshot_loaded(scope)
                            .has_scoped_equality_index("User", "email") =>
                    {
                        break;
                    }
                    Ok(()) | Err(HelixDbError::RequestReadViewChanged) => {
                        tokio::time::sleep(Duration::from_millis(10)).await;
                    }
                    Err(error) => panic!("reader drop refresh failed: {error}"),
                }
            }
        })
        .await
        .expect("already-open reader observes drop");

        reader.close().await.expect("reader closes");
        writer.close().await.expect("writer closes");
    }
    #[test]
    fn vector_runtime_owns_configured_simhasher_limits() {
        let settings = config::VectorMemorySettings::default().with_simhasher_cache(
            config::SimHasherCacheSettings::try_new(3 * 64 * core::mem::size_of::<f32>(), 2)
                .unwrap(),
        );
        let cache = VectorMemoryCache::new(
            settings,
            search::vector::VectorCacheVisibility::ExactSequence,
        );
        assert!(cache.simhasher_registry.validate_dimension(3).is_ok());
        assert!(cache.simhasher_registry.validate_dimension(4).is_err());
    }

    #[tokio::test]
    async fn public_vector_refresh_hydrates_the_canonical_active_generation() {
        use bytes::Bytes;
        use slatedb::IsolationLevel;

        use crate::encoding::v2::keys::indexes::vector::{VectorKey, VectorUpperVectorKey};
        use crate::encoding::v2::keys::ScopedKey;
        use crate::encoding::v2::keys::{DataKey, DataKeyKind};
        use crate::encoding::v2::values::encode_index_record;

        let db = HelixDB::open(HelixDbSource::InMemory {
            database: "facade-canonical-vector-hydration".to_string(),
        })
        .await
        .expect("writer opens");
        let refresh_task = db
            .inner
            .caches
            .vector_memory
            .refresh_task
            .lock()
            .await
            .take()
            .expect("writer owns the refresh task");
        refresh_task.stop().await;

        let scope = DataScope::LegacyUnscoped;
        let definition = ValidatedDynamicIndexDefinition::try_from(
            config::VectorIndexDefinition::new_node(
                "Document",
                "embedding",
                3,
                search::vector::VectorDistanceMetric::Euclidean,
            )
            .unwrap(),
        )
        .unwrap();
        let ValidatedDynamicIndexDefinition::Vector(vector) = &definition else {
            unreachable!("the fixture constructs a vector definition")
        };
        let descriptor = index_lifecycle::VectorGenerationDescriptor::for_definition(vector);
        let physical_index_id = index_lifecycle::VectorPhysicalIndexId::new(707).unwrap();
        let record = index_lifecycle::IndexRecordV2::building(
            index_lifecycle::IndexId::new(70).unwrap(),
            definition,
            index_lifecycle::IndexRevision::initial(),
            index_lifecycle::PhysicalGeneration::Vector {
                generation: index_lifecycle::IndexGenerationId::initial(),
                layout: index_lifecycle::VectorPhysicalLayout::Unpartitioned { physical_index_id },
                descriptor,
            },
            index_lifecycle::IndexOperationId::new_v4(),
        )
        .unwrap()
        .transition(index_lifecycle::IndexStateTransition::Activate)
        .unwrap();
        let active = index_lifecycle::ActiveIndexHandle::try_from_record(scope, &record).unwrap();
        let generation = search::vector::ValidatedVectorGenerationHandle::try_from_active_current(
            &active,
            physical_index_id,
        )
        .unwrap();
        let record_key = crate::encoding::v2::keys::ManagedIndexKey::Data {
            scope,
            kind: ScopedKey::index_record(record.identity().clone()),
        }
        .to_bytes();
        let vector_key = DataKey::Data {
            scope,
            kind: DataKeyKind::Vector(VectorKey::UpperVector(VectorUpperVectorKey::new(
                physical_index_id.get(),
                7,
            ))),
        }
        .to_bytes();
        let HelixStorage::Writer(writer) = db.storage() else {
            unreachable!("the fixture opens writer storage")
        };
        let transaction = writer.db().begin(IsolationLevel::Snapshot).unwrap();
        transaction
            .put(record_key, encode_index_record(&record))
            .unwrap();
        transaction
            .put(vector_key, Bytes::from_static(b"canonical"))
            .unwrap();
        transaction.commit().await.unwrap();

        db.refresh_vector_memory_cache().await.unwrap();

        let guard = db
            .vector_cache_registry()
            .resident_guard_for(&generation)
            .unwrap();
        assert_eq!(
            guard.store().get_upper_vector(7).as_deref(),
            Some(b"canonical".as_slice())
        );
        drop(guard);
        db.close().await.unwrap();
    }

    /// A planning load from older canonical rows never replaces a newer
    /// cached load, but still serves the request that made it.
    #[test]
    fn planning_publication_never_replaces_a_newer_observation() {
        let scope = tenant_scope("0000000000000000000000000F");
        let mut state = HelixRuntimeState::new(
            DataScope::LegacyUnscoped,
            index_lifecycle::LoadedV2ScopeCatalog::new(DataScope::LegacyUnscoped),
        );
        let catalog = || index_lifecycle::LoadedV2ScopeCatalog::new(scope);
        let newer = CatalogObservation::ReaderSequence(12);
        let older = CatalogObservation::ReaderSequence(10);

        let published = state.publish_planning_catalog(scope, catalog(), newer);
        let generation = state.generation(scope);
        let unpublished = state.publish_planning_catalog(scope, catalog(), older);
        assert!(!Arc::ptr_eq(&published, &unpublished));
        assert_eq!(
            state.generation(scope),
            generation,
            "the older load is not cached"
        );
        assert!(state.reusable_catalog(scope, newer).is_some());
        assert!(state.reusable_catalog(scope, older).is_none());

        state.publish_planning_catalog(scope, catalog(), newer);
        assert_eq!(
            state.generation(scope),
            generation.next(),
            "an equal observation replaces the cached load"
        );
        state.replace_catalog(scope, catalog(), CatalogObservation::Unverified);
        state.publish_planning_catalog(scope, catalog(), older);
        assert!(
            state.reusable_catalog(scope, older).is_some(),
            "an unverified load is never newer than a planning load"
        );
        assert!(!CatalogObservation::Unverified.supersedes(older));
        assert!(!older.supersedes(CatalogObservation::Unverified));
    }

    #[test]
    fn runtime_state_tracks_loaded_catalogs_per_scope() {
        let scope = tenant_scope("0000000000000000000000000A");
        let mut state = HelixRuntimeState::new(
            DataScope::LegacyUnscoped,
            index_lifecycle::LoadedV2ScopeCatalog::new(DataScope::LegacyUnscoped),
        );
        assert_eq!(
            state.generation(DataScope::LegacyUnscoped),
            CatalogGeneration::INITIAL
        );
        state.replace_catalog(
            scope,
            index_lifecycle::LoadedV2ScopeCatalog::new(scope),
            CatalogObservation::Unverified,
        );
        assert_eq!(state.generation(scope), CatalogGeneration::INITIAL);
        state.replace_catalog(
            scope,
            index_lifecycle::LoadedV2ScopeCatalog::new(scope),
            CatalogObservation::Unverified,
        );
        assert_eq!(state.generation(scope), CatalogGeneration::INITIAL.next());
        let _ = state.planner_snapshot(scope);
        assert_eq!(
            state.loaded_scopes(),
            vec![DataScope::LegacyUnscoped, scope]
        );
    }

    #[test]
    fn runtime_catalog_replacement_removes_stale_dynamic_rows() {
        let scope = DataScope::LegacyUnscoped;
        let definition = ValidatedDynamicIndexDefinition::try_from(
            config::SecondaryIndexDefinition::node_equality("User", "email")
                .expect("dynamic index is valid"),
        )
        .expect("dynamic definition validates");
        let building = index_lifecycle::IndexRecordV2::building(
            index_lifecycle::IndexId::initial(),
            definition.clone(),
            index_lifecycle::IndexRevision::initial(),
            index_lifecycle::PhysicalGeneration::Secondary {
                generation: index_lifecycle::IndexGenerationId::initial(),
            },
            index_lifecycle::IndexOperationId::new_v4(),
        )
        .expect("building record is valid");
        let active = building
            .transition(index_lifecycle::IndexStateTransition::Activate)
            .expect("building record activates");
        let mut loaded = index_lifecycle::LoadedV2ScopeCatalog::new(scope);
        loaded
            .insert_active(&active)
            .expect("active row enters initial catalog");
        let mut state = HelixRuntimeState::new(scope, loaded);

        assert!(state
            .catalog(scope)
            .has_scoped_equality_index("User", "email"));
        state.replace_catalog(
            scope,
            index_lifecycle::LoadedV2ScopeCatalog::new(scope),
            CatalogObservation::Unverified,
        );
        assert!(!state
            .catalog(scope)
            .has_scoped_equality_index("User", "email"));
    }

    #[tokio::test]
    async fn writer_facade_exposes_storage_cache_and_scoped_runtime_contracts() {
        let store: Arc<dyn ObjectStore> = Arc::new(InMemory::new());
        let db = HelixDB::open_with_object_store("facade-writer", Arc::clone(&store))
            .await
            .expect("writer opens");
        assert_eq!(db.mode(), HelixDbMode::Writer);
        assert_eq!(db.mode().as_str(), "writer");
        assert!(db.is_writer_mode());
        assert!(!db.is_reader_mode());
        assert_eq!(db.path(), "facade-writer");
        assert!(Arc::ptr_eq(db.object_store(), &store));
        let _ = db.config();
        let _ = db.index_catalog_snapshot();
        let _ = db.planner_context(ParamBindings::default());
        let scope = tenant_scope("0000000000000000000000000A");
        let _ = db
            .planner_context_scoped(ParamBindings::default(), scope)
            .await
            .expect("scoped planner context");
        assert_eq!(
            db.runtime_config_snapshot_loaded(scope)
                .vector_indexes()
                .count(),
            0
        );
        let _ = db.runtime_catalog_snapshot();
        let _ = db
            .runtime_catalog_snapshot_scoped(scope)
            .await
            .expect("scoped catalog");

        let HelixStorage::Writer(writer) = db.storage() else {
            panic!("writer handle expected");
        };
        let _ = writer.db();
        let first_node = writer.node_ids().allocate().await.expect("node id");
        let first_edge = writer.edge_ids().allocate().await.expect("edge id");
        assert_eq!(first_node, 0);
        assert_eq!(first_edge, 0);
        assert_eq!(
            db.inner_db().as_ref() as *const Db,
            writer.db() as *const Db
        );
        db.refresh_vector_memory_cache()
            .await
            .expect("empty vector refresh");

        let request = QueryRequest::read(
            read_batch()
                .var_as("nodes", g().n_with_label("Missing").count())
                .returning(["nodes"]),
        );
        assert_eq!(
            db.query(request.clone()).await.expect("query").get("nodes"),
            Some(&serde_json::json!(0))
        );
        assert_eq!(
            db.query_scoped(request, scope)
                .await
                .expect("scoped query")
                .get("nodes"),
            Some(&serde_json::json!(0))
        );
        assert!(db.query_json(b"not-json").await.is_err());
        db.close().await.expect("writer closes");
    }

    #[tokio::test]
    async fn open_with_config_applies_lease_size_to_both_id_allocators() {
        let config = DbConfig::new()
            .try_with_id_lease_size(7)
            .expect("nonzero lease size is valid")
            .with_id_lease_refill_threshold(3);
        let db = HelixDB::open_with_config(
            HelixDbSource::InMemory {
                database: "configured-id-lease-size".to_string(),
            },
            config,
        )
        .await
        .expect("writer opens with custom ID leasing");
        let HelixStorage::Writer(writer) = db.storage() else {
            panic!("writer handle expected")
        };

        assert_eq!(writer.node_ids().allocate().await.unwrap(), 0);
        assert_eq!(writer.edge_ids().allocate().await.unwrap(), 0);
        assert_eq!(writer.node_ids().remaining_in_lease(), 6);
        assert_eq!(writer.edge_ids().remaining_in_lease(), 6);

        db.close().await.expect("writer closes");
    }

    #[tokio::test]
    async fn concurrent_close_joins_one_writer_worker_and_is_idempotent() {
        let db = Arc::new(
            HelixDB::open(HelixDbSource::InMemory {
                database: "concurrent-close-worker".to_string(),
            })
            .await
            .expect("writer opens"),
        );
        assert!(db.inner.index_worker.lock().await.is_some());

        let (first, second, third) = tokio::join!(db.close(), db.close(), db.close());
        first.expect("first close succeeds");
        second.expect("concurrent close succeeds");
        third.expect("concurrent close succeeds");
        db.close().await.expect("later close remains idempotent");

        assert!(db.inner.index_worker.lock().await.is_none());
        assert!(matches!(
            *db.inner.close_state.lock().await,
            CloseState::Closed
        ));
    }

    #[tokio::test]
    async fn disabled_secondary_public_steps_survive_concurrency_close_and_reopen() {
        let token = ProcessLocalDatabaseToken::new("disabled-secondary-public-steps").unwrap();
        let disabled_config = || {
            DbConfig::new().with_secondary_index_lifecycle_tuning(
                config::SecondaryIndexLifecycleTuning::default()
                    .with_worker_mode(config::SecondaryIndexLifecycleWorkerMode::Disabled),
            )
        };
        let db = HelixDB::open_with_config(
            HelixDbSource::InMemoryToken {
                token: token.clone(),
            },
            disabled_config(),
        )
        .await
        .expect("Disabled-mode writer opens");
        assert!(!db
            .process_secondary_index_lifecycle_once()
            .await
            .expect("empty queue scan succeeds"));

        let scope = DataScope::LegacyUnscoped;
        let key = helix_planner::catalog::ScopedPropertyKey::try_new("User", "email")
            .expect("valid secondary key");
        let receipt = db
            .enqueue_index_create(
                scope,
                &ir::IndexDdlCreateSpec::NodeEquality {
                    key: key.clone(),
                    uniqueness: helix_planner::catalog::IndexUniqueness::NonUnique,
                },
                ir::IndexCreateMode::ErrorIfExists,
            )
            .await
            .expect("CREATE is durably accepted");
        let index_lifecycle::IndexDdlReceipt::Accepted { operation_id, .. } = receipt else {
            panic!("fresh CREATE must enqueue");
        };

        let (first, second) = tokio::join!(
            db.process_secondary_index_lifecycle_once(),
            db.process_secondary_index_lifecycle_once()
        );
        assert!(first.expect("first serialized step succeeds"));
        assert!(second.expect("second serialized step succeeds"));
        db.close().await.expect("partially built writer closes");

        let reopened = HelixDB::open_with_config(
            HelixDbSource::InMemoryToken {
                token: token.clone(),
            },
            disabled_config(),
        )
        .await
        .expect("queued build reopens");
        for _ in 0..16 {
            match reopened
                .get_index_operation(scope, operation_id)
                .await
                .expect("CREATE status remains readable")
            {
                index_lifecycle::IndexOperationStatus::Succeeded { .. } => break,
                index_lifecycle::IndexOperationStatus::Blocked { .. }
                | index_lifecycle::IndexOperationStatus::Aborted { .. } => {
                    panic!("empty CREATE must succeed")
                }
                index_lifecycle::IndexOperationStatus::Queued { .. }
                | index_lifecycle::IndexOperationStatus::Running { .. } => {
                    assert!(reopened
                        .process_secondary_index_lifecycle_once()
                        .await
                        .expect("reopened CREATE step succeeds"));
                }
            }
        }
        assert!(matches!(
            reopened
                .get_index_operation(scope, operation_id)
                .await
                .expect("terminal CREATE reads"),
            index_lifecycle::IndexOperationStatus::Succeeded { .. }
        ));

        let receipt = reopened
            .enqueue_index_drop(
                scope,
                &ir::IndexDdlDropSpec::NodeEquality {
                    key,
                    uniqueness: helix_planner::catalog::IndexUniqueness::NonUnique,
                },
            )
            .await
            .expect("DROP is durably accepted");
        let index_lifecycle::IndexDdlReceipt::Accepted { operation_id, .. } = receipt else {
            panic!("fresh DROP must enqueue");
        };
        for _ in 0..16 {
            match reopened
                .get_index_operation(scope, operation_id)
                .await
                .expect("DROP status remains readable")
            {
                index_lifecycle::IndexOperationStatus::Succeeded { .. } => break,
                index_lifecycle::IndexOperationStatus::Blocked { .. }
                | index_lifecycle::IndexOperationStatus::Aborted { .. } => {
                    panic!("empty DROP must succeed")
                }
                index_lifecycle::IndexOperationStatus::Queued { .. }
                | index_lifecycle::IndexOperationStatus::Running { .. } => {
                    assert!(reopened
                        .process_secondary_index_lifecycle_once()
                        .await
                        .expect("DROP step succeeds"));
                }
            }
        }
        assert!(matches!(
            reopened
                .get_index_operation(scope, operation_id)
                .await
                .expect("terminal DROP reads"),
            index_lifecycle::IndexOperationStatus::Succeeded { .. }
        ));
        assert!(!reopened
            .process_secondary_index_lifecycle_once()
            .await
            .expect("drained queue scan succeeds"));
        reopened.close().await.expect("reopened writer closes");

        let reader = HelixDB::open_reader(HelixDbSource::InMemoryToken { token })
            .await
            .expect("reader opens");
        assert!(matches!(
            reader.process_secondary_index_lifecycle_once().await,
            Err(HelixDbError::WriterModeRequired { .. })
        ));
        reader.close().await.expect("reader closes");

        let enabled = HelixDB::open(HelixDbSource::InMemory {
            database: "enabled-secondary-public-step-rejection".to_string(),
        })
        .await
        .expect("Enabled-mode writer opens");
        assert!(matches!(
            enabled.process_secondary_index_lifecycle_once().await,
            Err(HelixDbError::SecondaryLifecycleSteppingRequiresDisabledMode)
        ));
        enabled.close().await.expect("Enabled-mode writer closes");
    }

    /// The worker ends each claim slice by uploading its steps, so a build
    /// whose WAL upload is held stops within about one slice instead of
    /// running ahead of durability for as long as the upload stays held.
    #[tokio::test(flavor = "multi_thread", worker_threads = 4)]
    async fn a_build_runs_at_most_one_slice_ahead_of_its_upload() {
        let scope = DataScope::LegacyUnscoped;
        let store = Arc::new(GatedWalStore::new());
        // One entity per step keeps the build running for many slices.
        let config = DbConfig::new().with_secondary_index_lifecycle_tuning(
            config::SecondaryIndexLifecycleTuning::default().with_batch_rows(
                config::SecondaryIndexLifecycleBatchRows::new(1).expect("one row is positive"),
            ),
        );
        let db = HelixDB::open_with_object_store_and_config(
            "build-bounded-by-its-upload",
            Arc::clone(&store) as Arc<dyn ObjectStore>,
            config,
        )
        .await
        .expect("writer opens");
        db.cypher(cypher::Request::new(
            "UNWIND range(0, 49999) AS rank CREATE (:User {rank: rank})",
        ))
        .await
        .expect("users load");
        let created = db
            .query(QueryRequest::write(
                write_batch()
                    .var_as(
                        "index",
                        g().create_index_if_not_exists(helix_ast::index::IndexSpec::node_equality(
                            "User", "rank",
                        )),
                    )
                    .returning(["index"]),
            ))
            .await
            .expect("the build enqueues");
        let operation_id = index_lifecycle::IndexOperationId::new(
            uuid::Uuid::parse_str(
                created["index"]["operation_id"]
                    .as_str()
                    .expect("the receipt names its operation"),
            )
            .expect("operation ids are uuids"),
        )
        .expect("operation ids are not nil");
        let entities = || async {
            db.get_index_operation(scope, operation_id)
                .await
                .expect("status reads")
                .common()
                .progress
                .entities
        };
        tokio::time::timeout(std::time::Duration::from_secs(30), async {
            while entities().await == 0 {
                tokio::time::sleep(std::time::Duration::from_millis(5)).await;
            }
        })
        .await
        .expect("the build runs its steps");

        store.uploads.send_replace(WalUploads::Held);
        // A slice is one second; by then the task waits for its upload.
        tokio::time::sleep(std::time::Duration::from_secs(2)).await;
        let stalled = entities().await;
        tokio::time::sleep(std::time::Duration::from_secs(2)).await;
        assert_eq!(
            entities().await,
            stalled,
            "the build stops while its upload is held"
        );
        assert!(
            stalled < 50_000,
            "the build must still be scanning when it stops"
        );
        store.uploads.send_replace(WalUploads::Open);
        tokio::time::timeout(std::time::Duration::from_secs(30), async {
            while entities().await == stalled {
                tokio::time::sleep(std::time::Duration::from_millis(5)).await;
            }
        })
        .await
        .expect("the build continues once its upload lands");
        db.close().await.expect("writer closes");
    }

    /// A running build's retained steps rewrite its operation back to back,
    /// with no claim transaction or WAL wait between them, so an abort or a
    /// DROP that read the operation often loses the serializable conflict to
    /// the next step. Both retry against the new state and land.
    #[tokio::test(flavor = "multi_thread", worker_threads = 4)]
    async fn abort_and_drop_land_between_retained_build_steps() {
        const TRIALS: usize = 8;
        let scope = DataScope::LegacyUnscoped;
        let spec = helix_ast::index::IndexSpec::node_equality("User", "rank");
        // One entity per step keeps the build's steps short and back to back.
        let config = DbConfig::new().with_secondary_index_lifecycle_tuning(
            config::SecondaryIndexLifecycleTuning::default().with_batch_rows(
                config::SecondaryIndexLifecycleBatchRows::new(1).expect("one row is positive"),
            ),
        );
        for trial in 0..TRIALS {
            let db = HelixDB::open_with_config(
                HelixDbSource::InMemory {
                    database: format!("ddl-between-retained-steps-{trial}"),
                },
                config.clone(),
            )
            .await
            .expect("writer opens");
            db.cypher(cypher::Request::new(
                "UNWIND range(0, 1999) AS rank CREATE (:User {rank: rank})",
            ))
            .await
            .expect("users load");
            let created = db
                .query(QueryRequest::write(
                    write_batch()
                        .var_as("index", g().create_index_if_not_exists(spec.clone()))
                        .returning(["index"]),
                ))
                .await
                .expect("the build enqueues");
            let operation_id = index_lifecycle::IndexOperationId::new(
                uuid::Uuid::parse_str(
                    created["index"]["operation_id"]
                        .as_str()
                        .expect("the receipt names its operation"),
                )
                .expect("operation ids are uuids"),
            )
            .expect("operation ids are not nil");
            tokio::time::timeout(std::time::Duration::from_secs(30), async {
                loop {
                    let status = db
                        .get_index_operation(scope, operation_id)
                        .await
                        .expect("status reads");
                    if matches!(
                        status,
                        index_lifecycle::IndexOperationStatus::Running { .. }
                    ) && status.common().progress.entities > 0
                    {
                        break;
                    }
                    tokio::task::yield_now().await;
                }
            })
            .await
            .expect("the build runs its steps");
            if trial % 2 == 0 {
                db.abort_index_operation(scope, operation_id)
                    .await
                    .expect("the abort lands between steps");
            } else {
                db.query(QueryRequest::write(
                    write_batch()
                        .var_as("dropped", g().drop_index(spec.clone()))
                        .returning(["dropped"]),
                ))
                .await
                .expect("the DROP lands between steps");
            }
            db.close().await.expect("writer closes");
        }
    }

    #[tokio::test]
    async fn lifecycle_control_facade_and_dsl_use_the_exact_request_scope() {
        use crate::encoding::v2::keys::{DataKey, DataKeyKind, NodePropertyKey};

        // Compare request scopes and exact checkpoints without a worker advancing them.
        let db = HelixDB::open_with_config(
            HelixDbSource::InMemory {
                database: "lifecycle-control-facade".to_string(),
            },
            manual_secondary_lifecycle_config(),
        )
        .await
        .expect("writer opens");
        let scope = DataScope::LegacyUnscoped;
        let definition = ValidatedDynamicIndexDefinition::try_from(
            config::SecondaryIndexDefinition::node_equality("User", "email")
                .expect("secondary definition"),
        )
        .expect("validated secondary definition");
        let cursor = index_lifecycle::IndexCursor::try_new(
            DataKey::Data {
                scope,
                kind: DataKeyKind::NodeProperty(NodePropertyKey::new(42)),
            }
            .to_bytes(),
        )
        .expect("typed source cursor");
        let HelixStorage::Writer(writer) = db.storage() else {
            panic!("writer handle expected");
        };
        let receipt = index_lifecycle::lifecycle::create_index_operation(
            writer.db(),
            scope,
            definition,
            ir::IndexCreateMode::ErrorIfExists,
            index_lifecycle::lifecycle::InitialBuildProgress::secondary(cursor),
        )
        .await
        .expect("build operation is accepted");
        let index_lifecycle::IndexDdlReceipt::Accepted { operation_id, .. } = receipt else {
            panic!("new operation must return accepted receipt");
        };
        let operation_id_string = operation_id.as_uuid().to_string();

        assert!(matches!(
            db.get_index_operation(scope, operation_id)
                .await
                .expect("direct status lookup"),
            index_lifecycle::IndexOperationStatus::Queued { .. }
        ));
        let get_request = QueryRequest::read(
            read_batch()
                .var_as(
                    "status",
                    g().get_index_operation(operation_id_string.clone()),
                )
                .returning(["status"]),
        );
        let get_result = db.query(get_request).await.expect("DSL status lookup");
        assert_eq!(get_result["status"]["status"], "queued");
        assert_eq!(get_result["status"]["operation_id"], operation_id_string);

        let abort_request = QueryRequest::write(
            write_batch()
                .var_as(
                    "status",
                    g().abort_index_operation(operation_id_string.clone()),
                )
                .returning(["status"]),
        );
        let abort_result = db.query(abort_request).await.expect("DSL abort");
        assert_eq!(abort_result["status"]["status"], "queued");
        assert_eq!(abort_result["status"]["stage"], "aborting_delete_entries");

        let retry_request = QueryRequest::write(
            write_batch()
                .var_as(
                    "status",
                    g().retry_index_operation(operation_id_string.clone()),
                )
                .returning(["status"]),
        );
        let retry_result = db
            .query(retry_request)
            .await
            .expect("DSL retry convergence");
        assert_eq!(retry_result, abort_result);

        let wrong_scope = tenant_scope("0000000000000000000000000A");
        assert!(matches!(
            db.get_index_operation(wrong_scope, operation_id).await,
            Err(HelixDbError::IndexOperationNotFound { .. })
        ));
        assert!(matches!(
            db.retry_index_operation(wrong_scope, operation_id).await,
            Err(HelixDbError::IndexOperationNotFound { .. })
        ));
        assert!(matches!(
            db.abort_index_operation(wrong_scope, operation_id).await,
            Err(HelixDbError::IndexOperationNotFound { .. })
        ));
        db.close().await.expect("writer closes");
    }

    #[tokio::test]
    async fn disk_source_reopens_as_reader() {
        use crate::encoding::v2::keys::{DataKey, DataKeyKind, NodePropertyKey};

        let root = tempfile::tempdir().expect("disk root");
        let database = "facade-disk".to_string();
        let writer = HelixDB::open(HelixDbSource::Disk {
            root: root.path().to_path_buf(),
            database: database.clone(),
        })
        .await
        .expect("disk writer opens");
        let scope = DataScope::LegacyUnscoped;
        let definition = ValidatedDynamicIndexDefinition::try_from(
            config::SecondaryIndexDefinition::node_equality("User", "email")
                .expect("secondary definition"),
        )
        .expect("validated secondary definition");
        let cursor = index_lifecycle::IndexCursor::try_new(
            DataKey::Data {
                scope,
                kind: DataKeyKind::NodeProperty(NodePropertyKey::new(42)),
            }
            .to_bytes(),
        )
        .expect("typed source cursor");
        let HelixStorage::Writer(storage) = writer.storage() else {
            panic!("writer handle expected");
        };
        let receipt = index_lifecycle::lifecycle::create_index_operation(
            storage.db(),
            scope,
            definition,
            ir::IndexCreateMode::ErrorIfExists,
            index_lifecycle::lifecycle::InitialBuildProgress::secondary(cursor),
        )
        .await
        .expect("reader fixture operation is accepted");
        let index_lifecycle::IndexDdlReceipt::Accepted { operation_id, .. } = receipt else {
            panic!("new operation must return accepted receipt");
        };
        writer.close().await.expect("disk writer closes");

        let reader = HelixDB::open_reader(HelixDbSource::Disk {
            root: root.path().to_path_buf(),
            database,
        })
        .await
        .expect("disk reader opens");
        assert_eq!(reader.mode(), HelixDbMode::ReadOnly);
        assert_eq!(reader.mode().as_str(), "reader");
        assert!(reader.is_reader_mode());
        assert!(!reader.is_writer_mode());
        assert_eq!(
            reader.index_runtime_readiness(),
            IndexRuntimeReadiness::Ready
        );
        let HelixStorage::Reader(_) = reader.storage() else {
            panic!("reader handle expected");
        };
        assert!(matches!(
            reader
                .get_index_operation(scope, operation_id)
                .await
                .expect("reader can point-read lifecycle status"),
            index_lifecycle::IndexOperationStatus::Queued { .. }
        ));
        assert!(matches!(
            reader.retry_index_operation(scope, operation_id).await,
            Err(HelixDbError::WriterModeRequired { .. })
        ));
        assert!(matches!(
            reader.abort_index_operation(scope, operation_id).await,
            Err(HelixDbError::WriterModeRequired { .. })
        ));
        reader
            .refresh_vector_memory_cache()
            .await
            .expect("reader vector refresh");
        reader.close().await.expect("reader closes");
    }

    #[tokio::test]
    async fn disk_and_shared_object_store_run_core_index_lifecycles_without_dependencies() {
        async fn exercise(db: HelixDB) {
            assert_eq!(db.index_runtime_readiness(), IndexRuntimeReadiness::Ready);
            let definitions = [
                ValidatedDynamicIndexDefinition::try_from(
                    config::SecondaryIndexDefinition::node_equality("CoreIndex", "value")
                        .expect("core secondary definition validates"),
                )
                .expect("core secondary definition converts"),
                ValidatedDynamicIndexDefinition::try_from(
                    config::VectorIndexDefinition::new_node(
                        "CoreVector",
                        "value",
                        3,
                        search::vector::VectorDistanceMetric::Cosine,
                    )
                    .expect("core vector definition validates"),
                )
                .expect("core vector definition converts"),
                ValidatedDynamicIndexDefinition::try_from(
                    config::TextIndexDefinition::new_node("CoreText", "value")
                        .expect("core text definition validates"),
                )
                .expect("core text definition converts"),
            ];
            for definition in definitions {
                db.install_index_for_tests(definition.clone())
                    .await
                    .expect("core index activates without runtime dependencies");
                let before = index_lifecycle::repository::load_index_record(
                    db.inner_db().as_ref(),
                    DataScope::LegacyUnscoped,
                    &definition.identity(),
                )
                .await
                .expect("active core index decodes")
                .expect("active core index exists");
                let receipt = index_lifecycle::lifecycle::drop_index_operation(
                    db.inner_db().as_ref(),
                    DataScope::LegacyUnscoped,
                    &definition,
                )
                .await
                .expect("core index DROP enqueues without runtime dependencies");
                let index_lifecycle::IndexDdlReceipt::Accepted { operation_id, .. } = receipt
                else {
                    panic!("first core index DROP must be accepted");
                };
                db.wake_index_worker().await;
                tokio::time::timeout(Duration::from_secs(30), async {
                    loop {
                        match db
                            .get_index_operation(DataScope::LegacyUnscoped, operation_id)
                            .await
                            .expect("core index DROP status loads")
                        {
                            index_lifecycle::IndexOperationStatus::Succeeded { .. } => break,
                            index_lifecycle::IndexOperationStatus::Blocked { .. }
                            | index_lifecycle::IndexOperationStatus::Aborted { .. } => {
                                panic!("core index DROP must succeed")
                            }
                            index_lifecycle::IndexOperationStatus::Queued { .. }
                            | index_lifecycle::IndexOperationStatus::Running { .. } => {
                                tokio::task::yield_now().await;
                            }
                        }
                    }
                })
                .await
                .expect("core index DROP converges");
                db.install_index_for_tests(definition.clone())
                    .await
                    .expect("core index recreates without runtime dependencies");
                let recreated = index_lifecycle::repository::load_index_record(
                    db.inner_db().as_ref(),
                    DataScope::LegacyUnscoped,
                    &definition.identity(),
                )
                .await
                .expect("recreated core index decodes")
                .expect("recreated core index exists");
                assert_eq!(
                    recreated.state().generation().get(),
                    before.state().generation().get() + 1
                );
            }
            db.close().await.expect("core lifecycle database closes");
        }

        let disk_root = tempfile::tempdir().expect("core lifecycle disk root");
        exercise(
            HelixDB::open(HelixDbSource::Disk {
                root: disk_root.path().to_path_buf(),
                database: "core-index-lifecycle-disk".to_string(),
            })
            .await
            .expect("disk database opens without runtime dependencies"),
        )
        .await;
        exercise(
            HelixDB::open_with_object_store(
                "core-index-lifecycle-object-store",
                Arc::new(InMemory::new()),
            )
            .await
            .expect("shared object-store database opens without runtime dependencies"),
        )
        .await;
    }

    #[tokio::test]
    async fn query_json_scoped_isolates_requests_by_data_scope() {
        let db = HelixDB::open(HelixDbSource::InMemory {
            database: "query-json-scoped-isolation".to_string(),
        })
        .await
        .expect("db opens");
        let scope_a = tenant_scope("0000000000000000000000000A");
        let scope_b = tenant_scope("0000000000000000000000000B");
        let write = QueryRequest::write(
            write_batch()
                .var_as(
                    "created",
                    g().add_n("User", vec![("name", PropertyInput::from("Ada"))])
                        .count(),
                )
                .returning(["created"]),
        )
        .to_json_bytes()
        .expect("write request should serialize");
        let read = QueryRequest::read(
            read_batch()
                .var_as("users", g().n_with_label("User").count())
                .returning(["users"]),
        )
        .to_json_bytes()
        .expect("read request should serialize");

        db.query_json_scoped(&write, scope_a)
            .await
            .expect("tenant a write succeeds");
        db.query_json_scoped(&write, scope_b)
            .await
            .expect("tenant b write succeeds");
        db.query_json_scoped(&write, scope_b)
            .await
            .expect("tenant b second write succeeds");

        let tenant_a_json: serde_json::Value = simd_json::from_reader(
            &db.query_json_scoped(&read, scope_a)
                .await
                .expect("tenant a read succeeds")[..],
        )
        .expect("tenant a response decodes");
        let tenant_b_json: serde_json::Value = simd_json::from_reader(
            &db.query_json_scoped(&read, scope_b)
                .await
                .expect("tenant b read succeeds")[..],
        )
        .expect("tenant b response decodes");
        let legacy_json: serde_json::Value =
            simd_json::from_reader(&db.query_json(&read).await.expect("legacy read succeeds")[..])
                .expect("legacy response decodes");

        assert_eq!(tenant_a_json.get("users"), Some(&serde_json::json!(1)));
        assert_eq!(tenant_b_json.get("users"), Some(&serde_json::json!(2)));
        assert_eq!(legacy_json.get("users"), Some(&serde_json::json!(0)));
    }

    async fn wait_for_index_operation(
        db: &HelixDB,
        scope: DataScope,
        operation_id: index_lifecycle::IndexOperationId,
    ) {
        tokio::time::timeout(Duration::from_secs(10), async {
            loop {
                match db
                    .get_index_operation(scope, operation_id)
                    .await
                    .expect("operation status loads")
                {
                    index_lifecycle::IndexOperationStatus::Succeeded { .. } => break,
                    index_lifecycle::IndexOperationStatus::Blocked { .. }
                    | index_lifecycle::IndexOperationStatus::Aborted { .. } => {
                        panic!("index operation must succeed")
                    }
                    index_lifecycle::IndexOperationStatus::Queued { .. }
                    | index_lifecycle::IndexOperationStatus::Running { .. } => {
                        tokio::time::sleep(Duration::from_millis(10)).await;
                    }
                }
            }
        })
        .await
        .expect("index operation converges");
    }

    fn accepted_operation(
        receipt: index_lifecycle::IndexDdlReceipt,
    ) -> index_lifecycle::IndexOperationId {
        let index_lifecycle::IndexDdlReceipt::Accepted { operation_id, .. } = receipt else {
            panic!("new DDL must return an accepted receipt");
        };
        operation_id
    }

    fn plans_user_email_index(prepared: &PreparedPlannerContext) -> bool {
        prepared
            .proof
            .catalog
            .runtime()
            .has_scoped_equality_index("User", "email")
    }

    /// Planning reloads canonical records only once its scope's catalog
    /// version moves, and never trusts a load made outside planning authority.
    #[tokio::test]
    async fn writer_planning_reuses_its_catalog_until_the_scope_version_moves() {
        let db = HelixDB::open(HelixDbSource::InMemory {
            database: "planning-catalog-reuse".to_string(),
        })
        .await
        .expect("writer opens");
        db.wait_for_startup_cache_warm().await;
        let scope = tenant_scope("0000000000000000000000000B");
        let plan = || db.planner_context_scoped_prepared(ParamBindings::default(), scope);

        drop(plan().await.expect("first planning loads the scope"));
        let loaded = db.runtime_catalog_generation_for_tests(scope);
        for _ in 0..3 {
            drop(plan().await.expect("planning reuses the cached catalog"));
        }
        assert_eq!(
            db.runtime_catalog_generation_for_tests(scope),
            loaded,
            "an unchanged version reuses the cached load"
        );

        drop(
            db.inner
                .index_scope_gates
                .catalog_change_permit(DataScope::LegacyUnscoped)
                .await,
        );
        drop(plan().await.expect("planning after another scope's change"));
        assert_eq!(
            db.runtime_catalog_generation_for_tests(scope),
            loaded,
            "another scope's catalog change never invalidates this scope"
        );

        drop(
            db.inner
                .index_scope_gates
                .catalog_change_permit(scope)
                .await,
        );
        drop(
            plan()
                .await
                .expect("planning after a catalog change reloads"),
        );
        drop(plan().await.expect("planning reuses that reload"));
        assert_eq!(db.runtime_catalog_generation_for_tests(scope), loaded + 1);

        drop(db.inner.index_scope_gates.lifecycle_permit(scope).await);
        drop(
            plan()
                .await
                .expect("planning after a lifecycle step reloads"),
        );
        assert_eq!(db.runtime_catalog_generation_for_tests(scope), loaded + 2);

        db.refresh_runtime_catalog(scope)
            .await
            .expect("explicit refresh succeeds");
        drop(
            plan()
                .await
                .expect("planning after an explicit refresh reloads"),
        );
        assert_eq!(
            db.runtime_catalog_generation_for_tests(scope),
            loaded + 4,
            "an explicit refresh is never reused by planning"
        );
        db.close().await.expect("writer closes");
    }

    /// Activation and DROP both invalidate a cached catalog: an activated
    /// index plans at once, and a dropped one stops planning as soon as the
    /// drop is accepted, before its cleanup finishes.
    #[tokio::test]
    async fn cached_planning_catalog_follows_activation_and_drop() {
        let db = HelixDB::open(HelixDbSource::InMemory {
            database: "planning-catalog-lifecycle".to_string(),
        })
        .await
        .expect("writer opens");
        db.wait_for_startup_cache_warm().await;
        let scope = DataScope::LegacyUnscoped;
        let key = helix_planner::catalog::ScopedPropertyKey::try_new("User", "email")
            .expect("valid index key");
        let plan = || db.planner_context_scoped_prepared(ParamBindings::default(), scope);
        assert!(!plans_user_email_index(
            &plan().await.expect("planning before create")
        ));
        assert!(!plans_user_email_index(
            &plan().await.expect("cached planning before create")
        ));

        let create = accepted_operation(
            db.enqueue_index_create(
                scope,
                &ir::IndexDdlCreateSpec::NodeEquality {
                    key: key.clone(),
                    uniqueness: helix_planner::catalog::IndexUniqueness::NonUnique,
                },
                ir::IndexCreateMode::ErrorIfExists,
            )
            .await
            .expect("create is enqueued"),
        );
        wait_for_index_operation(&db, scope, create).await;
        assert!(
            plans_user_email_index(&plan().await.expect("planning after activation")),
            "activation invalidates the cached catalog"
        );
        assert!(plans_user_email_index(
            &plan().await.expect("cached planning after activation")
        ));

        let drop_operation = accepted_operation(
            db.enqueue_index_drop(
                scope,
                &ir::IndexDdlDropSpec::NodeEquality {
                    key,
                    uniqueness: helix_planner::catalog::IndexUniqueness::NonUnique,
                },
            )
            .await
            .expect("drop is enqueued"),
        );
        assert!(
            !plans_user_email_index(&plan().await.expect("planning after drop acceptance")),
            "an accepted drop is never planned from a cached catalog"
        );
        wait_for_index_operation(&db, scope, drop_operation).await;
        assert!(!plans_user_email_index(
            &plan().await.expect("planning after drop cleanup")
        ));
        db.close().await.expect("writer closes");
    }

    async fn open_with_user_email_index(database: &str) -> Arc<HelixDB> {
        let db = Arc::new(
            HelixDB::open(HelixDbSource::InMemory {
                database: database.to_string(),
            })
            .await
            .expect("writer opens"),
        );
        db.wait_for_startup_cache_warm().await;
        let create = accepted_operation(
            db.enqueue_index_create(
                DataScope::LegacyUnscoped,
                &ir::IndexDdlCreateSpec::NodeEquality {
                    key: helix_planner::catalog::ScopedPropertyKey::try_new("User", "email")
                        .expect("valid index key"),
                    uniqueness: helix_planner::catalog::IndexUniqueness::NonUnique,
                },
                ir::IndexCreateMode::ErrorIfExists,
            )
            .await
            .expect("create is enqueued"),
        );
        wait_for_index_operation(&db, DataScope::LegacyUnscoped, create).await;
        db
    }

    fn user_email_drop() -> ir::IndexDdlDropSpec {
        ir::IndexDdlDropSpec::NodeEquality {
            key: helix_planner::catalog::ScopedPropertyKey::try_new("User", "email")
                .expect("valid index key"),
            uniqueness: helix_planner::catalog::IndexUniqueness::NonUnique,
        }
    }

    async fn close_shared(db: Arc<HelixDB>) {
        Arc::try_unwrap(db)
            .unwrap_or_else(|_| panic!("test owns the only database handle"))
            .close()
            .await
            .expect("writer closes");
    }

    /// A DROP cancelled while it still waits for its exclusive permit, here
    /// queued behind planning, drops nothing.
    #[tokio::test]
    async fn drop_cancelled_while_queued_drops_nothing() {
        let db = open_with_user_email_index("planning-catalog-queued-drop").await;
        let scope = DataScope::LegacyUnscoped;
        let planning = db.inner.index_scope_gates.catalog_permit(scope).await;
        let caller = {
            let db = Arc::clone(&db);
            tokio::spawn(async move { db.enqueue_index_drop(scope, &user_email_drop()).await })
        };
        tokio::time::timeout(Duration::from_secs(10), async {
            while db.inner.index_scope_gates.catalog_permit_holders(scope) < 2 {
                tokio::task::yield_now().await;
            }
        })
        .await
        .expect("the drop queues behind the planning permit");
        caller.abort();
        assert!(caller
            .await
            .expect_err("the caller was cancelled")
            .is_cancelled());
        drop(planning);

        let prepared = db
            .planner_context_scoped_prepared(ParamBindings::default(), scope)
            .await
            .expect("planning after the cancelled drop");
        assert!(
            plans_user_email_index(&prepared),
            "a drop cancelled before taking its permit leaves the index Active"
        );
        drop(prepared);
        close_shared(db).await;
    }

    /// Once a DROP holds its exclusive permit, cancelling its caller cannot
    /// abandon it: it finishes in the background, invalidates planning, and
    /// wakes the worker to finish cleanup.
    #[tokio::test]
    async fn drop_cancelled_after_taking_its_permit_still_finishes() {
        let db = open_with_user_email_index("planning-catalog-in-flight-drop").await;
        let scope = DataScope::LegacyUnscoped;
        let spec = user_email_drop();
        let mut caller = Box::pin(db.enqueue_index_drop(scope, &spec));
        let mut polls = 0;
        loop {
            let std::task::Poll::Pending = futures::poll!(caller.as_mut()) else {
                panic!("the drop must wait on storage after taking its permit");
            };
            polls += 1;
            if db.inner.index_scope_gates.catalog_permit_holders(scope) == 1 {
                break;
            }
            assert!(polls < 1000, "the drop takes its permit");
        }
        drop(caller);

        let plan = || db.planner_context_scoped_prepared(ParamBindings::default(), scope);
        tokio::time::timeout(Duration::from_secs(10), async {
            while plans_user_email_index(&plan().await.expect("planning during the drop")) {
                tokio::task::yield_now().await;
            }
        })
        .await
        .expect("the cancelled caller's drop still commits and invalidates planning");
        let HelixStorage::Writer(writer) = db.storage() else {
            panic!("the test database is a writer");
        };
        let identity = index_lifecycle::ValidatedDynamicIndexDefinition::try_from(
            crate::config::SecondaryIndexDefinition::node_equality("User", "email")
                .expect("secondary definition validates"),
        )
        .expect("secondary definition enters V2")
        .identity();
        tokio::time::timeout(Duration::from_secs(10), async {
            loop {
                let record =
                    index_lifecycle::repository::load_index_record(writer.db(), scope, &identity)
                        .await
                        .expect("index record reads")
                        .expect("dropped indexes keep their record");
                if matches!(
                    record.state(),
                    index_lifecycle::IndexStateV2::Dropped { .. }
                ) {
                    break;
                }
                tokio::time::sleep(Duration::from_millis(10)).await;
            }
        })
        .await
        .expect("the detached drop wakes the worker, which finishes cleanup");
        close_shared(db).await;
    }

    /// Longest a cancelled request's work may take to finish by itself.
    const CANCELLED_WORK_BOUND: Duration = Duration::from_secs(20);

    /// Opens a writer over `store` whose worker is idle behind one blocked
    /// build: a unique index over two users that share an email.
    async fn open_with_blocked_unique_build(
        database: &str,
        store: &Arc<GatedWalStore>,
    ) -> (HelixDB, index_lifecycle::IndexOperationId) {
        let db = HelixDB::open_with_object_store_for_tests(
            database,
            Arc::clone(store) as Arc<dyn ObjectStore>,
        )
        .await
        .expect("writer opens");
        db.wait_for_startup_cache_warm().await;
        db.cypher(cypher::Request::new(
            "UNWIND range(0, 1) AS i CREATE (:User {email: 'shared'})",
        ))
        .await
        .expect("users load");
        let operation_id = accepted_operation(
            db.enqueue_index_create(
                DataScope::LegacyUnscoped,
                &user_email_create(helix_planner::catalog::IndexUniqueness::Unique),
                ir::IndexCreateMode::ErrorIfExists,
            )
            .await
            .expect("create is enqueued"),
        );
        wait_for_operation_status(&db, operation_id, |status| {
            matches!(
                status,
                index_lifecycle::IndexOperationStatus::Blocked { .. }
            )
        })
        .await;
        let_worker_go_idle(&db).await;
        (db, operation_id)
    }

    fn user_email_create(
        uniqueness: helix_planner::catalog::IndexUniqueness,
    ) -> ir::IndexDdlCreateSpec {
        ir::IndexDdlCreateSpec::NodeEquality {
            key: helix_planner::catalog::ScopedPropertyKey::try_new("User", "email")
                .expect("valid index key"),
            uniqueness,
        }
    }

    /// Lets the worker finish the scans earlier wakes asked for. One that is
    /// still scanning would find the next request's work without its wake.
    async fn let_worker_go_idle(db: &HelixDB) {
        let worker = db
            .inner
            .index_worker_wake
            .as_ref()
            .expect("a writer runs the worker");
        tokio::time::timeout(CANCELLED_WORK_BOUND, worker.idle())
            .await
            .expect("the worker goes idle");
    }

    async fn wait_for_operation_status(
        db: &HelixDB,
        operation_id: index_lifecycle::IndexOperationId,
        expected: fn(&index_lifecycle::IndexOperationStatus) -> bool,
    ) {
        tokio::time::timeout(CANCELLED_WORK_BOUND, async {
            while !expected(
                &db.get_index_operation(DataScope::LegacyUnscoped, operation_id)
                    .await
                    .expect("operation status loads"),
            ) {
                tokio::time::sleep(Duration::from_millis(5)).await;
            }
        })
        .await
        .expect("the worker brings the operation to the expected status");
    }

    /// The record this writer has applied, durable or not.
    async fn applied_operation(
        db: &HelixDB,
        scope: DataScope,
        operation_id: index_lifecycle::IndexOperationId,
    ) -> index_lifecycle::IndexOperationRecord {
        let snapshot = db.inner_db().snapshot().expect("snapshot opens");
        index_lifecycle::outbox::read_operation(snapshot.as_ref(), scope, operation_id)
            .await
            .expect("operation reads")
            .expect("the operation exists")
    }

    /// Drives `request` until its commit is applied, then drops it.
    ///
    /// The commit's WAL upload is held meanwhile, so the request is still
    /// waiting for its durable commit when it is dropped. Uploads stay held.
    async fn cancel_once_applied<T>(
        store: &GatedWalStore,
        request: impl std::future::Future<Output = T>,
        applied: impl AsyncFn() -> bool,
    ) {
        store.uploads.send_replace(WalUploads::Held);
        let mut request = Box::pin(request);
        tokio::time::timeout(CANCELLED_WORK_BOUND, async {
            loop {
                assert!(
                    futures::poll!(request.as_mut()).is_pending(),
                    "no request finishes before its upload"
                );
                if applied().await {
                    break;
                }
                tokio::time::sleep(Duration::from_millis(1)).await;
            }
        })
        .await
        .expect("the request's commit is applied");
    }

    /// An abort whose caller goes away after the commit applied, but before
    /// it is acknowledged, still wakes the idle worker: cleanup finishes with
    /// nothing else asking for it.
    #[tokio::test]
    async fn abort_cancelled_during_its_commit_still_cleans_up() {
        let store = Arc::new(GatedWalStore::new());
        let (db, operation_id) =
            open_with_blocked_unique_build("cancelled-abort-cleans-up", &store).await;
        let scope = DataScope::LegacyUnscoped;
        cancel_once_applied(
            &store,
            db.abort_index_operation(scope, operation_id),
            async || {
                applied_operation(&db, scope, operation_id)
                    .await
                    .progress()
                    .is_aborting_build()
            },
        )
        .await;
        store.uploads.send_replace(WalUploads::Open);
        wait_for_operation_status(&db, operation_id, |status| {
            matches!(
                status,
                index_lifecycle::IndexOperationStatus::Aborted { .. }
            )
        })
        .await;
        db.close().await.expect("writer closes");
    }

    /// A retry whose caller goes away after the commit applied still wakes
    /// the idle worker, which finishes the repaired build.
    #[tokio::test]
    async fn retry_cancelled_during_its_commit_still_finishes_the_build() {
        let store = Arc::new(GatedWalStore::new());
        let (db, operation_id) =
            open_with_blocked_unique_build("cancelled-retry-finishes", &store).await;
        let scope = DataScope::LegacyUnscoped;
        db.cypher(cypher::Request::new("MATCH (user:User) DETACH DELETE user"))
            .await
            .expect("the duplicates are deleted");
        let_worker_go_idle(&db).await;
        cancel_once_applied(
            &store,
            db.retry_index_operation(scope, operation_id),
            async || {
                !matches!(
                    applied_operation(&db, scope, operation_id)
                        .await
                        .execution_state(),
                    index_lifecycle::IndexOperationExecutionState::Blocked(_)
                )
            },
        )
        .await;
        store.uploads.send_replace(WalUploads::Open);
        wait_for_operation_status(&db, operation_id, |status| {
            matches!(
                status,
                index_lifecycle::IndexOperationStatus::Succeeded { .. }
            )
        })
        .await;
        db.close().await.expect("writer closes");
    }

    /// A CREATE whose caller goes away after the commit applied still wakes
    /// the idle worker, which builds the index.
    #[tokio::test]
    async fn create_cancelled_during_its_commit_still_builds_the_index() {
        let store = Arc::new(GatedWalStore::new());
        let db = HelixDB::open_with_object_store_for_tests(
            "cancelled-create-builds",
            Arc::clone(&store) as Arc<dyn ObjectStore>,
        )
        .await
        .expect("writer opens");
        db.wait_for_startup_cache_warm().await;
        let_worker_go_idle(&db).await;
        let scope = DataScope::LegacyUnscoped;
        let identity = index_lifecycle::ValidatedDynamicIndexDefinition::try_from(
            crate::config::SecondaryIndexDefinition::node_equality("User", "email")
                .expect("secondary definition validates"),
        )
        .expect("secondary definition enters V2")
        .identity();
        let record = async || {
            index_lifecycle::repository::load_index_record(db.inner_db().as_ref(), scope, &identity)
                .await
                .expect("index record reads")
        };
        let spec = user_email_create(helix_planner::catalog::IndexUniqueness::NonUnique);
        cancel_once_applied(
            &store,
            db.enqueue_index_create(scope, &spec, ir::IndexCreateMode::ErrorIfExists),
            async || record().await.is_some(),
        )
        .await;
        store.uploads.send_replace(WalUploads::Open);
        tokio::time::timeout(CANCELLED_WORK_BOUND, async {
            while !matches!(
                record().await.expect("the index stays recorded").state(),
                index_lifecycle::IndexStateV2::Active { .. }
            ) {
                tokio::time::sleep(Duration::from_millis(5)).await;
            }
        })
        .await
        .expect("the detached create wakes the worker, which builds the index");
        db.close().await.expect("writer closes");
    }

    /// The two requests that settle a blocked build.
    #[derive(Debug, Clone, Copy, PartialEq, Eq)]
    enum Resolution {
        Abort,
        Retry,
    }

    impl Resolution {
        const ALL: [Self; 2] = [Self::Abort, Self::Retry];

        async fn request(
            self,
            db: &HelixDB,
            operation_id: index_lifecycle::IndexOperationId,
            control: &execution_control::ExecutionControl,
        ) -> Result<index_lifecycle::IndexOperationStatus> {
            let scope = DataScope::LegacyUnscoped;
            match self {
                Self::Abort => {
                    db.abort_index_operation_with_control(scope, operation_id, control)
                        .await
                }
                Self::Retry => {
                    db.retry_index_operation_with_control(scope, operation_id, control)
                        .await
                }
            }
        }

        /// Holds the next request of this kind once it has staged its change,
        /// before it commits.
        fn pause_before_commit(self, db: &HelixDB) -> StepPause {
            StepPause::arm(
                &db.inner_db(),
                match self {
                    Self::Abort => index_lifecycle::IndexOperationProgress::is_aborting_build,
                    Self::Retry => index_lifecycle::IndexOperationProgress::is_constructing_build,
                },
            )
        }

        /// Waits until the worker has nothing left to do for the request. The
        /// users still share their email, so a retried build blocks again.
        async fn wait_for_worker(
            self,
            db: &HelixDB,
            operation_id: index_lifecycle::IndexOperationId,
        ) {
            wait_for_operation_status(
                db,
                operation_id,
                match self {
                    Self::Abort => |status| {
                        matches!(
                            status,
                            index_lifecycle::IndexOperationStatus::Aborted { .. }
                        )
                    },
                    Self::Retry => |status| {
                        matches!(
                            status,
                            index_lifecycle::IndexOperationStatus::Blocked { .. }
                        )
                    },
                },
            )
            .await;
        }
    }

    /// Rewrites the operation's record with its own bytes, so a request that
    /// has read it can no longer commit.
    async fn conflict_with_readers_of(
        db: &HelixDB,
        operation_id: index_lifecycle::IndexOperationId,
    ) {
        let key = encoding::v2::keys::ManagedIndexKey::Data {
            scope: DataScope::LegacyUnscoped,
            kind: encoding::v2::keys::ScopedKey::operation(operation_id),
        }
        .to_bytes();
        let record = db
            .inner_db()
            .get(&key)
            .await
            .expect("operation reads")
            .expect("the operation exists");
        db.inner_db()
            .put(&key, record)
            .await
            .expect("the unchanged record is rewritten");
    }

    /// A request cancelled or expired before its commit changes nothing, and
    /// neither does one cancelled while its commit loses a conflict. The same
    /// request sent again still works.
    #[tokio::test]
    async fn abort_or_retry_cancelled_before_its_commit_changes_nothing() {
        let unlimited = execution_control::ExecutionControl::unlimited();
        for resolution in Resolution::ALL {
            let store = Arc::new(GatedWalStore::new());
            let (db, operation_id) =
                open_with_blocked_unique_build("cancelled-before-commit", &store).await;
            let applied = || applied_operation(&db, DataScope::LegacyUnscoped, operation_id);
            let blocked = applied().await;

            drop(resolution.request(&db, operation_id, &unlimited));
            let expired = execution_control::ExecutionControl::from_timeout(Duration::ZERO);
            assert!(matches!(
                resolution.request(&db, operation_id, &expired).await,
                Err(HelixDbError::QueryDeadlineExceeded)
            ));
            assert_eq!(applied().await, blocked, "{resolution:?}");

            for conflicting in [false, true] {
                let pause = resolution.pause_before_commit(&db);
                let mut request = Box::pin(resolution.request(&db, operation_id, &unlimited));
                tokio::select! {
                    _ = request.as_mut() => panic!("the request is held before its commit"),
                    () = pause.reached() => {}
                }
                if conflicting {
                    conflict_with_readers_of(&db, operation_id).await;
                    pause.release();
                    assert!(futures::poll!(request.as_mut()).is_pending());
                }
                drop(request);
                drop(pause);
                // Time for a commit left behind to land, were there one.
                tokio::time::sleep(Duration::from_millis(300)).await;
                assert_eq!(
                    applied().await,
                    blocked,
                    "{resolution:?}, conflicting: {conflicting}"
                );
            }

            resolution
                .request(&db, operation_id, &unlimited)
                .await
                .expect("the request still works");
            assert_ne!(
                applied().await.operation_revision(),
                blocked.operation_revision(),
                "{resolution:?}"
            );
            resolution.wait_for_worker(&db, operation_id).await;
            db.close().await.expect("writer closes");
        }
    }

    /// A cancelled abort or retry leaves its commit where close() waits for
    /// it. Close then ends, releases the runtime, and a reopened writer finds
    /// the change.
    #[tokio::test]
    async fn close_finishes_a_cancelled_abort_or_retry() {
        for resolution in Resolution::ALL {
            let store = Arc::new(GatedWalStore::new());
            let (db, operation_id) =
                open_with_blocked_unique_build("cancelled-then-closed", &store).await;
            let scope = DataScope::LegacyUnscoped;
            let blocked = applied_operation(&db, scope, operation_id).await;
            cancel_once_applied(
                &store,
                resolution.request(
                    &db,
                    operation_id,
                    &execution_control::ExecutionControl::unlimited(),
                ),
                async || applied_operation(&db, scope, operation_id).await != blocked,
            )
            .await;

            let runtime = Arc::downgrade(&db.inner);
            let mut close = Box::pin(db.close());
            assert!(futures::poll!(close.as_mut()).is_pending());
            assert!(matches!(
                db.inner.commit_completions.run(async {}),
                Err(HelixDbError::DatabaseClosed)
            ));
            // The held upload blocks storage's own close too, so look at the
            // completions close waits for rather than at close itself.
            assert!(
                futures::poll!(Box::pin(db.inner.commit_completions.seal_and_wait())).is_pending(),
                "{resolution:?}: the detached commit is tracked until it finishes"
            );
            store.uploads.send_replace(WalUploads::Open);
            tokio::time::timeout(CANCELLED_WORK_BOUND, close)
                .await
                .expect("close ends once the commit does")
                .expect("writer closes");
            drop(db);
            assert!(
                runtime.upgrade().is_none(),
                "{resolution:?}: the finished commit retained its runtime"
            );

            let reopened = HelixDB::open_with_object_store_for_tests(
                "cancelled-then-closed",
                Arc::new(store.restarted()) as Arc<dyn ObjectStore>,
            )
            .await
            .expect("writer reopens");
            resolution.wait_for_worker(&reopened, operation_id).await;
            assert!(
                applied_operation(&reopened, scope, operation_id)
                    .await
                    .operation_revision()
                    > blocked.operation_revision(),
                "{resolution:?}: the change outlived the close"
            );
            reopened.close().await.expect("reopened writer closes");
        }
    }

    /// An abort retries a commit that lost a conflict up to
    /// [`HelixDB::DDL_CONFLICT_RETRIES`] times. A retry reports its first
    /// conflict to the caller. Neither changes anything until it commits.
    #[tokio::test]
    async fn abort_and_retry_keep_their_conflict_handling() {
        let unlimited = execution_control::ExecutionControl::unlimited();
        for (resolution, retries) in [
            (Resolution::Abort, HelixDB::DDL_CONFLICT_RETRIES),
            (Resolution::Retry, 0),
        ] {
            let store = Arc::new(GatedWalStore::new());
            let (db, operation_id) =
                open_with_blocked_unique_build("conflicting-resolution", &store).await;
            let applied = || applied_operation(&db, DataScope::LegacyUnscoped, operation_id);
            let blocked = applied().await;
            // One conflict more than the request absorbs, then exactly as many.
            for conflicts in [retries + 1, retries] {
                let mut pause = resolution.pause_before_commit(&db);
                let request = resolution.request(&db, operation_id, &unlimited);
                let conflict_attempts = async {
                    for _ in 0..conflicts {
                        pause.reached().await;
                        assert_eq!(applied().await, blocked, "{resolution:?}");
                        conflict_with_readers_of(&db, operation_id).await;
                        let next = resolution.pause_before_commit(&db);
                        drop(std::mem::replace(&mut pause, next));
                    }
                    drop(pause);
                };
                let (outcome, ()) = tokio::time::timeout(CANCELLED_WORK_BOUND, async {
                    tokio::join!(request, conflict_attempts)
                })
                .await
                .expect("the request stages once per conflict");
                if conflicts > retries {
                    assert!(
                        outcome
                            .expect_err("every attempt conflicted")
                            .is_transaction_conflict(),
                        "{resolution:?}"
                    );
                    assert_eq!(applied().await, blocked, "{resolution:?}");
                } else {
                    outcome.expect("the last attempt commits");
                }
            }
            resolution.wait_for_worker(&db, operation_id).await;
            db.close().await.expect("writer closes");
        }
    }

    fn manual_secondary_lifecycle_config() -> DbConfig {
        DbConfig::new().with_secondary_index_lifecycle_tuning(
            config::SecondaryIndexLifecycleTuning::default()
                .with_worker_mode(config::SecondaryIndexLifecycleWorkerMode::Disabled),
        )
    }

    fn is_pending_secondary_activation(operation: &index_lifecycle::IndexOperationRecord) -> bool {
        matches!(
            operation.progress(),
            index_lifecycle::IndexOperationProgress::SecondaryBuild(
                index_lifecycle::SecondaryBuildProgress::Constructing(
                    index_lifecycle::SecondaryBuildStage::Activate(_)
                )
            )
        )
    }

    async fn read_manual_operation(
        db: &HelixDB,
        operation_id: index_lifecycle::IndexOperationId,
    ) -> index_lifecycle::IndexOperationRecord {
        let HelixStorage::Writer(writer) = db.storage() else {
            panic!("the test database is a writer");
        };
        let (_, operation) =
            index_lifecycle::outbox::read_queued_operation(writer.db(), operation_id)
                .await
                .expect("operation reads")
                .expect("the build stays queued until it succeeds");
        operation
    }

    /// Opens a manual-stepping writer whose `User.email` build is one step from
    /// activation, with the pre-activation catalog already cached.
    async fn open_with_pending_manual_activation(
        token: &ProcessLocalDatabaseToken,
    ) -> (HelixDB, index_lifecycle::IndexOperationId) {
        let db = HelixDB::open_with_config(
            HelixDbSource::InMemoryToken {
                token: token.clone(),
            },
            manual_secondary_lifecycle_config(),
        )
        .await
        .expect("manual-stepping writer opens");
        db.wait_for_startup_cache_warm().await;
        let scope = DataScope::LegacyUnscoped;
        let operation_id = accepted_operation(
            db.enqueue_index_create(
                scope,
                &ir::IndexDdlCreateSpec::NodeEquality {
                    key: helix_planner::catalog::ScopedPropertyKey::try_new("User", "email")
                        .expect("valid index key"),
                    uniqueness: helix_planner::catalog::IndexUniqueness::NonUnique,
                },
                ir::IndexCreateMode::ErrorIfExists,
            )
            .await
            .expect("create is enqueued"),
        );
        for step in 0.. {
            if is_pending_secondary_activation(&read_manual_operation(&db, operation_id).await) {
                break;
            }
            assert!(step < 32, "an empty build reaches activation");
            assert!(db
                .process_secondary_index_lifecycle_once()
                .await
                .expect("build step succeeds"));
        }
        let prepared = db
            .planner_context_scoped_prepared(ParamBindings::default(), scope)
            .await
            .expect("planning before activation");
        assert!(
            !plans_user_email_index(&prepared),
            "a building index is not planned"
        );
        (db, operation_id)
    }

    /// Polls a manual step until it holds the scope's exclusive lifecycle
    /// permit, then `extra_polls` more times. Returns its result if it finished
    /// in place first.
    async fn poll_manual_step_past_its_permit(
        db: &HelixDB,
        step: &mut std::pin::Pin<Box<impl std::future::Future<Output = Result<bool>>>>,
        extra_polls: usize,
    ) -> Option<Result<bool>> {
        let scope = DataScope::LegacyUnscoped;
        let deadline = Instant::now() + Duration::from_secs(10);
        let mut polls_holding_permit = 0;
        loop {
            match futures::poll!(step.as_mut()) {
                std::task::Poll::Ready(result) => return Some(result),
                std::task::Poll::Pending => {}
            }
            if db.inner.index_scope_gates.catalog_permit_holders(scope) == 1 {
                if polls_holding_permit == extra_polls {
                    return None;
                }
                polls_holding_permit += 1;
            }
            assert!(Instant::now() < deadline, "activation takes its permit");
            // The step's claim commits wait for storage tasks and the WAL
            // flush timer, which only run while this test sleeps. The step
            // itself advances only when polled here.
            tokio::time::sleep(Duration::from_millis(1)).await;
        }
    }

    async fn finish_manual_build(db: &HelixDB, operation_id: index_lifecycle::IndexOperationId) {
        for step in 0.. {
            match db
                .get_index_operation(DataScope::LegacyUnscoped, operation_id)
                .await
                .expect("operation status loads")
            {
                index_lifecycle::IndexOperationStatus::Succeeded { .. } => return,
                index_lifecycle::IndexOperationStatus::Blocked { .. }
                | index_lifecycle::IndexOperationStatus::Aborted { .. } => {
                    panic!("an empty build succeeds")
                }
                index_lifecycle::IndexOperationStatus::Queued { .. }
                | index_lifecycle::IndexOperationStatus::Running { .. } => {
                    assert!(step < 16, "an activated build finishes");
                    assert!(db
                        .process_secondary_index_lifecycle_once()
                        .await
                        .expect("remaining build step succeeds"));
                }
            }
        }
    }

    /// A manual activation cancelled at any point after it takes the lifecycle
    /// permit still commits. Planning waits for it instead of caching the
    /// pre-activation catalog under the version the permit's release advances.
    #[tokio::test]
    async fn manual_activation_cancelled_after_taking_its_permit_still_publishes() {
        let scope = DataScope::LegacyUnscoped;
        for extra_polls in 0..8 {
            let token =
                ProcessLocalDatabaseToken::new(format!("manual-activation-cancel-{extra_polls}"))
                    .expect("token is valid");
            let (db, operation_id) = open_with_pending_manual_activation(&token).await;
            let mut caller = Box::pin(db.process_secondary_index_lifecycle_once());
            let finished_in_place =
                poll_manual_step_past_its_permit(&db, &mut caller, extra_polls).await;
            drop(caller);
            assert!(
                finished_in_place
                    .unwrap_or(Ok(true))
                    .expect("an activation that finished in place succeeds"),
                "the activation step made progress"
            );

            let plan = || db.planner_context_scoped_prepared(ParamBindings::default(), scope);
            let prepared = tokio::time::timeout(Duration::from_secs(10), plan())
                .await
                .expect("planning waits only for the detached activation")
                .expect("planning after the cancelled activation");
            assert!(
                plans_user_email_index(&prepared),
                "the cancelled activation committed before planning read the catalog \
                 (extra polls: {extra_polls})"
            );
            drop(prepared);
            // A cache hit re-checks the cached catalog against storage in tests.
            assert!(plans_user_email_index(
                &plan().await.expect("planning from the cached catalog")
            ));
            finish_manual_build(&db, operation_id).await;
            db.close().await.expect("writer closes");
        }
    }

    /// A manual step cancelled while it waits behind another runs nothing.
    #[tokio::test]
    async fn manual_step_cancelled_while_queued_runs_nothing() {
        let token = ProcessLocalDatabaseToken::new("manual-step-cancel-queued").unwrap();
        let (db, operation_id) = open_with_pending_manual_activation(&token).await;
        let db = Arc::new(db);
        let scope = DataScope::LegacyUnscoped;
        let running = Arc::clone(&db.inner.secondary_lifecycle_step)
            .lock_owned()
            .await;
        let caller = {
            let db = Arc::clone(&db);
            tokio::spawn(async move { db.process_secondary_index_lifecycle_once().await })
        };
        tokio::time::timeout(Duration::from_secs(10), async {
            while Arc::strong_count(&db.inner.secondary_lifecycle_step) < 3 {
                tokio::task::yield_now().await;
            }
        })
        .await
        .expect("the step queues behind the running one");
        caller.abort();
        assert!(caller
            .await
            .expect_err("the caller was cancelled")
            .is_cancelled());
        drop(running);

        assert!(
            is_pending_secondary_activation(&read_manual_operation(&db, operation_id).await),
            "the cancelled step did not run"
        );
        assert!(!plans_user_email_index(
            &db.planner_context_scoped_prepared(ParamBindings::default(), scope)
                .await
                .expect("planning after the cancelled step")
        ));
        close_shared(db).await;
    }

    /// close() waits for a manual step its cancelled caller left running, then
    /// rejects further manual steps; the step's commit survives a reopen.
    #[tokio::test]
    async fn close_finishes_a_manual_step_its_caller_cancelled() {
        let token = ProcessLocalDatabaseToken::new("manual-step-cancel-close").unwrap();
        let scope = DataScope::LegacyUnscoped;
        let (db, _) = open_with_pending_manual_activation(&token).await;
        let mut caller = Box::pin(db.process_secondary_index_lifecycle_once());
        let finished_in_place = poll_manual_step_past_its_permit(&db, &mut caller, 0).await;
        assert!(
            finished_in_place.is_none(),
            "activation waits on storage after taking its permit"
        );
        drop(caller);

        db.close().await.expect("close waits for the detached step");
        assert!(matches!(
            db.process_secondary_index_lifecycle_once().await,
            Err(HelixDbError::DatabaseClosed)
        ));

        let reopened = HelixDB::open_with_config(
            HelixDbSource::InMemoryToken { token },
            manual_secondary_lifecycle_config(),
        )
        .await
        .expect("writer reopens");
        assert!(
            plans_user_email_index(
                &reopened
                    .planner_context_scoped_prepared(ParamBindings::default(), scope)
                    .await
                    .expect("planning after reopen")
            ),
            "the detached activation committed before close returned"
        );
        reopened.close().await.expect("reopened writer closes");
    }

    /// Search execution resolves index definitions from the catalog its plan
    /// was built from, so a catalog published since cannot hide them.
    #[tokio::test]
    async fn prepared_search_resolves_definitions_from_its_planned_catalog() {
        let db = HelixDB::open(HelixDbSource::InMemory {
            database: "planning-catalog-search-definitions".to_string(),
        })
        .await
        .expect("writer opens");
        db.wait_for_startup_cache_warm().await;
        let scope = DataScope::LegacyUnscoped;
        db.query(QueryRequest::write(write_batch().var_as(
            "created",
            g().add_n(
                "Document",
                vec![("body", PropertyInput::from("needle in a haystack"))],
            ),
        )))
        .await
        .expect("document writes");
        let create = accepted_operation(
            db.enqueue_index_create(
                scope,
                &ir::IndexDdlCreateSpec::NodeText {
                    key: helix_planner::catalog::ScopedPropertyKey::try_new("Document", "body")
                        .expect("valid index key"),
                    scope: helix_planner::catalog::SearchIndexScope::Unscoped,
                },
                ir::IndexCreateMode::ErrorIfExists,
            )
            .await
            .expect("text create is enqueued"),
        );
        wait_for_index_operation(&db, scope, create).await;

        let batch = read_batch()
            .var_as(
                "hits",
                g().n(NodeRef::all())
                    .text_search("Document", "body", "needle", 10, None)
                    .id(),
            )
            .returning(["hits"]);
        let prepared = db
            .planner_context_scoped_prepared(ParamBindings::default(), scope)
            .await
            .expect("search plans");
        let plan = helix_planner::planning::plan_read_batch(&batch, prepared.context())
            .expect("text search plans");
        // Another request publishes a catalog without the text index, as an
        // older reader snapshot or a drop would.
        db.inner
            .runtime_state
            .write()
            .expect("runtime state lock is not poisoned")
            .replace_catalog(
                scope,
                index_lifecycle::LoadedV2ScopeCatalog::new(scope),
                CatalogObservation::Unverified,
            );

        let (params, proof) = prepared.into_execution_inputs();
        let result = db
            .execute_prepared_scoped_controlled(
                &plan,
                params,
                scope,
                execution_control::ExecutionControl::unlimited(),
                proof,
                helix_ast::query::SearchConsistency::Strong,
                crate::transaction::CommitDurability::Durable,
            )
            .await
            .expect("the planned catalog still holds the text index");
        let response: serde_json::Value = serde_json::from_slice(
            query_service::QueryResponse::from_execution_result(result)
                .expect("search response converts")
                .json_bytes(),
        )
        .expect("the response is JSON");
        assert_eq!(
            response["hits"].as_array().expect("hits are a list").len(),
            1
        );
        db.close().await.expect("writer closes");
    }

    /// Text activation publishes under the exclusive lifecycle permit like
    /// every other family, so a cached catalog plans a text index as soon as
    /// its build succeeds.
    #[tokio::test]
    async fn cached_planning_catalog_follows_text_activation() {
        let db = HelixDB::open(HelixDbSource::InMemory {
            database: "planning-catalog-text-activation".to_string(),
        })
        .await
        .expect("writer opens");
        db.wait_for_startup_cache_warm().await;
        let scope = DataScope::LegacyUnscoped;
        let plans_text_index = |prepared: &PreparedPlannerContext| {
            prepared
                .proof
                .catalog
                .runtime()
                .text_indexes()
                .any(|index| index.label() == "Document" && index.property() == "body")
        };
        let plan = || db.planner_context_scoped_prepared(ParamBindings::default(), scope);
        assert!(!plans_text_index(
            &plan().await.expect("planning before create")
        ));
        let before = db
            .inner
            .index_scope_gates
            .catalog_permit(scope)
            .await
            .version();

        let create = accepted_operation(
            db.enqueue_index_create(
                scope,
                &ir::IndexDdlCreateSpec::NodeText {
                    key: helix_planner::catalog::ScopedPropertyKey::try_new("Document", "body")
                        .expect("valid index key"),
                    scope: helix_planner::catalog::SearchIndexScope::Unscoped,
                },
                ir::IndexCreateMode::ErrorIfExists,
            )
            .await
            .expect("text create is enqueued"),
        );
        wait_for_index_operation(&db, scope, create).await;
        assert_ne!(
            db.inner
                .index_scope_gates
                .catalog_permit(scope)
                .await
                .version(),
            before,
            "text activation advances the scope's catalog version"
        );
        assert!(
            plans_text_index(&plan().await.expect("planning after activation")),
            "a cached catalog plans the activated text index"
        );
        db.close().await.expect("writer closes");
    }

    /// A reader audits one snapshot: while the writer adds and deletes
    /// labelled nodes, and the reader follows it, no audit reports a row
    /// missing from its label's bitmap.
    #[tokio::test]
    async fn a_reader_audits_one_snapshot_while_the_writer_moves_on() {
        let token = ProcessLocalDatabaseToken::new("label-audit-reader").unwrap();
        let writer = HelixDB::open(HelixDbSource::InMemoryToken {
            token: token.clone(),
        })
        .await
        .expect("writer opens");
        let add = || {
            QueryRequest::write(
                write_batch()
                    .var_as(
                        "added",
                        g().add_n("User", vec![("n", PropertyInput::from(1_i64))]),
                    )
                    .returning(["added"]),
            )
        };
        for _ in 0..30 {
            writer.query(add()).await.expect("node is added");
        }
        writer
            .inner_db()
            .flush()
            .await
            .expect("writes become visible");
        let reader = HelixDB::open_reader_with_object_store_for_tests(
            token.database().to_string(),
            token.object_store(),
        )
        .await
        .expect("reader opens");
        let scope = DataScope::LegacyUnscoped;
        let users = |audit: &index_lifecycle::LabelBitmapAudit| {
            audit
                .findings
                .iter()
                .find(|finding| finding.label == "User")
                .map_or(0, |finding| finding.rows)
        };
        tokio::time::timeout(Duration::from_secs(10), async {
            while users(
                &reader
                    .audit_label_bitmaps(scope, index_lifecycle::LabelAuditScan::Full)
                    .await
                    .expect("reader audits"),
            ) < 30
            {
                tokio::time::sleep(Duration::from_millis(10)).await;
            }
        })
        .await
        .expect("the reader sees the writer's nodes");

        let writes = async {
            for _ in 0..10 {
                for _ in 0..3 {
                    writer.query(add()).await.expect("node is added");
                }
                writer
                    .query(QueryRequest::write(
                        write_batch()
                            .var_as(
                                "gone",
                                g().n_with_label("User").limit(2_usize).drop().count(),
                            )
                            .returning(["gone"]),
                    ))
                    .await
                    .expect("nodes are deleted");
                writer
                    .inner_db()
                    .flush()
                    .await
                    .expect("writes become visible");
            }
        };
        let audits = async {
            for _ in 0..20 {
                let audit = reader
                    .audit_label_bitmaps(scope, index_lifecycle::LabelAuditScan::Full)
                    .await
                    .expect("reader audits");
                assert!(audit.is_complete(), "{audit:?}");
                tokio::task::yield_now().await;
            }
        };
        tokio::join!(writes, audits);
        assert!(writer
            .audit_label_bitmaps(scope, index_lifecycle::LabelAuditScan::Full)
            .await
            .expect("writer audits")
            .is_complete());
        reader.close().await.expect("reader closes");
        writer.close().await.expect("writer closes");
    }

    /// A reader reuses a catalog only for the snapshot sequence it was loaded
    /// at, and still follows remote activation and drop without reopening.
    #[tokio::test]
    async fn reader_planning_reuses_a_catalog_per_snapshot_sequence() {
        let token = ProcessLocalDatabaseToken::new("planning-reader-catalog").unwrap();
        let writer = HelixDB::open(HelixDbSource::InMemoryToken {
            token: token.clone(),
        })
        .await
        .expect("writer opens");
        writer
            .inner_db()
            .flush()
            .await
            .expect("bootstrap becomes reader-visible");
        let reader = HelixDB::open_reader_with_object_store_for_tests(
            token.database().to_string(),
            token.object_store(),
        )
        .await
        .expect("reader opens");
        let scope = DataScope::LegacyUnscoped;
        let plan = || reader.planner_context_scoped_prepared(ParamBindings::default(), scope);
        let sequence =
            |prepared: &PreparedPlannerContext| prepared.proof.read_view.comparable_sequence();

        tokio::time::timeout(Duration::from_secs(10), async {
            loop {
                let first = plan().await.expect("reader plans");
                let first_generation = reader.runtime_catalog_generation_for_tests(scope);
                let second = plan().await.expect("reader plans again");
                if sequence(&first) == sequence(&second) {
                    assert_eq!(
                        reader.runtime_catalog_generation_for_tests(scope),
                        first_generation,
                        "one snapshot sequence loads the catalog once"
                    );
                    break;
                }
                tokio::time::sleep(Duration::from_millis(10)).await;
            }
        })
        .await
        .expect("an idle reader converges on one sequence");

        let key = helix_planner::catalog::ScopedPropertyKey::try_new("User", "email")
            .expect("valid index key");
        let create = accepted_operation(
            writer
                .enqueue_index_create(
                    scope,
                    &ir::IndexDdlCreateSpec::NodeEquality {
                        key: key.clone(),
                        uniqueness: helix_planner::catalog::IndexUniqueness::NonUnique,
                    },
                    ir::IndexCreateMode::ErrorIfExists,
                )
                .await
                .expect("create is enqueued"),
        );
        wait_for_index_operation(&writer, scope, create).await;
        writer
            .inner_db()
            .flush()
            .await
            .expect("activation becomes reader-visible");
        tokio::time::timeout(Duration::from_secs(10), async {
            while !plans_user_email_index(&plan().await.expect("reader plans")) {
                tokio::time::sleep(Duration::from_millis(10)).await;
            }
        })
        .await
        .expect("an open reader plans a remote activation");

        accepted_operation(
            writer
                .enqueue_index_drop(
                    scope,
                    &ir::IndexDdlDropSpec::NodeEquality {
                        key,
                        uniqueness: helix_planner::catalog::IndexUniqueness::NonUnique,
                    },
                )
                .await
                .expect("drop is enqueued"),
        );
        writer
            .inner_db()
            .flush()
            .await
            .expect("drop becomes reader-visible");
        tokio::time::timeout(Duration::from_secs(10), async {
            while plans_user_email_index(&plan().await.expect("reader plans")) {
                tokio::time::sleep(Duration::from_millis(10)).await;
            }
        })
        .await
        .expect("an open reader stops planning a remote drop");

        reader.close().await.expect("reader closes");
        writer.close().await.expect("writer closes");
    }

    /// Stores a `User.email` build one step from activation that is blocked on
    /// the obsolete reader coordination, and returns its id and record key.
    async fn seed_legacy_reader_blocker(
        db: &HelixDB,
        scope: DataScope,
    ) -> (index_lifecycle::IndexOperationId, bytes::Bytes) {
        let definition = index_lifecycle::ValidatedDynamicIndexDefinition::try_from(
            crate::config::SecondaryIndexDefinition::node_equality("User", "email")
                .expect("secondary definition validates"),
        )
        .expect("secondary definition enters V2");
        let operation_id = index_lifecycle::IndexOperationId::from_bytes([0x5D; 16])
            .expect("operation id is valid");
        let index = index_lifecycle::IndexRecordV2::building(
            index_lifecycle::IndexId::initial(),
            definition,
            index_lifecycle::IndexRevision::initial(),
            index_lifecycle::PhysicalGeneration::Secondary {
                generation: index_lifecycle::IndexGenerationId::initial(),
            },
            operation_id,
        )
        .expect("building index record");
        let blocked = index_lifecycle::IndexOperationRecord::try_new(
            operation_id,
            index.index_id(),
            index.identity().clone(),
            index.state().generation(),
            index.revision(),
            index_lifecycle::IndexOperationRevision::initial(),
            index_lifecycle::IndexOperationKind::Build,
            index_lifecycle::IndexOperationFamily::Secondary,
            index_lifecycle::IndexOperationProgress::SecondaryBuild(
                index_lifecycle::SecondaryBuildProgress::Constructing(
                    index_lifecycle::SecondaryBuildStage::Activate(
                        index_lifecycle::NoCursorProgress {
                            counters: index_lifecycle::OperationCounters::default(),
                        },
                    ),
                ),
            ),
            0,
            index_lifecycle::IndexOperationExecutionState::Queued {
                not_before_unix_millis: None,
            },
        )
        .expect("queued build operation")
        .claim(index_lifecycle::OperationClaim {
            writer_epoch: index_lifecycle::WriterEpoch::from_bytes([0x5E; 16])
                .expect("writer epoch is valid"),
            sequence: index_lifecycle::ClaimSequence::new(1).expect("claim sequence is valid"),
        })
        .expect("operation claims")
        .block(index_lifecycle::IndexOperationBlocker::InvariantViolation)
        .expect("operation blocks");
        let mut legacy = encoding::v2::values::encode_operation_record(&blocked).to_vec();
        const CURRENT_INVARIANT_BLOCKER_TAG: u8 = 0x07;
        const LEGACY_READER_BLOCKER_TAG: u8 = 0x05;
        assert_eq!(legacy.last(), Some(&CURRENT_INVARIANT_BLOCKER_TAG));
        *legacy.last_mut().expect("blocker tag is last") = LEGACY_READER_BLOCKER_TAG;
        let operation_key = encoding::v2::keys::ManagedIndexKey::Data {
            scope,
            kind: encoding::v2::keys::ScopedKey::operation(operation_id),
        }
        .to_bytes();
        db.inner_db()
            .put(
                encoding::v2::keys::ManagedIndexKey::Data {
                    scope,
                    kind: encoding::v2::keys::ScopedKey::index_record(index.identity().clone()),
                }
                .to_bytes(),
                encoding::v2::values::encode_index_record(&index),
            )
            .await
            .expect("index record is seeded");
        db.inner_db()
            .put(&operation_key, legacy)
            .await
            .expect("legacy blocked operation is seeded");
        (operation_id, operation_key)
    }

    /// The first planning in a scope requeues obsolete reader-coordination
    /// blockers; later planning, reloads, and explicit refreshes never rescan.
    #[tokio::test]
    async fn planning_repairs_obsolete_reader_blockers_once_per_scope() {
        let db = HelixDB::open(HelixDbSource::InMemory {
            database: "planning-legacy-blocker-repair".to_string(),
        })
        .await
        .expect("writer opens");
        db.wait_for_startup_cache_warm().await;
        let scope = tenant_scope("0000000000000000000000000D");
        let other_scope = tenant_scope("0000000000000000000000000E");

        let (_, operation_key) = seed_legacy_reader_blocker(&db, scope).await;

        let passes = || {
            db.inner
                .legacy_blocker_repair_passes
                .load(std::sync::atomic::Ordering::Relaxed)
        };
        let plan = |scope| db.planner_context_scoped_prepared(ParamBindings::default(), scope);
        let before = passes();
        drop(plan(scope).await.expect("first planning repairs the scope"));
        assert_eq!(passes(), before + 1);
        let stored = db
            .inner_db()
            .get(&operation_key)
            .await
            .expect("operation reads")
            .expect("operation persists");
        let (_, still_legacy) =
            encoding::v2::values::decode_operation_record_with_compatibility(&stored)
                .expect("operation decodes");
        assert!(!still_legacy, "the obsolete blocker is requeued");

        drop(plan(scope).await.expect("cached planning"));
        drop(
            db.inner
                .index_scope_gates
                .catalog_change_permit(scope)
                .await,
        );
        drop(plan(scope).await.expect("planning after a version change"));
        db.refresh_runtime_catalog(scope)
            .await
            .expect("explicit refresh succeeds");
        assert_eq!(passes(), before + 1, "a scope is repaired once per process");

        let concurrent_first = futures::future::join_all((0..8).map(|_| plan(other_scope))).await;
        for prepared in concurrent_first {
            drop(prepared.expect("another scope's concurrent first planning"));
        }
        drop(
            plan(other_scope)
                .await
                .expect("another scope's cached planning"),
        );
        assert_eq!(
            passes(),
            before + 2,
            "concurrent first requests in a scope run one repair pass"
        );
        db.close().await.expect("writer closes");
    }

    /// A repair whose planning request goes away after a requeue applied
    /// still wakes the idle worker for the requeued operation.
    #[tokio::test]
    async fn repair_cancelled_during_its_commit_still_wakes_the_worker() {
        let store = Arc::new(GatedWalStore::new());
        let db = HelixDB::open_with_object_store_for_tests(
            "cancelled-repair-wakes",
            Arc::clone(&store) as Arc<dyn ObjectStore>,
        )
        .await
        .expect("writer opens");
        db.wait_for_startup_cache_warm().await;
        let scope = tenant_scope("0000000000000000000000000D");
        let (operation_id, _) = seed_legacy_reader_blocker(&db, scope).await;
        let blocked = applied_operation(&db, scope, operation_id)
            .await
            .operation_revision();
        let_worker_go_idle(&db).await;
        cancel_once_applied(
            &store,
            db.planner_context_scoped_prepared(ParamBindings::default(), scope),
            async || {
                applied_operation(&db, scope, operation_id)
                    .await
                    .operation_revision()
                    != blocked
            },
        )
        .await;
        let requeued = applied_operation(&db, scope, operation_id).await;
        assert!(matches!(
            requeued.execution_state(),
            index_lifecycle::IndexOperationExecutionState::Queued { .. }
        ));
        store.uploads.send_replace(WalUploads::Open);
        tokio::time::timeout(CANCELLED_WORK_BOUND, async {
            while applied_operation(&db, scope, operation_id)
                .await
                .operation_revision()
                == requeued.operation_revision()
            {
                tokio::time::sleep(Duration::from_millis(5)).await;
            }
        })
        .await
        .expect("the detached repair wakes the worker, which claims the operation");
        db.close().await.expect("writer closes");
    }

    /// A repair that requeues one operation and then fails on a later one
    /// still wakes the idle worker for the requeued operation.
    #[tokio::test]
    async fn repair_failing_after_a_requeue_still_wakes_the_worker() {
        let db = HelixDB::open(HelixDbSource::InMemory {
            database: "failed-repair-wakes".to_string(),
        })
        .await
        .expect("writer opens");
        db.wait_for_startup_cache_warm().await;
        let scope = tenant_scope("0000000000000000000000000D");
        let (operation_id, _) = seed_legacy_reader_blocker(&db, scope).await;
        let undecodable_id = index_lifecycle::IndexOperationId::from_bytes([0x5E; 16])
            .expect("operation id is valid");
        assert!(undecodable_id.as_bytes() > operation_id.as_bytes());
        db.inner_db()
            .put(
                encoding::v2::keys::ManagedIndexKey::Data {
                    scope,
                    kind: encoding::v2::keys::ScopedKey::operation(undecodable_id),
                }
                .to_bytes(),
                b"undecodable",
            )
            .await
            .expect("undecodable operation is seeded");
        let blocked = applied_operation(&db, scope, operation_id)
            .await
            .operation_revision()
            .get();
        let_worker_go_idle(&db).await;

        assert!(
            db.planner_context_scoped_prepared(ParamBindings::default(), scope)
                .await
                .is_err(),
            "the pass fails on the undecodable operation"
        );
        // The requeue advances the revision once; the worker's claim again.
        tokio::time::timeout(CANCELLED_WORK_BOUND, async {
            while applied_operation(&db, scope, operation_id)
                .await
                .operation_revision()
                .get()
                <= blocked + 1
            {
                tokio::time::sleep(Duration::from_millis(5)).await;
            }
        })
        .await
        .expect("the failed repair wakes the worker, which claims the operation");
        db.close().await.expect("writer closes");
    }
}

#[cfg(test)]
#[path = "../tests/unit/fenced_writer.rs"]
mod fenced_writer_tests;
