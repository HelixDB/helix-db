use std::path::PathBuf;
use std::sync::Arc;

use crate::error::HelixError;
use crate::graph::{graph_from_query_response, NativeGraph, NativeGraphError, NativeGraphLoadSpec};
use crate::runtime;

const OBJECT_STORE_PART_SIZE_BYTES: usize = 4 * 1024 * 1024;
const OBJECT_STORE_SCAN_INTERVAL_SECS: u64 = 60 * 60;
const OBJECT_STORE_MAX_OPEN_FILE_HANDLES: usize = 1_000;
const EMBEDDED_MEMORY_SLATE_BLOCK_BYTES: u64 = 48 * 1024 * 1024;
const EMBEDDED_MEMORY_SLATE_METADATA_BYTES: u64 = 16 * 1024 * 1024;

/// Portable cache profile accepted by every embedded SDK.
#[derive(Clone, Debug, PartialEq, Eq, uniffi::Enum)]
pub enum EmbeddedCacheMode {
    /// Retain vector indexes in memory and disable SlateDB/object-store caches.
    VectorMemoryOnly,
    /// Retain vector indexes and use SlateDB's default in-memory cache.
    Memory,
    /// Add bounded disk-backed SlateDB and object-store cache tiers.
    ///
    /// The process keeps the SlateDB disk tier at `slate_disk_path` until it
    /// exits and shares it with every handle on that path, so later opens of
    /// the path must use the same SlateDB capacities.
    Hybrid {
        slate_memory_bytes: u64,
        slate_disk_path: String,
        slate_disk_bytes: u64,
        object_store_disk_path: String,
        object_store_disk_bytes: u64,
    },
}

/// Cache configuration fixed for the lifetime of an embedded handle.
#[derive(Clone, Debug, PartialEq, Eq, uniffi::Record)]
pub struct EmbeddedCacheConfig {
    pub vector_memory_bytes: u64,
    pub mode: EmbeddedCacheMode,
}

impl TryFrom<EmbeddedCacheConfig> for db::config::CacheConfig {
    type Error = HelixError;

    fn try_from(value: EmbeddedCacheConfig) -> Result<Self, Self::Error> {
        let invalid = |msg: String| HelixError::InvalidConfig {
            error: helix_ast::error_code::QueryErrorCode::InvalidConfiguration.to_string(),
            msg,
        };
        let vector_memory = db::config::VectorMemorySettings::try_new(
            db::config::VectorMemoryBudget::bounded(value.vector_memory_bytes)
                .map_err(|error| invalid(error.to_string()))?,
            5,
        )
        .map_err(|error| invalid(error.to_string()))?;
        let mode = match value.mode {
            EmbeddedCacheMode::VectorMemoryOnly => db::config::CacheMode::VectorMemoryOnly,
            EmbeddedCacheMode::Memory => db::config::CacheMode::Memory {
                slate_db: db::config::SlateMemoryCacheConfig::try_new(
                    EMBEDDED_MEMORY_SLATE_BLOCK_BYTES,
                    EMBEDDED_MEMORY_SLATE_METADATA_BYTES,
                )
                .expect("embedded memory-cache capacities are nonzero"),
                slate_warm: Default::default(),
                fts: None,
            },
            EmbeddedCacheMode::Hybrid {
                slate_memory_bytes,
                slate_disk_path,
                slate_disk_bytes,
                object_store_disk_path,
                object_store_disk_bytes,
            } => {
                let to_usize = |name: &str, bytes: u64| {
                    usize::try_from(bytes).map_err(|_| {
                        invalid(format!("{name} exceeds this platform's addressable size"))
                    })
                };
                db::config::CacheMode::Hybrid {
                    slate_db: db::config::SlateHybridCacheConfig::try_new(
                        to_usize("Slate cache memory", slate_memory_bytes)?,
                        slate_disk_path,
                        to_usize("Slate cache disk capacity", slate_disk_bytes)?,
                    )
                    .map_err(|error| invalid(error.to_string()))?,
                    object_store: db::config::SlateObjectStoreCacheSettings::try_new(
                        object_store_disk_path,
                        Some(to_usize(
                            "object-store cache disk capacity",
                            object_store_disk_bytes,
                        )?),
                        OBJECT_STORE_PART_SIZE_BYTES,
                        false,
                        db::config::ObjectStoreWarmLevel::Off,
                        Some(std::time::Duration::from_secs(
                            OBJECT_STORE_SCAN_INTERVAL_SECS,
                        )),
                        OBJECT_STORE_MAX_OPEN_FILE_HANDLES,
                    )
                    .map_err(|error| invalid(error.to_string()))?,
                    slate_warm: Default::default(),
                    fts: None,
                }
            }
        };
        Ok(db::config::CacheConfig::new(vector_memory, mode))
    }
}

/// FFI-safe storage source for opening a HelixDB handle.
#[derive(Clone, Debug, PartialEq, Eq, uniffi::Enum)]
pub enum HelixDbSource {
    /// In-memory object storage, scoped by logical database path.
    InMemory { database: String },
    /// Local filesystem object storage rooted at `root`, scoped by database path.
    Disk { root: String, database: String },
    /// S3 or S3-compatible object storage.
    ObjectStorage {
        database: String,
        bucket: String,
        region: String,
        endpoint: Option<String>,
        allow_http: bool,
    },
}

impl From<HelixDbSource> for db::HelixDbSource {
    fn from(value: HelixDbSource) -> Self {
        match value {
            HelixDbSource::InMemory { database } => Self::InMemory { database },
            HelixDbSource::Disk { root, database } => Self::Disk {
                root: PathBuf::from(root),
                database,
            },
            HelixDbSource::ObjectStorage {
                database,
                bucket,
                region,
                endpoint,
                allow_http,
            } => Self::ObjectStorage {
                database,
                bucket: db::ObjectStorageBucket::S3 {
                    name: bucket,
                    region,
                    endpoint,
                    allow_http,
                },
            },
        }
    }
}

/// In-process HelixDB handle.
#[derive(uniffi::Object)]
pub struct HelixDB {
    inner: Arc<db::HelixDB>,
}

impl HelixDB {
    fn new(inner: db::HelixDB) -> Self {
        Self {
            inner: Arc::new(inner),
        }
    }
}

#[uniffi::export(async_runtime = "tokio")]
impl HelixDB {
    /// Open a read/write HelixDB handle.
    #[uniffi::constructor]
    pub async fn open(source: HelixDbSource) -> Result<Arc<Self>, HelixError> {
        let inner = runtime::run(db::HelixDB::open(source.into())).await??;
        Ok(Arc::new(Self::new(inner)))
    }

    /// Open a read/write handle with an explicit cache profile.
    #[uniffi::constructor]
    pub async fn open_with_config(
        source: HelixDbSource,
        cache: EmbeddedCacheConfig,
    ) -> Result<Arc<Self>, HelixError> {
        let cache = cache.try_into()?;
        let source = db::HelixDbSource::from(source);
        let config = source.embedded_default_config().with_cache(cache);
        let inner = runtime::run(db::HelixDB::open_with_config(source, config)).await??;
        Ok(Arc::new(Self::new(inner)))
    }

    /// Open a read-only HelixDB handle.
    #[uniffi::constructor]
    pub async fn open_reader(source: HelixDbSource) -> Result<Arc<Self>, HelixError> {
        let inner = runtime::run(db::HelixDB::open_reader(source.into())).await??;
        Ok(Arc::new(Self::new(inner)))
    }

    /// Open a read-only handle with an explicit cache profile.
    #[uniffi::constructor]
    pub async fn open_reader_with_config(
        source: HelixDbSource,
        cache: EmbeddedCacheConfig,
    ) -> Result<Arc<Self>, HelixError> {
        let cache = cache.try_into()?;
        let source = db::HelixDbSource::from(source);
        let config = source.embedded_default_config().with_cache(cache);
        let inner = runtime::run(db::HelixDB::open_reader_with_config(source, config)).await??;
        Ok(Arc::new(Self::new(inner)))
    }

    /// Execute an SDK-built query encoded as JSON bytes.
    pub async fn query_json(&self, request: Vec<u8>) -> Result<Vec<u8>, HelixError> {
        let inner = Arc::clone(&self.inner);
        Ok(runtime::run(async move { inner.query_json(&request).await }).await??)
    }

    /// Plan an SDK-built query encoded as JSON bytes without executing it,
    /// returning the same JSON as `POST /v2/query/explain`.
    pub async fn explain_query_json(&self, request: Vec<u8>) -> Result<Vec<u8>, HelixError> {
        let inner = Arc::clone(&self.inner);
        Ok(runtime::run(async move { inner.explain_query_json(&request).await }).await??)
    }

    /// Execute the Cypher JSON contract without a network transport.
    pub async fn cypher_json(&self, request: Vec<u8>) -> Result<Vec<u8>, HelixError> {
        let request = serde_json::from_slice::<db::cypher::Request>(&request)
            .map_err(HelixError::invalid_cypher_json)?;
        let inner = Arc::clone(&self.inner);
        let response = runtime::run(async move { inner.cypher_json(request).await }).await??;
        Ok(response.into_vec())
    }

    /// Plan a Cypher statement without executing it, returning the same JSON
    /// as `POST /v2/cypher/explain`. Planning a modifying statement writes nothing.
    pub async fn explain_cypher_json(&self, request: Vec<u8>) -> Result<Vec<u8>, HelixError> {
        let request = serde_json::from_slice::<db::cypher::Request>(&request)
            .map_err(HelixError::invalid_cypher_json)?;
        let inner = Arc::clone(&self.inner);
        let explanation =
            runtime::run(async move { inner.explain_cypher(request).await }).await??;
        serde_json::to_vec(&explanation).map_err(|e| HelixError::from(db::cypher::Error::Json(e)))
    }

    /// Translate one SQL statement to Cypher and execute it, returning the same
    /// JSON as `POST /v2/sql`.
    pub async fn sql_json(&self, request: Vec<u8>) -> Result<Vec<u8>, HelixError> {
        let request = serde_json::from_slice::<db::cypher::sql::request::Request>(&request)
            .map_err(HelixError::invalid_sql_json)?;
        let inner = Arc::clone(&self.inner);
        let response = runtime::run(async move { inner.sql_json(request).await }).await??;
        Ok(response.into_vec())
    }

    /// Plan a SQL statement's translation without executing it, returning the
    /// same JSON as `POST /v2/sql/explain`.
    pub async fn explain_sql_json(&self, request: Vec<u8>) -> Result<Vec<u8>, HelixError> {
        let request = serde_json::from_slice::<db::cypher::sql::request::Request>(&request)
            .map_err(HelixError::invalid_sql_json)?;
        let inner = Arc::clone(&self.inner);
        let explanation = runtime::run(async move { inner.explain_sql(request).await }).await??;
        serde_json::to_vec(&explanation).map_err(|e| HelixError::from(db::cypher::Error::Json(e)))
    }

    /// Execute one ordinary read request and construct a reusable native graph.
    pub async fn graph(
        &self,
        request: Vec<u8>,
        spec: NativeGraphLoadSpec,
    ) -> Result<Arc<NativeGraph>, NativeGraphError> {
        let inner = Arc::clone(&self.inner);
        let response = runtime::run(async move { inner.query_json(&request).await })
            .await
            .map_err(|error| NativeGraphError::Query {
                message: HelixError::from(error).to_string(),
            })?
            .map_err(|error| NativeGraphError::Query {
                message: error.to_string(),
            })?;
        graph_from_query_response(spec, response)
    }

    /// Close the underlying storage handle.
    pub async fn close(&self) -> Result<(), HelixError> {
        let inner = Arc::clone(&self.inner);
        Ok(runtime::run(async move { inner.close().await }).await??)
    }
}

#[cfg(test)]
mod tests {
    use std::collections::BTreeMap;

    use helix_ast::batch::read_batch;
    use helix_ast::query::QueryRequest;
    use helix_ast::traversal::g;

    use super::{
        EmbeddedCacheConfig, EmbeddedCacheMode, HelixDB, HelixDbSource,
        EMBEDDED_MEMORY_SLATE_BLOCK_BYTES, EMBEDDED_MEMORY_SLATE_METADATA_BYTES,
    };
    use crate::HelixError;

    #[test]
    fn embedded_cache_profiles_convert_to_validated_db_config() {
        for (mode, expected) in [
            (
                EmbeddedCacheMode::VectorMemoryOnly,
                db::config::CacheMode::VectorMemoryOnly,
            ),
            (
                EmbeddedCacheMode::Memory,
                db::config::CacheMode::Memory {
                    slate_db: db::config::SlateMemoryCacheConfig::try_new(
                        EMBEDDED_MEMORY_SLATE_BLOCK_BYTES,
                        EMBEDDED_MEMORY_SLATE_METADATA_BYTES,
                    )
                    .expect("embedded memory-cache capacities are nonzero"),
                    slate_warm: Default::default(),
                    fts: None,
                },
            ),
        ] {
            let config: db::config::CacheConfig = EmbeddedCacheConfig {
                vector_memory_bytes: 1_024,
                mode,
            }
            .try_into()
            .expect("portable profile should convert");
            assert_eq!(config.vector_memory().budget().bytes(), Some(1_024));
            assert_eq!(config.mode(), &expected);
        }

        let config: db::config::CacheConfig = EmbeddedCacheConfig {
            vector_memory_bytes: 2_048,
            mode: EmbeddedCacheMode::Hybrid {
                slate_memory_bytes: 4_096,
                slate_disk_path: "/tmp/helix-slate-cache".to_string(),
                slate_disk_bytes: 8_192,
                object_store_disk_path: "/tmp/helix-object-cache".to_string(),
                object_store_disk_bytes: 16_384,
            },
        }
        .try_into()
        .expect("hybrid profile should convert");
        let db::config::CacheMode::Hybrid {
            slate_db,
            object_store,
            ..
        } = config.mode()
        else {
            panic!("expected hybrid cache mode");
        };
        assert_eq!(slate_db.memory_bytes(), 4_096);
        assert_eq!(slate_db.disk().bytes(), 8_192);
        assert_eq!(
            object_store.root(),
            std::path::Path::new("/tmp/helix-object-cache")
        );
    }

    #[test]
    fn embedded_cache_profiles_reject_invalid_limits_and_paths() {
        let error = db::config::CacheConfig::try_from(EmbeddedCacheConfig {
            vector_memory_bytes: 0,
            mode: EmbeddedCacheMode::Memory,
        })
        .expect_err("zero vector budget must fail");
        assert!(matches!(error, HelixError::InvalidConfig { .. }));

        for mode in [
            EmbeddedCacheMode::Hybrid {
                slate_memory_bytes: 0,
                slate_disk_path: "/tmp/slate".to_string(),
                slate_disk_bytes: 1,
                object_store_disk_path: "/tmp/object".to_string(),
                object_store_disk_bytes: 1,
            },
            EmbeddedCacheMode::Hybrid {
                slate_memory_bytes: 1,
                slate_disk_path: String::new(),
                slate_disk_bytes: 1,
                object_store_disk_path: "/tmp/object".to_string(),
                object_store_disk_bytes: 1,
            },
            EmbeddedCacheMode::Hybrid {
                slate_memory_bytes: 1,
                slate_disk_path: "/tmp/slate".to_string(),
                slate_disk_bytes: 1,
                object_store_disk_path: String::new(),
                object_store_disk_bytes: 1,
            },
        ] {
            assert!(db::config::CacheConfig::try_from(EmbeddedCacheConfig {
                vector_memory_bytes: 1,
                mode,
            })
            .is_err());
        }
    }

    #[tokio::test]
    async fn configured_writer_and_reader_open_with_every_cache_profile() {
        let temporary = tempfile::tempdir().expect("temporary cache root");
        let modes = [
            EmbeddedCacheMode::VectorMemoryOnly,
            EmbeddedCacheMode::Memory,
            EmbeddedCacheMode::Hybrid {
                slate_memory_bytes: 4 * 1024 * 1024,
                slate_disk_path: temporary.path().join("slate").display().to_string(),
                slate_disk_bytes: 16 * 1024 * 1024,
                object_store_disk_path: temporary.path().join("object").display().to_string(),
                object_store_disk_bytes: 16 * 1024 * 1024,
            },
        ];

        for (index, mode) in modes.into_iter().enumerate() {
            let database_root = temporary.path().join(format!("database-{index}"));
            std::fs::create_dir_all(&database_root).expect("database root should exist");
            let source = HelixDbSource::Disk {
                root: database_root.display().to_string(),
                database: "configured-open".to_string(),
            };
            let cache = EmbeddedCacheConfig {
                vector_memory_bytes: 1024 * 1024,
                mode,
            };
            let writer = HelixDB::open_with_config(source.clone(), cache.clone())
                .await
                .expect("configured writer should open");
            assert_eq!(
                writer
                    .inner
                    .config()
                    .db()
                    .slate()
                    .to_writer_settings(None)
                    .flush_interval,
                Some(std::time::Duration::from_millis(3))
            );
            writer.close().await.expect("writer should close");

            let reader = HelixDB::open_reader_with_config(source, cache)
                .await
                .expect("configured reader should open");
            reader.close().await.expect("reader should close");
        }
    }

    #[tokio::test]
    async fn cypher_json_executes_and_explains_without_writing() {
        let db = HelixDB::open(HelixDbSource::InMemory {
            database: "uniffi-cypher".to_string(),
        })
        .await
        .expect("in-memory DB should open");

        let plan = db
            .explain_cypher_json(br#"{"query":"CREATE (:Planned)"}"#.to_vec())
            .await
            .expect("explain should plan a write");
        let plan: serde_json::Value = serde_json::from_slice(&plan).expect("plan is JSON");
        assert!(plan["operators"].is_array());

        let count = db
            .cypher_json(br#"{"query":"MATCH (n:Planned) RETURN count(n) AS n"}"#.to_vec())
            .await
            .expect("Cypher should execute");
        let count: serde_json::Value = serde_json::from_slice(&count).expect("rows are JSON");
        assert_eq!(count["rows"], serde_json::json!([[0]]));

        for (request, expected) in [
            (
                br#"{"query":"RETURN 1","limit":1}"#.to_vec(),
                "invalid_cypher_json",
            ),
            (
                br#"{"query":"RETURN missing"}"#.to_vec(),
                "syntax_error:compile:undefined_variable",
            ),
        ] {
            let HelixError::InvalidRequest { error, .. } = db
                .explain_cypher_json(request)
                .await
                .expect_err("invalid requests reject")
            else {
                panic!("expected an invalid request");
            };
            assert_eq!(error, expected);
        }
        db.close().await.expect("DB should close");
    }

    /// Both database error shapes for a conflict carry the same code, so only a
    /// write that really loses its commit shows which category callers get.
    #[tokio::test]
    async fn a_write_that_loses_its_commit_is_a_transaction_failure() {
        let db = HelixDB::open(HelixDbSource::InMemory {
            database: "uniffi-write-conflict".to_string(),
        })
        .await
        .expect("in-memory DB should open");
        db.cypher_json(br#"{"query":"CREATE (:Counter {n: 0})"}"#.to_vec())
            .await
            .expect("counter should be created");

        let mut committed = 0;
        let mut conflicts = 0;
        for _ in 0..200 {
            let mut writes = tokio::task::JoinSet::new();
            for _ in 0..8 {
                let db = std::sync::Arc::clone(&db);
                writes.spawn(async move {
                    db.cypher_json(br#"{"query":"MATCH (c:Counter) SET c.n = c.n + 1"}"#.to_vec())
                        .await
                });
            }
            while let Some(write) = writes.join_next().await {
                match write.expect("write task should not panic") {
                    Ok(_) => committed += 1,
                    Err(HelixError::Transaction { error, .. }) => {
                        assert_eq!(error, "transaction_conflict");
                        conflicts += 1;
                    }
                    Err(error) => panic!("unexpected write failure: {error:?}"),
                }
            }
            if conflicts > 0 {
                break;
            }
        }
        assert!(conflicts > 0, "no write lost its commit");

        let count = db
            .cypher_json(br#"{"query":"MATCH (c:Counter) RETURN c.n AS n"}"#.to_vec())
            .await
            .expect("counter should read");
        let count: serde_json::Value = serde_json::from_slice(&count).expect("rows are JSON");
        assert_eq!(count["rows"], serde_json::json!([[committed]]));
        db.close().await.expect("DB should close");
    }

    #[tokio::test]
    async fn sql_json_executes_and_explains_without_writing() {
        let db = HelixDB::open(HelixDbSource::InMemory {
            database: "uniffi-sql".to_string(),
        })
        .await
        .expect("in-memory DB should open");

        let plan = db
            .explain_sql_json(
                br#"{"query":"INSERT INTO Planned (name) VALUES (?)","parameters":["a"]}"#.to_vec(),
            )
            .await
            .expect("explain should plan a write");
        let plan: serde_json::Value = serde_json::from_slice(&plan).expect("plan is JSON");
        assert_eq!(plan["effect"], "Write");

        db.sql_json(
            br#"{"query":"INSERT INTO Person (name) VALUES (?)","parameters":["Ada"]}"#.to_vec(),
        )
        .await
        .expect("SQL should insert");
        let rejected = db
            .sql_json(br#"{"query":"SELECT (SELECT 1) FROM Person p"}"#.to_vec())
            .await
            .expect_err("subqueries are rejected");
        assert!(
            matches!(rejected, HelixError::InvalidRequest { error, .. } if error == "unsupported_feature:compile:procedures_and_subqueries")
        );
        let rows = db
            .sql_json(
                br#"{"query":"SELECT p.name FROM people p","mappings":{"tables":{"people":"Person"}}}"#
                    .to_vec(),
            )
            .await
            .expect("SQL should read");
        let rows: serde_json::Value = serde_json::from_slice(&rows).expect("rows are JSON");
        assert_eq!(rows["columns"], serde_json::json!(["p.name"]));
        assert_eq!(rows["rows"], serde_json::json!([["Ada"]]));
        let count = db
            .sql_json(br#"{"query":"SELECT count(*) FROM Planned"}"#.to_vec())
            .await
            .expect("SQL should count");
        let count: serde_json::Value = serde_json::from_slice(&count).expect("rows are JSON");
        assert_eq!(count["rows"], serde_json::json!([[0]]));

        for (request, expected) in [
            (
                br#"{"query":"SELECT 1","mapping":{}}"#.to_vec(),
                "invalid_sql_json",
            ),
            (
                br#"{"query":"SELEC 1"}"#.to_vec(),
                "syntax_error:compile:unexpected_syntax",
            ),
        ] {
            let HelixError::InvalidRequest { error, .. } = db
                .explain_sql_json(request)
                .await
                .expect_err("invalid requests reject")
            else {
                panic!("expected an invalid request");
            };
            assert_eq!(error, expected);
        }
        db.close().await.expect("DB should close");
    }

    #[tokio::test]
    async fn direct_helixdb_object_opens_queries_and_closes() {
        let db = HelixDB::open(HelixDbSource::InMemory {
            database: "uniffi-direct-query".to_string(),
        })
        .await
        .expect("in-memory DB should open");
        let request = QueryRequest::read(
            read_batch()
                .var_as("users", g().n_with_label("Missing").count())
                .returning(["users"]),
        )
        .to_json_bytes()
        .expect("request should serialize");

        let response = db
            .query_json(request)
            .await
            .expect("query_json should execute");
        let json: BTreeMap<String, u64> =
            simd_json::from_reader(&response[..]).expect("response should decode");

        assert_eq!(json.get("users"), Some(&0));
        db.close().await.expect("DB should close");
    }

    #[test]
    fn source_conversion_preserves_all_variants() {
        let db::HelixDbSource::InMemory { database } = HelixDbSource::InMemory {
            database: "mem".to_string(),
        }
        .into() else {
            panic!("expected in-memory source");
        };
        assert_eq!(database, "mem");

        let db::HelixDbSource::Disk { root, database } = HelixDbSource::Disk {
            root: "/tmp/helix".to_string(),
            database: "disk".to_string(),
        }
        .into() else {
            panic!("expected disk source");
        };
        assert_eq!(root, std::path::PathBuf::from("/tmp/helix"));
        assert_eq!(database, "disk");

        let db::HelixDbSource::ObjectStorage { database, bucket } = HelixDbSource::ObjectStorage {
            database: "os".to_string(),
            bucket: "bucket".to_string(),
            region: "region".to_string(),
            endpoint: Some("http://localhost:9000".to_string()),
            allow_http: true,
        }
        .into() else {
            panic!("expected object-storage source");
        };
        assert_eq!(database, "os");
        assert_eq!(
            bucket,
            db::ObjectStorageBucket::S3 {
                name: "bucket".to_string(),
                region: "region".to_string(),
                endpoint: Some("http://localhost:9000".to_string()),
                allow_http: true,
            }
        );
    }

    #[tokio::test]
    async fn direct_helixdb_query_json_maps_invalid_request_errors() {
        let db = HelixDB::open(HelixDbSource::InMemory {
            database: "uniffi-invalid-query".to_string(),
        })
        .await
        .expect("in-memory DB should open");

        let err = db
            .query_json(b"{".to_vec())
            .await
            .expect_err("invalid query JSON should fail");

        assert!(matches!(
            err,
            HelixError::InvalidRequest { error, msg }
                if error == "invalid_query_json"
                    && msg.starts_with("Query error: invalid query JSON:")
        ));
    }

    /// A query vector or a written vector property that an Active vector
    /// index rejects is the caller's mistake, with a fixed code and message.
    #[tokio::test(flavor = "multi_thread", worker_threads = 4)]
    async fn rejected_vectors_are_invalid_requests_with_a_fixed_code_and_message() {
        use helix_ast::batch::write_batch;
        use helix_ast::index::{IndexSpec, VectorDistanceMetric};
        use helix_ast::query::QueryValue;
        use helix_ast::value::PropertyInput;

        const LABEL: &str = "PinnedVector";
        let db = HelixDB::open(HelixDbSource::InMemory {
            database: "uniffi-vector-validation-errors".to_string(),
        })
        .await
        .expect("in-memory DB should open");
        for (property, metric) in [
            ("euclidean", VectorDistanceMetric::Euclidean),
            ("cosine", VectorDistanceMetric::Cosine),
            ("manhattan", VectorDistanceMetric::Manhattan),
        ] {
            let receipt = db
                .inner
                .query(QueryRequest::write(
                    write_batch()
                        .var_as(
                            "operation",
                            g().create_index_if_not_exists(IndexSpec::node_vector(
                                LABEL,
                                property,
                                std::num::NonZeroUsize::new(3).unwrap(),
                                metric,
                                None::<String>,
                            )),
                        )
                        .returning(["operation"]),
                ))
                .await
                .expect("vector index build is accepted");
            let operation_id = receipt["operation"]["operation_id"]
                .as_str()
                .expect("an accepted build names its operation")
                .to_owned();
            tokio::time::timeout(std::time::Duration::from_secs(30), async {
                loop {
                    let status = db
                        .inner
                        .query(QueryRequest::read(
                            read_batch()
                                .var_as("status", g().get_index_operation(operation_id.as_str()))
                                .returning(["status"]),
                        ))
                        .await
                        .expect("operation status reads");
                    match status["status"]["status"].as_str() {
                        Some("succeeded") => break,
                        Some("queued" | "running") => tokio::task::yield_now().await,
                        state => panic!("{property} build reached {state:?}"),
                    }
                }
            })
            .await
            .expect("an empty vector index activates within thirty seconds");
        }

        let search = |property: &str, vector: &[f32]| {
            QueryRequest::read(
                read_batch()
                    .var_as(
                        "ids",
                        g().vector_search_nodes_with(
                            LABEL,
                            property,
                            PropertyInput::param("query"),
                            1_usize,
                            None,
                        )
                        .id(),
                    )
                    .returning(["ids"]),
            )
            .with_parameter_value(
                "query",
                QueryValue::Array(vector.iter().copied().map(QueryValue::F32).collect()),
            )
        };
        let insert = |property: &str, vector: &[f32]| {
            QueryRequest::write(
                write_batch()
                    .var_as(
                        "id",
                        g().add_n(
                            LABEL,
                            vec![(property, PropertyInput::from(vector.to_vec()))],
                        )
                        .id(),
                    )
                    .returning(["id"]),
            )
        };
        let vectors: [(&str, &str, &[f32], &str, &str); 6] = [
            (
                "dimension mismatch",
                "euclidean",
                &[1.0, 2.0],
                "invalid_vector_dimension",
                "Invalid vector dimension: expected 3, got 2",
            ),
            (
                "not a number",
                "euclidean",
                &[1.0, f32::NAN, 3.0],
                "invalid_vector_component",
                "Invalid vector component at index 1: value must be finite",
            ),
            (
                "infinite",
                "cosine",
                &[1.0, 2.0, f32::NEG_INFINITY],
                "invalid_vector_component",
                "Invalid vector component at index 2: value must be finite",
            ),
            (
                "zero-norm cosine",
                "cosine",
                &[0.0, -0.0, 0.0],
                "zero_norm_cosine_vector",
                "Invalid cosine vector: norm must be non-zero",
            ),
            (
                "Euclidean magnitude",
                "euclidean",
                &[1.0, -1e19, 0.0],
                "vector_component_magnitude_exceeded",
                "Euclidean vector dimension 3 component 1 magnitude 10000000000000000000 exceeds \
                 inclusive maximum 3765425700000000000",
            ),
            (
                "Manhattan magnitude",
                "manhattan",
                &[3e37, 0.0, 0.0],
                "vector_component_magnitude_exceeded",
                "Manhattan vector dimension 3 component 0 magnitude \
                 30000000000000000000000000000000000000 exceeds inclusive maximum \
                 28356862000000000000000000000000000000",
            ),
        ];

        for (path, request) in [
            ("search", &search as &dyn Fn(&str, &[f32]) -> QueryRequest),
            ("insert", &insert),
        ] {
            for (case, property, vector, code, message) in vectors {
                // A non-finite query vector cannot be bound as a parameter.
                if path == "search" && !vector.iter().all(|value| value.is_finite()) {
                    continue;
                }
                let name = format!("{path}: {case}");
                let error = db
                    .inner
                    .query(request(property, vector))
                    .await
                    .expect_err(&name);
                let HelixError::InvalidRequest { error, msg } = HelixError::from(error) else {
                    panic!("{name}: not an invalid request");
                };
                assert_eq!((error.as_str(), msg.as_str()), (code, message), "{name}");
            }
        }
        db.close().await.expect("DB should close");
    }

    #[tokio::test]
    async fn direct_helixdb_query_json_maps_planner_errors() {
        let db = HelixDB::open(HelixDbSource::InMemory {
            database: "uniffi-planner-error".to_string(),
        })
        .await
        .expect("in-memory DB should open");
        let request = QueryRequest::read(
            read_batch()
                .var_as(
                    "matches",
                    g().text_search_nodes("Document", "body", "needle", 5, None),
                )
                .returning(["matches"]),
        );
        let body = simd_json::to_vec(&request).expect("query request should serialize");

        let err = db
            .query_json(body)
            .await
            .expect_err("missing text index should fail planning");

        assert!(matches!(
            err,
            HelixError::Planner { error, msg }
                if error == "index_not_found" && msg.starts_with("planner error: ")
        ));
    }
}
