//! Compares durable write latency, throughput, and WAL upload/fsync rates
//! across WAL flush profiles on local disk (`LocalFileSystem::with_fsync(true)`)
//! and an S3-latency-modeled object store (or a live `S3_BUCKET` when set).

use std::fmt;
use std::num::NonZeroU64;
use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::Arc;
use std::time::{Duration, Instant};

use db::config::{DbConfig, WalFlushMode};
use db::HelixDB;
use futures::stream::BoxStream;
use helix_ast::prelude::*;
use helix_ast::query::{ObjectFields, QueryParamType, QueryRequest, QueryValue};
use slatedb::object_store::aws::AmazonS3Builder;
use slatedb::object_store::local::LocalFileSystem;
use slatedb::object_store::memory::InMemory;
use slatedb::object_store::path::Path;
use slatedb::object_store::{
    CopyOptions, GetOptions, GetResult, ListResult, MultipartUpload, ObjectMeta, ObjectStore,
    PutMultipartOptions, PutOptions, PutPayload, PutResult, Result as ObjectStoreResult,
};

#[derive(Debug)]
struct MeasuredObjectStore {
    inner: Arc<dyn ObjectStore>,
    put_latency: Duration,
    wal_puts: AtomicU64,
    wal_bytes: AtomicU64,
    all_puts: AtomicU64,
}

impl MeasuredObjectStore {
    fn new(inner: Arc<dyn ObjectStore>, put_latency: Duration) -> Self {
        Self {
            inner,
            put_latency,
            wal_puts: AtomicU64::new(0),
            wal_bytes: AtomicU64::new(0),
            all_puts: AtomicU64::new(0),
        }
    }

    fn reset(&self) {
        self.wal_puts.store(0, Ordering::Relaxed);
        self.wal_bytes.store(0, Ordering::Relaxed);
        self.all_puts.store(0, Ordering::Relaxed);
    }

    fn snapshot(&self) -> (u64, u64, u64) {
        (
            self.wal_puts.load(Ordering::Relaxed),
            self.wal_bytes.load(Ordering::Relaxed),
            self.all_puts.load(Ordering::Relaxed),
        )
    }

    fn is_wal(location: &Path) -> bool {
        location.as_ref().contains("/wal/")
    }
}

impl fmt::Display for MeasuredObjectStore {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str("durable-write-latency-measured-store")
    }
}

#[async_trait::async_trait]
impl ObjectStore for MeasuredObjectStore {
    async fn put_opts(
        &self,
        location: &Path,
        payload: PutPayload,
        options: PutOptions,
    ) -> ObjectStoreResult<PutResult> {
        let len = u64::try_from(payload.content_length()).unwrap_or(u64::MAX);
        if !self.put_latency.is_zero() {
            tokio::time::sleep(self.put_latency).await;
        }
        let result = self.inner.put_opts(location, payload, options).await;
        if result.is_ok() {
            self.all_puts.fetch_add(1, Ordering::Relaxed);
            if Self::is_wal(location) {
                self.wal_puts.fetch_add(1, Ordering::Relaxed);
                self.wal_bytes.fetch_add(len, Ordering::Relaxed);
            }
        }
        result
    }

    async fn put_multipart_opts(
        &self,
        location: &Path,
        options: PutMultipartOptions,
    ) -> ObjectStoreResult<Box<dyn MultipartUpload>> {
        self.inner.put_multipart_opts(location, options).await
    }

    async fn get_opts(&self, location: &Path, options: GetOptions) -> ObjectStoreResult<GetResult> {
        self.inner.get_opts(location, options).await
    }

    fn delete_stream(
        &self,
        locations: BoxStream<'static, ObjectStoreResult<Path>>,
    ) -> BoxStream<'static, ObjectStoreResult<Path>> {
        self.inner.delete_stream(locations)
    }

    fn list(&self, prefix: Option<&Path>) -> BoxStream<'static, ObjectStoreResult<ObjectMeta>> {
        self.inner.list(prefix)
    }

    async fn list_with_delimiter(&self, prefix: Option<&Path>) -> ObjectStoreResult<ListResult> {
        self.inner.list_with_delimiter(prefix).await
    }

    async fn copy_opts(
        &self,
        from: &Path,
        to: &Path,
        options: CopyOptions,
    ) -> ObjectStoreResult<()> {
        self.inner.copy_opts(from, to, options).await
    }
}

#[derive(Clone, Copy)]
enum BackendKind {
    LocalDiskFsync,
    S3Simulated25ms,
    S3Live,
}

impl BackendKind {
    fn label(self) -> &'static str {
        match self {
            Self::LocalDiskFsync => "local-disk-fsync",
            Self::S3Simulated25ms => "s3-sim-25ms",
            Self::S3Live => "s3-live",
        }
    }

    fn rate_unit(self) -> &'static str {
        match self {
            Self::LocalDiskFsync => "fsyncs/s",
            Self::S3Simulated25ms | Self::S3Live => "PUTs/s",
        }
    }
}

#[derive(Clone, Copy)]
struct Profile {
    name: &'static str,
    flush_interval_ms: Option<u64>,
    flush_mode: WalFlushMode,
}

impl Profile {
    fn db_config(self, disable_gc_boundary_files: bool) -> DbConfig {
        let mut settings = slatedb::Settings::default();
        if disable_gc_boundary_files && let Some(gc) = settings.garbage_collector_options.as_mut() {
            gc.boundary_files_enabled = false;
        }
        let config = DbConfig::new()
            .with_slate_settings(settings)
            .with_wal_flush_mode(self.flush_mode);
        match self.flush_interval_ms {
            Some(ms) => config.with_wal_flush_interval_ms(
                NonZeroU64::new(ms).expect("profile interval is nonzero"),
            ),
            None => config,
        }
    }
}

#[derive(Clone, Copy)]
enum Workload {
    SerialSmall,
    ConcurrentClients,
    MixedLargeBatches,
}

impl Workload {
    fn name(self) -> &'static str {
        match self {
            Self::SerialSmall => "serial-small",
            Self::ConcurrentClients => "concurrent-16",
            Self::MixedLargeBatches => "mixed-large-batch",
        }
    }
}

struct Stats {
    p50_ms: f64,
    p95_ms: f64,
    p99_ms: f64,
}

fn summarize(samples: &mut [Duration]) -> Stats {
    samples.sort_unstable();
    let pick = |q: f64| -> f64 {
        let idx = (((samples.len() - 1) as f64) * q).ceil() as usize;
        samples[idx.min(samples.len() - 1)].as_secs_f64() * 1000.0
    };
    Stats {
        p50_ms: pick(0.50),
        p95_ms: pick(0.95),
        p99_ms: pick(0.99),
    }
}

fn small_write_request(seq: i64) -> QueryRequest {
    QueryRequest::write(
        write_batch()
            .var_as(
                "node",
                g().add_n(
                    "ProjectionNode",
                    vec![
                        ("seq", PropertyInput::from(seq)),
                        ("payload", PropertyInput::from("interactive-durable-write")),
                    ],
                ),
            )
            .returning(Vec::<String>::new()),
    )
}

fn large_batch_request(batch_id: i64, rows_per_batch: usize) -> QueryRequest {
    let body = write_batch()
        .var_as(
            "row",
            g().add_n(
                "BatchNode",
                vec![
                    ("batch", PropertyInput::param("batch")),
                    ("idx", PropertyInput::param("idx")),
                    ("payload", PropertyInput::param("payload")),
                ],
            ),
        )
        .returning(Vec::<String>::new());
    let payload = "x".repeat(128);
    let rows = (0..rows_per_batch)
        .map(|idx| {
            QueryValue::Object(
                [
                    ("batch".to_string(), QueryValue::I64(batch_id)),
                    ("idx".to_string(), QueryValue::I64(idx as i64)),
                    ("payload".to_string(), QueryValue::String(payload.clone())),
                ]
                .into_iter()
                .collect(),
            )
        })
        .collect();
    let row_type = ObjectFields::new([
        ("batch".to_string(), QueryParamType::I64),
        ("idx".to_string(), QueryParamType::I64),
        ("payload".to_string(), QueryParamType::String),
    ])
    .expect("row fields are distinct");
    QueryRequest::write(write_batch().for_each_param("rows", body))
        .with_typed_parameter(
            "rows",
            QueryParamType::Array(Box::new(QueryParamType::Record(row_type))),
            QueryValue::Array(rows),
        )
        .expect("rows match declared type")
}

async fn open_fixture(
    backend: BackendKind,
    profile: Profile,
    run_id: &str,
) -> (
    Arc<HelixDB>,
    Arc<MeasuredObjectStore>,
    Option<tempfile::TempDir>,
) {
    let (inner, put_latency, disable_gc_boundary, temp_dir): (
        Arc<dyn ObjectStore>,
        Duration,
        bool,
        Option<tempfile::TempDir>,
    ) = match backend {
        BackendKind::LocalDiskFsync => {
            let dir = tempfile::tempdir().expect("tempdir creates");
            let fs = LocalFileSystem::new_with_prefix(dir.path())
                .expect("local fs opens")
                .with_fsync(true);
            (Arc::new(fs), Duration::ZERO, true, Some(dir))
        }
        BackendKind::S3Simulated25ms => (
            Arc::new(InMemory::new()),
            Duration::from_millis(25),
            false,
            None,
        ),
        BackendKind::S3Live => {
            let bucket = std::env::var("S3_BUCKET").expect("S3_BUCKET set");
            let region = std::env::var("S3_REGION")
                .or_else(|_| std::env::var("AWS_REGION"))
                .unwrap_or_else(|_| "us-east-1".to_string());
            let mut builder = AmazonS3Builder::from_env()
                .with_bucket_name(bucket)
                .with_region(region);
            if let Ok(endpoint) =
                std::env::var("AWS_ENDPOINT").or_else(|_| std::env::var("AWS_ENDPOINT_URL_S3"))
            {
                builder = builder.with_endpoint(endpoint);
            }
            if matches!(std::env::var("AWS_ALLOW_HTTP").as_deref(), Ok("true" | "1")) {
                builder = builder.with_allow_http(true);
            }
            (
                Arc::new(builder.build().expect("S3 store builds")),
                Duration::ZERO,
                false,
                None,
            )
        }
    };
    let measured = Arc::new(MeasuredObjectStore::new(inner, put_latency));
    let store: Arc<dyn ObjectStore> = Arc::clone(&measured) as Arc<dyn ObjectStore>;
    let config = profile.db_config(disable_gc_boundary);
    let db = Arc::new(
        HelixDB::open_with_object_store_and_config(format!("bench/{run_id}"), store, config)
            .await
            .expect("benchmark db opens"),
    );
    for warmup in 0..5_i64 {
        db.query(small_write_request(-1 - warmup))
            .await
            .expect("warmup write succeeds");
    }
    tokio::time::sleep(Duration::from_millis(250)).await;
    measured.reset();
    (db, measured, temp_dir)
}

async fn run_case(backend: BackendKind, profile: Profile, workload: Workload) {
    let run_id = format!("{}-{}-{}", backend.label(), profile.name, workload.name());
    let (db, measured, _temp_dir) = open_fixture(backend, profile, &run_id).await;
    let started = Instant::now();

    let (mut latencies, total_commits, total_nodes, detail) = match workload {
        Workload::SerialSmall => {
            let count = 30_usize;
            let mut samples = Vec::with_capacity(count);
            for i in 0..count {
                let t0 = Instant::now();
                db.query(small_write_request(i as i64))
                    .await
                    .expect("serial write succeeds");
                samples.push(t0.elapsed());
            }
            (samples, count, count, String::new())
        }
        Workload::ConcurrentClients => {
            let clients = 16_usize;
            let per_client = 15_usize;
            let mut handles = Vec::with_capacity(clients);
            for c in 0..clients {
                let db = Arc::clone(&db);
                handles.push(tokio::spawn(async move {
                    let mut samples = Vec::with_capacity(per_client);
                    for i in 0..per_client {
                        let seq = (c * per_client + i) as i64;
                        let t0 = Instant::now();
                        db.query(small_write_request(seq))
                            .await
                            .expect("concurrent write succeeds");
                        samples.push(t0.elapsed());
                    }
                    samples
                }));
            }
            let mut all = Vec::with_capacity(clients * per_client);
            for h in handles {
                all.extend(h.await.expect("client task joins"));
            }
            let total = all.len();
            (all, total, total, String::new())
        }
        Workload::MixedLargeBatches => {
            let small_clients = 8_usize;
            let small_per_client = 15_usize;
            let batch_clients = 2_usize;
            let batches_per_client = 10_usize;
            let rows_per_batch = 100_usize;

            let mut small_handles = Vec::with_capacity(small_clients);
            for c in 0..small_clients {
                let db = Arc::clone(&db);
                small_handles.push(tokio::spawn(async move {
                    let mut samples = Vec::with_capacity(small_per_client);
                    for i in 0..small_per_client {
                        let seq = (c * small_per_client + i) as i64;
                        let t0 = Instant::now();
                        db.query(small_write_request(seq))
                            .await
                            .expect("mixed small write succeeds");
                        samples.push(t0.elapsed());
                    }
                    samples
                }));
            }
            let mut batch_handles = Vec::with_capacity(batch_clients);
            for c in 0..batch_clients {
                let db = Arc::clone(&db);
                batch_handles.push(tokio::spawn(async move {
                    let mut samples = Vec::with_capacity(batches_per_client);
                    for i in 0..batches_per_client {
                        let batch_id = (c * batches_per_client + i) as i64;
                        let t0 = Instant::now();
                        db.query(large_batch_request(batch_id, rows_per_batch))
                            .await
                            .expect("mixed large batch succeeds");
                        samples.push(t0.elapsed());
                    }
                    samples
                }));
            }
            let mut small_lat = Vec::with_capacity(small_clients * small_per_client);
            for h in small_handles {
                small_lat.extend(h.await.expect("small client joins"));
            }
            let mut batch_lat = Vec::with_capacity(batch_clients * batches_per_client);
            for h in batch_handles {
                batch_lat.extend(h.await.expect("batch client joins"));
            }
            let small_stats = summarize(&mut small_lat);
            let batch_stats = summarize(&mut batch_lat);
            let mut all = Vec::with_capacity(small_lat.len() + batch_lat.len());
            all.extend_from_slice(&small_lat);
            all.extend_from_slice(&batch_lat);
            let total_commits = all.len();
            let total_nodes = small_lat.len() + batch_lat.len() * rows_per_batch;
            let detail = format!(
                "small p50/p95/p99={:.2}/{:.2}/{:.2}ms, batch100 p50/p95/p99={:.2}/{:.2}/{:.2}ms",
                small_stats.p50_ms,
                small_stats.p95_ms,
                small_stats.p99_ms,
                batch_stats.p50_ms,
                batch_stats.p95_ms,
                batch_stats.p99_ms,
            );
            (all, total_commits, total_nodes, detail)
        }
    };

    let elapsed = started.elapsed();
    let (wal_puts, wal_bytes, _all_puts) = measured.snapshot();
    let stats = summarize(&mut latencies);
    let secs = elapsed.as_secs_f64();
    let commits_per_sec = (total_commits as f64) / secs;
    let nodes_per_sec = (total_nodes as f64) / secs;
    let wal_rate = (wal_puts as f64) / secs;
    let commits_per_wal = if wal_puts > 0 {
        (total_commits as f64) / (wal_puts as f64)
    } else {
        0.0
    };
    println!(
        "| {} | {} | {} | {:.2} | {:.2} | {:.2} | {:.1} | {:.1} | {} ({:.1} {}) | {:.2} | {} | {} |",
        backend.label(),
        workload.name(),
        profile.name,
        stats.p50_ms,
        stats.p95_ms,
        stats.p99_ms,
        commits_per_sec,
        nodes_per_sec,
        wal_puts,
        wal_rate,
        backend.rate_unit(),
        commits_per_wal,
        wal_bytes,
        detail,
    );
    db.close().await.expect("benchmark db closes cleanly");
}

#[tokio::main(flavor = "multi_thread")]
async fn main() {
    let profiles = [
        Profile {
            name: "default-100ms",
            flush_interval_ms: None,
            flush_mode: WalFlushMode::Interval,
        },
        Profile {
            name: "interval-20ms",
            flush_interval_ms: Some(20),
            flush_mode: WalFlushMode::Interval,
        },
        Profile {
            name: "interval-5ms",
            flush_interval_ms: Some(5),
            flush_mode: WalFlushMode::Interval,
        },
        Profile {
            name: "coalesced",
            flush_interval_ms: None,
            flush_mode: WalFlushMode::Coalesced,
        },
    ];
    let workloads = [
        Workload::SerialSmall,
        Workload::ConcurrentClients,
        Workload::MixedLargeBatches,
    ];
    let mut backends = vec![BackendKind::LocalDiskFsync, BackendKind::S3Simulated25ms];
    if std::env::var("S3_BUCKET").is_ok() {
        backends.push(BackendKind::S3Live);
    }

    println!(
        "| Backend | Workload | Profile | p50 (ms) | p95 (ms) | p99 (ms) | Commits/s | Nodes/s | WAL uploads/fsyncs | Commits/WAL | WAL bytes | Detail |"
    );
    println!("| --- | --- | --- | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: | --- |");

    for backend in backends {
        for workload in workloads {
            for profile in profiles {
                run_case(backend, profile, workload).await;
            }
        }
    }
}
