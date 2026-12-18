//! Contract tests for coalesced foreground WAL flushing: concurrency coalescing,
//! persistence across reopen, storage failure, shutdown, timeout, and drop safety.

use std::fmt;
use std::num::NonZeroU64;
use std::sync::atomic::{AtomicBool, AtomicU64, Ordering};
use std::sync::Arc;
use std::time::Duration;

use db::config::{DbConfig, WalFlushMode};
use db::encoding::v2::keys::scope::DataScope;
use db::execution_control::ExecutionControl;
use db::query_service::{HelixQueryService, QueryMode};
use db::HelixDB;
use futures::stream::BoxStream;
use helix_ast::prelude::*;
use helix_ast::query::QueryRequest;
use slatedb::object_store::local::LocalFileSystem;
use slatedb::object_store::memory::InMemory;
use slatedb::object_store::path::Path;
use slatedb::object_store::{
    CopyOptions, Error as ObjectStoreError, GetOptions, GetResult, ListResult, MultipartUpload,
    ObjectMeta, ObjectStore, PutMultipartOptions, PutOptions, PutPayload, PutResult,
    Result as ObjectStoreResult,
};
use tokio::sync::watch;

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum WalGate {
    Open,
    Held,
    Fail,
}

#[derive(Debug)]
struct ControlledWalStore {
    inner: Arc<dyn ObjectStore>,
    gate: watch::Sender<WalGate>,
    wal_puts: AtomicU64,
    wal_delay: Duration,
}

impl ControlledWalStore {
    fn new(inner: Arc<dyn ObjectStore>, wal_delay: Duration) -> Self {
        let (gate, _) = watch::channel(WalGate::Open);
        Self {
            inner,
            gate,
            wal_puts: AtomicU64::new(0),
            wal_delay,
        }
    }

    fn set_gate(&self, mode: WalGate) {
        self.gate.send_replace(mode);
    }

    fn wal_puts(&self) -> u64 {
        self.wal_puts.load(Ordering::Relaxed)
    }

    fn reset_wal_puts(&self) {
        self.wal_puts.store(0, Ordering::Relaxed);
    }

    fn is_wal(location: &Path) -> bool {
        location.as_ref().contains("/wal/")
    }
}

impl fmt::Display for ControlledWalStore {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str("controlled-wal-store")
    }
}

#[async_trait::async_trait]
impl ObjectStore for ControlledWalStore {
    async fn put_opts(
        &self,
        location: &Path,
        payload: PutPayload,
        options: PutOptions,
    ) -> ObjectStoreResult<PutResult> {
        if Self::is_wal(location) {
            let mut rx = self.gate.subscribe();
            let mode = *rx
                .wait_for(|state| *state != WalGate::Held)
                .await
                .map_err(|err| ObjectStoreError::Generic {
                    store: "controlled-wal-store",
                    source: Box::new(err),
                })?;
            if mode == WalGate::Fail {
                return Err(ObjectStoreError::NotSupported {
                    source: Box::new(std::io::Error::other("injected WAL upload failure")),
                });
            }
            if !self.wal_delay.is_zero() {
                tokio::time::sleep(self.wal_delay).await;
            }
            let result = self.inner.put_opts(location, payload, options).await;
            if result.is_ok() {
                self.wal_puts.fetch_add(1, Ordering::Relaxed);
            }
            return result;
        }
        self.inner.put_opts(location, payload, options).await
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

fn coalesced_config(disable_gc_boundary: bool, interval_ms: Option<u64>) -> DbConfig {
    let mut settings = slatedb::Settings::default();
    if disable_gc_boundary && let Some(gc) = settings.garbage_collector_options.as_mut() {
        gc.boundary_files_enabled = false;
    }
    let config = DbConfig::new()
        .with_slate_settings(settings)
        .with_wal_flush_mode(WalFlushMode::Coalesced);
    match interval_ms {
        Some(ms) => config.with_wal_flush_interval_ms(NonZeroU64::new(ms).unwrap()),
        None => config,
    }
}

fn write_node(seq: i64) -> QueryRequest {
    QueryRequest::write(
        write_batch()
            .var_as(
                "node",
                g().add_n("CoalescedItem", vec![("seq", PropertyInput::from(seq))]),
            )
            .returning(["node"]),
    )
}

fn count_nodes() -> QueryRequest {
    QueryRequest::read(
        read_batch()
            .var_as("total", g().n_with_label("CoalescedItem").count())
            .returning(["total"]),
    )
}

fn extract_count(response: &serde_json::Value) -> u64 {
    response["results"]["total"]
        .as_u64()
        .or_else(|| response["total"].as_u64())
        .unwrap_or_else(|| panic!("expected integer count in {response}"))
}

async fn open_coalesced_without_periodic_flush(
    name: &str,
    store: &Arc<ControlledWalStore>,
    disable_gc_boundary: bool,
) -> Arc<HelixDB> {
    let bootstrap_db = HelixDB::open_with_object_store_and_config(
        name,
        Arc::clone(store) as Arc<dyn ObjectStore>,
        coalesced_config(disable_gc_boundary, Some(10)),
    )
    .await
    .unwrap();
    bootstrap_db.close().await.unwrap();

    let mut settings = slatedb::Settings {
        flush_interval: None,
        ..Default::default()
    };
    if disable_gc_boundary && let Some(gc) = settings.garbage_collector_options.as_mut() {
        gc.boundary_files_enabled = false;
    }
    let config = DbConfig::new()
        .with_slate_settings(settings)
        .with_wal_flush_mode(WalFlushMode::Coalesced);
    let db = Arc::new(
        HelixDB::open_with_object_store_and_config(
            name,
            Arc::clone(store) as Arc<dyn ObjectStore>,
            config,
        )
        .await
        .unwrap(),
    );

    let lease_flusher = Arc::clone(&db);
    let warm_done = Arc::new(AtomicBool::new(false));
    let warm_done_flag = Arc::clone(&warm_done);
    let helper = tokio::spawn(async move {
        while !warm_done_flag.load(Ordering::Acquire) {
            tokio::time::sleep(Duration::from_millis(10)).await;
            let _ = lease_flusher.flush_writer().await;
        }
    });
    db.query(write_node(-1)).await.unwrap();
    warm_done.store(true, Ordering::Release);
    helper.await.unwrap();

    store.reset_wal_puts();
    db
}

#[tokio::test]
async fn coalesced_flush_coalesces_concurrent_writers_and_persists_across_reopen() {
    let dir = tempfile::tempdir().unwrap();
    let local: Arc<dyn ObjectStore> = Arc::new(
        LocalFileSystem::new_with_prefix(dir.path())
            .unwrap()
            .with_fsync(true),
    );
    let store = Arc::new(ControlledWalStore::new(local, Duration::from_millis(10)));
    let db = open_coalesced_without_periodic_flush("coalesced-concurrency", &store, true).await;

    let clients = 16_usize;
    let per_client = 3_usize;
    let total_commits = clients * per_client;
    let mut tasks = Vec::with_capacity(clients);
    for c in 0..clients {
        let db = Arc::clone(&db);
        tasks.push(tokio::spawn(async move {
            for i in 0..per_client {
                let seq = (c * per_client + i) as i64;
                db.query(write_node(seq)).await.unwrap();
            }
        }));
    }
    tokio::time::timeout(Duration::from_secs(10), async {
        for task in tasks {
            task.await.unwrap();
        }
    })
    .await
    .expect("foreground coalesced flushes complete with periodic flushing disabled");

    let wal_puts = store.wal_puts();
    assert!(wal_puts > 0, "at least one WAL upload ran");
    assert!(
        wal_puts < total_commits as u64,
        "expected coalescing across {total_commits} concurrent commits, observed {wal_puts} WAL puts"
    );

    db.close().await.unwrap();
    drop(db);

    let reopened = HelixDB::open(db::HelixDbSource::Disk {
        root: dir.path().to_path_buf(),
        database: "coalesced-concurrency".to_string(),
    })
    .await
    .unwrap();
    let response = reopened.query(count_nodes()).await.unwrap();
    let json = serde_json::to_value(&response).unwrap();
    assert_eq!(extract_count(&json), (total_commits + 1) as u64);
    reopened.close().await.unwrap();
}

#[tokio::test]
async fn coalesced_flush_storage_failure_never_acknowledges_uncertain_commit() {
    let store = Arc::new(ControlledWalStore::new(
        Arc::new(InMemory::new()),
        Duration::ZERO,
    ));
    let db = HelixDB::open_with_object_store_and_config(
        "coalesced-storage-failure",
        Arc::clone(&store) as Arc<dyn ObjectStore>,
        coalesced_config(false, None),
    )
    .await
    .unwrap();

    db.query(write_node(0)).await.unwrap();
    store.set_gate(WalGate::Fail);

    let result = tokio::time::timeout(Duration::from_secs(10), db.query(write_node(1)))
        .await
        .expect("storage failure ends the durable wait promptly");
    let Err(error) = result else {
        panic!("a failed WAL upload must never acknowledge a durable write");
    };
    assert!(
        !error.error_code().failure_class().rejects_before_commit(),
        "WAL failure after commit must remain an uncertain commit failure: {error}"
    );
    let _ = db.close().await;
}

#[tokio::test]
async fn coalesced_flush_shutdown_during_failed_wal_never_returns_success() {
    let store = Arc::new(ControlledWalStore::new(
        Arc::new(InMemory::new()),
        Duration::ZERO,
    ));
    let db = Arc::new(
        HelixDB::open_with_object_store_and_config(
            "coalesced-shutdown-failure",
            Arc::clone(&store) as Arc<dyn ObjectStore>,
            coalesced_config(false, None),
        )
        .await
        .unwrap(),
    );

    db.query(write_node(0)).await.unwrap();
    store.set_gate(WalGate::Held);

    let writer = Arc::clone(&db);
    let pending = tokio::spawn(async move { writer.query(write_node(1)).await });
    tokio::time::sleep(Duration::from_millis(100)).await;
    assert!(
        !pending.is_finished(),
        "commit must stay blocked while WAL uploads are held"
    );

    let closer = Arc::clone(&db);
    let close_task = tokio::spawn(async move { closer.close().await });
    tokio::time::sleep(Duration::from_millis(50)).await;
    store.set_gate(WalGate::Fail);

    let write_outcome = tokio::time::timeout(Duration::from_secs(10), pending)
        .await
        .expect("pending write exits when WAL fails during shutdown")
        .unwrap();
    assert!(
        write_outcome.is_err(),
        "commit whose WAL failed during shutdown must never return Ok"
    );
    let _ = tokio::time::timeout(Duration::from_secs(10), close_task)
        .await
        .expect("close finishes after WAL failure");
}

#[tokio::test]
async fn coalesced_flush_handles_durable_noop_after_applied_write_and_timeouts() {
    let store = Arc::new(ControlledWalStore::new(
        Arc::new(InMemory::new()),
        Duration::ZERO,
    ));
    let db =
        open_coalesced_without_periodic_flush("coalesced-noop-after-applied", &store, false).await;
    let service = HelixQueryService::new(Arc::clone(&db));

    service
        .execute_query_with_mode(write_node(1), QueryMode::ExecuteWithoutDurableWait)
        .await
        .unwrap();

    let noop = QueryRequest::write(
        write_batch()
            .var_as(
                "missing",
                g().n_with_label("DoesNotExist")
                    .set_property("flag", PropertyInput::from(true)),
            )
            .returning(Vec::<String>::new()),
    );

    tokio::time::timeout(
        Duration::from_secs(5),
        service.execute_query_with_mode(noop.clone(), QueryMode::Execute),
    )
    .await
    .expect("foreground coalesced flush makes observed applied write durable with periodic flushing disabled")
    .unwrap();
    assert!(
        store.wal_puts() > 0,
        "durable no-op must have triggered a foreground WAL flush"
    );

    store.set_gate(WalGate::Held);
    service
        .execute_query_with_mode(write_node(2), QueryMode::ExecuteWithoutDurableWait)
        .await
        .unwrap();

    let timed_out = tokio::time::timeout(
        Duration::from_secs(5),
        service.execute_query_with_mode_scoped_controlled(
            noop,
            QueryMode::Execute,
            DataScope::LegacyUnscoped,
            ExecutionControl::from_timeout(Duration::from_millis(150)),
        ),
    )
    .await
    .expect("deadline bounds no-op durable wait")
    .expect_err("stuck WAL must fail durable wait with timeout");
    assert!(
        timed_out.is_deadline_exceeded(),
        "unexpected error: {timed_out}"
    );

    store.set_gate(WalGate::Open);
    db.close().await.unwrap();
}

#[tokio::test]
async fn coalesced_flush_writer_drop_without_close_does_not_hang() {
    let dir = tempfile::tempdir().unwrap();
    let local: Arc<dyn ObjectStore> = Arc::new(
        LocalFileSystem::new_with_prefix(dir.path())
            .unwrap()
            .with_fsync(true),
    );
    let db = HelixDB::open_with_object_store_and_config(
        "coalesced-drop-without-close",
        local,
        coalesced_config(true, None),
    )
    .await
    .unwrap();
    db.query(write_node(42)).await.unwrap();
    drop(db);
    tokio::time::sleep(Duration::from_millis(20)).await;

    let reopened = HelixDB::open(db::HelixDbSource::Disk {
        root: dir.path().to_path_buf(),
        database: "coalesced-drop-without-close".to_string(),
    })
    .await
    .unwrap();
    let response = reopened.query(count_nodes()).await.unwrap();
    let json = serde_json::to_value(&response).unwrap();
    assert_eq!(extract_count(&json), 1);
    reopened.close().await.unwrap();
}
