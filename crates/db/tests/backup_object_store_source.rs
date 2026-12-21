//! `HelixDbSource::ObjectStore`: the database lives in exactly the store the
//! caller built, managed writers and readers share it, and its collector
//! advances GC boundary files where disk storage leaves them off.

use std::collections::BTreeSet;
use std::fmt;
use std::num::NonZeroU64;
use std::sync::{Arc, Mutex};
use std::time::{Duration, Instant};

use db::config::DbConfig;
use db::{HelixDB, HelixDbSource, ManagedWriterOpenIntent};
use futures::stream::BoxStream;
use futures::TryStreamExt as _;
use helix_ast::query::QueryRequest;
use helix_ast::value::PropertyInput;
use helix_ast::{batch, traversal};
use slatedb::config::{GarbageCollectorDirectoryOptions, GarbageCollectorOptions};
use slatedb::object_store::memory::InMemory;
use slatedb::object_store::path::Path;
use slatedb::object_store::{
    CopyOptions, GetOptions, GetResult, ListResult, MultipartUpload, ObjectMeta, ObjectStore,
    ObjectStoreExt as _, PutMultipartOptions, PutOptions, PutPayload, PutResult,
};

const DATABASE: &str = "db";

/// An in-memory store that records the location of every upload.
#[derive(Debug, Default)]
struct ObservedStore {
    inner: Arc<InMemory>,
    puts: Mutex<BTreeSet<Path>>,
}

impl ObservedStore {
    fn puts(&self) -> BTreeSet<Path> {
        self.puts.lock().expect("puts lock").clone()
    }

    fn record(&self, location: &Path) {
        self.puts
            .lock()
            .expect("puts lock")
            .insert(location.clone());
    }
}

impl fmt::Display for ObservedStore {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        formatter.write_str("observed-memory")
    }
}

#[async_trait::async_trait]
impl ObjectStore for ObservedStore {
    async fn put_opts(
        &self,
        location: &Path,
        payload: PutPayload,
        options: PutOptions,
    ) -> slatedb::object_store::Result<PutResult> {
        self.record(location);
        self.inner.put_opts(location, payload, options).await
    }

    async fn put_multipart_opts(
        &self,
        location: &Path,
        options: PutMultipartOptions,
    ) -> slatedb::object_store::Result<Box<dyn MultipartUpload>> {
        self.record(location);
        self.inner.put_multipart_opts(location, options).await
    }

    async fn get_opts(
        &self,
        location: &Path,
        options: GetOptions,
    ) -> slatedb::object_store::Result<GetResult> {
        self.inner.get_opts(location, options).await
    }

    fn delete_stream(
        &self,
        locations: BoxStream<'static, slatedb::object_store::Result<Path>>,
    ) -> BoxStream<'static, slatedb::object_store::Result<Path>> {
        self.inner.delete_stream(locations)
    }

    fn list(
        &self,
        prefix: Option<&Path>,
    ) -> BoxStream<'static, slatedb::object_store::Result<ObjectMeta>> {
        self.inner.list(prefix)
    }

    async fn list_with_delimiter(
        &self,
        prefix: Option<&Path>,
    ) -> slatedb::object_store::Result<ListResult> {
        self.inner.list_with_delimiter(prefix).await
    }

    async fn copy_opts(
        &self,
        from: &Path,
        to: &Path,
        options: CopyOptions,
    ) -> slatedb::object_store::Result<()> {
        self.record(to);
        self.inner.copy_opts(from, to, options).await
    }
}

fn source(store: Arc<dyn ObjectStore>) -> HelixDbSource {
    HelixDbSource::ObjectStore {
        database: DATABASE.to_string(),
        store,
    }
}

async fn add_doc(db: &HelixDB, name: &str) {
    db.query(QueryRequest::write(
        batch::write_batch()
            .var_as(
                "doc",
                traversal::g().add_n("Doc", vec![("name", PropertyInput::from(name))]),
            )
            .returning(Vec::<String>::new()),
    ))
    .await
    .expect("write lands");
}

async fn count(db: &HelixDB) -> u64 {
    let result = db
        .query(QueryRequest::read(
            batch::read_batch()
                .var_as("count", traversal::g().n_with_label("Doc").count())
                .returning(["count"]),
        ))
        .await
        .expect("count reads");
    result["count"].as_u64().expect("count is a number")
}

async fn objects(store: &dyn ObjectStore) -> BTreeSet<Path> {
    store
        .list(Some(&Path::from(DATABASE)))
        .map_ok(|meta| meta.location)
        .try_collect()
        .await
        .expect("store lists")
}

async fn wait_for_count(reader: &HelixDB, expected: u64) {
    let deadline = Instant::now() + Duration::from_secs(30);
    while count(reader).await != expected {
        assert!(Instant::now() < deadline, "the reader sees {expected} docs");
        tokio::time::sleep(Duration::from_millis(20)).await;
    }
}

#[tokio::test(flavor = "multi_thread")]
async fn backup_object_store_source_managed_writer_and_reader_share_the_callers_store() {
    let observed = Arc::new(ObservedStore::default());
    let caller: Arc<dyn ObjectStore> = Arc::clone(&observed) as Arc<dyn ObjectStore>;

    // A caller-built store gets the general runtime defaults, as object
    // storage does, and no telemetry deployment.
    let caller_source = source(Arc::clone(&caller));
    assert_eq!(
        format!("{:?}", caller_source.embedded_default_config()),
        format!("{:?}", DbConfig::new())
    );
    assert!(caller_source.telemetry_deployment_id().is_none());

    let writer = HelixDB::open_managed_writer_with_config(
        source(Arc::clone(&caller)),
        DbConfig::new(),
        NonZeroU64::new(1).expect("non-zero epoch"),
        ManagedWriterOpenIntent::Bootstrap,
    )
    .await
    .expect("managed writer bootstraps the caller's store");
    for name in ["alpha", "beta", "gamma"] {
        add_doc(&writer, name).await;
    }
    writer.flush_writer().await.expect("writer flushes");
    writer
        .flush_writer_memtable()
        .await
        .expect("memtable flushes");

    // A reader over the same caller store sees the writer's data while the
    // writer still runs.
    let reader = HelixDB::open_reader(source(Arc::clone(&caller)))
        .await
        .expect("reader opens");
    wait_for_count(&reader, 3).await;
    add_doc(&writer, "delta").await;
    writer.flush_writer().await.expect("writer flushes");
    wait_for_count(&reader, 4).await;
    assert_eq!(count(&writer).await, 4);
    reader.close().await.expect("reader closes");
    writer.close().await.expect("writer closes");

    // Every object the database holds was uploaded through the caller's
    // store: the manifest, the WAL and the flushed tables included.
    let puts = observed.puts();
    let stored = objects(observed.inner.as_ref()).await;
    assert!(!stored.is_empty());
    assert!(stored.is_subset(&puts), "{:?}", stored.difference(&puts));
    for directory in ["manifest", "wal", "compacted"] {
        let prefix = format!("{DATABASE}/{directory}/");
        assert!(
            puts.iter()
                .any(|location| location.as_ref().starts_with(&prefix)),
            "the writer uploaded {prefix}: {puts:?}"
        );
    }
    assert!(
        puts.iter()
            .all(|location| location.as_ref().starts_with(&format!("{DATABASE}/"))),
        "every upload lands under the database path: {puts:?}"
    );

    // No second store holds anything: the bare inner store alone opens with
    // all the data, and a managed failover writer recovers it.
    let bare: Arc<dyn ObjectStore> = Arc::clone(&observed.inner) as Arc<dyn ObjectStore>;
    let reader = HelixDB::open_reader(source(Arc::clone(&bare)))
        .await
        .expect("a reader opens the bare store");
    assert_eq!(count(&reader).await, 4);
    reader.close().await.expect("reader closes");
    let failover = HelixDB::open_managed_writer_with_config(
        source(Arc::clone(&caller)),
        DbConfig::new(),
        NonZeroU64::new(2).expect("non-zero epoch"),
        ManagedWriterOpenIntent::Failover,
    )
    .await
    .expect("failover writer opens");
    assert_eq!(count(&failover).await, 4);
    assert_eq!(failover.storage_writer_epoch(), NonZeroU64::new(2));
    failover.close().await.expect("failover writer closes");
}

fn collecting_manifests() -> DbConfig {
    let collect = GarbageCollectorDirectoryOptions {
        interval: Some(Duration::from_millis(50)),
        min_age: Duration::ZERO,
        dry_run: false,
    };
    DbConfig::new().with_slate_settings(slatedb::Settings {
        garbage_collector_options: Some(GarbageCollectorOptions {
            manifest_options: Some(collect),
            compactions_options: Some(collect),
            ..GarbageCollectorOptions::default()
        }),
        ..slatedb::Settings::default()
    })
}

async fn boundary(store: &dyn ObjectStore) -> Option<u64> {
    let location = Path::from(format!("{DATABASE}/gc/manifest.boundary"));
    let bytes = match store.get(&location).await {
        Ok(object) => object.bytes().await.expect("boundary reads"),
        Err(slatedb::object_store::Error::NotFound { .. }) => return None,
        Err(error) => panic!("boundary get: {error}"),
    };
    Some(
        std::str::from_utf8(&bytes)
            .expect("boundary is text")
            .trim()
            .parse()
            .expect("boundary is a manifest ID"),
    )
}

#[tokio::test(flavor = "multi_thread")]
async fn backup_object_store_source_advances_gc_boundary_files_where_disk_does_not() {
    let store: Arc<dyn ObjectStore> = Arc::new(InMemory::new());
    let db = HelixDB::open_with_config(source(Arc::clone(&store)), collecting_manifests())
        .await
        .expect("writer opens");
    let mut seen = Vec::new();
    let deadline = Instant::now() + Duration::from_secs(60);
    let mut round = 0;
    // The boundary advances past at least two values as manifests collect.
    while seen.len() < 2 {
        assert!(Instant::now() < deadline, "boundary advances: {seen:?}");
        add_doc(&db, &format!("doc-{round}")).await;
        db.flush_writer_memtable().await.expect("memtable flushes");
        round += 1;
        tokio::time::sleep(Duration::from_millis(100)).await;
        let Some(value) = boundary(store.as_ref()).await else {
            continue;
        };
        if seen.last() == Some(&value) {
            continue;
        }
        assert!(
            seen.last().is_none_or(|last| *last < value),
            "{seen:?} then {value}"
        );
        seen.push(value);
    }
    db.close().await.expect("writer closes");

    // Disk storage collects with the same settings and never writes one.
    let root = tempfile::tempdir().expect("disk root");
    let disk = || HelixDbSource::Disk {
        root: root.path().to_path_buf(),
        database: DATABASE.to_string(),
    };
    let db = HelixDB::open_with_config(disk(), collecting_manifests())
        .await
        .expect("disk writer opens");
    let manifests = || {
        std::fs::read_dir(root.path().join(DATABASE).join("manifest"))
            .map(|entries| entries.count())
            .unwrap_or_default()
    };
    let deadline = Instant::now() + Duration::from_secs(60);
    for round in 0..4 {
        add_doc(&db, &format!("disk-{round}")).await;
        db.flush_writer_memtable().await.expect("memtable flushes");
    }
    while manifests() > 1 {
        assert!(Instant::now() < deadline, "disk storage collects manifests");
        tokio::time::sleep(Duration::from_millis(20)).await;
    }
    db.close().await.expect("disk writer closes");
    assert!(!root.path().join(DATABASE).join("gc").exists());
}
