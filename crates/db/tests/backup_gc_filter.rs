//! `DbConfig::with_gc_filter`: a writer's collector asks the filter before it
//! deletes anything, runs with the settings' options, and never warns about a
//! second collector configuration.

use std::collections::{BTreeSet, HashSet};
use std::sync::atomic::{AtomicUsize, Ordering};
use std::sync::{Arc, Mutex, OnceLock};
use std::time::{Duration, Instant};

use db::config::DbConfig;
use db::{HelixDB, HelixDbSource};
use helix_ast::query::QueryRequest;
use helix_ast::value::PropertyInput;
use helix_ast::{batch, traversal};
use slatedb::config::{
    CompactorOptions, GarbageCollectorDirectoryOptions, GarbageCollectorOptions,
};
use slatedb::object_store::memory::InMemory;
use slatedb::object_store::path::Path;
use slatedb::object_store::{ObjectStore, ObjectStoreExt as _};
use slatedb::{GcFilter, ObjectMetadata, Settings};

const DATABASE: &str = "db";
const DOUBLE_CONFIG_WARNING: &str = "gc_builder and settings.garbage_collector_options both set";

/// Every `log` record of the test process.
struct Capture(Mutex<Vec<String>>);

impl log::Log for Capture {
    fn enabled(&self, metadata: &log::Metadata<'_>) -> bool {
        metadata.level() <= log::Level::Info
    }

    fn log(&self, record: &log::Record<'_>) {
        if self.enabled(record.metadata()) {
            self.0.lock().expect("capture lock").push(format!(
                "{}: {}",
                record.target(),
                record.args()
            ));
        }
    }

    fn flush(&self) {}
}

fn capture() -> &'static Capture {
    static CAPTURE: OnceLock<&'static Capture> = OnceLock::new();
    CAPTURE.get_or_init(|| {
        let capture: &'static Capture = Box::leak(Box::new(Capture(Mutex::default())));
        log::set_logger(capture).expect("the test installs the only logger");
        log::set_max_level(log::LevelFilter::Info);
        capture
    })
}

fn logs() -> Vec<String> {
    capture().0.lock().expect("capture lock").clone()
}

fn is_wal(location: &Path) -> bool {
    location.as_ref().contains("/wal/")
}

/// Vetoes every WAL candidate, passes everything else, and records both.
#[derive(Default)]
struct KeepWal {
    calls: AtomicUsize,
    wal_calls: AtomicUsize,
    kept: Mutex<BTreeSet<Path>>,
    passed: Mutex<BTreeSet<Path>>,
}

impl KeepWal {
    fn kept(&self) -> BTreeSet<Path> {
        self.kept.lock().expect("filter lock").clone()
    }

    fn passed(&self) -> BTreeSet<Path> {
        self.passed.lock().expect("filter lock").clone()
    }
}

#[async_trait::async_trait]
impl GcFilter for KeepWal {
    async fn filter(&self, candidates: HashSet<ObjectMetadata>) -> HashSet<ObjectMetadata> {
        self.calls.fetch_add(1, Ordering::SeqCst);
        let (wal, others): (HashSet<_>, HashSet<_>) = candidates
            .into_iter()
            .partition(|object| is_wal(&object.location));
        if !wal.is_empty() {
            self.wal_calls.fetch_add(1, Ordering::SeqCst);
        }
        self.kept
            .lock()
            .expect("filter lock")
            .extend(wal.into_iter().map(|object| object.location));
        self.passed
            .lock()
            .expect("filter lock")
            .extend(others.iter().map(|object| object.location.clone()));
        others
    }
}

/// Every collector task every 50 ms, with no minimum age, and a compactor
/// that polls often and protects its inputs only briefly, so replaced L0
/// tables become garbage within the test.
fn collecting() -> Settings {
    let collect = GarbageCollectorDirectoryOptions {
        interval: Some(Duration::from_millis(50)),
        min_age: Duration::ZERO,
        dry_run: false,
    };
    Settings {
        garbage_collector_options: Some(GarbageCollectorOptions {
            manifest_options: Some(collect),
            wal_options: Some(collect),
            compacted_options: Some(collect),
            compactions_options: Some(collect),
            ..GarbageCollectorOptions::default()
        }),
        compactor_options: Some(CompactorOptions {
            poll_interval: Duration::from_millis(100),
            commit_compacted_interval: Duration::from_millis(100),
            checkpoint_lifetime: Duration::from_millis(200),
            ..CompactorOptions::default()
        }),
        ..Settings::default()
    }
}

fn source(store: &Arc<dyn ObjectStore>) -> HelixDbSource {
    HelixDbSource::ObjectStore {
        database: DATABASE.to_string(),
        store: Arc::clone(store),
    }
}

/// One committed node, flushed out of the memtable into a new L0 table.
async fn write_and_flush(db: &HelixDB, round: usize) {
    db.query(QueryRequest::write(
        batch::write_batch()
            .var_as(
                "doc",
                traversal::g().add_n("Doc", vec![("round", PropertyInput::from(round as i64))]),
            )
            .returning(Vec::<String>::new()),
    ))
    .await
    .expect("write lands");
    db.flush_writer_memtable().await.expect("memtable flushes");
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

async fn exists(store: &Arc<dyn ObjectStore>, location: &Path) -> bool {
    match store.head(location).await {
        Ok(_) => true,
        Err(slatedb::object_store::Error::NotFound { .. }) => false,
        Err(error) => panic!("head {location}: {error}"),
    }
}

async fn wal_objects(store: &Arc<dyn ObjectStore>) -> BTreeSet<Path> {
    use futures::TryStreamExt as _;
    store
        .list(Some(&Path::from(format!("{DATABASE}/wal"))))
        .map_ok(|meta| meta.location)
        .try_collect()
        .await
        .expect("WAL lists")
}

#[tokio::test(flavor = "multi_thread")]
async fn backup_gc_filter_keeps_wal_through_collections_that_still_delete_the_rest() {
    capture();
    let store: Arc<dyn ObjectStore> = Arc::new(InMemory::new());
    let filter = Arc::new(KeepWal::default());
    let config = DbConfig::new()
        .with_slate_settings(collecting())
        .with_gc_filter(Arc::clone(&filter) as Arc<dyn GcFilter>);
    let db = HelixDB::open_with_config(source(&store), config)
        .await
        .expect("writer opens");

    // Keep flushing until the WAL task has offered WAL three times and both
    // a manifest and a compacted table went through the filter.
    let deadline = Instant::now() + Duration::from_secs(120);
    let mut rounds = 0;
    loop {
        write_and_flush(&db, rounds).await;
        rounds += 1;
        tokio::time::sleep(Duration::from_millis(100)).await;
        let passed = filter.passed();
        let passed_kind = |kind: &str| {
            passed
                .iter()
                .any(|location| location.as_ref().contains(&format!("/{kind}/")))
        };
        if filter.wal_calls.load(Ordering::SeqCst) >= 3
            && passed_kind("manifest")
            && passed_kind("compacted")
        {
            break;
        }
        assert!(
            Instant::now() < deadline,
            "collections after {rounds} rounds: wal offers {}, passed {passed:?}",
            filter.wal_calls.load(Ordering::SeqCst)
        );
    }

    // Every WAL object the collector offered is still there; everything the
    // filter let through is gone.
    let kept = filter.kept();
    assert!(!kept.is_empty());
    for location in &kept {
        assert!(exists(&store, location).await, "WAL {location} survives");
    }
    let passed = filter.passed();
    let deadline = Instant::now() + Duration::from_secs(30);
    for location in &passed {
        while exists(&store, location).await {
            assert!(Instant::now() < deadline, "{location} is collected");
            tokio::time::sleep(Duration::from_millis(20)).await;
        }
    }
    assert!(passed.iter().all(|location| !is_wal(location)));
    db.close().await.expect("writer closes");
    for location in &kept {
        assert!(
            exists(&store, location).await,
            "WAL {location} survives close"
        );
    }

    // Nothing the collector deleted was data the store still needs.
    let reader = HelixDB::open_reader(source(&store))
        .await
        .expect("reader opens");
    assert_eq!(count(&reader).await, rounds as u64);
    reader.close().await.expect("reader closes");

    let logs = logs();
    assert!(
        logs.iter().any(|line| line.starts_with("slatedb")),
        "the capture sees SlateDB's records"
    );
    assert!(
        !logs.iter().any(|line| line.contains(DOUBLE_CONFIG_WARNING)),
        "{logs:#?}"
    );
}

#[tokio::test(flavor = "multi_thread")]
async fn backup_gc_filter_control_without_a_filter_deletes_wal() {
    capture();
    let store: Arc<dyn ObjectStore> = Arc::new(InMemory::new());
    // A filter nobody attached hears nothing.
    let unattached = KeepWal::default();
    let db = HelixDB::open_with_config(
        source(&store),
        DbConfig::new().with_slate_settings(collecting()),
    )
    .await
    .expect("writer opens");
    let mut rounds = 0;
    write_and_flush(&db, rounds).await;
    rounds += 1;
    let early = wal_objects(&store).await;
    assert!(!early.is_empty());
    let deadline = Instant::now() + Duration::from_secs(60);
    loop {
        write_and_flush(&db, rounds).await;
        rounds += 1;
        tokio::time::sleep(Duration::from_millis(100)).await;
        let now = wal_objects(&store).await;
        if early.iter().any(|location| !now.contains(location)) {
            break;
        }
        assert!(Instant::now() < deadline, "the collector deletes old WAL");
    }
    assert_eq!(count(&db).await, rounds as u64);
    db.close().await.expect("writer closes");
    assert_eq!(unattached.calls.load(Ordering::SeqCst), 0);
    assert!(!logs()
        .iter()
        .any(|line| line.contains(DOUBLE_CONFIG_WARNING)));
}

#[tokio::test(flavor = "multi_thread")]
async fn backup_gc_filter_never_turns_a_disabled_collector_on() {
    capture();
    for settings in [
        Settings {
            garbage_collector_options: None,
            ..Settings::default()
        },
        Settings {
            garbage_collector_options: Some(GarbageCollectorOptions {
                manifest_options: None,
                wal_options: None,
                wal_fence_options: None,
                compacted_options: None,
                compactions_options: None,
                ..GarbageCollectorOptions::default()
            }),
            ..Settings::default()
        },
    ] {
        let store: Arc<dyn ObjectStore> = Arc::new(InMemory::new());
        let filter = Arc::new(KeepWal::default());
        let config = DbConfig::new()
            .with_slate_settings(settings)
            .with_gc_filter(Arc::clone(&filter) as Arc<dyn GcFilter>);
        let db = HelixDB::open_with_config(source(&store), config)
            .await
            .expect("writer opens");
        let first = {
            write_and_flush(&db, 0).await;
            wal_objects(&store).await
        };
        for round in 1..6 {
            write_and_flush(&db, round).await;
        }
        tokio::time::sleep(Duration::from_millis(300)).await;
        let now = wal_objects(&store).await;
        assert!(first.is_subset(&now), "no collector deletes WAL");
        assert_eq!(filter.calls.load(Ordering::SeqCst), 0);
        db.close().await.expect("writer closes");
    }
    assert!(!logs()
        .iter()
        .any(|line| line.contains(DOUBLE_CONFIG_WARNING)));
}

/// Control for the warning checks above: SlateDB's double-config warning,
/// when it fires, reaches the capture.
#[tokio::test]
async fn backup_gc_filter_capture_hears_the_double_config_warning() {
    capture();
    let store: Arc<dyn ObjectStore> = Arc::new(InMemory::new());
    let _builder = slatedb::Db::builder(DATABASE, Arc::clone(&store))
        .with_gc_builder(slatedb::GarbageCollectorBuilder::new(DATABASE, store))
        .with_settings(collecting());
    let logs = logs();
    assert!(
        logs.iter().any(|line| line.contains(DOUBLE_CONFIG_WARNING)),
        "{logs:#?}"
    );
}
