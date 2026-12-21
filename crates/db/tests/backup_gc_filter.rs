//! `DbConfig::with_gc_filter`: a writer's collector asks the filter before it
//! deletes anything and runs with the settings' options. The checks that read
//! SlateDB's process-wide log (no collector when the settings disable it, no
//! double-config warning) live alone in `backup_gc_filter_logs.rs`.

use std::collections::{BTreeSet, HashSet};
use std::num::NonZeroU64;
use std::sync::atomic::{AtomicUsize, Ordering};
use std::sync::{Arc, Mutex};
use std::time::{Duration, Instant};

use db::config::DbConfig;
use db::{HelixDB, HelixDbSource, ManagedWriterOpenIntent};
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

/// The two ways a writer opens; both must hand the filter to the collector.
#[derive(Clone, Copy, Debug)]
enum Writer {
    Embedded,
    Managed,
}

#[tokio::test(flavor = "multi_thread")]
async fn backup_gc_filter_keeps_wal_through_collections_that_still_delete_the_rest() {
    keeps_wal_through_collections(Writer::Embedded).await;
}

#[tokio::test(flavor = "multi_thread")]
async fn backup_gc_filter_keeps_wal_for_a_managed_writer() {
    keeps_wal_through_collections(Writer::Managed).await;
}

async fn keeps_wal_through_collections(writer: Writer) {
    let store: Arc<dyn ObjectStore> = Arc::new(InMemory::new());
    let filter = Arc::new(KeepWal::default());
    let config = DbConfig::new()
        .with_slate_settings(collecting())
        .with_gc_filter(Arc::clone(&filter) as Arc<dyn GcFilter>);
    let db = match writer {
        Writer::Embedded => HelixDB::open_with_config(source(&store), config).await,
        Writer::Managed => {
            HelixDB::open_managed_writer_with_config(
                source(&store),
                config,
                NonZeroU64::new(1).expect("non-zero epoch"),
                ManagedWriterOpenIntent::Bootstrap,
            )
            .await
        }
    }
    .unwrap_or_else(|error| panic!("{writer:?} writer opens: {error}"));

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
}

#[tokio::test(flavor = "multi_thread")]
async fn backup_gc_filter_control_without_a_filter_deletes_wal() {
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
}

#[test]
fn backup_gc_filter_config_debug_names_the_filter_without_printing_it() {
    let plain = format!("{:?}", DbConfig::new());
    assert!(plain.contains("gc_filter: None"), "{plain}");
    let filtered =
        DbConfig::new().with_gc_filter(Arc::new(KeepWal::default()) as Arc<dyn GcFilter>);
    let printed = format!("{filtered:?}");
    assert!(printed.contains("gc_filter: Some(GcFilter)"), "{printed}");
    // The alternate form goes through the same slot.
    assert!(format!("{filtered:#?}").contains("GcFilter"));
}
