//! `DbConfig::with_gc_filter` checks that read SlateDB's `log` records: a
//! filter never turns a disabled collector on, and a writer never configures
//! its collector twice (SlateDB warns when it is given both a collector
//! builder and collector settings).
//!
//! The `log` logger is process-wide, so this target holds one test that runs
//! its cases in order and reads only the records of the case at hand: no
//! concurrent test in the same process can add records to a case's window.

use std::collections::{BTreeSet, HashSet};
use std::sync::atomic::{AtomicUsize, Ordering};
use std::sync::{Arc, Mutex, OnceLock};
use std::time::Duration;

use db::config::DbConfig;
use db::{HelixDB, HelixDbSource};
use helix_ast::query::QueryRequest;
use helix_ast::value::PropertyInput;
use helix_ast::{batch, traversal};
use slatedb::config::{
    GarbageCollectorDirectoryOptions, GarbageCollectorOptions, GarbageCollectorScheduleOptions,
};
use slatedb::object_store::memory::InMemory;
use slatedb::object_store::path::Path;
use slatedb::object_store::ObjectStore;
use slatedb::{GcFilter, ObjectMetadata, Settings};

const DATABASE: &str = "db";
const DOUBLE_CONFIG_WARNING: &str = "gc_builder and settings.garbage_collector_options both set";
/// SlateDB logs this when a collector it built stops, so only then.
const COLLECTOR_STOPPED: &str = "garbage collector shutdown";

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

/// The records logged since the capture held `start` of them.
fn logs_since(start: usize) -> Vec<String> {
    capture().0.lock().expect("capture lock")[start..].to_vec()
}

fn logged() -> usize {
    capture().0.lock().expect("capture lock").len()
}

/// Counts its calls and passes every candidate.
#[derive(Default)]
struct Counting(AtomicUsize);

#[async_trait::async_trait]
impl GcFilter for Counting {
    async fn filter(&self, candidates: HashSet<ObjectMetadata>) -> HashSet<ObjectMetadata> {
        self.0.fetch_add(1, Ordering::SeqCst);
        candidates
    }
}

fn source(store: &Arc<dyn ObjectStore>) -> HelixDbSource {
    HelixDbSource::ObjectStore {
        database: DATABASE.to_string(),
        store: Arc::clone(store),
    }
}

async fn write_and_flush(db: &HelixDB, round: i64) {
    db.query(QueryRequest::write(
        batch::write_batch()
            .var_as(
                "doc",
                traversal::g().add_n("Doc", vec![("round", PropertyInput::from(round))]),
            )
            .returning(Vec::<String>::new()),
    ))
    .await
    .expect("write lands");
    db.flush_writer_memtable().await.expect("memtable flushes");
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

/// What one case's writer did, read from its store, filter and log window.
struct Observed {
    collector_built: bool,
    double_config_warning: bool,
    filter_calls: usize,
    wal_kept: bool,
}

/// Opens a writer with a filter and `garbage_collector_options`, writes and
/// flushes for a while, closes it, and reports what happened.
async fn observe(garbage_collector_options: Option<GarbageCollectorOptions>) -> Observed {
    let start = logged();
    let store: Arc<dyn ObjectStore> = Arc::new(InMemory::new());
    let filter = Arc::new(Counting::default());
    let settings = Settings {
        garbage_collector_options,
        ..Settings::default()
    };
    let config = DbConfig::new()
        .with_slate_settings(settings)
        .with_gc_filter(Arc::clone(&filter) as Arc<dyn GcFilter>);
    let db = HelixDB::open_with_config(source(&store), config)
        .await
        .expect("writer opens");
    write_and_flush(&db, 0).await;
    let first = wal_objects(&store).await;
    assert!(!first.is_empty());
    for round in 1..6 {
        write_and_flush(&db, round).await;
    }
    tokio::time::sleep(Duration::from_millis(300)).await;
    let wal_kept = first.is_subset(&wal_objects(&store).await);
    db.close().await.expect("writer closes");
    let logs = logs_since(start);
    Observed {
        collector_built: logs.iter().any(|line| line.contains(COLLECTOR_STOPPED)),
        double_config_warning: logs.iter().any(|line| line.contains(DOUBLE_CONFIG_WARNING)),
        filter_calls: filter.0.load(Ordering::SeqCst),
        wal_kept,
    }
}

#[tokio::test(flavor = "multi_thread")]
async fn backup_gc_filter_logs_no_collector_when_disabled_and_never_a_double_config() {
    capture();
    let every_50ms = GarbageCollectorDirectoryOptions {
        interval: Some(Duration::from_millis(50)),
        min_age: Duration::ZERO,
        dry_run: false,
    };
    let all_none = GarbageCollectorOptions {
        manifest_options: None,
        wal_options: None,
        wal_fence_options: None,
        compacted_options: None,
        compactions_options: None,
        detach_options: None,
        ..GarbageCollectorOptions::default()
    };
    assert!(all_none.is_empty());

    // Disabled: no options, or options with every task off. The filter must
    // not build a collector of its own.
    for (case, options) in [
        ("no options", None),
        ("all-None options", Some(all_none.clone())),
    ] {
        let observed = observe(options).await;
        assert!(!observed.collector_built, "{case}: no collector runs");
        assert_eq!(observed.filter_calls, 0, "{case}");
        assert!(observed.wal_kept, "{case}: nothing deletes WAL");
        assert!(!observed.double_config_warning, "{case}");
    }

    // Enabled: one task is enough for a collector, and the filtered builder
    // takes the settings' options instead of sitting beside them.
    let detach_only = GarbageCollectorOptions {
        detach_options: Some(GarbageCollectorScheduleOptions {
            interval: Some(Duration::from_millis(50)),
        }),
        ..all_none.clone()
    };
    let wal_collecting = GarbageCollectorOptions {
        wal_options: Some(every_50ms),
        ..all_none
    };
    for (case, options) in [
        ("detach-only options", detach_only),
        ("WAL-collecting options", wal_collecting.clone()),
    ] {
        assert!(!options.is_empty());
        let observed = observe(Some(options)).await;
        assert!(observed.collector_built, "{case}: the collector runs");
        assert!(!observed.double_config_warning, "{case}");
    }

    // Control: SlateDB's double-config warning, when it fires, reaches the
    // capture, so its absence above means something.
    let start = logged();
    let store: Arc<dyn ObjectStore> = Arc::new(InMemory::new());
    let _builder = slatedb::Db::builder(DATABASE, Arc::clone(&store))
        .with_gc_builder(slatedb::GarbageCollectorBuilder::new(DATABASE, store))
        .with_settings(Settings {
            garbage_collector_options: Some(wal_collecting),
            ..Settings::default()
        });
    let logs = logs_since(start);
    assert!(
        logs.iter().any(|line| line.contains(DOUBLE_CONFIG_WARNING)),
        "{logs:#?}"
    );
}
