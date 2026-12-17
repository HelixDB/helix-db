use std::fmt;
use std::ops::Range;
use std::sync::Arc;

use bytes::Bytes;
use futures::stream::BoxStream;
use futures::{stream, StreamExt as _, TryStreamExt as _};
use slatedb::object_store::memory::InMemory;
use slatedb::object_store::{self, path::Path, ObjectStore, ObjectStoreExt as _};

use super::{CheckError, CheckName, CheckOptions, CheckReport, ClockSkewPolicy, Status};

/// One way a store can break the contract, or fail outright.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
enum Fault {
    /// Create-only puts overwrite and succeed, as MinIO before 2024-05 did.
    IgnoreCreate,
    /// Version-matched puts overwrite and succeed, creating missing keys.
    IgnoreUpdate,
    /// A refused conditional put still writes its bytes.
    WriteDespiteRefusal,
    /// A refused conditional put reports a generic error instead of
    /// AlreadyExists or Precondition.
    MisreportRefusal,
    /// Puts return neither an ETag nor a version.
    NoVersion,
    /// Custom metadata is dropped.
    DropMetadata,
    /// HEAD reports NotFound: no read-after-write consistency.
    StaleHead,
    /// HEAD fails with a generic error.
    HeadFails,
    /// Every put fails, as with credentials that cannot write.
    PutsFail,
    /// Every listing fails.
    ListFails,
    /// Every delete fails.
    DeleteFails,
    /// Every delete reports NotFound, as when another replica swept first.
    DeleteNotFound,
    /// The racing creates' winning response is lost and the client's retry
    /// gets AlreadyExists for its own write.
    LostRaceResponse,
    /// The store's clock is this far from the host's.
    Clock(chrono::TimeDelta),
}

/// An [`InMemory`] store with injected faults.
#[derive(Debug)]
struct Faulty {
    inner: InMemory,
    faults: Vec<Fault>,
}

impl Faulty {
    fn new(faults: impl IntoIterator<Item = Fault>) -> Arc<Self> {
        Arc::new(Self {
            inner: InMemory::new(),
            faults: faults.into_iter().collect(),
        })
    }

    fn has(&self, fault: Fault) -> bool {
        self.faults.contains(&fault)
    }

    fn clock(&self) -> chrono::TimeDelta {
        self.faults
            .iter()
            .find_map(|fault| match fault {
                Fault::Clock(offset) => Some(*offset),
                Fault::IgnoreCreate
                | Fault::IgnoreUpdate
                | Fault::WriteDespiteRefusal
                | Fault::MisreportRefusal
                | Fault::NoVersion
                | Fault::DropMetadata
                | Fault::StaleHead
                | Fault::HeadFails
                | Fault::PutsFail
                | Fault::ListFails
                | Fault::DeleteFails
                | Fault::DeleteNotFound
                | Fault::LostRaceResponse => None,
            })
            .unwrap_or_default()
    }
}

fn generic(what: &str) -> object_store::Error {
    object_store::Error::Generic {
        store: "Faulty",
        source: what.to_string().into(),
    }
}

impl fmt::Display for Faulty {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(f, "Faulty({:?})", self.faults)
    }
}

#[async_trait::async_trait]
impl ObjectStore for Faulty {
    async fn put_opts(
        &self,
        location: &Path,
        payload: object_store::PutPayload,
        mut opts: object_store::PutOptions,
    ) -> object_store::Result<object_store::PutResult> {
        if self.has(Fault::PutsFail) {
            return Err(generic("forbidden"));
        }
        if self.has(Fault::DropMetadata) {
            opts.attributes = object_store::Attributes::new();
        }
        opts.mode = match opts.mode {
            object_store::PutMode::Create if self.has(Fault::IgnoreCreate) => {
                object_store::PutMode::Overwrite
            }
            object_store::PutMode::Update(_) if self.has(Fault::IgnoreUpdate) => {
                object_store::PutMode::Overwrite
            }
            mode @ (object_store::PutMode::Overwrite
            | object_store::PutMode::Create
            | object_store::PutMode::Update(_)) => mode,
        };
        let racing = matches!(opts.mode, object_store::PutMode::Create)
            && location.filename() == Some("concurrent-create");
        match self.inner.put_opts(location, payload.clone(), opts).await {
            Ok(_) if racing && self.has(Fault::LostRaceResponse) => {
                Err(object_store::Error::AlreadyExists {
                    path: location.to_string(),
                    source: "retried after a lost response".into(),
                })
            }
            Ok(put) if self.has(Fault::NoVersion) => Ok(object_store::PutResult {
                e_tag: None,
                version: None,
                ..put
            }),
            Ok(put) => Ok(put),
            Err(
                refused @ (object_store::Error::AlreadyExists { .. }
                | object_store::Error::Precondition { .. }),
            ) => {
                if self.has(Fault::WriteDespiteRefusal) {
                    self.inner.put(location, payload).await?;
                }
                if self.has(Fault::MisreportRefusal) {
                    Err(generic("conflict"))
                } else {
                    Err(refused)
                }
            }
            Err(error) => Err(error),
        }
    }

    async fn put_multipart_opts(
        &self,
        location: &Path,
        opts: object_store::PutMultipartOptions,
    ) -> object_store::Result<Box<dyn object_store::MultipartUpload>> {
        self.inner.put_multipart_opts(location, opts).await
    }

    async fn get_opts(
        &self,
        location: &Path,
        options: object_store::GetOptions,
    ) -> object_store::Result<object_store::GetResult> {
        if options.head && self.has(Fault::StaleHead) {
            return Err(object_store::Error::NotFound {
                path: location.to_string(),
                source: "stale".into(),
            });
        }
        if options.head && self.has(Fault::HeadFails) {
            return Err(generic("head"));
        }
        let mut got = self.inner.get_opts(location, options).await?;
        got.meta.last_modified += self.clock();
        Ok(got)
    }

    async fn get_ranges(
        &self,
        location: &Path,
        ranges: &[Range<u64>],
    ) -> object_store::Result<Vec<Bytes>> {
        self.inner.get_ranges(location, ranges).await
    }

    fn delete_stream(
        &self,
        locations: BoxStream<'static, object_store::Result<Path>>,
    ) -> BoxStream<'static, object_store::Result<Path>> {
        match (
            self.has(Fault::DeleteFails),
            self.has(Fault::DeleteNotFound),
        ) {
            (true, _) => locations.map(|_| Err(generic("delete"))).boxed(),
            (false, true) => locations
                .map_ok(|path| path.to_string())
                .and_then(|path| async move {
                    Err::<Path, _>(object_store::Error::NotFound {
                        path,
                        source: "gone".into(),
                    })
                })
                .boxed(),
            (false, false) => self.inner.delete_stream(locations),
        }
    }

    fn list(
        &self,
        prefix: Option<&Path>,
    ) -> BoxStream<'static, object_store::Result<object_store::ObjectMeta>> {
        if self.has(Fault::ListFails) {
            return stream::once(async { Err(generic("list")) }).boxed();
        }
        let clock = self.clock();
        self.inner
            .list(prefix)
            .map_ok(move |mut meta| {
                meta.last_modified += clock;
                meta
            })
            .boxed()
    }

    async fn list_with_delimiter(
        &self,
        prefix: Option<&Path>,
    ) -> object_store::Result<object_store::ListResult> {
        if self.has(Fault::ListFails) {
            return Err(generic("list"));
        }
        self.inner.list_with_delimiter(prefix).await
    }

    async fn copy_opts(
        &self,
        from: &Path,
        to: &Path,
        options: object_store::CopyOptions,
    ) -> object_store::Result<()> {
        self.inner.copy_opts(from, to, options).await
    }
}

fn prefix() -> Path {
    Path::from("tenant/db")
}

async fn run(store: Arc<dyn ObjectStore>, policy: ClockSkewPolicy) -> CheckReport {
    super::run(store, &prefix(), CheckOptions { clock_skew: policy })
        .await
        .expect("the check runs")
}

fn failures(report: &CheckReport) -> Vec<CheckName> {
    report.failures().map(|check| check.name).collect()
}

fn detail(report: &CheckReport, name: CheckName) -> &str {
    &report
        .checks
        .iter()
        .find(|check| check.name == name)
        .expect("every check is reported")
        .detail
}

async fn keys(store: &dyn ObjectStore, under: &Path) -> Vec<String> {
    let mut keys = store
        .list(Some(under))
        .map_ok(|meta| meta.location.to_string())
        .try_collect::<Vec<_>>()
        .await
        .expect("lists");
    keys.sort();
    keys
}

#[tokio::test]
async fn a_conforming_store_passes_every_check_and_leaves_nothing_behind() {
    let store = Arc::new(InMemory::new());
    let report = run(store.clone(), ClockSkewPolicy::Fail).await;

    assert!(report.passed(), "{report:?}");
    assert_eq!(
        report
            .checks
            .iter()
            .map(|check| check.name)
            .collect::<Vec<_>>(),
        [
            CheckName::CreateOnlyTwice,
            CheckName::StaleIfMatch,
            CheckName::IfMatchMissingKey,
            CheckName::ConcurrentCreate,
            CheckName::MetadataRoundTrip,
            CheckName::HeadAfterPut,
            CheckName::ClockSkew,
        ]
    );
    assert!(report
        .checks
        .iter()
        .all(|check| check.status == Status::Pass));
    let skew = report.clock_skew_ms.expect("skew measured");
    assert!(skew.abs() < 1_000, "{skew}");
    assert!(!report.prefix_has_data);
    assert_eq!(report.stale_probes_swept, 0);
    assert!(keys(store.as_ref(), &prefix()).await.is_empty());
}

/// A retried winning put reports AlreadyExists for its own write; the stored
/// bytes still name one writer, so the check passes instead of aborting an
/// install on a flaky network.
#[tokio::test]
async fn a_retry_masking_the_race_winner_passes() {
    let report = run(
        Faulty::new([Fault::LostRaceResponse]),
        ClockSkewPolicy::Fail,
    )
    .await;

    assert!(report.passed(), "{report:?}");
    assert!(detail(&report, CheckName::ConcurrentCreate).contains("client retry"));
}

#[tokio::test]
async fn ignored_create_preconditions_fail_create_only_and_concurrent_create() {
    let report = run(Faulty::new([Fault::IgnoreCreate]), ClockSkewPolicy::Fail).await;

    assert!(!report.passed());
    assert_eq!(
        failures(&report),
        [CheckName::CreateOnlyTwice, CheckName::ConcurrentCreate]
    );
    assert!(detail(&report, CheckName::CreateOnlyTwice).contains("succeeded"));
    assert!(detail(&report, CheckName::ConcurrentCreate).starts_with("8 of 8"));
}

#[tokio::test]
async fn ignored_update_preconditions_fail_both_if_match_checks() {
    let report = run(Faulty::new([Fault::IgnoreUpdate]), ClockSkewPolicy::Fail).await;

    assert_eq!(
        failures(&report),
        [CheckName::StaleIfMatch, CheckName::IfMatchMissingKey]
    );
    assert!(detail(&report, CheckName::StaleIfMatch).contains("stale version"));
    assert!(detail(&report, CheckName::IfMatchMissingKey).contains("created it"));
}

#[tokio::test]
async fn a_store_ignoring_every_precondition_fails_the_report_and_its_json() {
    let report = run(
        Faulty::new([Fault::IgnoreCreate, Fault::IgnoreUpdate]),
        ClockSkewPolicy::Fail,
    )
    .await;

    assert_eq!(
        failures(&report),
        [
            CheckName::CreateOnlyTwice,
            CheckName::StaleIfMatch,
            CheckName::IfMatchMissingKey,
            CheckName::ConcurrentCreate,
        ]
    );
    let json = serde_json::to_value(&report).expect("serialises");
    assert_eq!(json["passed"], false);
    assert_eq!(json["checks"][0]["passed"], false);
    assert_eq!(json["checks"][0]["status"], "fail");
    assert_eq!(json["checks"][4]["passed"], true);
}

#[tokio::test]
async fn a_refusal_that_still_writes_fails_every_conditional_check() {
    let report = run(
        Faulty::new([Fault::WriteDespiteRefusal]),
        ClockSkewPolicy::Fail,
    )
    .await;

    assert_eq!(
        failures(&report),
        [
            CheckName::CreateOnlyTwice,
            CheckName::StaleIfMatch,
            CheckName::IfMatchMissingKey,
            CheckName::ConcurrentCreate,
        ]
    );
    assert!(detail(&report, CheckName::CreateOnlyTwice).contains("changed the object"));
    assert!(detail(&report, CheckName::StaleIfMatch).contains("changed the object"));
    assert!(detail(&report, CheckName::IfMatchMissingKey).contains("still created it"));
    assert!(detail(&report, CheckName::ConcurrentCreate).contains("won but the stored object"));
}

#[tokio::test]
async fn a_refusal_with_the_wrong_error_fails_every_conditional_check() {
    let report = run(
        Faulty::new([Fault::MisreportRefusal]),
        ClockSkewPolicy::Fail,
    )
    .await;

    assert_eq!(
        failures(&report),
        [
            CheckName::CreateOnlyTwice,
            CheckName::StaleIfMatch,
            CheckName::IfMatchMissingKey,
            CheckName::ConcurrentCreate,
        ]
    );
    assert!(detail(&report, CheckName::CreateOnlyTwice).contains("not AlreadyExists"));
    assert!(detail(&report, CheckName::StaleIfMatch).contains("not Precondition"));
    assert!(detail(&report, CheckName::IfMatchMissingKey).contains("not Precondition or NotFound"));
    assert!(detail(&report, CheckName::ConcurrentCreate).contains("not AlreadyExists"));
}

#[tokio::test]
async fn a_store_without_versions_fails_stale_if_match() {
    let report = run(Faulty::new([Fault::NoVersion]), ClockSkewPolicy::Fail).await;

    assert_eq!(failures(&report), [CheckName::StaleIfMatch]);
    assert!(detail(&report, CheckName::StaleIfMatch).contains("neither an ETag nor a version"));
}

#[tokio::test]
async fn dropped_metadata_fails_metadata_round_trip() {
    let report = run(Faulty::new([Fault::DropMetadata]), ClockSkewPolicy::Fail).await;

    assert_eq!(failures(&report), [CheckName::MetadataRoundTrip]);
    assert!(detail(&report, CheckName::MetadataRoundTrip).contains("None"));
}

#[tokio::test]
async fn a_stale_head_fails_every_check_that_reads_one() {
    let report = run(Faulty::new([Fault::StaleHead]), ClockSkewPolicy::Warn).await;

    // The missing-key check expects NotFound from HEAD, so it still passes.
    assert_eq!(
        failures(&report),
        [
            CheckName::MetadataRoundTrip,
            CheckName::HeadAfterPut,
            CheckName::ClockSkew,
        ]
    );
    assert!(detail(&report, CheckName::HeadAfterPut).contains("not read-after-write"));
    assert_eq!(report.clock_skew_ms, None);
    assert_eq!(
        serde_json::to_value(&report).expect("serialises")["clock_skew_ms"],
        serde_json::Value::Null
    );
}

#[tokio::test]
async fn a_failing_head_fails_the_missing_key_check_too() {
    let report = run(Faulty::new([Fault::HeadFails]), ClockSkewPolicy::Fail).await;

    assert_eq!(
        failures(&report),
        [
            CheckName::IfMatchMissingKey,
            CheckName::MetadataRoundTrip,
            CheckName::HeadAfterPut,
            CheckName::ClockSkew,
        ]
    );
    assert!(detail(&report, CheckName::IfMatchMissingKey).contains("HEAD of the missing key"));
}

#[tokio::test]
async fn failing_puts_fail_every_check_without_an_error() {
    let report = run(Faulty::new([Fault::PutsFail]), ClockSkewPolicy::Warn).await;

    assert_eq!(failures(&report).len(), 7);
    assert!(report
        .checks
        .iter()
        .all(|check| check.detail.contains("forbidden")));
}

#[tokio::test]
async fn clock_skew_fails_at_install_and_warns_at_startup() {
    for offset in [
        chrono::TimeDelta::minutes(3),
        -chrono::TimeDelta::minutes(3),
    ] {
        let installing = run(Faulty::new([Fault::Clock(offset)]), ClockSkewPolicy::Fail).await;
        assert_eq!(failures(&installing), [CheckName::ClockSkew]);
        let skew = installing.clock_skew_ms.expect("skew measured");
        assert!(
            (skew - offset.num_milliseconds()).abs() < 1_000,
            "{skew} vs {offset}"
        );

        let starting = run(Faulty::new([Fault::Clock(offset)]), ClockSkewPolicy::Warn).await;
        assert!(starting.passed());
        let clock = starting.checks.last().expect("clock check");
        assert_eq!(clock.status, Status::Warn);
        let json = serde_json::to_value(&starting).expect("serialises");
        assert_eq!(json["checks"][6]["passed"], true);
        assert_eq!(json["checks"][6]["status"], "warn");
    }

    let within = run(
        Faulty::new([Fault::Clock(chrono::TimeDelta::seconds(59))]),
        ClockSkewPolicy::Fail,
    )
    .await;
    assert!(within.passed(), "{within:?}");
}

#[tokio::test]
async fn clock_skew_above_the_startup_ceiling_fails_at_startup() {
    for offset in [
        chrono::TimeDelta::minutes(5),
        -chrono::TimeDelta::minutes(5),
        chrono::TimeDelta::hours(2),
    ] {
        let starting = run(Faulty::new([Fault::Clock(offset)]), ClockSkewPolicy::Warn).await;
        assert_eq!(failures(&starting), [CheckName::ClockSkew], "{offset}");
        assert!(!starting.passed());
    }

    let at_ceiling = run(
        Faulty::new([Fault::Clock(chrono::TimeDelta::seconds(238))]),
        ClockSkewPolicy::Warn,
    )
    .await;
    assert!(at_ceiling.passed(), "{at_ceiling:?}");
}

#[tokio::test]
async fn prefix_has_data_counts_everything_but_probes_under_the_prefix() {
    let cases: [(&[&str], bool); 5] = [
        (&[], false),
        (&["tenant/db/probe/other-replica/clock"], false),
        (
            &["tenant/db2/manifest/00000000000000000001.manifest"],
            false,
        ),
        (&["tenant/db/manifest/00000000000000000001.manifest"], true),
        (&["tenant/db/stray"], true),
    ];
    for (objects, has_data) in cases {
        let store = Arc::new(InMemory::new());
        for object in objects {
            store
                .put(&Path::from(*object), "x".into())
                .await
                .expect("seeds");
        }
        let report = run(store, ClockSkewPolicy::Fail).await;
        assert_eq!(report.prefix_has_data, has_data, "{objects:?}");
        assert!(report.passed());
    }
}

#[tokio::test]
async fn the_bucket_root_can_be_the_prefix() {
    let store = Arc::new(InMemory::new());
    let empty = super::run(store.clone(), &Path::default(), CheckOptions::default())
        .await
        .expect("runs");
    assert!(empty.passed() && !empty.prefix_has_data, "{empty:?}");

    store
        .put(&Path::from("manifest/1.manifest"), "x".into())
        .await
        .expect("seeds");
    let seeded = super::run(store, &Path::default(), CheckOptions::default())
        .await
        .expect("runs");
    assert!(seeded.prefix_has_data);
}

#[tokio::test]
async fn stale_probes_are_swept_and_nothing_else_is_touched() {
    let store = Faulty::new([Fault::Clock(-chrono::TimeDelta::hours(2))]);
    let data = Path::from("tenant/db/manifest/00000000000000000001.manifest");
    store.put(&data, "x".into()).await.expect("seeds");
    for object in [
        "tenant/db/probe/crashed/clock",
        "tenant/db/probe/crashed/metadata",
    ] {
        store
            .put(&Path::from(object), "x".into())
            .await
            .expect("seeds");
    }

    let report = run(store.clone(), ClockSkewPolicy::Warn).await;

    assert_eq!(report.stale_probes_swept, 2);
    assert!(report.prefix_has_data);
    assert_eq!(keys(store.as_ref(), &prefix()).await, [data.to_string()]);
}

#[tokio::test]
async fn fresh_probes_of_another_replica_are_not_swept() {
    let store = Arc::new(InMemory::new());
    let other = Path::from("tenant/db/probe/other-replica/clock");
    store.put(&other, "x".into()).await.expect("seeds");

    let report = run(store.clone(), ClockSkewPolicy::Fail).await;

    assert_eq!(report.stale_probes_swept, 0);
    assert_eq!(keys(store.as_ref(), &prefix()).await, [other.to_string()]);
}

/// Three replicas (the StatefulSet size), each on its own task of a
/// multi-thread runtime so their sweeps, probes and cleanups interleave.
#[tokio::test(flavor = "multi_thread", worker_threads = 3)]
async fn replicas_starting_together_all_pass() {
    let store: Arc<dyn ObjectStore> = Arc::new(InMemory::new());
    let replicas = (0..3)
        .map(|_| tokio::spawn(run(Arc::clone(&store), ClockSkewPolicy::Warn)))
        .collect::<Vec<_>>();
    for replica in futures::future::join_all(replicas).await {
        let report = replica.expect("replica task");
        assert!(report.passed(), "{report:?}");
    }
    assert!(keys(store.as_ref(), &prefix()).await.is_empty());
}

#[tokio::test]
async fn an_unlistable_store_is_an_error() {
    let error = super::run(
        Faulty::new([Fault::ListFails]),
        &prefix(),
        CheckOptions::default(),
    )
    .await
    .expect_err("cannot list");
    assert!(
        matches!(&error, CheckError::List { prefix, .. } if prefix.as_ref() == "tenant/db/probe"),
        "{error}"
    );
}

#[tokio::test]
async fn a_stale_probe_that_cannot_be_deleted_is_an_error() {
    let store = Faulty::new([
        Fault::DeleteFails,
        Fault::Clock(-chrono::TimeDelta::hours(2)),
    ]);
    store
        .put(&Path::from("tenant/db/probe/crashed/clock"), "x".into())
        .await
        .expect("seeds");

    let error = super::run(store, &prefix(), CheckOptions::default())
        .await
        .expect_err("cannot sweep");
    assert!(matches!(error, CheckError::Sweep { .. }), "{error}");
}

#[tokio::test]
async fn a_stale_probe_another_replica_already_swept_is_not_an_error() {
    let store = Faulty::new([
        Fault::DeleteNotFound,
        Fault::Clock(-chrono::TimeDelta::hours(2)),
    ]);
    store
        .put(&Path::from("tenant/db/probe/crashed/clock"), "x".into())
        .await
        .expect("seeds");

    let report = super::run(store, &prefix(), CheckOptions::default())
        .await
        .expect("a NotFound delete is a finished sweep");
    assert_eq!(report.stale_probes_swept, 1);
}

#[tokio::test]
async fn failing_cleanup_still_reports_and_leaves_probes_for_the_next_sweep() {
    let store = Faulty::new([Fault::DeleteFails]);

    let report = run(store.clone(), ClockSkewPolicy::Fail).await;

    assert!(report.passed(), "{report:?}");
    assert!(!keys(store.as_ref(), &prefix().join(super::PROBE_DIR))
        .await
        .is_empty());
}

#[test]
fn the_report_serialises_to_the_contract_shape() {
    let report = CheckReport {
        checks: vec![super::Check {
            name: CheckName::IfMatchMissingKey,
            status: Status::Pass,
            detail: "ok".to_string(),
        }],
        clock_skew_ms: Some(-12),
        prefix_has_data: true,
        stale_probes_swept: 3,
    };
    assert_eq!(
        serde_json::to_value(&report).expect("serialises"),
        serde_json::json!({
            "passed": true,
            "checks": [{
                "name": "if_match_missing_key",
                "passed": true,
                "status": "pass",
                "detail": "ok",
            }],
            "clock_skew_ms": -12,
            "prefix_has_data": true,
            "stale_probes_swept": 3,
        })
    );
}
