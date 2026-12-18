//! A live check that an object store keeps the contract SlateDB's
//! single-writer fencing rests on, run before HelixDB trusts the store.
//!
//! SlateDB fences an older writer with create-only puts (`If-None-Match: *`)
//! and advances GC boundary files with version-matched overwrites
//! (`If-Match`). A store that ignores either precondition and answers 200 lets
//! two writers both acknowledge writes, and data is lost silently, so [`run`]
//! proves each primitive on the bucket itself instead of trusting a reported
//! version string.
//!
//! # Contract
//!
//! - Every probe object lives at `<prefix>/probe/<uuid>/<probe name>`, so
//!   replicas that start together never touch each other's keys. [`run`]
//!   deletes its own directory when it finishes, and sweeps probe objects that
//!   a crashed run left behind: only keys of exactly that shape, and only when
//!   they are older than [`STALE_PROBE_AGE`] by the store's own clock (the
//!   `Last-Modified` of this run's clock probe), so a host whose clock is off
//!   cannot sweep another replica's fresh probes. Nothing else under the
//!   prefix is ever written or deleted, even when the prefix is the bucket
//!   root and the customer has an unrelated `probe/` directory.
//! - A client retry of a conditional put that landed but whose response was
//!   lost (a 5xx, then `AlreadyExists` or `Precondition` for its own write) is
//!   recognised by reading the object back: every probe key is unique to this
//!   run, so bytes that match were written by this run.
//! - A store that behaves wrongly fails a check; [`run`] still returns `Ok`
//!   with [`CheckReport::passed`] false. `Err` ([`CheckError`]) means the
//!   check could not run at all: the prefix cannot be listed, or stale probes
//!   cannot be deleted.
//! - [`CheckReport`] serialises to the JSON the `hyperscale check-object-store`
//!   command prints and the on-prem installer reads.
//!
//! ```
//! use std::sync::Arc;
//!
//! use db::object_store_check::{self, CheckOptions};
//! use slatedb::object_store::{memory::InMemory, path::Path};
//!
//! # #[tokio::main(flavor = "current_thread")]
//! # async fn main() {
//! let store = Arc::new(InMemory::new());
//! let report = object_store_check::run(store, &Path::from("tenant/db"), CheckOptions::default())
//!     .await
//!     .expect("an in-memory store can be listed");
//! assert!(report.passed());
//! assert!(!report.prefix_has_data);
//!
//! let json = serde_json::to_value(&report).expect("a report serialises");
//! assert_eq!(json["passed"], true);
//! assert_eq!(json["checks"][0]["name"], "create_only_twice");
//! assert_eq!(json["checks"][0]["passed"], true);
//! # }
//! ```

use std::sync::Arc;

use futures::{future, stream, StreamExt as _, TryStreamExt as _};
use serde::ser::SerializeStruct as _;
use serde::Serialize;
use slatedb::object_store::{self, path::Path, ObjectStore, ObjectStoreExt as _};

/// The directory under the checked prefix that holds every probe object.
pub const PROBE_DIR: &str = "probe";

/// How many create-only puts race for one key in `concurrent_create`.
pub const CONCURRENT_CREATES: usize = 8;

/// The largest clock difference between the store and this host that passes.
///
/// SlateDB's garbage collector compares object timestamps from the store with
/// this host's clock against a `min_age` of 300 s, so a skew near that deletes
/// files a writer still needs.
pub const MAX_CLOCK_SKEW: chrono::TimeDelta = chrono::TimeDelta::seconds(60);

/// The largest clock difference a starting pod tolerates, with a warning,
/// under [`ClockSkewPolicy::Warn`].
///
/// Kept below the garbage collector's 300 s `min_age`, so a pod whose clock
/// has drifted far enough to let it delete files a writer still needs refuses
/// to start instead.
pub const MAX_STARTUP_CLOCK_SKEW: chrono::TimeDelta = chrono::TimeDelta::seconds(240);

/// Probe objects older than this, by the store's clock, are left over from a
/// run that crashed and are swept by the next one.
pub const STALE_PROBE_AGE: chrono::TimeDelta = chrono::TimeDelta::hours(1);

/// The file names a run writes under its `probe/<uuid>/` directory. The sweep
/// deletes only keys of that exact shape.
pub const PROBE_NAMES: [&str; 8] = [
    "create-only",
    "if-match",
    "if-match-source",
    "if-match-missing",
    "concurrent-create",
    "metadata",
    "head-after-put",
    "clock",
];

/// How many clock samples [`run`] takes at most, keeping the one with the
/// shortest PUT round trip.
pub const CLOCK_SAMPLES: usize = 3;

/// A clock sample whose PUT round trip is at most this long is kept without
/// taking another.
pub const GOOD_CLOCK_SAMPLE_RTT: chrono::TimeDelta = chrono::TimeDelta::seconds(2);

/// How coarse a store's `Last-Modified` can be: S3 truncates it to the second.
const LAST_MODIFIED_RESOLUTION: chrono::TimeDelta = chrono::TimeDelta::seconds(1);

/// The put-ID metadata key SlateDB stamps on every conditional put.
const PUT_ID_METADATA: &str = "slatedbputid";

/// How [`run`] treats a clock skew above [`MAX_CLOCK_SKEW`].
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub enum ClockSkewPolicy {
    /// The `clock_skew` check fails: the install-time check.
    #[default]
    Fail,
    /// The `clock_skew` check warns up to [`MAX_STARTUP_CLOCK_SKEW`], so
    /// ordinary NTP drift cannot turn a pod restart into an outage, and fails
    /// above it: the process-start check.
    Warn,
}

/// Options for [`run`].
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub struct CheckOptions {
    /// What a clock skew above [`MAX_CLOCK_SKEW`] does to the report.
    pub clock_skew: ClockSkewPolicy,
}

/// One check [`run`] performs, in the order it performs them.
#[derive(Clone, Copy, Debug, PartialEq, Eq, Serialize)]
#[serde(rename_all = "snake_case")]
pub enum CheckName {
    /// A second create-only put on an existing key is refused and the first
    /// object survives.
    CreateOnlyTwice,
    /// An overwrite matching the current version succeeds; one matching a
    /// stale version is refused and changes nothing.
    StaleIfMatch,
    /// A version-matched overwrite of a missing key is refused and creates
    /// nothing.
    IfMatchMissingKey,
    /// Of [`CONCURRENT_CREATES`] create-only puts racing for one key, exactly
    /// one succeeds and its bytes are the ones stored.
    ConcurrentCreate,
    /// Custom metadata on a put comes back on HEAD.
    MetadataRoundTrip,
    /// HEAD straight after a PUT sees the new object.
    HeadAfterPut,
    /// The store's clock is within [`MAX_CLOCK_SKEW`] of this host's, counting
    /// the PUT round trip and `Last-Modified` resolution as uncertainty.
    ClockSkew,
}

/// The outcome of one check.
#[derive(Clone, Copy, Debug, PartialEq, Eq, Serialize)]
#[serde(rename_all = "snake_case")]
pub enum Status {
    /// The store behaved as required.
    Pass,
    /// Outside the limit, but the options say not to fail on it.
    Warn,
    /// The store broke the contract, or the check's requests failed.
    Fail,
}

/// One check's result. Serialises as `{name, passed, status, detail}`, where
/// `passed` is false only for [`Status::Fail`].
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct Check {
    /// Which check.
    pub name: CheckName,
    /// Its outcome.
    pub status: Status,
    /// What the store did, for a person reading the report.
    pub detail: String,
}

impl Check {
    /// Whether this check did not fail.
    #[must_use]
    pub fn passed(&self) -> bool {
        self.status != Status::Fail
    }
}

impl Serialize for Check {
    fn serialize<S: serde::Serializer>(&self, serializer: S) -> Result<S::Ok, S::Error> {
        let mut check = serializer.serialize_struct("Check", 4)?;
        check.serialize_field("name", &self.name)?;
        check.serialize_field("passed", &self.passed())?;
        check.serialize_field("status", &self.status)?;
        check.serialize_field("detail", &self.detail)?;
        check.end()
    }
}

/// What [`run`] found. Serialises as `{passed, checks, clock_skew_ms,
/// prefix_has_data, stale_probes_swept}`.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct CheckReport {
    /// Every check, in [`CheckName`] order.
    pub checks: Vec<Check>,
    /// The store's clock minus this host's (the middle of the measured range),
    /// or `None` when the probe object's timestamp could not be read (the
    /// `clock_skew` check then fails).
    pub clock_skew_ms: Option<i64>,
    /// Whether any object exists under the prefix outside `probe/`: a virgin
    /// recovery anchor must not be seeded over it.
    pub prefix_has_data: bool,
    /// How many stale probe objects were deleted. Zero when the clock probe
    /// failed, because the sweep then has no store clock to age them by.
    pub stale_probes_swept: usize,
}

impl CheckReport {
    /// Whether no check failed.
    #[must_use]
    pub fn passed(&self) -> bool {
        self.checks.iter().all(Check::passed)
    }

    /// The checks that failed.
    pub fn failures(&self) -> impl Iterator<Item = &Check> {
        self.checks.iter().filter(|check| !check.passed())
    }
}

impl Serialize for CheckReport {
    fn serialize<S: serde::Serializer>(&self, serializer: S) -> Result<S::Ok, S::Error> {
        let mut report = serializer.serialize_struct("CheckReport", 5)?;
        report.serialize_field("passed", &self.passed())?;
        report.serialize_field("checks", &self.checks)?;
        report.serialize_field("clock_skew_ms", &self.clock_skew_ms)?;
        report.serialize_field("prefix_has_data", &self.prefix_has_data)?;
        report.serialize_field("stale_probes_swept", &self.stale_probes_swept)?;
        report.end()
    }
}

/// Why [`run`] could not check the store at all.
#[derive(Debug, thiserror::Error)]
pub enum CheckError {
    /// Listing under the prefix failed: the store is unreachable, or the
    /// credentials cannot list it.
    #[error("listing {prefix} failed: {source}")]
    List {
        /// The path that could not be listed.
        prefix: Path,
        /// The store's error.
        source: object_store::Error,
    },
    /// A stale probe object could not be deleted.
    #[error("deleting stale probe objects under {prefix} failed: {source}")]
    Sweep {
        /// The probe directory being swept.
        prefix: Path,
        /// The store's error.
        source: object_store::Error,
    },
}

/// Runs every [`CheckName`] against `store` under `<prefix>/probe/<uuid>/`.
///
/// Reports whether `prefix` already holds data first, then runs the checks
/// one after another, then sweeps stale probes by the store's clock, then
/// deletes its own probe directory. Failing to delete it only logs: the next
/// run sweeps it.
///
/// # Errors
///
/// [`CheckError`] when the prefix cannot be listed or stale probes cannot be
/// deleted; a store that breaks the contract is reported in the `Ok` report.
pub async fn run(
    store: Arc<dyn ObjectStore>,
    prefix: &Path,
    opts: CheckOptions,
) -> Result<CheckReport, CheckError> {
    let probe_root = prefix.clone().join(PROBE_DIR);

    let top_level = store
        .list_with_delimiter(Some(prefix))
        .await
        .map_err(|source| CheckError::List {
            prefix: prefix.clone(),
            source,
        })?;
    let prefix_has_data = !top_level.objects.is_empty()
        || top_level
            .common_prefixes
            .iter()
            .any(|common| *common != probe_root);

    let dir = probe_root.clone().join(uuid::Uuid::new_v4().to_string());
    let store = store.as_ref();
    let mut checks = [
        (
            CheckName::CreateOnlyTwice,
            create_only_twice(store, &dir).await,
        ),
        (CheckName::StaleIfMatch, stale_if_match(store, &dir).await),
        (
            CheckName::IfMatchMissingKey,
            if_match_missing_key(store, &dir).await,
        ),
        (
            CheckName::ConcurrentCreate,
            concurrent_create(store, &dir).await,
        ),
        (
            CheckName::MetadataRoundTrip,
            metadata_round_trip(store, &dir).await,
        ),
        (CheckName::HeadAfterPut, head_after_put(store, &dir).await),
    ]
    .into_iter()
    .map(|(name, verdict)| match verdict {
        Ok(detail) => Check {
            name,
            status: Status::Pass,
            detail,
        },
        Err(detail) => Check {
            name,
            status: Status::Fail,
            detail,
        },
    })
    .collect::<Vec<_>>();
    let clock = clock_skew(store, &dir, opts.clock_skew, &chrono::Utc::now).await;
    checks.push(clock.check);

    // Aged by the store's own clock, so a host whose clock is ahead of the
    // store cannot mistake another replica's in-flight probes for stale ones.
    let stale_probes_swept = match clock.store_now {
        Some(store_now) => sweep(store, &probe_root, store_now - STALE_PROBE_AGE).await?,
        None => {
            tracing::warn!(
                %probe_root,
                "object store check skipped the stale probe sweep: the clock probe failed"
            );
            0
        }
    };

    store
        .delete_stream(store.list(Some(&dir)).map_ok(|meta| meta.location).boxed())
        .try_collect::<Vec<_>>()
        .await
        .map_or_else(
            |error| {
                tracing::warn!(
                    %dir,
                    %error,
                    "object store check could not delete its probe objects; the next run sweeps them"
                );
            },
            drop,
        );
    Ok(CheckReport {
        checks,
        clock_skew_ms: clock.skew_ms,
        prefix_has_data,
        stale_probes_swept,
    })
}

/// Whether `location` is a probe object some run wrote: exactly
/// `<probe_root>/<uuid>/<one of PROBE_NAMES>`.
fn is_probe_object(probe_root: &Path, location: &Path) -> bool {
    let Some(parts) = location.prefix_match(probe_root) else {
        return false;
    };
    let parts = parts.collect::<Vec<_>>();
    let [run, name] = &parts[..] else {
        return false;
    };
    uuid::Uuid::parse_str(run.as_ref()).is_ok() && PROBE_NAMES.contains(&name.as_ref())
}

/// Deletes every probe object under `probe_root` last modified before
/// `cutoff`, returning how many it deleted.
async fn sweep(
    store: &dyn ObjectStore,
    probe_root: &Path,
    cutoff: chrono::DateTime<chrono::Utc>,
) -> Result<usize, CheckError> {
    let stale = store
        .list(Some(probe_root))
        .try_filter_map(|meta| {
            future::ready(Ok((meta.last_modified < cutoff
                && is_probe_object(probe_root, &meta.location))
            .then_some(meta.location)))
        })
        .try_collect::<Vec<_>>()
        .await
        .map_err(|source| CheckError::List {
            prefix: probe_root.clone(),
            source,
        })?;
    let swept = stale.len();
    store
        .delete_stream(stream::iter(stale).map(Ok).boxed())
        // A replica starting alongside may sweep the same object first.
        .map(|deleted| match deleted {
            Ok(path) => Ok(path),
            Err(object_store::Error::NotFound { path, .. }) => Ok(Path::from(path)),
            Err(error) => Err(error),
        })
        .try_collect::<Vec<_>>()
        .await
        .map_err(|source| CheckError::Sweep {
            prefix: probe_root.clone(),
            source,
        })?;
    Ok(swept)
}

/// A check's verdict: `Ok` with what passed, `Err` with what broke.
type Verdict = Result<String, String>;

async fn read(store: &dyn ObjectStore, path: &Path) -> Result<bytes::Bytes, String> {
    async { store.get(path).await?.bytes().await }
        .await
        .map_err(|error: object_store::Error| format!("reading {path} back failed: {error}"))
}

/// A create-only put of a key only this run writes, returning the version the
/// store gave it.
///
/// A put that landed but whose response was lost (a 5xx) is retried by the
/// client and refused with `AlreadyExists` for its own write. The key is under
/// this run's fresh UUID directory, so stored bytes equal to `bytes` prove the
/// first attempt landed, and that counts as created.
async fn create(
    store: &dyn ObjectStore,
    path: &Path,
    bytes: &'static str,
    attributes: object_store::Attributes,
) -> Result<object_store::UpdateVersion, String> {
    let opts = object_store::PutOptions {
        mode: object_store::PutMode::Create,
        attributes,
        ..Default::default()
    };
    match store.put_opts(path, bytes.into(), opts).await {
        Ok(put) => Ok(object_store::UpdateVersion {
            e_tag: put.e_tag,
            version: put.version,
        }),
        Err(refused @ object_store::Error::AlreadyExists { .. }) => {
            let landed = async {
                let got = store.get(path).await?;
                let meta = got.meta.clone();
                Ok::<_, object_store::Error>((meta, got.bytes().await?))
            }
            .await;
            match landed {
                Ok((meta, stored)) if stored == bytes => Ok(object_store::UpdateVersion {
                    e_tag: meta.e_tag,
                    version: meta.version,
                }),
                Ok(_) | Err(_) => Err(format!("a create-only put of a new key failed: {refused}")),
            }
        }
        Err(error) => Err(format!("a create-only put of a new key failed: {error}")),
    }
}

async fn create_only_twice(store: &dyn ObjectStore, dir: &Path) -> Verdict {
    let path = dir.clone().join("create-only");
    create(store, &path, "first", object_store::Attributes::new()).await?;
    match store
        .put_opts(&path, "second".into(), object_store::PutMode::Create.into())
        .await
    {
        Ok(_) => {
            return Err(
                "a second create-only put (If-None-Match: *) of an existing key succeeded: \
                        the store ignores create-only preconditions, so writer fencing is unsafe"
                    .to_string(),
            );
        }
        Err(object_store::Error::AlreadyExists { .. }) => {}
        Err(error) => {
            return Err(format!(
                "a second create-only put of an existing key failed with {error}, not AlreadyExists"
            ));
        }
    }
    let stored = read(store, &path).await?;
    if stored != "first" {
        return Err(format!(
            "the refused create-only put changed the object to {stored:?}"
        ));
    }
    Ok("a second create-only put was refused with AlreadyExists".to_string())
}

async fn stale_if_match(store: &dyn ObjectStore, dir: &Path) -> Verdict {
    let path = dir.clone().join("if-match");
    // S3 and Azure match the ETag, GCS the generation in `version`.
    let first = create(store, &path, "v1", object_store::Attributes::new()).await?;
    if first.e_tag.is_none() && first.version.is_none() {
        return Err("the store returned neither an ETag nor a version for a put".to_string());
    }
    match store
        .put_opts(
            &path,
            "v2".into(),
            object_store::PutMode::Update(first.clone()).into(),
        )
        .await
    {
        Ok(_) => {}
        // A client retry of an overwrite that landed is refused against its
        // own write; the stored bytes show whether it landed.
        Err(refused @ object_store::Error::Precondition { .. }) => {
            if read(store, &path).await.ok().as_deref() != Some(b"v2".as_slice()) {
                return Err(format!(
                    "an overwrite matching the current version failed: {refused}"
                ));
            }
        }
        Err(error) => {
            return Err(format!(
                "an overwrite matching the current version failed: {error}"
            ));
        }
    }
    match store
        .put_opts(
            &path,
            "v3".into(),
            object_store::PutMode::Update(first).into(),
        )
        .await
    {
        Ok(_) => {
            return Err(
                "an overwrite matching a stale version (If-Match) succeeded: the store \
                        ignores If-Match, so GC boundary files are unsafe"
                    .to_string(),
            );
        }
        Err(object_store::Error::Precondition { .. }) => {}
        Err(error) => {
            return Err(format!(
                "an overwrite matching a stale version failed with {error}, not Precondition"
            ));
        }
    }
    let stored = read(store, &path).await?;
    if stored != "v2" {
        return Err(format!(
            "the refused stale overwrite changed the object to {stored:?}"
        ));
    }
    Ok("an overwrite matching a stale version was refused with Precondition".to_string())
}

async fn if_match_missing_key(store: &dyn ObjectStore, dir: &Path) -> Verdict {
    let source = dir.clone().join("if-match-source");
    let version = create(store, &source, "source", object_store::Attributes::new()).await?;
    let missing = dir.clone().join("if-match-missing");
    match store
        .put_opts(
            &missing,
            "created".into(),
            object_store::PutMode::Update(version).into(),
        )
        .await
    {
        Ok(_) => {
            return Err(
                "an overwrite conditioned on a version (If-Match) of a missing key \
                        succeeded and created it"
                    .to_string(),
            );
        }
        Err(object_store::Error::Precondition { .. } | object_store::Error::NotFound { .. }) => {}
        Err(error) => {
            return Err(format!(
                "an overwrite of a missing key failed with {error}, not Precondition or NotFound"
            ));
        }
    }
    match store.head(&missing).await {
        Err(object_store::Error::NotFound { .. }) => {
            Ok("an overwrite of a missing key was refused and created nothing".to_string())
        }
        Ok(_) => Err("a refused overwrite of a missing key still created it".to_string()),
        Err(error) => Err(format!("HEAD of the missing key failed: {error}")),
    }
}

async fn concurrent_create(store: &dyn ObjectStore, dir: &Path) -> Verdict {
    let path = dir.clone().join("concurrent-create");
    let outcomes = future::join_all((0..CONCURRENT_CREATES).map(|writer| {
        let path = &path;
        async move {
            store
                .put_opts(
                    path,
                    writer.to_string().into(),
                    object_store::PutMode::Create.into(),
                )
                .await
        }
    }))
    .await;
    let winners = outcomes
        .into_iter()
        .enumerate()
        .map(|(writer, outcome)| match outcome {
            Ok(_) => Ok(Some(writer)),
            Err(object_store::Error::AlreadyExists { .. }) => Ok(None),
            Err(error) => Err(format!(
                "a racing create-only put failed with {error}, not AlreadyExists"
            )),
        })
        .collect::<Result<Vec<_>, _>>()?
        .into_iter()
        .flatten()
        .collect::<Vec<_>>();
    let stored = read(store, &path).await?;
    // A client retry of a winning put whose response was lost reports
    // AlreadyExists for its own write, so no writer saw Ok. The stored bytes
    // still name exactly one writer, which is the property that matters.
    let retried_winner = std::str::from_utf8(&stored)
        .ok()
        .and_then(|stored| stored.parse::<usize>().ok())
        .filter(|writer| winners.is_empty() && *writer < CONCURRENT_CREATES);
    if let Some(writer) = retried_winner {
        return Ok(format!(
            "no racing create-only put reported success, but the stored object is writer \
             {writer}'s: a client retry masked its win"
        ));
    }
    let [winner] = winners[..] else {
        return Err(format!(
            "{} of {CONCURRENT_CREATES} racing create-only puts on one key succeeded; exactly one \
             must, or two writers can both believe they hold the fence",
            winners.len()
        ));
    };
    if stored != winner.to_string() {
        return Err(format!(
            "racing put {winner} won but the stored object is {stored:?}"
        ));
    }
    Ok(format!(
        "exactly one of {CONCURRENT_CREATES} racing create-only puts succeeded"
    ))
}

async fn metadata_round_trip(store: &dyn ObjectStore, dir: &Path) -> Verdict {
    let path = dir.clone().join("metadata");
    let key = object_store::Attribute::Metadata(PUT_ID_METADATA.into());
    let put_id = uuid::Uuid::new_v4().to_string();
    let mut attributes = object_store::Attributes::new();
    attributes.insert(key.clone(), put_id.clone().into());
    create(store, &path, "metadata", attributes)
        .await
        .map_err(|error| format!("a put with custom metadata failed: {error}"))?;
    let head = store
        .get_opts(
            &path,
            object_store::GetOptions {
                head: true,
                ..Default::default()
            },
        )
        .await
        .map_err(|error| format!("HEAD of the object with metadata failed: {error}"))?;
    match head.attributes.get(&key).map(AsRef::as_ref) {
        Some(read) if read == put_id => Ok(format!("metadata {PUT_ID_METADATA} came back on HEAD")),
        read => Err(format!(
            "metadata {PUT_ID_METADATA} came back as {read:?}, not {put_id:?}: SlateDB cannot \
             prove a retried put landed"
        )),
    }
}

async fn head_after_put(store: &dyn ObjectStore, dir: &Path) -> Verdict {
    let path = dir.clone().join("head-after-put");
    let put = store
        .put(&path, "head".into())
        .await
        .map_err(|error| format!("a put failed: {error}"))?;
    let meta = store.head(&path).await.map_err(|error| {
        format!("HEAD straight after a PUT failed: {error}: the store is not read-after-write consistent")
    })?;
    if meta.size != 4 {
        return Err(format!(
            "HEAD straight after a 4-byte PUT reported {} bytes",
            meta.size
        ));
    }
    match (put.e_tag, meta.e_tag) {
        (Some(put), Some(head)) if put != head => Err(format!(
            "HEAD straight after a PUT returned ETag {head}, the PUT returned {put}"
        )),
        (Some(_) | None, Some(_) | None) => Ok("HEAD straight after a PUT saw it".to_string()),
    }
}

/// What [`clock_skew`] measured.
struct ClockSample {
    /// The `clock_skew` check.
    check: Check,
    /// The middle of the measured skew range, in milliseconds.
    skew_ms: Option<i64>,
    /// The store's clock when the probe landed: its `Last-Modified`.
    store_now: Option<chrono::DateTime<chrono::Utc>>,
}

/// Measures the store's clock against this host's from a fresh object's
/// `Last-Modified`, which S3 reports to the second.
///
/// The store stamped the object at some point between this host's `before`
/// and `after`, which a slow or retried PUT can push minutes apart, and
/// `Last-Modified` may be truncated by up to a second. So the skew is only
/// known to lie in `[last_modified - after, last_modified + 1 s - before]`.
/// Up to [`CLOCK_SAMPLES`] samples are taken, stopping at the first whose
/// round trip is at most [`GOOD_CLOCK_SAMPLE_RTT`], and the narrowest range is
/// judged by its worst end, so a slow PUT can never hide a skew past the
/// limit. `now` is this host's clock.
async fn clock_skew(
    store: &dyn ObjectStore,
    dir: &Path,
    policy: ClockSkewPolicy,
    now: &(dyn Fn() -> chrono::DateTime<chrono::Utc> + Sync),
) -> ClockSample {
    let failed = |detail| ClockSample {
        check: Check {
            name: CheckName::ClockSkew,
            status: Status::Fail,
            detail,
        },
        skew_ms: None,
        store_now: None,
    };
    let path = dir.clone().join("clock");
    // (before, after, last_modified) of the sample with the shortest round trip.
    let mut best: Option<[chrono::DateTime<chrono::Utc>; 3]> = None;
    for _ in 0..CLOCK_SAMPLES {
        let before = now();
        match store.put(&path, "clock".into()).await {
            Ok(_) => {}
            Err(error) => return failed(format!("a put failed: {error}")),
        }
        let after = now();
        let last_modified = match store.head(&path).await {
            Ok(meta) => meta.last_modified,
            Err(error) => return failed(format!("HEAD after a put failed: {error}")),
        };
        best = Some(match best {
            Some(kept @ [kept_before, kept_after, _])
                if kept_after - kept_before <= after - before =>
            {
                kept
            }
            Some(_) | None => [before, after, last_modified],
        });
        if after - before <= GOOD_CLOCK_SAMPLE_RTT {
            break;
        }
    }
    let [before, after, last_modified] =
        best.expect("CLOCK_SAMPLES is at least one, and every failed sample returned");
    let low = last_modified - after;
    let high = last_modified + LAST_MODIFIED_RESOLUTION - before;
    let skew = low + (high - low) / 2;
    let worst = low.abs().max(high.abs());
    let limit = match policy {
        ClockSkewPolicy::Fail => MAX_CLOCK_SKEW,
        ClockSkewPolicy::Warn => MAX_STARTUP_CLOCK_SKEW,
    };
    let status = match (worst <= MAX_CLOCK_SKEW, worst <= limit) {
        (true, _) => Status::Pass,
        (false, true) => Status::Warn,
        (false, false) => Status::Fail,
    };
    let detail = format!(
        "the store's clock is {} to {} ms from this host's (PUT round trip {} ms; pass up to \
         {} ms, fail above {} ms); SlateDB's garbage collector compares the two",
        low.num_milliseconds(),
        high.num_milliseconds(),
        (after - before).num_milliseconds(),
        MAX_CLOCK_SKEW.num_milliseconds(),
        limit.num_milliseconds()
    );
    ClockSample {
        check: Check {
            name: CheckName::ClockSkew,
            status,
            detail,
        },
        skew_ms: Some(skew.num_milliseconds()),
        store_now: Some(last_modified),
    }
}

#[cfg(test)]
mod tests;
