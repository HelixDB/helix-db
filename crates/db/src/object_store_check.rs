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
//! - Every probe object lives under `<prefix>/probe/<uuid>/`, so replicas that
//!   start together never touch each other's keys. [`run`] deletes its own
//!   directory when it finishes, and first sweeps any `probe/*` object older
//!   than [`STALE_PROBE_AGE`] that a crashed run left behind. Nothing outside
//!   `<prefix>/probe/` is ever written or deleted.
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
/// has drifted far enough to let it delete files a writer still needs, or to
/// sweep other replicas' fresh probes, refuses to start instead.
pub const MAX_STARTUP_CLOCK_SKEW: chrono::TimeDelta = chrono::TimeDelta::seconds(240);

/// Probe objects older than this, by this host's clock, are left over from a
/// run that crashed and are swept at the start of the next one.
pub const STALE_PROBE_AGE: chrono::TimeDelta = chrono::TimeDelta::hours(1);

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
    /// The store's clock is within [`MAX_CLOCK_SKEW`] of this host's.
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
    /// The store's clock minus this host's, or `None` when the probe object's
    /// timestamp could not be read (the `clock_skew` check then fails).
    pub clock_skew_ms: Option<i64>,
    /// Whether any object exists under the prefix outside `probe/`: a virgin
    /// recovery anchor must not be seeded over it.
    pub prefix_has_data: bool,
    /// How many stale probe objects were deleted before the checks ran.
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
/// Sweeps stale probes and reports whether `prefix` already holds data first,
/// then runs the checks one after another, then deletes its own probe
/// directory. Failing to delete it only logs: the next run sweeps it.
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

    let cutoff = chrono::Utc::now() - STALE_PROBE_AGE;
    let stale = store
        .list(Some(&probe_root))
        .try_filter_map(|meta| {
            future::ready(Ok((meta.last_modified < cutoff).then_some(meta.location)))
        })
        .try_collect::<Vec<_>>()
        .await
        .map_err(|source| CheckError::List {
            prefix: probe_root.clone(),
            source,
        })?;
    let stale_probes_swept = stale.len();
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
    let (clock_skew_ms, clock_check) = clock_skew(store, &dir, opts.clock_skew).await;
    checks.push(clock_check);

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
        clock_skew_ms,
        prefix_has_data,
        stale_probes_swept,
    })
}

/// A check's verdict: `Ok` with what passed, `Err` with what broke.
type Verdict = Result<String, String>;

async fn read(store: &dyn ObjectStore, path: &Path) -> Result<bytes::Bytes, String> {
    async { store.get(path).await?.bytes().await }
        .await
        .map_err(|error: object_store::Error| format!("reading {path} back failed: {error}"))
}

async fn create_only_twice(store: &dyn ObjectStore, dir: &Path) -> Verdict {
    let path = dir.clone().join("create-only");
    store
        .put_opts(&path, "first".into(), object_store::PutMode::Create.into())
        .await
        .map_err(|error| format!("a create-only put of a new key failed: {error}"))?;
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
    let created = store
        .put_opts(&path, "v1".into(), object_store::PutMode::Create.into())
        .await
        .map_err(|error| format!("a create-only put of a new key failed: {error}"))?;
    if created.e_tag.is_none() && created.version.is_none() {
        return Err("the store returned neither an ETag nor a version for a put".to_string());
    }
    // S3 and Azure match the ETag, GCS the generation in `version`.
    let first = object_store::UpdateVersion {
        e_tag: created.e_tag,
        version: created.version,
    };
    store
        .put_opts(
            &path,
            "v2".into(),
            object_store::PutMode::Update(first.clone()).into(),
        )
        .await
        .map_err(|error| format!("an overwrite matching the current version failed: {error}"))?;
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
    let created = store
        .put_opts(
            &source,
            "source".into(),
            object_store::PutMode::Create.into(),
        )
        .await
        .map_err(|error| format!("a create-only put of a new key failed: {error}"))?;
    let missing = dir.clone().join("if-match-missing");
    let version = object_store::UpdateVersion {
        e_tag: created.e_tag,
        version: created.version,
    };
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
    store
        .put_opts(
            &path,
            "metadata".into(),
            object_store::PutOptions {
                mode: object_store::PutMode::Create,
                attributes,
                ..Default::default()
            },
        )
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

/// Measures the store's clock against this host's from a fresh object's
/// `Last-Modified`, which S3 reports to the second.
async fn clock_skew(
    store: &dyn ObjectStore,
    dir: &Path,
    policy: ClockSkewPolicy,
) -> (Option<i64>, Check) {
    let check = |status, detail| Check {
        name: CheckName::ClockSkew,
        status,
        detail,
    };
    let path = dir.clone().join("clock");
    let before = chrono::Utc::now();
    let measured = async {
        store
            .put(&path, "clock".into())
            .await
            .map_err(|error| format!("a put failed: {error}"))?;
        let after = chrono::Utc::now();
        let meta = store
            .head(&path)
            .await
            .map_err(|error| format!("HEAD after a put failed: {error}"))?;
        Ok((after, meta.last_modified))
    }
    .await;
    let (after, last_modified) = match measured {
        Ok(measured) => measured,
        Err(detail) => return (None, check(Status::Fail, detail)),
    };
    let skew = last_modified - (before + (after - before) / 2);
    let skew_ms = skew.num_milliseconds();
    let limit = match policy {
        ClockSkewPolicy::Fail => MAX_CLOCK_SKEW,
        ClockSkewPolicy::Warn => MAX_STARTUP_CLOCK_SKEW,
    };
    let status = match (skew.abs() <= MAX_CLOCK_SKEW, skew.abs() <= limit) {
        (true, _) => Status::Pass,
        (false, true) => Status::Warn,
        (false, false) => Status::Fail,
    };
    let detail = format!(
        "the store's clock is {skew_ms} ms from this host's (pass up to {} ms, fail above {} \
         ms); SlateDB's garbage collector compares the two",
        MAX_CLOCK_SKEW.num_milliseconds(),
        limit.num_milliseconds()
    );
    (Some(skew_ms), check(status, detail))
}

#[cfg(test)]
mod tests;
