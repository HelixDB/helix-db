//! Creates the indexes the migration depends on, and mirrors the source's own.
//!
//! Migration indexes (created before any data, waited on until active):
//! - unique `node_equality(label, _neo4j_id)` per label: makes node creates
//!   fail on duplicates and gives replay an index seek per node;
//! - `edge_equality(type, _neo4j_id)` per relationship type: replay's edge seek.
//!
//! Mirrored indexes (after the snapshot and first CDC catch-up): Neo4j
//! uniqueness constraints, range, vector and full-text indexes become their
//! Helix counterparts. Vector and text indexes are built after the bulk load
//! because their asynchronous publishers would otherwise backpressure it.
//! Their builds are recorded in the checkpoint and watched by every run
//! until they finish; replay does not wait for them.

use std::collections::BTreeSet;
use std::num::NonZeroUsize;
use std::time::Duration;

use anyhow::{bail, Context};
use helix_ast::prelude::{IndexSpec, TextAnalyzerKind, VectorDistanceMetric};
use serde_json::Value;
use tokio::time::Instant;

use crate::model::NEO4J_ID;
use crate::requests::{self, HEARTBEAT_LABEL, LEASE_LABEL, STATE_KEY, STATE_LABEL};
use crate::sink::{SendError, Sink};
use crate::source::SourceIndex;
use crate::state::{IndexMirror, MirroredBuild};

/// Find the first string field named `key` anywhere in a JSON value.
pub(crate) fn find_str<'a>(value: &'a Value, key: &str) -> Option<&'a str> {
    match value {
        Value::Object(map) => map
            .get(key)
            .and_then(Value::as_str)
            .or_else(|| map.values().find_map(|v| find_str(v, key))),
        Value::Array(items) => items.iter().find_map(|v| find_str(v, key)),
        Value::Null | Value::Bool(_) | Value::Number(_) | Value::String(_) => None,
    }
}

/// Create an index if missing; returns its build operation id unless it was
/// already active.
pub async fn create(sink: &Sink, spec: IndexSpec) -> anyhow::Result<Option<String>> {
    let response = sink
        .send(&requests::create_index(spec.clone()), true)
        .await
        .with_context(|| format!("creating index {spec:?}"))?;
    match find_str(&response, "operation_id") {
        Some(id) => Ok(Some(id.to_owned())),
        None if find_str(&response, "kind") == Some("already_active") => Ok(None),
        None => bail!("missing index receipt for {spec:?}: {response}"),
    }
}

/// Helix starts an abort's cleanup once the abort is durable, unless the
/// client is gone by then. A migrator stopped in between leaves the index
/// aborting, and `index_busy`, with nothing cleaning it up. Creating an index
/// that already exists changes nothing and makes Helix look for such work.
async fn wake_worker(sink: &Sink) -> anyhow::Result<()> {
    create(
        sink,
        IndexSpec::node_unique_equality(STATE_LABEL, STATE_KEY),
    )
    .await?;
    Ok(())
}

/// Wait until an index build succeeds; fails if it blocks or aborts.
pub async fn wait(sink: &Sink, operation_id: &str) -> anyhow::Result<()> {
    wait_for(sink, operation_id, None).await
}

/// A uniqueness conversion has no mirrored operation ID in the checkpoint.
/// Requeue a blocked build once per finalize invocation, at its durable
/// position. Persistent bad data must return control to the operator, and
/// only after an abort: no later command could find the build again, and it
/// would keep rejecting writes even after Neo4j drops the constraint.
async fn wait_for(
    sink: &Sink,
    operation_id: &str,
    unique: Option<&IndexSpec>,
) -> anyhow::Result<()> {
    let mut retried = false;
    let mut blocker = None;
    let mut delay = Duration::from_millis(50);
    loop {
        let response = sink
            .send(&requests::index_operation(operation_id), false)
            .await?;
        match find_str(&response, "status") {
            Some("succeeded") => return Ok(()),
            Some(status @ ("blocked" | "aborted")) => {
                let Some(index) = unique else {
                    bail!("index operation {operation_id} stopped: {response}")
                };
                let problem = |reason: &str| {
                    BuildError::Incomplete(format!(
                        "{index:?} (operation {operation_id}): {status}. {reason} \
                         Check constraint values, repeat verification and rerun `finalize`."
                    ))
                };
                if status == "aborted" {
                    return Err(problem(
                        blocker
                            .as_deref()
                            .unwrap_or("Uniqueness could not be enforced."),
                    )
                    .into());
                }
                let (action, request) = match retried {
                    false => ("retry", requests::retry_index_operation(operation_id)),
                    true => {
                        blocker.get_or_insert_with(|| {
                            let cause = find_str(&response, "message")
                                .or_else(|| find_str(&response, "blocker_code"))
                                .unwrap_or("source data");
                            format!("The build was blocked by {cause}.")
                        });
                        ("abort", requests::abort_index_operation(operation_id))
                    }
                };
                retried = true;
                sink.send(&request, true)
                    .await
                    .map_err(|err| problem(&format!("{action} failed: {err}")))?;
            }
            _ => {}
        }
        tokio::time::sleep(delay).await;
        delay = (delay * 2).min(Duration::from_secs(2));
    }
}

/// Ensures migration indexes exist for every label and type replay touches.
#[derive(Debug, Default)]
pub struct Ensurer {
    labels: BTreeSet<String>,
    types: BTreeSet<String>,
}

impl Ensurer {
    /// Create and wait for the unique key indexes of the checkpoint, lease
    /// and heartbeat nodes (one of each per state key).
    pub async fn ensure_state_index(&mut self, sink: &Sink) -> anyhow::Result<()> {
        let specs =
            [STATE_LABEL, LEASE_LABEL, HEARTBEAT_LABEL].map(|label| IndexSpec::NodeEquality {
                label: label.into(),
                property: STATE_KEY.into(),
                unique: true,
            });
        let ops = futures::future::try_join_all(specs.map(|spec| create(sink, spec))).await?;
        futures::future::try_join_all(ops.iter().flatten().map(|op| wait(sink, op))).await?;
        Ok(())
    }

    /// Create (concurrently) and wait for the migration indexes of any label
    /// or type not ensured yet.
    pub async fn ensure_targets(
        &mut self,
        sink: &Sink,
        labels: &BTreeSet<String>,
        types: &BTreeSet<String>,
    ) -> anyhow::Result<()> {
        let new_labels: Vec<String> = labels.difference(&self.labels).cloned().collect();
        let new_types: Vec<String> = types.difference(&self.types).cloned().collect();
        if new_labels.is_empty() && new_types.is_empty() {
            return Ok(());
        }
        let specs = new_labels
            .iter()
            .map(|label| IndexSpec::NodeEquality {
                label: label.clone(),
                property: NEO4J_ID.into(),
                unique: true,
            })
            .chain(new_types.iter().map(|rel_type| IndexSpec::EdgeEquality {
                label: rel_type.clone(),
                property: NEO4J_ID.into(),
            }));
        let ops = futures::future::try_join_all(specs.map(|spec| create(sink, spec))).await?;
        futures::future::try_join_all(ops.iter().flatten().map(|op| wait(sink, op))).await?;
        self.labels.extend(new_labels);
        self.types.extend(new_types);
        Ok(())
    }
}

/// The Helix index that mirrors a Neo4j one, under the policy's label mapping.
///
/// A Neo4j index on label `L` covers nodes whose primary label is `L`; nodes
/// that only carry `L` as a secondary label are not covered in Helix.
pub fn mirror_spec(index: &SourceIndex) -> Option<IndexSpec> {
    match index {
        // Non-unique while replaying: one Neo4j transaction may move a unique
        // value between nodes, which replay applies as separate steps.
        // `finalize` makes it unique once the source is read-only.
        SourceIndex::Unique { label, property } => Some(IndexSpec::NodeEquality {
            label: label.clone(),
            property: crate::model::helix_property_name(property),
            unique: false,
        }),
        SourceIndex::Range { label, property } => Some(IndexSpec::NodeEquality {
            label: label.clone(),
            property: crate::model::helix_property_name(property),
            unique: false,
        }),
        SourceIndex::RelRange { rel_type, property } => Some(IndexSpec::EdgeEquality {
            label: rel_type.clone(),
            property: crate::model::helix_property_name(property),
        }),
        SourceIndex::Vector {
            label,
            property,
            dimensions,
            similarity,
        } => Some(IndexSpec::NodeVector {
            label: label.clone(),
            property: crate::model::helix_property_name(property),
            dimension: NonZeroUsize::new(*dimensions)?,
            metric: match similarity.as_str() {
                "euclidean" => VectorDistanceMetric::Euclidean,
                _ => VectorDistanceMetric::Cosine,
            },
            tenant_property: None,
        }),
        SourceIndex::Fulltext { label, property } => Some(IndexSpec::NodeText {
            label: label.clone(),
            property: crate::model::helix_property_name(property),
            tenant_property: None,
            analyzer: TextAnalyzerKind::Standard,
        }),
    }
}

/// How often to check builds while replay is active or a command is waiting.
pub const WATCH_EVERY: Duration = Duration::from_secs(10);

/// A timeout is resumable. Incomplete builds require inspection before cutover.
#[derive(Debug, thiserror::Error)]
pub enum BuildError {
    #[error("index wait timed out. Retry with the same checkpoint. Outstanding operations: {0}")]
    Timeout(String),
    #[error("index finalization incomplete. {0}")]
    Incomplete(String),
}

/// A build stays pending across retries, including while abort cleanup runs.
/// Expired history alone cannot establish whether an index is active.
enum Status {
    Pending(String),
    Active,
    Aborted,
    Unverified,
}

struct Tracked {
    build: MirroredBuild,
    status: Status,
}

impl Tracked {
    fn new(build: MirroredBuild) -> Self {
        Self {
            build,
            status: Status::Pending("awaiting status".into()),
        }
    }

    async fn poll(&mut self, sink: &Sink) {
        let Status::Pending(last) = &mut self.status else {
            return;
        };
        let (index, id) = (&self.build.index, self.build.operation_id.as_str());
        let response = match sink.send(&requests::index_operation(id), false).await {
            Ok(value) => value,
            Err(err) if err.code() == Some("index_operation_not_found") => {
                tracing::info!(
                    ?index,
                    operation = id,
                    "mirrored index operation no longer retained"
                );
                self.status = Status::Unverified;
                return;
            }
            Err(err) => {
                tracing::warn!(%err, operation = id, "index status unavailable");
                *last = err.to_string();
                return;
            }
        };
        match find_str(&response, "status") {
            Some("succeeded") => {
                tracing::info!(?index, operation = id, "mirrored index active");
                self.status = Status::Active;
            }
            Some("aborted") => {
                tracing::warn!(?index, operation = id, "mirrored index build aborted");
                self.status = Status::Aborted;
            }
            Some("blocked") => {
                // Free the queue so replay can continue. Even a successful
                // abort request needs a later poll to confirm completion.
                tracing::error!(
                    ?index,
                    operation = id,
                    "mirrored index blocked by source data; aborting"
                );
                *last = "blocked, abort requested".into();
                let abort = requests::abort_index_operation(id);
                let _ = sink.send(&abort, true).await.inspect_err(|err| {
                    tracing::error!(%err, operation = id, "aborting blocked index build failed");
                    *last = format!("abort failed: {err}");
                });
            }
            other => *last = other.unwrap_or("missing status").to_owned(),
        }
    }

    fn issue(&self) -> Option<String> {
        let reason = match &self.status {
            Status::Pending(last) => last.as_str(),
            Status::Active => return None,
            Status::Aborted => "aborted",
            Status::Unverified => "operation no longer retained, index unverified",
        };
        Some(format!(
            "{:?} (operation {}): {reason}",
            self.build.index, self.build.operation_id
        ))
    }
}

/// An expired operation can still have a matching, active index.
enum BuildLookup {
    Missing,
    Retained(String),
    Expired,
    Unsupported,
}

async fn lookup_build(
    sink: &Sink,
    index: &IndexSpec,
    deadline: Instant,
) -> anyhow::Result<BuildLookup> {
    let request = requests::index_build(index.clone());
    let response = tokio::time::timeout_at(deadline, sink.send(&request, false))
        .await
        .map_err(|_| BuildError::Timeout(format!("looking up index build {index:?}")))?;
    match response {
        Ok(value) => {
            let id = find_str(&value, "operation_id")
                .with_context(|| format!("missing build ID for {index:?}"))?;
            Ok(BuildLookup::Retained(id.to_owned()))
        }
        Err(err) if err.code() == Some("index_not_found") => Ok(BuildLookup::Missing),
        Err(err) if err.code() == Some("index_operation_not_found") => Ok(BuildLookup::Expired),
        // The message identifies an older server. The code does not: a
        // self-hosted one sends `invalid_query_json`, a Helix Cloud gateway
        // sends `invalid_request`.
        Err(SendError::Rejected {
            status: 400,
            message,
            ..
        }) if message.contains("unknown variant `get_index_build`") => Ok(BuildLookup::Unsupported),
        Err(err) => Err(err).with_context(|| format!("looking up index build {index:?}")),
    }
}

/// Keep progress in place across awaits so a timeout mid-request can report
/// every outstanding operation. A restart reads the same IDs from Helix.
#[derive(Default)]
pub struct Builds {
    tracked: Vec<Tracked>,
    // A crash can leave only the intent, without the create receipts.
    planned: Vec<IndexSpec>,
    // Preserve the part of an interrupted plan an older server couldn't
    // resolve even when mirroring is disabled.
    unresolved: Vec<IndexSpec>,
}

impl Builds {
    pub fn new(mirror: &IndexMirror) -> Self {
        match mirror {
            IndexMirror::Pending | IndexMirror::Disabled => Self::default(),
            IndexMirror::Starting { specs } => Self {
                planned: specs.clone(),
                ..Self::default()
            },
            IndexMirror::DisabledWithBuilds { builds, unresolved } => Self {
                tracked: builds.iter().cloned().map(Tracked::new).collect(),
                unresolved: unresolved.clone(),
                ..Self::default()
            },
            IndexMirror::Started { builds } => Self {
                tracked: builds.iter().cloned().map(Tracked::new).collect(),
                ..Self::default()
            },
        }
    }

    fn pending(&self) -> impl Iterator<Item = &MirroredBuild> {
        self.tracked
            .iter()
            .filter(|t| matches!(t.status, Status::Pending(_)))
            .map(|t| &t.build)
    }

    pub(crate) fn has_pending(&self) -> bool {
        self.pending().next().is_some()
    }

    /// Skip new creates without losing the IDs of running builds, including
    /// those with an unconfirmed abort or temporarily unavailable status.
    pub(crate) fn disabled_checkpoint(&self) -> IndexMirror {
        let builds: Vec<_> = self.pending().cloned().collect();
        if builds.is_empty() && self.unresolved.is_empty() {
            IndexMirror::Disabled
        } else {
            IndexMirror::DisabledWithBuilds {
                builds,
                unresolved: self.unresolved.clone(),
            }
        }
    }

    /// An interrupted plan can contain both submitted and unsubmitted
    /// definitions. Only read here. In particular, a new definition may
    /// now occupy the same label and property as a superseded one.
    async fn recover_receipts(&mut self, sink: &Sink, deadline: Instant) -> anyhow::Result<()> {
        let deferred = std::mem::take(&mut self.unresolved);
        let mut specs = self.planned.iter().chain(&deferred);
        while let Some(index) = specs.next() {
            match lookup_build(sink, index, deadline).await? {
                BuildLookup::Retained(operation_id) => {
                    self.tracked.push(Tracked::new(MirroredBuild {
                        index: index.clone(),
                        operation_id,
                    }))
                }
                BuildLookup::Missing | BuildLookup::Expired => {}
                BuildLookup::Unsupported => {
                    self.unresolved.push(index.clone());
                    self.unresolved.extend(specs.cloned());
                    tracing::warn!(
                        "upgrade Helix to recover interrupted builds by definition. \
                         Builds without operation IDs cannot be monitored."
                    );
                    break;
                }
            }
        }
        Ok(())
    }

    /// An opt-out can discard receipts after a partial finalize. Never
    /// replace an already unique index with its temporary plain form.
    /// A genuine range index conflict must still reach the operator.
    pub(crate) async fn preserve_conversions(
        &self,
        sink: &Sink,
        indexes: &[SourceIndex],
        specs: &mut Vec<IndexSpec>,
        deadline: Instant,
    ) -> anyhow::Result<()> {
        for source in indexes {
            let SourceIndex::Unique { label, property } = source else {
                continue;
            };
            let property = crate::model::helix_property_name(property);
            let plain = IndexSpec::node_equality(label, &property);
            if !specs.contains(&plain) {
                continue;
            }
            let unique = IndexSpec::node_unique_equality(label, property);
            match lookup_build(sink, &unique, deadline).await? {
                BuildLookup::Missing => continue,
                BuildLookup::Retained(_) | BuildLookup::Expired => {
                    tracing::info!(?unique, "preserving uniqueness conversion for finalize");
                }
                BuildLookup::Unsupported => {
                    // Interrupted creates need an idempotent resubmission
                    // for their receipts. An opt-out has no saved plan, so
                    // apply the same uniqueness rule as a normal retry.
                    if self.planned.is_empty() {
                        tracing::warn!("Helix cannot check converted constraints. Deferring uniqueness to finalize");
                        *specs = self.retry_specs(indexes);
                    }
                    break;
                }
            }
            specs.retain(|spec| spec != &plain);
        }
        Ok(())
    }

    async fn poll(&mut self, sink: &Sink) {
        for tracked in &mut self.tracked {
            tracked.poll(sink).await;
        }
    }

    fn outstanding(&self) -> String {
        self.tracked
            .iter()
            .filter_map(Tracked::issue)
            .collect::<Vec<_>>()
            .join(", ")
    }

    /// Poll once before replay to unblock writes. Charge the time to the
    /// same budget as the final wait, excluding time spent replaying CDC.
    pub(crate) async fn reattach(
        &mut self,
        sink: &Sink,
        budget: Duration,
    ) -> anyhow::Result<Duration> {
        let started = Instant::now();
        let deadline = started + budget;
        self.recover_receipts(sink, deadline).await?;
        tokio::time::timeout_at(deadline, self.poll(sink))
            .await
            .map_err(|_| BuildError::Timeout(self.outstanding()))?;
        Ok(budget.saturating_sub(started.elapsed()))
    }

    /// Replay can tail indefinitely. Drive the watcher alongside replay and
    /// keep its progress when replay ends, without spawning a detached task.
    pub(crate) async fn during_replay<T>(
        &mut self,
        sink: &Sink,
        replay: impl Future<Output = T>,
    ) -> T {
        tokio::pin!(replay);
        tokio::select! {
            result = &mut replay => result,
            () = self.watch(sink, WATCH_EVERY) => replay.await,
        }
    }

    async fn watch(&mut self, sink: &Sink, every: Duration) {
        while self.has_pending() {
            tokio::time::sleep(every).await;
            self.poll(sink).await;
        }
    }

    /// A cutover stop leaves long builds to `finalize`. Make one best-effort
    /// pass without delaying shutdown for a full network retry budget.
    pub(crate) async fn handoff(&mut self, sink: &Sink) {
        let _ = tokio::time::timeout(WATCH_EVERY, self.poll(sink)).await;
        let operations = self.outstanding();
        if !operations.is_empty() {
            tracing::warn!(%operations, "check mirrored indexes with `finalize`");
        }
    }

    /// A finite wait includes status requests, aborts, retries and sleeps.
    pub async fn wait(
        &mut self,
        sink: &Sink,
        budget: Duration,
        every: Duration,
    ) -> Result<(), BuildError> {
        // A short configured wait must allow another observation even
        // when it is shorter than the usual polling interval.
        tokio::time::timeout(budget, async {
            self.poll(sink).await;
            if self.has_pending() {
                // Best effort, and bounded: a create that keeps failing must
                // not hold up the polls that abort blocked builds.
                let _ = tokio::time::timeout(WATCH_EVERY.min(budget / 4), wake_worker(sink))
                    .await
                    .unwrap_or_else(|elapsed| Err(elapsed.into()))
                    .inspect_err(|err| tracing::warn!(%err, "waking the index worker failed"));
            }
            self.watch(sink, every.min(budget / 4)).await;
        })
        .await
        .map_err(|_| BuildError::Timeout(self.outstanding()))
    }

    /// Dropping a temporary equality index also retires its operation.
    /// Never recreate that plain index over a unique one on retry. The
    /// matching conversion in `finalize` ensures the unique index is active.
    fn required<'a>(&'a self, indexes: &'a [SourceIndex]) -> impl Iterator<Item = &'a Tracked> {
        let replacements: BTreeSet<_> = indexes
            .iter()
            .filter_map(|index| {
                let SourceIndex::Unique { label, property } = index else {
                    return None;
                };
                Some((label, crate::model::helix_property_name(property)))
            })
            .collect();
        self.tracked.iter().filter(move |tracked| {
            !matches!((&tracked.status, &tracked.build.index),
                (Status::Unverified, IndexSpec::NodeEquality { label, property, unique: false })
                    if replacements.contains(&(label, property.clone())))
        })
    }

    /// Retry from the current Neo4j definitions after old operations have
    /// settled. Removed definitions fall out of the checkpoint. Changed or
    /// newly discovered ones use create-if-absent. A plain index backing a
    /// constraint may already have been upgraded by a previous finalize.
    pub(crate) fn retry_specs(&self, indexes: &[SourceIndex]) -> Vec<IndexSpec> {
        assert!(
            !self.has_pending(),
            "wait for old builds to settle before planning retries"
        );
        indexes
            .iter()
            .filter_map(|source| {
                let spec = mirror_spec(source)?;
                let previous = self.tracked.iter().find(|t| t.build.index == spec);
                match previous.map(|t| &t.status) {
                    Some(Status::Active) => None,
                    Some(Status::Aborted) => Some(spec),
                    None if self.planned.contains(&spec) => Some(spec),
                    _ if matches!(source, SourceIndex::Unique { .. }) => None,
                    _ => Some(spec),
                }
            })
            .collect()
    }

    /// Replay can continue after an abort. Cutover cannot.
    pub(crate) fn ensure_complete(&self, indexes: &[SourceIndex]) -> Result<(), BuildError> {
        let issues = self
            .required(indexes)
            .filter_map(Tracked::issue)
            .collect::<Vec<_>>();
        if issues.is_empty() {
            return Ok(());
        }
        Err(BuildError::Incomplete(format!(
            "Inspect the data and Neo4j definitions, use `run --retry-indexes`, then repeat verification and `finalize`. {}",
            issues.join(", ")
        )))
    }
}

/// Check that every current Neo4j index is active in Helix, then make
/// mirrored uniqueness constraints unique, once replay is finished and the
/// source is read-only: drop each non-unique equality index and build the
/// unique one, waiting for it. Fails if the data has duplicates.
pub async fn finalize(
    sink: &Sink,
    builds: &Builds,
    indexes: &[SourceIndex],
    deadline: Instant,
) -> anyhow::Result<()> {
    builds.ensure_complete(indexes)?;
    // CDC carries no index changes, so Neo4j may define indexes that no run
    // has mirrored yet. Only read here: `run --retry-indexes` creates them.
    let mut current = Builds::default();
    let mut missing = Vec::new();
    for spec in indexes
        .iter()
        .filter(|index| !matches!(index, SourceIndex::Unique { .. }))
        .filter_map(mirror_spec)
    {
        match lookup_build(sink, &spec, deadline).await? {
            BuildLookup::Retained(operation_id) => {
                current.tracked.push(Tracked::new(MirroredBuild {
                    index: spec,
                    operation_id,
                }))
            }
            BuildLookup::Missing | BuildLookup::Expired => missing.push(format!("{spec:?}")),
            BuildLookup::Unsupported => {
                tracing::warn!(
                    "Helix cannot look up indexes by definition. \
                     Indexes added or changed in Neo4j since mirroring are not checked."
                );
                break;
            }
        }
    }
    if !missing.is_empty() {
        return Err(BuildError::Incomplete(format!(
            "Neo4j defines indexes that Helix does not have. Use `run --retry-indexes`, \
             then repeat verification and `finalize`. {}",
            missing.join(", ")
        ))
        .into());
    }
    let remaining = deadline.saturating_duration_since(Instant::now());
    current.wait(sink, remaining, WATCH_EVERY).await?;
    current.ensure_complete(indexes)?;

    // A uniqueness conversion may start several new operations. Share the
    // original deadline across the requests and all of their status polls.
    async fn bounded<T>(
        deadline: Instant,
        pending: &impl std::fmt::Debug,
        work: impl Future<Output = T>,
    ) -> Result<T, BuildError> {
        tokio::time::timeout_at(deadline, work)
            .await
            .map_err(|_| BuildError::Timeout(format!("{pending:?}")))
    }

    for index in indexes {
        let SourceIndex::Unique { label, property } = index else {
            continue;
        };
        let property = crate::model::helix_property_name(property);
        let plain = IndexSpec::NodeEquality {
            label: label.clone(),
            property: property.clone(),
            unique: false,
        };
        // Rerunnable: after a crash between the drop and the build, the plain
        // index is already gone.
        match bounded(
            deadline,
            index,
            sink.send(&requests::drop_index(plain), true),
        )
        .await?
        {
            Ok(response) => match find_str(&response, "operation_id") {
                Some(op) => bounded(deadline, &op, wait(sink, op)).await??,
                None => tracing::debug!(?index, "no drop operation to wait for"),
            },
            Err(err) if err.code() == Some("index_not_found") => {}
            Err(err) => return Err(err.into()),
        }

        let unique = IndexSpec::NodeEquality {
            label: label.clone(),
            property,
            unique: true,
        };
        // Rerunnable: an earlier finalize may have stopped while aborting its
        // blocked build. The index cannot be created until that is cleaned up.
        let created = bounded(deadline, &unique, async {
            let mut delay = Duration::from_millis(50);
            loop {
                match create(sink, unique.clone()).await {
                    Err(err)
                        if err.downcast_ref::<SendError>().and_then(SendError::code)
                            == Some("index_busy") =>
                    {
                        tracing::info!(?unique, "waiting for an earlier build to be cleaned up");
                    }
                    created => return created,
                }
                wake_worker(sink).await?;
                tokio::time::sleep(delay).await;
                delay = (delay * 2).min(Duration::from_secs(2));
            }
        });
        let Some(op) = created.await?? else {
            tracing::info!(?unique, "uniqueness constraint already active");
            continue;
        };
        bounded(deadline, &op, wait_for(sink, &op, Some(&unique)))
            .await?
            .with_context(|| format!("building {unique:?}"))?;
        tracing::info!(?unique, "uniqueness constraint active");
    }
    Ok(())
}

/// Submit a freshly reconciled plan after catch-up. A timeout or stop
/// can lose a response, so the plan must already be durable.
pub(crate) async fn start_builds(
    sink: &Sink,
    specs: impl IntoIterator<Item = IndexSpec>,
    deadline: Instant,
) -> anyhow::Result<Vec<MirroredBuild>> {
    let mut builds = Vec::new();
    for index in specs {
        let result = tokio::time::timeout_at(deadline, create(sink, index.clone()))
            .await
            .map_err(|_| BuildError::Timeout(format!("creating {index:?}")))?;
        let operation = match result {
            Err(err)
                if err.downcast_ref::<SendError>().and_then(SendError::code)
                    == Some("index_definition_conflict") =>
            {
                return Err(BuildError::Incomplete(format!(
                    "{index:?} conflicts with an existing Helix index. Compare the definitions, \
                     reconcile the conflict and use `run --retry-indexes`, or resume with \
                     `run --no-mirror-indexes` to skip mirroring. {err:#}"
                ))
                .into());
            }
            other => other?,
        };
        tracing::info!(?index, ?operation, "mirrored index created");
        let Some(operation_id) = operation else {
            continue;
        };
        builds.push(MirroredBuild {
            index,
            operation_id,
        });
    }
    Ok(builds)
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn receipts_expose_operation_ids_at_any_depth() {
        let receipt = serde_json::json!({"index": [{"kind": "accepted", "operation_id": "42"}]});
        assert_eq!(find_str(&receipt, "operation_id"), Some("42"));
        let active = serde_json::json!({"index": {"kind": "already_active", "index_id": "1"}});
        assert_eq!(find_str(&active, "operation_id"), None);
    }

    #[test]
    fn neo4j_indexes_map_to_helix_specs() {
        let vector = SourceIndex::Vector {
            label: "Doc".into(),
            property: "embedding".into(),
            dimensions: 1536,
            similarity: "cosine".into(),
        };
        assert!(matches!(
            mirror_spec(&vector),
            Some(IndexSpec::NodeVector { dimension, metric: VectorDistanceMetric::Cosine, .. })
                if dimension.get() == 1536
        ));
        let zero = SourceIndex::Vector {
            label: "Doc".into(),
            property: "e".into(),
            dimensions: 0,
            similarity: "euclidean".into(),
        };
        assert_eq!(mirror_spec(&zero), None);
        assert!(matches!(
            mirror_spec(&SourceIndex::Unique {
                label: "P".into(),
                property: "pid".into()
            }),
            Some(IndexSpec::NodeEquality { unique: false, .. })
        ));
        assert!(matches!(
            mirror_spec(&SourceIndex::Range {
                label: "P".into(),
                property: "email".into()
            }),
            Some(IndexSpec::NodeEquality { unique: false, .. })
        ));
        assert!(matches!(
            mirror_spec(&SourceIndex::Fulltext {
                label: "P".into(),
                property: "bio".into()
            }),
            Some(IndexSpec::NodeText { .. })
        ));
        assert!(matches!(
            mirror_spec(&SourceIndex::RelRange {
                rel_type: "T".into(),
                property: "w".into()
            }),
            Some(IndexSpec::EdgeEquality { .. })
        ));
    }
}
