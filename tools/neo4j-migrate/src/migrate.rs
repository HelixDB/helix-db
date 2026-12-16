//! The `run` command: snapshot, then CDC catch-up, index mirroring and tailing.

use std::collections::BTreeSet;
use std::num::NonZeroU64;
use std::sync::Arc;
use std::time::Duration;

use anyhow::{bail, Context};
use tokio::time::Instant;

use crate::cdc::{self, ReplayConfig};
use crate::indexes::{self, BuildError, Ensurer};
use crate::lease::Lease;
use crate::model::LabelPolicy;
use crate::requests::{self, Fence};
use crate::sink::Sink;
use crate::snapshot::{self, Ctx, Kind, Tuning};
use crate::source::{Source, SourceIndex};
use crate::state::{ChangeCapture, IndexMirror, MigrationState, Phase, RangeProgress, FORMAT};
use crate::stats::Stats;

/// The command-line policy for the source's own indexes.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum IndexMode {
    Mirror,
    Skip,
    Retry,
}

/// The only index transitions allowed once the cursor has caught up.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum IndexAction {
    Watch,
    Disable,
    Start,
    Reconcile,
}

impl IndexMode {
    fn after_catch_up(self, mirror: &IndexMirror) -> IndexAction {
        match (self, mirror) {
            (
                Self::Skip,
                IndexMirror::Pending
                | IndexMirror::Starting { .. }
                | IndexMirror::DisabledWithBuilds { .. },
            ) => IndexAction::Disable,
            (Self::Skip, IndexMirror::Disabled | IndexMirror::Started { .. })
            | (Self::Mirror, IndexMirror::Started { .. }) => IndexAction::Watch,
            (
                Self::Mirror | Self::Retry,
                IndexMirror::Pending
                | IndexMirror::Disabled
                | IndexMirror::DisabledWithBuilds { .. },
            ) => IndexAction::Start,
            (Self::Mirror | Self::Retry, IndexMirror::Starting { .. })
            | (Self::Retry, IndexMirror::Started { .. }) => IndexAction::Reconcile,
        }
    }
}

/// Options of one `run`.
#[derive(Debug, Clone)]
pub struct Options {
    pub state_key: String,
    /// Capture changes with Neo4j CDC (requires FULL enrichment). Without it
    /// the source must not change while the migration runs.
    pub cdc: bool,
    pub range_size: NonZeroU64,
    pub tuning: Tuning,
    pub replay: ReplayConfig,
    pub index_mode: IndexMode,
    /// Budget for mirrored index creation and build waits, excluding CDC replay.
    pub index_wait_timeout: Duration,
    /// Start a new checkpoint even though Helix already holds migrated data:
    /// every range then runs in reconcile mode (writes only missing rows).
    pub allow_existing_data: bool,
}

/// How a `run` ended without an error.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Outcome {
    /// Everything the run was asked to do is done: a run without `--follow`
    /// caught up and every mirrored index build finished (or was aborted,
    /// blocked by source data); or a stop came after cutover (the source is
    /// read-only and every CDC event is replayed), which leaves builds still
    /// running to `finalize`.
    Finished,
    /// Stopped (SIGTERM / ctrl-c) before the migration finished, or, without
    /// `--follow`, while mirrored index builds still run. A restart resumes
    /// from the checkpoint and watches those builds again.
    Stopped,
}

/// The checkpoint and CDC cursor stored in Helix, if a migration started.
pub async fn load_state(
    sink: &Sink,
    state_key: &str,
) -> anyhow::Result<Option<(MigrationState, Option<String>)>> {
    let response = sink.send(&requests::read_state(state_key), false).await?;
    let Some(row) = response["state"].as_array().and_then(|rows| rows.first()) else {
        return Ok(None);
    };
    let text = row["state"]
        .as_str()
        .context("checkpoint node without a `state` document")?;
    Ok(Some((
        MigrationState::from_json(text)?,
        row["cdc_cursor"].as_str().map(str::to_string),
    )))
}

/// Only a post-catch-up opt-out can skip uniqueness conversion. Even then,
/// settle any builds handed off by `run --follow` before switching writers.
pub async fn prepare_cutover(
    sink: &Sink,
    key: &str,
    budget: Duration,
) -> anyhow::Result<Option<MigrationState>> {
    let Some((state, _)) = load_state(sink, key).await? else {
        return Err(BuildError::Incomplete(format!(
            "No checkpoint for `{key}`. Check --state-key and finish `run` first."
        ))
        .into());
    };
    match (&state.phase, &state.indexes) {
        (Phase::Cdc, IndexMirror::Started { .. }) => Ok(Some(state)),
        (Phase::Cdc, IndexMirror::Disabled) => Ok(None),
        (Phase::Cdc, IndexMirror::DisabledWithBuilds { .. }) => {
            let mut builds = indexes::Builds::new(&state.indexes);
            let remaining = builds.reattach(sink, budget).await?;
            builds.wait(sink, remaining, indexes::WATCH_EVERY).await?;
            Ok(None)
        }
        _ => Err(BuildError::Incomplete(format!(
            "Checkpoint `{key}` has not finished mirroring. Resume `run` first. \
             Use --no-mirror-indexes only if deliberately skipping indexes."
        ))
        .into()),
    }
}

async fn wait_ready(sink: &Sink) -> anyhow::Result<()> {
    for _ in 0..120 {
        if sink.ready().await {
            return Ok(());
        }
        tokio::time::sleep(Duration::from_millis(500)).await;
    }
    bail!("helix at {} is not ready", sink.config().url)
}

async fn save(
    sink: &Sink,
    fence: &Fence,
    state: &MigrationState,
    cursor: Option<&str>,
) -> anyhow::Result<()> {
    sink.send(
        &requests::write_state(fence, &state.to_json(), cursor),
        true,
    )
    .await
    .context("writing checkpoint")?;
    Ok(())
}

/// Keep watching work that already reached Helix, without moving the CDC cursor.
pub(crate) async fn disable_mirroring(
    sink: &Sink,
    fence: &Fence,
    state: &mut MigrationState,
    builds: &indexes::Builds,
) -> anyhow::Result<()> {
    state.indexes = builds.disabled_checkpoint();
    save(sink, fence, state, None).await
}

/// Persist the new plan before issuing DDL. Only replace it with receipts
/// once all creates have succeeded, without touching the last CDC cursor.
pub(crate) async fn submit_builds(
    sink: &Sink,
    fence: &Fence,
    state: &mut MigrationState,
    specs: Vec<helix_ast::prelude::IndexSpec>,
    deadline: Instant,
) -> anyhow::Result<()> {
    state.indexes = IndexMirror::Starting {
        specs: specs.clone(),
    };
    tokio::time::timeout_at(deadline, save(sink, fence, state, None))
        .await
        .map_err(|_| BuildError::Timeout("saving the index creation plan".into()))??;
    let builds = indexes::start_builds(sink, specs, deadline).await?;
    state.indexes = IndexMirror::Started { builds };
    tokio::time::timeout_at(deadline, save(sink, fence, state, None))
        .await
        .map_err(|_| BuildError::Timeout("saving index build receipts".into()))?
}

pub async fn run(
    source: Source,
    sink: Sink,
    policy: LabelPolicy,
    options: Options,
    stats: Arc<Stats>,
    phase: Arc<std::sync::Mutex<&'static str>>,
    stop: tokio::sync::watch::Receiver<bool>,
) -> anyhow::Result<Outcome> {
    let mut ensurer = Ensurer::default();
    let mut stopping = stop.clone();
    tokio::select! {
        biased;
        Ok(_) = stopping.wait_for(|stop| *stop) => return Ok(Outcome::Stopped),
        result = async {
            wait_ready(&sink).await?;
            ensurer.ensure_state_index(&sink).await
        } => result?,
    }
    let Some(lease) = Lease::acquire(&sink, &options.state_key, stop.clone()).await? else {
        return Ok(Outcome::Stopped);
    };
    let lease = Arc::new(lease);
    sink.set_lease(lease.clone());
    let renewer = lease.clone().spawn_renewer(sink.clone());
    let fence = lease.fence();
    let result = run_leased(
        source, &sink, &fence, policy, options, stats, phase, stop, ensurer,
    )
    .await;
    renewer.abort();
    // Don't spend a full network retry budget releasing the lease after
    // an interrupted index request or stop. Uncertain data writes still
    // require the ordinary lease expiry and reconciliation path.
    let released = match &result {
        Ok(Outcome::Finished) => lease.release(&sink).await,
        Err(err) if !err.is::<BuildError>() => return result,
        Ok(Outcome::Stopped) | Err(_) => {
            tokio::time::timeout(Duration::from_secs(1), lease.release(&sink))
                .await
                .unwrap_or_else(|err| Err(err.into()))
        }
    };
    let _ = released.inspect_err(|err| {
        tracing::warn!(%err, "lease not released; the next run waits for it to expire");
    });
    result
}

#[allow(clippy::too_many_arguments)]
async fn run_leased(
    mut source: Source,
    sink: &Sink,
    fence: &Fence,
    policy: LabelPolicy,
    options: Options,
    stats: Arc<Stats>,
    phase: Arc<std::sync::Mutex<&'static str>>,
    stop: tokio::sync::watch::Receiver<bool>,
    mut ensurer: Ensurer,
) -> anyhow::Result<Outcome> {
    let set_phase =
        |name: &'static str| *phase.lock().expect("phase lock is never poisoned") = name;

    let mut stopping = stop.clone();
    let mut schema = tokio::select! {
        biased;
        Ok(_) = stopping.wait_for(|stop| *stop) => return Ok(Outcome::Stopped),
        result = source.discover() => result?,
    };
    tracing::info!(
        edition = %schema.edition, version = %schema.version, cdc = ?schema.cdc_mode,
        labels = schema.labels.len(), rel_types = schema.rel_types.len(),
        indexes = schema.indexes.len(), "source discovered"
    );
    source.force_index_vectors(&schema.indexes);

    let (mut state, mut cursor) = match load_state(sink, &options.state_key).await? {
        Some((state, cursor)) => {
            anyhow::ensure!(
                state.source_database_id == schema.database_id,
                "checkpoint `{}` belongs to neo4j database {}, not {}; use another --state-key",
                options.state_key,
                state.source_database_id,
                schema.database_id
            );
            tracing::info!(phase = ?state.phase, nodes_done = state.nodes.done.len(),
                rels_done = state.rels.done.len(), ?cursor, "resuming migration");
            if *source.vectors() != state.vectors {
                tracing::warn!(stored = ?state.vectors, requested = ?source.vectors(),
                    "vector settings differ from the checkpoint's; keeping the checkpoint's");
            }
            (state, cursor)
        }
        None => {
            let capture = match options.cdc {
                true => {
                    if schema.cdc_mode.as_deref() != Some("FULL") {
                        bail!(
                            "neo4j CDC enrichment is {:?}, FULL is required. Run on the system database: \
                             ALTER DATABASE {} SET OPTION txLogEnrichment \"FULL\" \
                             (or pass --no-cdc for an offline migration of a quiet source)",
                            schema.cdc_mode,
                            "<database>"
                        );
                    }
                    // Before any read: every later change is replayed.
                    ChangeCapture::Cdc {
                        start: source.cdc_current().await?,
                    }
                }
                false => ChangeCapture::None,
            };
            let cursor = match &capture {
                ChangeCapture::Cdc { start } => Some(start.clone()),
                ChangeCapture::None => None,
            };
            let node_id_end = source.node_id_end().await?;
            let mut existing = Vec::new();
            for label in schema
                .labels
                .iter()
                .chain(std::iter::once(&policy.primary(&[]).to_string()))
            {
                let found = sink.send(&requests::any_node(label), false).await?;
                if found["any"].as_u64().unwrap_or(0) > 0 {
                    existing.push(label.clone());
                }
            }
            if !existing.is_empty() && !options.allow_existing_data {
                bail!(
                    "helix already holds data under {existing:?} but has no checkpoint `{}`. \
                     Migrate into an empty database (safest), or pass --allow-existing-data \
                     to reconcile every range against what is there. Neither removes \
                     entities that no longer exist in neo4j.",
                    options.state_key
                );
            }
            let mut state = MigrationState {
                format: FORMAT,
                source_database_id: schema.database_id.clone(),
                capture,
                range_size: options.range_size,
                phase: Phase::Nodes,
                nodes: RangeProgress::new(node_id_end, options.range_size),
                rels: RangeProgress::new(node_id_end, options.range_size),
                indexes: IndexMirror::Pending,
                // Labels with a uniqueness constraint identify an entity type,
                // so they outrank incidental labels (fewer re-homes on label churn).
                labels: policy.then_prefer(schema.indexes.iter().filter_map(|index| {
                    let SourceIndex::Unique { label, .. } = index else {
                        return None;
                    };
                    Some(label.clone())
                })),
                vectors: source.vectors().clone(),
            };
            if !existing.is_empty() {
                // Every range may overlap rows already in Helix.
                state.nodes.dispatched = state.nodes.total;
                state.rels.dispatched = state.rels.total;
                tracing::warn!(
                    ?existing,
                    "existing data: every range runs in reconcile mode"
                );
            }
            save(sink, fence, &state, cursor.as_deref()).await?;
            tracing::info!(?cursor, node_id_end, "migration started");
            (state, cursor)
        }
    };

    tracing::info!(labels = ?state.labels, vectors = ?state.vectors, "conversion policy");
    let policy = state.labels.clone();
    source.set_vectors(state.vectors.clone());
    let labels: BTreeSet<String> = schema
        .labels
        .iter()
        .cloned()
        .chain(std::iter::once(policy.primary(&[]).to_string()))
        .collect();
    let types: BTreeSet<String> = schema.rel_types.iter().cloned().collect();
    ensurer.ensure_targets(sink, &labels, &types).await?;

    let ctx = Arc::new(Ctx {
        source: source.clone(),
        sink: sink.clone(),
        fence: fence.clone(),
        policy: policy.clone(),
        stats: stats.clone(),
        tuning: options.tuning.clone(),
        // Only a process that copies nodes can fill the table.
        node_ids: crate::node_ids::NodeIds::new(
            match state.phase {
                Phase::Nodes => state.nodes.total * state.range_size.get(),
                Phase::Relationships | Phase::Cdc => 0,
            },
            labels.iter().cloned(),
        ),
    });
    if state.phase == Phase::Nodes {
        set_phase("nodes");
        if !snapshot::run(ctx.clone(), Kind::Nodes, &mut state, stop.clone()).await? {
            return Ok(Outcome::Stopped);
        }
        state.phase = Phase::Relationships;
        save(sink, fence, &state, None).await?;
    }
    if state.phase == Phase::Relationships {
        set_phase("relationships");
        if !snapshot::run(ctx.clone(), Kind::Rels, &mut state, stop.clone()).await? {
            return Ok(Outcome::Stopped);
        }
        state.phase = Phase::Cdc;
        save(sink, fence, &state, None).await?;
        tracing::info!("snapshot complete");
    }
    // Frees the node id table before replay, which may tail for days.
    drop(ctx);

    let mut builds = indexes::Builds::new(&state.indexes);
    let mut budget = options.index_wait_timeout;
    let catch_up = ReplayConfig {
        follow: false,
        ..options.replay.clone()
    };
    let replayer = |config| cdc::Replayer {
        source: &source,
        sink,
        fence,
        policy: &policy,
        config,
        stats: &stats,
    };
    // Recover existing receipts and unblock replay, but never submit
    // creates here. A definition conflict must not starve the CDC cursor.
    if matches!(
        state.indexes,
        IndexMirror::Starting { .. } | IndexMirror::DisabledWithBuilds { .. }
    ) || matches!(state.capture, ChangeCapture::Cdc { .. })
    {
        let mut stopping = stop.clone();
        budget = tokio::select! {
            biased;
            Ok(_) = stopping.wait_for(|stop| *stop) => return Ok(Outcome::Stopped),
            remaining = builds.reattach(sink, budget) => remaining?,
        };
    }
    if matches!(state.capture, ChangeCapture::Cdc { .. }) {
        set_phase("cdc-catch-up");
        let from = cursor.take().context("checkpoint has no cdc cursor")?;
        cursor = Some(
            builds
                .during_replay(
                    sink,
                    replayer(&catch_up).run(&mut ensurer, from, stop.clone()),
                )
                .await?,
        );
        tracing::info!(?cursor, "cdc caught up");
    }
    if *stop.borrow() {
        // Stopped mid catch-up: mirror indexes only once replay has caught up,
        // or their builds (vector ones especially) slow the replay down.
        tracing::info!("stopped before the migration finished");
        return Ok(Outcome::Stopped);
    }
    let action = options.index_mode.after_catch_up(&state.indexes);
    match action {
        IndexAction::Watch => {}
        IndexAction::Disable => {
            disable_mirroring(sink, fence, &mut state, &builds).await?;
            tracing::warn!(
                "skipping index creation and uniqueness conversion. A plain `run` enables them again."
            );
        }
        IndexAction::Start | IndexAction::Reconcile => {
            set_phase("mirror-indexes");
            // A fresh plan must not replace receipts for running builds
            // or aborts, even when re-enabling mirroring after an opt-out.
            if builds.has_pending() {
                // Continue tailing while they settle. Charge only the wait itself.
                let settle = async {
                    let started = Instant::now();
                    let mut stopping = stop.clone();
                    tokio::select! {
                        biased;
                        Ok(_) = stopping.wait_for(|stop| *stop) => None,
                        result = builds.wait(sink, budget, indexes::WATCH_EVERY) => {
                            Some(result.map(|()| budget.saturating_sub(started.elapsed())))
                        }
                    }
                };
                let remaining = match (&state.capture, options.replay.follow) {
                    (ChangeCapture::Cdc { .. }, true) => {
                        let from = cursor.take().context("no cdc cursor")?;
                        let tail = replayer(&options.replay);
                        let (applied, result) =
                            cdc::follow_during(|stop| tail.run(&mut ensurer, from, stop), settle)
                                .await?;
                        cursor = Some(applied);
                        result
                    }
                    _ => settle.await,
                };
                let Some(remaining) = remaining else {
                    return Ok(Outcome::Stopped);
                };
                budget = remaining?;
            }
            let mut stopping = stop.clone();
            let deadline = Instant::now() + budget;
            let submit = async {
                // Discovery may be hours old. Never issue creates from a stale
                // schema or the interrupted checkpoint's intent log.
                schema.indexes = tokio::time::timeout_at(deadline, source.indexes())
                    .await
                    .map_err(|_| {
                        BuildError::Timeout("refreshing Neo4j index definitions".into())
                    })??;
                let mut specs = if action == IndexAction::Reconcile {
                    builds.retry_specs(&schema.indexes)
                } else {
                    schema
                        .indexes
                        .iter()
                        .filter_map(indexes::mirror_spec)
                        .collect()
                };
                if matches!(
                    state.indexes,
                    IndexMirror::Disabled
                        | IndexMirror::DisabledWithBuilds { .. }
                        | IndexMirror::Starting { .. }
                ) {
                    builds
                        .preserve_conversions(sink, &schema.indexes, &mut specs, deadline)
                        .await?;
                }
                submit_builds(sink, fence, &mut state, specs, deadline).await
            };
            tokio::select! {
                biased;
                Ok(_) = stopping.wait_for(|stop| *stop) => return Ok(Outcome::Stopped),
                result = submit => result?,
            }
            budget = deadline.saturating_duration_since(Instant::now());
            builds = indexes::Builds::new(&state.indexes);
        }
    }
    let outcome = match (&state.capture, options.replay.follow) {
        (ChangeCapture::Cdc { .. }, true) => {
            set_phase("cdc-follow");
            let from = cursor.take().context("no cdc cursor")?;
            let applied = builds
                .during_replay(
                    sink,
                    replayer(&options.replay).run(&mut ensurer, from, stop),
                )
                .await?;
            // Tailing ends only on a stop request; it finishes the migration
            // only at cutover.
            match source.read_only().await? && source.cdc_pending(&applied, 1).await? == 0 {
                true => {
                    // The stop asks to exit now, not after builds that can run
                    // for hours: hand them over to `finalize`. One last look
                    // also aborts a build blocked by source data.
                    builds.handoff(sink).await;
                    Outcome::Finished
                }
                false => {
                    tracing::info!(
                        "stopped before cutover (the source is writable or events are pending)"
                    );
                    Outcome::Stopped
                }
            }
        }
        // Caught up: finished once the mirrored builds are, unless a stop
        // comes first.
        (ChangeCapture::Cdc { .. } | ChangeCapture::None, _) => {
            set_phase("index-builds");
            let mut stopped = stop;
            tokio::select! {
                biased;
                Ok(_) = stopped.wait_for(|stop| *stop) => {
                    tracing::info!("stopped while mirrored index builds run; a restart watches them again");
                    Outcome::Stopped
                }
                result = builds.wait(sink, budget, indexes::WATCH_EVERY) => {
                    result?;
                    if options.index_mode == IndexMode::Retry {
                        builds.ensure_complete(&schema.indexes)?;
                    }
                    Outcome::Finished
                }
            }
        }
    };
    set_phase("done");
    Ok(outcome)
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn opt_out_can_stop_an_interrupted_plan_and_a_plain_run_opts_back_in() {
        use IndexMode::{Mirror, Retry, Skip};

        let interrupted = IndexMirror::Starting { specs: Vec::new() };
        let tracked = IndexMirror::Started { builds: Vec::new() };
        let draining = IndexMirror::DisabledWithBuilds {
            builds: Vec::new(),
            unresolved: Vec::new(),
        };
        for mode in [Mirror, Retry] {
            assert_eq!(
                mode.after_catch_up(&IndexMirror::Pending),
                IndexAction::Start
            );
            assert_eq!(
                mode.after_catch_up(&IndexMirror::Disabled),
                IndexAction::Start
            );
            assert_eq!(mode.after_catch_up(&draining), IndexAction::Start);
            assert_eq!(mode.after_catch_up(&interrupted), IndexAction::Reconcile);
        }
        assert_eq!(
            Skip.after_catch_up(&IndexMirror::Pending),
            IndexAction::Disable
        );
        assert_eq!(Skip.after_catch_up(&interrupted), IndexAction::Disable);
        assert_eq!(Skip.after_catch_up(&draining), IndexAction::Disable);
        assert_eq!(
            Skip.after_catch_up(&IndexMirror::Disabled),
            IndexAction::Watch
        );
        assert_eq!(Skip.after_catch_up(&tracked), IndexAction::Watch);
        assert_eq!(Mirror.after_catch_up(&tracked), IndexAction::Watch);
        assert_eq!(Retry.after_catch_up(&tracked), IndexAction::Reconcile);
    }
}
