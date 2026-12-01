//! The `run` command: snapshot, then CDC catch-up, index mirroring and tailing.

use std::collections::BTreeSet;
use std::sync::Arc;
use std::time::Duration;

use anyhow::{bail, Context};

use crate::cdc::{self, ReplayConfig};
use crate::indexes::{self, Ensurer};
use crate::model::LabelPolicy;
use crate::requests;
use crate::sink::Sink;
use crate::snapshot::{self, Ctx, Kind, Tuning};
use crate::source::{Source, SourceIndex};
use crate::state::{ChangeCapture, MigrationState, Phase, RangeProgress, FORMAT};
use crate::stats::Stats;

/// Options of one `run`.
#[derive(Debug, Clone)]
pub struct Options {
    pub state_key: String,
    /// Capture changes with Neo4j CDC (requires FULL enrichment). Without it
    /// the source must not change while the migration runs.
    pub cdc: bool,
    pub range_size: u64,
    pub tuning: Tuning,
    pub replay: ReplayConfig,
    pub mirror_indexes: bool,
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
        .context("checkpoint has no state text")?;
    Ok(Some((
        MigrationState::from_json(text)?,
        row["cdc_cursor"].as_str().map(str::to_string),
    )))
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
    key: &str,
    state: &MigrationState,
    cursor: Option<&str>,
) -> anyhow::Result<()> {
    sink.send(&requests::write_state(key, &state.to_json(), cursor), true)
        .await
        .context("writing checkpoint")?;
    Ok(())
}

pub async fn run(
    mut source: Source,
    sink: Sink,
    policy: LabelPolicy,
    options: Options,
    stats: Arc<Stats>,
    phase: Arc<std::sync::Mutex<&'static str>>,
    stop: tokio::sync::watch::Receiver<bool>,
) -> anyhow::Result<()> {
    let set_phase =
        |name: &'static str| *phase.lock().expect("phase lock is never poisoned") = name;
    wait_ready(&sink).await?;
    let mut ensurer = Ensurer::default();
    ensurer.ensure_state_index(&sink).await?;

    let schema = source.discover().await?;
    tracing::info!(
        edition = %schema.edition, version = %schema.version, cdc = ?schema.cdc_mode,
        labels = schema.labels.len(), rel_types = schema.rel_types.len(),
        indexes = schema.indexes.len(), "source discovered"
    );
    source.force_index_vectors(&schema.indexes);

    let (mut state, mut cursor) = match load_state(&sink, &options.state_key).await? {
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
            let state = MigrationState {
                format: FORMAT,
                source_database_id: schema.database_id.clone(),
                capture,
                range_size: options.range_size,
                phase: Phase::Nodes,
                nodes: RangeProgress::new(node_id_end, options.range_size),
                rels: RangeProgress::new(node_id_end, options.range_size),
                indexes_mirrored: false,
                // Labels with a uniqueness constraint identify an entity type,
                // so they outrank incidental labels (fewer re-homes on label churn).
                labels: policy.then_prefer(schema.indexes.iter().filter_map(|index| {
                    let SourceIndex::Unique { label, .. } = index else {
                        return None;
                    };
                    Some(label.clone())
                })),
            };
            save(&sink, &options.state_key, &state, cursor.as_deref()).await?;
            tracing::info!(?cursor, node_id_end, "migration started");
            (state, cursor)
        }
    };

    tracing::info!(labels = ?state.labels, "label policy");
    let policy = state.labels.clone();
    let labels: BTreeSet<String> = schema
        .labels
        .iter()
        .cloned()
        .chain(std::iter::once(policy.primary(&[]).to_string()))
        .collect();
    let types: BTreeSet<String> = schema.rel_types.iter().cloned().collect();
    ensurer.ensure_targets(&sink, &labels, &types).await?;

    let ctx = Arc::new(Ctx {
        source: source.clone(),
        sink: sink.clone(),
        policy: policy.clone(),
        stats: stats.clone(),
        tuning: options.tuning.clone(),
    });
    if state.phase == Phase::Nodes {
        set_phase("nodes");
        snapshot::run(ctx.clone(), Kind::Nodes, &mut state, &options.state_key).await?;
        state.phase = Phase::Relationships;
        save(&sink, &options.state_key, &state, None).await?;
    }
    if state.phase == Phase::Relationships {
        set_phase("relationships");
        snapshot::run(ctx.clone(), Kind::Rels, &mut state, &options.state_key).await?;
        state.phase = Phase::Cdc;
        save(&sink, &options.state_key, &state, None).await?;
        tracing::info!("snapshot complete");
    }

    let catch_up = ReplayConfig {
        follow: false,
        ..options.replay.clone()
    };
    let replayer = |config| cdc::Replayer {
        source: &source,
        sink: &sink,
        policy: &policy,
        config,
        stats: &stats,
    };
    if let ChangeCapture::Cdc { .. } = state.capture {
        set_phase("cdc-catch-up");
        let from = cursor.take().context("checkpoint has no cdc cursor")?;
        cursor = Some(
            replayer(&catch_up)
                .run(&mut ensurer, from, stop.clone())
                .await?,
        );
        tracing::info!(?cursor, "cdc caught up");
    }
    if *stop.borrow() {
        // Stopped mid catch-up: mirror indexes only once replay has caught up,
        // or their builds (vector ones especially) slow the replay down.
        tracing::info!("stopped");
        return Ok(());
    }
    if options.mirror_indexes && !state.indexes_mirrored {
        set_phase("mirror-indexes");
        let started = indexes::mirror(&sink, &schema.indexes).await?;
        state.indexes_mirrored = true;
        save(&sink, &options.state_key, &state, None).await?;
        indexes::watch(sink.clone(), started);
    }
    if let (ChangeCapture::Cdc { .. }, true) = (&state.capture, options.replay.follow) {
        set_phase("cdc-follow");
        let from = cursor.take().context("no cdc cursor")?;
        replayer(&options.replay)
            .run(&mut ensurer, from, stop)
            .await?;
    }
    set_phase("done");
    Ok(())
}
