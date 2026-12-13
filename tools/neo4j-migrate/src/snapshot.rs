//! Parallel, resumable bulk copy of every node, then every relationship.
//!
//! The id space is cut into fixed ranges. `concurrency` ranges run at once;
//! each streams its rows from Neo4j and writes them in byte-bounded batches,
//! one Helix transaction per batch. A coordinator checkpoints finished ranges
//! with a durable write (see `state` for the exact guarantee).
//!
//! Reconcile mode (ranges that may have partially committed, and batches
//! whose outcome is unknown) first reads which rows already exist and writes
//! only the rest, so no node or edge is ever written twice.

use std::collections::{BTreeMap, HashMap, HashSet};
use std::num::NonZeroUsize;
use std::sync::atomic::Ordering::Relaxed;
use std::sync::Arc;
use std::time::{Duration, Instant};

use anyhow::Context;
use futures::stream::BoxStream;
use futures::{StreamExt, TryStreamExt};
use helix_ast::prelude::{NodeId, PropertyValue};
use serde_json::Value;
use tokio::task::JoinSet;

use crate::model::{Endpoint, LabelPolicy, NodeRecord, RelRecord, NEO4J_ID};
use crate::node_ids::NodeIds;
use crate::requests::{self, Fence, IdsByLabel};
use crate::sink::{column_strings, Idempotence, SendError, Sink};
use crate::source::Source;
use crate::state::{MigrationState, RangeProgress};
use crate::stats::Stats;

/// Rows of one id range, streamed.
pub type Rows<T> = BoxStream<'static, anyhow::Result<T>>;

/// Where snapshot ranges are read from: Neo4j, or a fake in tests.
pub trait RangeSource: Send + Sync + 'static {
    /// Nodes whose internal id is in `[lo, hi)`, each with that id.
    fn node_range(
        &self,
        lo: u64,
        hi: u64,
    ) -> impl Future<Output = anyhow::Result<Rows<(u64, NodeRecord)>>> + Send;
    /// Relationships whose start node's internal id is in `[lo, hi)`, each
    /// with the internal ids of its start and end nodes.
    fn rel_range(
        &self,
        lo: u64,
        hi: u64,
    ) -> impl Future<Output = anyhow::Result<Rows<(RelRecord, [u64; 2])>>> + Send;
}

impl RangeSource for Source {
    async fn node_range(&self, lo: u64, hi: u64) -> anyhow::Result<Rows<(u64, NodeRecord)>> {
        Ok(Source::node_range(self, lo, hi).await?.boxed())
    }

    async fn rel_range(&self, lo: u64, hi: u64) -> anyhow::Result<Rows<(RelRecord, [u64; 2])>> {
        Ok(Source::rel_range(self, lo, hi).await?.boxed())
    }
}

/// Snapshot tuning.
#[derive(Debug, Clone)]
pub struct Tuning {
    /// Ranges in flight.
    pub concurrency: NonZeroUsize,
    /// Target request body size.
    pub batch_bytes: NonZeroUsize,
    /// Most rows per request.
    pub batch_rows: NonZeroUsize,
    /// Wait for WAL durability on every bulk write. Off (self-hosted only) is
    /// much faster; checkpoints stay correct either way.
    pub durable: bool,
    pub checkpoint_every: Duration,
}

/// Everything a range worker needs.
pub struct Ctx<S> {
    pub source: S,
    pub sink: Sink,
    /// Carried by every write (see `requests::fence_entries`).
    pub fence: Fence,
    pub policy: LabelPolicy,
    pub stats: Arc<Stats>,
    pub tuning: Tuning,
    /// Helix ids of nodes this process created, so relationship batches
    /// skip most endpoint lookups.
    pub node_ids: NodeIds,
}

/// Which id space a run covers.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Kind {
    Nodes,
    Rels,
}

fn progress(state: &mut MigrationState, kind: Kind) -> &mut RangeProgress {
    match kind {
        Kind::Nodes => &mut state.nodes,
        Kind::Rels => &mut state.rels,
    }
}

/// Approximate JSON size of a literal, used only to bound batch sizes.
fn approx_len(value: &PropertyValue) -> usize {
    match value {
        PropertyValue::Null | PropertyValue::Bool(_) => 16,
        PropertyValue::I64(_)
        | PropertyValue::DateTime(_)
        | PropertyValue::F64(_)
        | PropertyValue::F32(_) => 32,
        PropertyValue::String(s) => s.len() + 24,
        PropertyValue::Bytes(b) => b.len() * 4 + 24,
        PropertyValue::I64Array(v) => v.len() * 21 + 24,
        PropertyValue::F64Array(v) => v.len() * 24 + 24,
        PropertyValue::F32Array(v) => v.len() * 14 + 24,
        PropertyValue::StringArray(v) => v.iter().map(|s| s.len() + 3).sum::<usize>() + 24,
        PropertyValue::Array(v) => v.iter().map(approx_len).sum::<usize>() + 24,
        PropertyValue::Object(m) => {
            m.iter()
                .map(|(k, v)| k.len() + approx_len(v))
                .sum::<usize>()
                + 24
        }
    }
}

pub(crate) fn record_len(properties: &crate::model::Properties) -> usize {
    properties
        .iter()
        .map(|(k, v)| k.len() + 32 + approx_len(v))
        .sum::<usize>()
        + 160
}

async fn checkpoint(sink: &Sink, fence: &Fence, state: &MigrationState) -> anyhow::Result<()> {
    sink.send(&requests::write_state(fence, &state.to_json(), None), true)
        .await
        .context("writing checkpoint")?;
    Ok(())
}

/// One row whose durability is checked before its range is marked done.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Probe {
    /// Helix label (nodes) or relationship type (edges).
    pub label: String,
    pub element_id: String,
}

/// Mark acknowledged ranges done with one durable checkpoint.
///
/// A durable write acknowledged is durable. Two kinds of rows are not known
/// durable and come back as probes: the last row of each fast bulk write, and
/// rows reconcile found already present (they may belong to a commit that is
/// visible but not yet durable). A Helix crash loses only the newest commits,
/// so a durable write first makes every earlier commit durable; then probes
/// are read back. A range whose probes are all present is durable. A range
/// with a missing probe lost writes to a restart and is returned to be re-run
/// in reconcile mode.
pub(crate) async fn settle(
    sink: &Sink,
    fence: &Fence,
    kind: Kind,
    state: &mut MigrationState,
    acked: Vec<(u64, Vec<Probe>)>,
) -> anyhow::Result<Vec<u64>> {
    let mut lost = Vec::new();
    let needs_probe = acked.iter().any(|(_, probes)| !probes.is_empty());
    let durable_ranges: Vec<u64> = match needs_probe {
        false => acked.into_iter().map(|(index, _)| index).collect(),
        true => {
            checkpoint(sink, fence, state).await?;
            let ids = group_ids(
                acked
                    .iter()
                    .flat_map(|(_, probes)| probes)
                    .map(|p| (p.label.as_str(), p.element_id.as_str())),
            );
            let present = match (ids.is_empty(), kind) {
                (true, _) => HashSet::new(),
                (false, Kind::Nodes) => existing_ids(
                    &sink.send(&requests::existing_nodes(&ids), false).await?,
                    ids.len(),
                ),
                (false, Kind::Rels) => existing_ids(
                    &sink.send(&requests::existing_edges(&ids), false).await?,
                    ids.len(),
                ),
            };
            let (kept, missing): (Vec<_>, Vec<_>) = acked
                .into_iter()
                .partition(|(_, probes)| probes.iter().all(|p| present.contains(&p.element_id)));
            lost.extend(missing.into_iter().map(|(index, _)| index));
            kept.into_iter().map(|(index, _)| index).collect()
        }
    };
    if !lost.is_empty() {
        tracing::warn!(
            ?kind,
            ?lost,
            "acknowledged writes were lost (helix restarted?); re-running ranges"
        );
    }
    let p = progress(state, kind);
    durable_ranges.into_iter().for_each(|i| p.done.insert(i));
    checkpoint(sink, fence, state).await?;
    Ok(lost)
}

/// Copy one id space, resuming from `state`. Returns `false` when stopped
/// early (finished ranges are checkpointed; in-flight ones re-run in
/// reconcile mode on the next run).
pub async fn run<S: RangeSource>(
    ctx: Arc<Ctx<S>>,
    kind: Kind,
    state: &mut MigrationState,
    mut stop: tokio::sync::watch::Receiver<bool>,
) -> anyhow::Result<bool> {
    let range_size = state.range_size.get();
    let concurrency = ctx.tuning.concurrency.get();
    let window = concurrency as u64 * 4;
    let (total, reconcile_below, pending) = {
        let p = progress(state, kind);
        let pending: Vec<u64> = (0..p.total).filter(|i| !p.done.contains(*i)).collect();
        (p.total, p.dispatched, pending)
    };
    ctx.stats.ranges_total.store(total, Relaxed);
    ctx.stats
        .ranges_done
        .store(total - pending.len() as u64, Relaxed);
    tracing::info!(
        ?kind,
        total,
        remaining = pending.len(),
        reconcile_below,
        "snapshot phase starting"
    );
    let mut queue = pending.into_iter().peekable();
    // Ranges that lost acknowledged writes; always re-run in reconcile mode.
    let mut retry: Vec<u64> = Vec::new();
    let mut running: JoinSet<anyhow::Result<(u64, Vec<Probe>)>> = JoinSet::new();
    let mut acked = Vec::new();
    let mut last_checkpoint = Instant::now();
    loop {
        while running.len() < concurrency {
            let (index, reconcile) = match retry.pop() {
                Some(index) => (index, true),
                None => {
                    let Some(&index) = queue.peek() else { break };
                    if index >= progress(state, kind).dispatched {
                        progress(state, kind).dispatched = (index + window).min(total);
                        checkpoint(&ctx.sink, &ctx.fence, state).await?;
                    }
                    queue.next();
                    (index, index < reconcile_below)
                }
            };
            let ctx = ctx.clone();
            let (lo, hi) = (index * range_size, (index + 1) * range_size);
            running.spawn(async move {
                let probes = match kind {
                    Kind::Nodes => node_range(&ctx, lo, hi, reconcile).await,
                    Kind::Rels => rel_range(&ctx, lo, hi, reconcile).await,
                }
                .with_context(|| format!("{kind:?} range {index} [{lo}, {hi})"))?;
                Ok((index, probes))
            });
        }
        let joined = tokio::select! {
            joined = running.join_next() => joined,
            _ = stop.changed() => None,
        };
        if *stop.borrow() {
            running.abort_all();
            while let Some(joined) = running.join_next().await {
                if let Ok(Ok(done)) = joined {
                    acked.push(done);
                }
            }
            if !acked.is_empty() {
                settle(&ctx.sink, &ctx.fence, kind, state, acked).await?;
            }
            tracing::info!(?kind, "snapshot stopped");
            return Ok(false);
        }
        let Some(joined) = joined else {
            break;
        };
        acked.push(joined??);
        ctx.stats.ranges_done.fetch_add(1, Relaxed);
        if last_checkpoint.elapsed() >= ctx.tuning.checkpoint_every {
            let lost = settle(
                &ctx.sink,
                &ctx.fence,
                kind,
                state,
                std::mem::take(&mut acked),
            )
            .await?;
            ctx.stats.ranges_done.fetch_sub(lost.len() as u64, Relaxed);
            retry.extend(lost);
            last_checkpoint = Instant::now();
        }
        if running.is_empty() && queue.peek().is_none() && retry.is_empty() && !acked.is_empty() {
            let lost = settle(
                &ctx.sink,
                &ctx.fence,
                kind,
                state,
                std::mem::take(&mut acked),
            )
            .await?;
            ctx.stats.ranges_done.fetch_sub(lost.len() as u64, Relaxed);
            retry.extend(lost);
        }
    }
    anyhow::ensure!(
        progress(state, kind).complete(),
        "{kind:?} snapshot ended with ranges missing"
    );
    Ok(true)
}

async fn node_range<S: RangeSource>(
    ctx: &Ctx<S>,
    lo: u64,
    hi: u64,
    reconcile: bool,
) -> anyhow::Result<Vec<Probe>> {
    // Entries of a range that may have lost writes are stale (see `node_ids`).
    if reconcile {
        ctx.node_ids.forget(lo, hi);
    }
    let stream = ctx.source.node_range(lo, hi).await?;
    futures::pin_mut!(stream);
    let mut batch = Vec::new();
    let mut probes = Vec::new();
    let mut size = 0usize;
    loop {
        let waited = Instant::now();
        let Some(node) = stream.try_next().await? else {
            ctx.stats
                .source_wait_us
                .fetch_add(waited.elapsed().as_micros() as u64, Relaxed);
            break;
        };
        ctx.stats
            .source_wait_us
            .fetch_add(waited.elapsed().as_micros() as u64, Relaxed);
        size += record_len(&node.1.properties);
        batch.push(node);
        if batch.len() >= ctx.tuning.batch_rows.get() || size >= ctx.tuning.batch_bytes.get() {
            probes.extend(write_nodes(ctx, std::mem::take(&mut batch), reconcile, 0).await?);
            size = 0;
        }
    }
    probes.extend(write_nodes(ctx, batch, reconcile, 0).await?);
    Ok(probes)
}

fn group_ids<'a>(items: impl Iterator<Item = (&'a str, &'a str)>) -> IdsByLabel {
    items.fold(BTreeMap::new(), |mut acc: IdsByLabel, (label, id)| {
        acc.entry(label.to_string())
            .or_default()
            .push(id.to_string());
        acc
    })
}

/// Element ids present in the `l{i}` variables of an existence response.
fn existing_ids(response: &Value, groups: usize) -> HashSet<String> {
    (0..groups)
        .flat_map(|i| column_strings(&response[format!("l{i}")], NEO4J_ID))
        .collect()
}

/// Unknown outcomes after which a batch is split in half, and the most
/// attempts any one row gets before the run fails.
const SPLIT_AFTER: u32 = 2;
const MAX_ATTEMPTS: u32 = 6;

/// After a failed batch write whose outcome is unknown (or that raced an
/// earlier copy of itself), wait, then retry in reconcile mode, splitting
/// once retries keep failing. Errors once a batch exhausts its attempts.
async fn backoff(attempt: u32, rows: usize, detail: &str) -> anyhow::Result<bool> {
    anyhow::ensure!(
        attempt < MAX_ATTEMPTS,
        "batch of {rows} rows failed {attempt} times; last error: {detail}"
    );
    tracing::warn!(%detail, attempt, rows, "batch outcome unknown; reconciling");
    tokio::time::sleep(Duration::from_secs(u64::from(attempt) + 1)).await;
    Ok(attempt + 1 >= SPLIT_AFTER && rows > 1)
}

/// Create `nodes` (each with its Neo4j internal id) and record their Helix ids.
async fn write_nodes<S: RangeSource>(
    ctx: &Ctx<S>,
    nodes: Vec<(u64, NodeRecord)>,
    reconcile: bool,
    attempt: u32,
) -> anyhow::Result<Vec<Probe>> {
    let mut probes = Vec::new();
    let nodes = match reconcile {
        true => {
            let ids = group_ids(
                nodes
                    .iter()
                    .map(|(_, n)| (ctx.policy.primary(&n.labels), n.element_id.as_str())),
            );
            let existing = match ids.is_empty() {
                true => HashSet::new(),
                false => existing_ids(
                    &ctx.sink
                        .send(&requests::existing_nodes(&ids), false)
                        .await?,
                    ids.len(),
                ),
            };
            let (present, missing): (Vec<_>, Vec<_>) = nodes
                .into_iter()
                .partition(|(_, n)| existing.contains(&n.element_id));
            // A row found here may come from a commit that is visible but not
            // yet durable, so it is probed like a fresh write.
            probes.extend(present.iter().map(|(_, n)| Probe {
                label: ctx.policy.primary(&n.labels).to_string(),
                element_id: n.element_id.clone(),
            }));
            ctx.stats
                .reconciled_rows_skipped
                .fetch_add(present.len() as u64, Relaxed);
            missing
        }
        false => nodes,
    };
    let Some((_, last)) = nodes.last() else {
        return Ok(probes);
    };
    if !ctx.tuning.durable {
        probes.push(Probe {
            label: ctx.policy.primary(&last.labels).to_string(),
            element_id: last.element_id.clone(),
        });
    }
    let body = Sink::encode(&requests::create_nodes(
        &ctx.fence,
        &ctx.policy,
        nodes.iter().map(|(_, n)| n),
    ));
    let bytes = body.len() as u64;
    let waited = Instant::now();
    let sent = ctx
        .sink
        .send_bytes(body, ctx.tuning.durable, Idempotence::ReconcileFirst)
        .await;
    ctx.stats
        .write_wait_us
        .fetch_add(waited.elapsed().as_micros() as u64, Relaxed);
    let (reconcile, attempt, split) = match sent {
        Ok(response) => {
            nodes
                .iter()
                .zip(requests::created_ids(&response, nodes.len()))
                .for_each(|((internal, node), id)| {
                    let Some(id) = id else { return };
                    ctx.node_ids
                        .record(*internal, ctx.policy.primary(&node.labels), id);
                });
            ctx.stats.add_nodes(nodes.len() as u64, bytes);
            return Ok(probes);
        }
        Err(SendError::TooLarge(_)) if nodes.len() > 1 => (reconcile, attempt, true),
        Err(err @ SendError::OutcomeUnknown(_)) => (
            true,
            attempt + 1,
            backoff(attempt, nodes.len(), &err.to_string()).await?,
        ),
        Err(err) if err.code() == Some("unique_constraint_violation") => (
            true,
            attempt + 1,
            backoff(attempt, nodes.len(), &err.to_string()).await?,
        ),
        Err(err) => return Err(err).context("writing nodes"),
    };
    match split {
        true => {
            let mut nodes = nodes;
            let second = nodes.split_off(nodes.len() / 2);
            probes.extend(Box::pin(write_nodes(ctx, nodes, reconcile, attempt)).await?);
            probes.extend(Box::pin(write_nodes(ctx, second, reconcile, attempt)).await?);
        }
        false => probes.extend(Box::pin(write_nodes(ctx, nodes, reconcile, attempt)).await?),
    }
    Ok(probes)
}

async fn rel_range<S: RangeSource>(
    ctx: &Ctx<S>,
    lo: u64,
    hi: u64,
    reconcile: bool,
) -> anyhow::Result<Vec<Probe>> {
    let stream = ctx.source.rel_range(lo, hi).await?;
    futures::pin_mut!(stream);
    let mut batch = Vec::new();
    let mut probes = Vec::new();
    let mut size = 0usize;
    loop {
        let waited = Instant::now();
        let Some(rel) = stream.try_next().await? else {
            ctx.stats
                .source_wait_us
                .fetch_add(waited.elapsed().as_micros() as u64, Relaxed);
            break;
        };
        ctx.stats
            .source_wait_us
            .fetch_add(waited.elapsed().as_micros() as u64, Relaxed);
        size += record_len(&rel.0.properties);
        batch.push(rel);
        if batch.len() >= ctx.tuning.batch_rows.get() || size >= ctx.tuning.batch_bytes.get() {
            probes.extend(write_rels(ctx, std::mem::take(&mut batch), reconcile, 0).await?);
            size = 0;
        }
    }
    probes.extend(write_rels(ctx, batch, reconcile, 0).await?);
    Ok(probes)
}

/// Map element ids to Helix node ids, from a `resolve_nodes` response.
fn resolved_ids(response: &Value, groups: usize) -> HashMap<String, NodeId> {
    (0..groups)
        .flat_map(|i| {
            response[format!("l{i}")]
                .as_array()
                .cloned()
                .unwrap_or_default()
        })
        .filter_map(|row| {
            let id = row["$id"]
                .as_u64()
                .or_else(|| row["$id"].as_str()?.parse().ok())?;
            Some((row[NEO4J_ID].as_str()?.to_string(), id))
        })
        .collect()
}

/// Create `rels` (each with its endpoints' Neo4j internal ids).
async fn write_rels<S: RangeSource>(
    ctx: &Ctx<S>,
    rels: Vec<(RelRecord, [u64; 2])>,
    reconcile: bool,
    attempt: u32,
) -> anyhow::Result<Vec<Probe>> {
    let mut probes = Vec::new();
    let rels = match reconcile {
        true => {
            let ids = group_ids(
                rels.iter()
                    .map(|(r, _)| (r.rel_type.as_str(), r.element_id.as_str())),
            );
            let existing = match ids.is_empty() {
                true => HashSet::new(),
                false => existing_ids(
                    &ctx.sink
                        .send(&requests::existing_edges(&ids), false)
                        .await?,
                    ids.len(),
                ),
            };
            let (present, missing): (Vec<_>, Vec<_>) = rels
                .into_iter()
                .partition(|(r, _)| existing.contains(&r.element_id));
            probes.extend(present.iter().map(|(r, _)| Probe {
                label: r.rel_type.clone(),
                element_id: r.element_id.clone(),
            }));
            ctx.stats
                .reconciled_rows_skipped
                .fetch_add(present.len() as u64, Relaxed);
            missing
        }
        false => rels,
    };
    if rels.is_empty() {
        return Ok(probes);
    }
    // Endpoints this process created come from the id table; only the rest
    // (created by an earlier process, or after the CDC start) are looked up.
    let cached =
        |e: &Endpoint, internal: u64| ctx.node_ids.get(internal, ctx.policy.primary(&e.labels));
    let endpoints = group_ids(
        rels.iter()
            .flat_map(|(r, [s, e])| [(&r.start, *s), (&r.end, *e)])
            .filter(|(e, internal)| cached(e, *internal).is_none())
            .map(|(e, _)| (ctx.policy.primary(&e.labels), e.element_id.as_str()))
            .collect::<HashSet<_>>()
            .into_iter(),
    );
    let waited = Instant::now();
    let resolved = match endpoints.is_empty() {
        true => HashMap::new(),
        false => resolved_ids(
            &ctx.sink
                .send(&requests::resolve_nodes(&endpoints), false)
                .await?,
            endpoints.len(),
        ),
    };
    ctx.stats
        .resolve_wait_us
        .fetch_add(waited.elapsed().as_micros() as u64, Relaxed);
    ctx.stats.endpoint_lookups.fetch_add(
        endpoints.values().map(Vec::len).sum::<usize>() as u64,
        Relaxed,
    );
    let endpoint = |e: &Endpoint, internal: u64| {
        cached(e, internal).or_else(|| resolved.get(&e.element_id).copied())
    };
    let edges: Vec<(&RelRecord, NodeId, NodeId)> = rels
        .iter()
        .filter_map(|(r, [s, e])| Some((r, endpoint(&r.start, *s)?, endpoint(&r.end, *e)?)))
        .collect();
    // Endpoints created after the CDC start cursor arrive by replay, with this edge.
    let missing = (rels.len() - edges.len()) as u64;
    ctx.stats.rels_missing_endpoint.fetch_add(missing, Relaxed);
    let Some((last, _, _)) = edges.last() else {
        return Ok(probes);
    };
    if !ctx.tuning.durable {
        probes.push(Probe {
            label: last.rel_type.clone(),
            element_id: last.element_id.clone(),
        });
    }
    // Edges have no unique index, so a reconcile write looks each edge up in
    // its own transaction: a still-landing earlier copy then conflicts with
    // it (and is retried) instead of both committing.
    let body = Sink::encode(&requests::create_edges(&ctx.fence, &edges, reconcile));
    let bytes = body.len() as u64;
    let waited = Instant::now();
    let sent = ctx
        .sink
        .send_bytes(body, ctx.tuning.durable, Idempotence::ReconcileFirst)
        .await;
    ctx.stats
        .write_wait_us
        .fetch_add(waited.elapsed().as_micros() as u64, Relaxed);
    let (reconcile, attempt, split) = match sent {
        Ok(_) => {
            ctx.stats.add_rels(edges.len() as u64, bytes);
            return Ok(probes);
        }
        Err(SendError::TooLarge(_)) if rels.len() > 1 => (reconcile, attempt, true),
        Err(err @ SendError::OutcomeUnknown(_)) => (
            true,
            attempt + 1,
            backoff(attempt, rels.len(), &err.to_string()).await?,
        ),
        Err(err) => return Err(err).context("writing relationships"),
    };
    match split {
        true => {
            let mut rels = rels;
            let second = rels.split_off(rels.len() / 2);
            probes.extend(Box::pin(write_rels(ctx, rels, reconcile, attempt)).await?);
            probes.extend(Box::pin(write_rels(ctx, second, reconcile, attempt)).await?);
        }
        false => probes.extend(Box::pin(write_rels(ctx, rels, reconcile, attempt)).await?),
    }
    Ok(probes)
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn existence_responses_collect_ids_across_groups() {
        let response = serde_json::json!({
            "l0": [{"_neo4j_id": "a"}],
            "l1": [{"_neo4j_id": "b"}, {"_neo4j_id": "c"}],
        });
        let ids = existing_ids(&response, 2);
        assert_eq!(ids.len(), 3);
        assert!(ids.contains("c"));
    }

    #[test]
    fn resolve_responses_accept_numeric_and_string_ids() {
        let response = serde_json::json!({
            "l0": [{"$id": 7, "_neo4j_id": "a"}, {"$id": "8", "_neo4j_id": "b"}, {"$id": null, "_neo4j_id": "c"}],
        });
        let ids = resolved_ids(&response, 1);
        assert_eq!(ids.get("a"), Some(&7));
        assert_eq!(ids.get("b"), Some(&8));
        assert_eq!(ids.get("c"), None);
    }

    #[test]
    fn vectors_dominate_size_estimates() {
        let small = crate::model::Properties::from([("a".to_string(), PropertyValue::I64(1))]);
        let big = crate::model::Properties::from([(
            "e".to_string(),
            PropertyValue::F32Array(vec![0.1; 1536]),
        )]);
        assert!(record_len(&big) > 20 * record_len(&small));
    }

    #[test]
    fn ids_group_by_label() {
        let grouped = group_ids([("A", "1"), ("B", "2"), ("A", "3")].into_iter());
        assert_eq!(
            grouped.get("A"),
            Some(&vec!["1".to_string(), "3".to_string()])
        );
    }
}
