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
use std::sync::Arc;
use std::time::{Duration, Instant};

use anyhow::Context;
use futures::TryStreamExt;
use helix_ast::prelude::{NodeId, PropertyValue};
use serde_json::Value;
use tokio::task::JoinSet;

use crate::model::{LabelPolicy, NodeRecord, RelRecord, NEO4J_ID};
use crate::requests::{self, IdsByLabel};
use crate::sink::{column_strings, SendError, Sink};
use crate::source::Source;
use crate::state::{MigrationState, RangeProgress};
use crate::stats::Stats;

/// Snapshot tuning.
#[derive(Debug, Clone)]
pub struct Tuning {
    /// Ranges in flight.
    pub concurrency: usize,
    /// Target request body size.
    pub batch_bytes: usize,
    /// Most rows per request.
    pub batch_rows: usize,
    /// Wait for WAL durability on every bulk write. Off (self-hosted only) is
    /// much faster; checkpoints stay correct either way.
    pub durable: bool,
    pub checkpoint_every: Duration,
}

/// Everything a range worker needs.
pub struct Ctx {
    pub source: Source,
    pub sink: Sink,
    pub policy: LabelPolicy,
    pub stats: Arc<Stats>,
    pub tuning: Tuning,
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

fn record_len(properties: &crate::model::Properties) -> usize {
    properties
        .iter()
        .map(|(k, v)| k.len() + 32 + approx_len(v))
        .sum::<usize>()
        + 160
}

async fn checkpoint(sink: &Sink, state_key: &str, state: &MigrationState) -> anyhow::Result<()> {
    sink.send(
        &requests::write_state(state_key, &state.to_json(), None),
        true,
    )
    .await
    .context("writing checkpoint")?;
    Ok(())
}

/// Copy one id space, resuming from `state`.
pub async fn run(
    ctx: Arc<Ctx>,
    kind: Kind,
    state: &mut MigrationState,
    state_key: &str,
) -> anyhow::Result<()> {
    let range_size = state.range_size;
    let concurrency = ctx.tuning.concurrency;
    let window = (concurrency as u64 * 4).max(1);
    let (total, reconcile_below, pending) = {
        let p = progress(state, kind);
        let pending: Vec<u64> = (0..p.total).filter(|i| !p.done.contains(*i)).collect();
        (p.total, p.dispatched, pending)
    };
    ctx.stats
        .ranges_total
        .store(total, std::sync::atomic::Ordering::Relaxed);
    ctx.stats.ranges_done.store(
        total - pending.len() as u64,
        std::sync::atomic::Ordering::Relaxed,
    );
    tracing::info!(
        ?kind,
        total,
        remaining = pending.len(),
        reconcile_below,
        "snapshot phase starting"
    );
    let mut queue = pending.into_iter().peekable();
    let mut running: JoinSet<anyhow::Result<u64>> = JoinSet::new();
    let mut acked = Vec::new();
    let mut last_checkpoint = Instant::now();
    loop {
        while running.len() < concurrency {
            let Some(&index) = queue.peek() else { break };
            if index >= progress(state, kind).dispatched {
                progress(state, kind).dispatched = (index + window).min(total);
                checkpoint(&ctx.sink, state_key, state).await?;
            }
            queue.next();
            let ctx = ctx.clone();
            let reconcile = index < reconcile_below;
            let (lo, hi) = (index * range_size, (index + 1) * range_size);
            running.spawn(async move {
                match kind {
                    Kind::Nodes => node_range(&ctx, lo, hi, reconcile).await,
                    Kind::Rels => rel_range(&ctx, lo, hi, reconcile).await,
                }
                .with_context(|| format!("{kind:?} range {index} [{lo}, {hi})"))?;
                Ok(index)
            });
        }
        let Some(joined) = running.join_next().await else {
            break;
        };
        acked.push(joined??);
        ctx.stats
            .ranges_done
            .fetch_add(1, std::sync::atomic::Ordering::Relaxed);
        if last_checkpoint.elapsed() >= ctx.tuning.checkpoint_every {
            let p = progress(state, kind);
            acked.drain(..).for_each(|i| p.done.insert(i));
            checkpoint(&ctx.sink, state_key, state).await?;
            last_checkpoint = Instant::now();
        }
    }
    let p = progress(state, kind);
    acked.drain(..).for_each(|i| p.done.insert(i));
    anyhow::ensure!(p.complete(), "{kind:?} snapshot ended with ranges missing");
    checkpoint(&ctx.sink, state_key, state).await
}

async fn node_range(ctx: &Ctx, lo: u64, hi: u64, reconcile: bool) -> anyhow::Result<()> {
    let stream = ctx.source.node_range(lo, hi).await?;
    futures::pin_mut!(stream);
    let mut batch = Vec::new();
    let mut size = 0usize;
    while let Some(node) = stream.try_next().await? {
        size += record_len(&node.properties);
        batch.push(node);
        if batch.len() >= ctx.tuning.batch_rows || size >= ctx.tuning.batch_bytes {
            write_nodes(ctx, std::mem::take(&mut batch), reconcile).await?;
            size = 0;
        }
    }
    write_nodes(ctx, batch, reconcile).await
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

async fn write_nodes(ctx: &Ctx, nodes: Vec<NodeRecord>, reconcile: bool) -> anyhow::Result<()> {
    let nodes = match reconcile {
        true => {
            let ids = group_ids(
                nodes
                    .iter()
                    .map(|n| (ctx.policy.primary(&n.labels), n.element_id.as_str())),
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
            let before = nodes.len();
            let missing: Vec<NodeRecord> = nodes
                .into_iter()
                .filter(|n| !existing.contains(&n.element_id))
                .collect();
            ctx.stats.reconciled_rows_skipped.fetch_add(
                (before - missing.len()) as u64,
                std::sync::atomic::Ordering::Relaxed,
            );
            missing
        }
        false => nodes,
    };
    if nodes.is_empty() {
        return Ok(());
    }
    let body = Sink::encode(&requests::create_nodes(&ctx.policy, &nodes));
    let bytes = body.len() as u64;
    match ctx.sink.send_bytes(body, ctx.tuning.durable).await {
        Ok(_) => {
            ctx.stats.add_nodes(nodes.len() as u64, bytes);
            Ok(())
        }
        Err(SendError::TooLarge(_)) if nodes.len() > 1 => {
            let mut nodes = nodes;
            let second = nodes.split_off(nodes.len() / 2);
            Box::pin(write_nodes(ctx, nodes, reconcile)).await?;
            Box::pin(write_nodes(ctx, second, reconcile)).await
        }
        Err(SendError::OutcomeUnknown(detail)) => {
            tracing::warn!(%detail, "node batch outcome unknown; reconciling");
            tokio::time::sleep(Duration::from_secs(1)).await;
            Box::pin(write_nodes(ctx, nodes, true)).await
        }
        Err(err) if err.code() == Some("unique_constraint_violation") && !reconcile => {
            Box::pin(write_nodes(ctx, nodes, true)).await
        }
        Err(err) => Err(err).context("writing nodes"),
    }
}

async fn rel_range(ctx: &Ctx, lo: u64, hi: u64, reconcile: bool) -> anyhow::Result<()> {
    let stream = ctx.source.rel_range(lo, hi).await?;
    futures::pin_mut!(stream);
    let mut batch = Vec::new();
    let mut size = 0usize;
    while let Some(rel) = stream.try_next().await? {
        size += record_len(&rel.properties);
        batch.push(rel);
        if batch.len() >= ctx.tuning.batch_rows || size >= ctx.tuning.batch_bytes {
            write_rels(ctx, std::mem::take(&mut batch), reconcile).await?;
            size = 0;
        }
    }
    write_rels(ctx, batch, reconcile).await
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
            let id = match &row["$id"] {
                Value::Number(n) => n.as_u64()?,
                Value::String(s) => s.parse().ok()?,
                _ => return None,
            };
            Some((row[NEO4J_ID].as_str()?.to_string(), id))
        })
        .collect()
}

async fn write_rels(ctx: &Ctx, rels: Vec<RelRecord>, reconcile: bool) -> anyhow::Result<()> {
    let rels = match reconcile {
        true => {
            let ids = group_ids(
                rels.iter()
                    .map(|r| (r.rel_type.as_str(), r.element_id.as_str())),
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
            let before = rels.len();
            let missing: Vec<RelRecord> = rels
                .into_iter()
                .filter(|r| !existing.contains(&r.element_id))
                .collect();
            ctx.stats.reconciled_rows_skipped.fetch_add(
                (before - missing.len()) as u64,
                std::sync::atomic::Ordering::Relaxed,
            );
            missing
        }
        false => rels,
    };
    if rels.is_empty() {
        return Ok(());
    }
    let endpoints = group_ids(
        rels.iter()
            .flat_map(|r| [&r.start, &r.end])
            .map(|e| (ctx.policy.primary(&e.labels), e.element_id.as_str()))
            .collect::<HashSet<_>>()
            .into_iter(),
    );
    let resolved = resolved_ids(
        &ctx.sink
            .send(&requests::resolve_nodes(&endpoints), false)
            .await?,
        endpoints.len(),
    );
    let edges: Vec<(&RelRecord, NodeId, NodeId)> = rels
        .iter()
        .filter_map(|r| {
            Some((
                r,
                *resolved.get(&r.start.element_id)?,
                *resolved.get(&r.end.element_id)?,
            ))
        })
        .collect();
    // Endpoints created after the CDC start cursor arrive by replay, with this edge.
    let missing = (rels.len() - edges.len()) as u64;
    ctx.stats
        .rels_missing_endpoint
        .fetch_add(missing, std::sync::atomic::Ordering::Relaxed);
    if edges.is_empty() {
        return Ok(());
    }
    let body = Sink::encode(&requests::create_edges(&edges));
    let bytes = body.len() as u64;
    match ctx.sink.send_bytes(body, ctx.tuning.durable).await {
        Ok(_) => {
            ctx.stats.add_rels(edges.len() as u64, bytes);
            Ok(())
        }
        Err(SendError::TooLarge(_)) if rels.len() > 1 => {
            let mut rels = rels;
            let second = rels.split_off(rels.len() / 2);
            Box::pin(write_rels(ctx, rels, reconcile)).await?;
            Box::pin(write_rels(ctx, second, reconcile)).await
        }
        Err(SendError::OutcomeUnknown(detail)) => {
            tracing::warn!(%detail, "edge batch outcome unknown; reconciling");
            tokio::time::sleep(Duration::from_secs(1)).await;
            Box::pin(write_rels(ctx, rels, true)).await
        }
        Err(err) => Err(err).context("writing relationships"),
    }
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
