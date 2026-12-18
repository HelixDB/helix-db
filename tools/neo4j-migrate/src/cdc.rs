//! Replays Neo4j CDC (FULL enrichment) onto Helix, exactly once.
//!
//! Why replay converges on a fuzzy snapshot: the cursor is captured before
//! any snapshot read, so every change made during the snapshot is replayed.
//! Each step is idempotent (lookup-guarded creates, diffs of FULL before and
//! after states, guarded deletes), and steps apply in `(txId, seq)` order, so
//! a property's last replayed change is its latest Neo4j value.
//!
//! Each replay request carries its steps and the new cursor in one
//! transaction, so a crash never applies a change twice or skips one.

use std::collections::{BTreeMap, BTreeSet};
use std::num::NonZeroUsize;
use std::time::{Duration, Instant};

use anyhow::{bail, Context};
use futures::TryStreamExt;
use neo4rs::{BoltList, BoltMap, BoltType};

use crate::indexes::Ensurer;
use crate::model::{Change, Endpoint, LabelPolicy, NodeRecord, Properties, RelRecord};
use crate::requests::{self, Fence, Step};
use crate::sink::{Idempotence, SendError, Sink};
use crate::source::Source;
use crate::stats::Stats;
use crate::value::{convert_map, VectorPolicy};

fn get<'a>(map: &'a BoltMap, key: &str) -> Option<&'a BoltType> {
    map.value
        .iter()
        .find(|(k, _)| k.value == key)
        .map(|(_, v)| v)
}

fn get_str(map: &BoltMap, key: &str) -> anyhow::Result<String> {
    match get(map, key) {
        Some(BoltType::String(s)) => Ok(s.value.clone()),
        other => bail!("cdc event field `{key}` is not a string: {other:?}"),
    }
}

fn get_map<'a>(map: &'a BoltMap, key: &str) -> Option<&'a BoltMap> {
    let Some(BoltType::Map(m)) = get(map, key) else {
        return None;
    };
    Some(m)
}

fn get_strings(map: &BoltMap, key: &str) -> Vec<String> {
    match get(map, key) {
        Some(BoltType::List(BoltList { value })) => value
            .iter()
            .filter_map(|v| {
                let BoltType::String(s) = v else {
                    return None;
                };
                Some(s.value.clone())
            })
            .collect(),
        _ => Vec::new(),
    }
}

fn properties(
    labels: &[String],
    state: &BoltMap,
    vectors: &VectorPolicy,
) -> anyhow::Result<Properties> {
    let Some(props) = get_map(state, "properties") else {
        return Ok(Properties::new());
    };
    Ok(convert_map(
        labels,
        props.value.iter().map(|(k, v)| (k.value.as_str(), v)),
        vectors,
    )?)
}

/// Parse one CDC `event` map into a [`Change`].
pub fn parse_event(event: &BoltMap, vectors: &VectorPolicy) -> anyhow::Result<Change> {
    let element_id = get_str(event, "elementId")?;
    let operation = get_str(event, "operation")?;
    let state = get_map(event, "state").context("cdc event has no `state`; is enrichment FULL?")?;
    let before = get_map(state, "before");
    let after = get_map(state, "after");
    match get_str(event, "eventType")?.as_str() {
        "n" => {
            let node = |s: &BoltMap| -> anyhow::Result<NodeRecord> {
                let labels = get_strings(s, "labels");
                Ok(NodeRecord {
                    element_id: element_id.clone(),
                    properties: properties(&labels, s, vectors)?,
                    labels,
                })
            };
            match (operation.as_str(), before, after) {
                ("c" | "u", before, Some(after)) => Ok(Change::NodeUpsert {
                    before: before.map(node).transpose()?,
                    after: node(after)?,
                }),
                ("d", before, _) => Ok(Change::NodeDelete {
                    labels: before
                        .map(|b| get_strings(b, "labels"))
                        .unwrap_or_else(|| get_strings(event, "labels")),
                    element_id,
                }),
                (op, _, _) => bail!("node event `{op}` without an after state"),
            }
        }
        "r" => {
            let rel_type = get_str(event, "type")?;
            match (operation.as_str(), before, after) {
                ("c" | "u", before, Some(after)) => {
                    let endpoint = |key: &str| -> anyhow::Result<Endpoint> {
                        let map = get_map(event, key)
                            .with_context(|| format!("relationship event has no `{key}`"))?;
                        Ok(Endpoint {
                            element_id: get_str(map, "elementId")?,
                            labels: get_strings(map, "labels"),
                        })
                    };
                    Ok(Change::RelUpsert {
                        before: before.map(|b| properties(&[], b, vectors)).transpose()?,
                        after: RelRecord {
                            element_id,
                            rel_type,
                            start: endpoint("start")?,
                            end: endpoint("end")?,
                            properties: properties(&[], after, vectors)?,
                        },
                    })
                }
                ("d", _, _) => Ok(Change::RelDelete {
                    element_id,
                    rel_type,
                }),
                (op, _, _) => bail!("relationship event `{op}` without an after state"),
            }
        }
        other => bail!("unknown cdc event type `{other}`"),
    }
}

/// Keys whose value differs (or appears) in `after`, and keys `after` lost.
fn diff(before: &Properties, after: &Properties) -> (Properties, Vec<String>) {
    let set = after
        .iter()
        .filter(|(k, v)| before.get(*k) != Some(*v))
        .map(|(k, v)| (k.clone(), v.clone()))
        .collect();
    let remove = before
        .keys()
        .filter(|k| !after.contains_key(*k))
        .cloned()
        .collect();
    (set, remove)
}

fn upsert_rel(rel: &RelRecord, policy: &LabelPolicy, set: Properties, remove: Vec<String>) -> Step {
    Step::UpsertRel {
        rel_type: rel.rel_type.clone(),
        element_id: rel.element_id.clone(),
        start: (
            policy.primary(&rel.start.labels).to_string(),
            rel.start.element_id.clone(),
        ),
        end: (
            policy.primary(&rel.end.labels).to_string(),
            rel.end.element_id.clone(),
        ),
        create: requests::edge_properties(rel),
        set,
        remove,
    }
}

/// Whether applying `change` requires the node's current relationships
/// (its primary label changed, so Helix must re-create it under a new label).
pub fn needs_rehome(policy: &LabelPolicy, change: &Change) -> bool {
    match change {
        Change::NodeUpsert {
            before: Some(before),
            after,
        } => policy.primary(&before.labels) != policy.primary(&after.labels),
        Change::NodeUpsert { before: None, .. }
        | Change::NodeDelete { .. }
        | Change::RelUpsert { .. }
        | Change::RelDelete { .. } => false,
    }
}

/// Translate a change into idempotent steps. `rehome_rels` must hold the
/// node's current relationships when [`needs_rehome`] is true.
///
/// ```
/// use helix_neo4j_migrate::cdc::plan_steps;
/// use helix_neo4j_migrate::model::{Change, LabelPolicy, NodeRecord, Properties};
/// use helix_neo4j_migrate::requests::Step;
/// let policy = LabelPolicy::new(vec![], "Node".into());
/// let change = Change::NodeDelete { element_id: "4:x:1".into(), labels: vec!["P".into()] };
/// assert_eq!(
///     plan_steps(&policy, &change, &[]),
///     vec![Step::DropNode { label: "P".into(), element_id: "4:x:1".into() }],
/// );
/// ```
pub fn plan_steps(policy: &LabelPolicy, change: &Change, rehome_rels: &[RelRecord]) -> Vec<Step> {
    match change {
        Change::NodeUpsert { before, after } => {
            let label = policy.primary(&after.labels).to_string();
            let stored = policy.stored_properties(after);
            let rehome = needs_rehome(policy, change);
            let (set, remove) = match (before, rehome) {
                (Some(before), false) => diff(&policy.stored_properties(before), &stored),
                (None, _) | (Some(_), true) => (stored.clone(), Vec::new()),
            };
            let upsert = Step::UpsertNode {
                label,
                element_id: after.element_id.clone(),
                create: stored,
                set,
                remove,
            };
            match (before, rehome) {
                (Some(before), true) => {
                    std::iter::once(Step::DropNode {
                        label: policy.primary(&before.labels).to_string(),
                        element_id: before.element_id.clone(),
                    })
                    .chain(std::iter::once(upsert))
                    .chain(rehome_rels.iter().map(|rel| {
                        upsert_rel(rel, policy, requests::edge_properties(rel), Vec::new())
                    }))
                    .collect()
                }
                (None, _) | (Some(_), false) => vec![upsert],
            }
        }
        Change::NodeDelete { element_id, labels } => vec![Step::DropNode {
            label: policy.primary(labels).to_string(),
            element_id: element_id.clone(),
        }],
        Change::RelUpsert { before, after } => {
            let (set, remove) = match before {
                Some(before) => {
                    let mut stored_before = before.clone();
                    stored_before.insert(
                        crate::model::NEO4J_ID.to_string(),
                        helix_ast::prelude::PropertyValue::String(after.element_id.clone()),
                    );
                    diff(&stored_before, &requests::edge_properties(after))
                }
                None => (requests::edge_properties(after), Vec::new()),
            };
            vec![upsert_rel(after, policy, set, remove)]
        }
        Change::RelDelete {
            element_id,
            rel_type,
        } => vec![Step::DropRel {
            rel_type: rel_type.clone(),
            element_id: element_id.clone(),
        }],
    }
}

/// Labels and relationship types a set of steps writes to.
fn targets(steps: &[Step]) -> (BTreeSet<String>, BTreeSet<String>) {
    let mut labels = BTreeSet::new();
    let mut types = BTreeSet::new();
    for step in steps {
        match step {
            Step::UpsertNode { label, .. } | Step::DropNode { label, .. } => {
                labels.insert(label.clone());
            }
            Step::UpsertRel {
                rel_type,
                start,
                end,
                ..
            } => {
                types.insert(rel_type.clone());
                labels.insert(start.0.clone());
                labels.insert(end.0.clone());
            }
            Step::DropRel { rel_type, .. } => {
                types.insert(rel_type.clone());
            }
        }
    }
    (labels, types)
}

/// Replay tuning.
#[derive(Debug, Clone)]
pub struct ReplayConfig {
    /// Most events per replay request.
    pub batch_events: NonZeroUsize,
    /// Approximate most bytes per replay request.
    pub batch_bytes: NonZeroUsize,
    /// Pause between polls once caught up.
    pub poll_interval: Duration,
    /// Keep tailing after catching up (until SIGTERM / ctrl-c).
    pub follow: bool,
}

/// Most steps in one replay request. A single event with more steps (a
/// re-homed node with many relationships) is applied in idempotent chunks;
/// only the last chunk moves the cursor.
/// Kept well under the planner's per-request rule budget (250k rule fires;
/// a document upsert with an embedding costs about 40 per entry).
const MAX_STEPS: usize = 1_000;

/// Most steps in one cursor-less chunk of a single oversized event.
const CHUNK_STEPS: usize = 2_000;

/// Longest `steps` text a dead letter keeps, so recording a huge event
/// (a re-homed node with many relationships) cannot itself be too large.
const DEAD_LETTER_STEPS_BYTES: usize = 256 << 10;

/// Approximate request bytes of a step, to bound batch sizes.
fn step_len(step: &Step) -> usize {
    match step {
        Step::UpsertNode { create, set, .. } | Step::UpsertRel { create, set, .. } => {
            crate::snapshot::record_len(create) + crate::snapshot::record_len(set)
        }
        Step::DropNode { .. } | Step::DropRel { .. } => 256,
    }
}

/// Rejections caused by one event's values (a value a mirrored index
/// refuses). Only these are dead-lettered; anything else (storage errors,
/// a full disk, a lost lease) stops replay so a restart can retry it.
const DEAD_LETTER_CODES: [&str; 6] = [
    "invalid_vector_dimension",
    "invalid_vector_component",
    "vector_component_magnitude_exceeded",
    "zero_norm_cosine_vector",
    "invalid_secondary_index_value",
    "unsupported_unique_index_value_type",
];

fn dead_letterable(err: &SendError) -> bool {
    err.code()
        .is_some_and(|code| DEAD_LETTER_CODES.contains(&code))
}

/// What the reader hands the writer.
enum Handover {
    Batch(Vec<Pending>),
    /// A pass over the CDC log ended; everything before was handed over.
    PassEnd {
        caught_up: bool,
    },
}

/// Steps of one event, kept apart so oversized batches split at event boundaries.
#[derive(Debug, Clone, PartialEq)]
pub(crate) struct Pending {
    pub(crate) cursor: String,
    pub(crate) steps: Vec<Step>,
}

/// The Helix side of replay: applies planned events and moves the cursor.
pub(crate) struct Applier<'a> {
    pub(crate) sink: &'a Sink,
    pub(crate) fence: &'a Fence,
    pub(crate) stats: &'a Stats,
}

/// What replay shares with every flush.
pub struct Replayer<'a> {
    pub source: &'a Source,
    pub sink: &'a Sink,
    pub fence: &'a Fence,
    pub policy: &'a LabelPolicy,
    pub config: &'a ReplayConfig,
    pub stats: &'a Stats,
}

impl Applier<'_> {
    /// Send one request; the sink resends unknown outcomes (steps are
    /// idempotent and the cursor commits with them) until its retry budget
    /// runs out.
    async fn send(&self, steps: &[Step], cursor: Option<&str>) -> Result<(), SendError> {
        let body = Sink::encode(&requests::replay(self.fence, steps, cursor));
        let bytes = body.len() as u64;
        // Always durable: a later batch must never commit its cursor past an
        // earlier, acknowledged batch a Helix crash dropped.
        match self
            .sink
            .send_bytes(body.clone(), true, Idempotence::Idempotent)
            .await
        {
            Ok(_) => {
                self.stats
                    .bytes
                    .fetch_add(bytes, std::sync::atomic::Ordering::Relaxed);
                Ok(())
            }
            Err(err) => {
                // Opt-in diagnostics: keep the exact body Helix refused.
                if let (SendError::Rejected { .. }, Ok(dir)) =
                    (&err, std::env::var("MIGRATE_DUMP_REJECTED"))
                {
                    let path = std::path::Path::new(&dir)
                        .join(format!("rejected-{}.json", std::process::id()));
                    if let Err(io) = std::fs::write(&path, &body) {
                        tracing::warn!(%io, "could not dump the rejected request");
                    }
                }
                Err(err)
            }
        }
    }

    /// Record `event` (all its steps) as refused and move the cursor past it,
    /// in one transaction.
    async fn dead_letter(&self, event: &Pending, err: &SendError) -> anyhow::Result<()> {
        let error = err.to_string();
        tracing::error!(cursor = %event.cursor, %error, "helix rejected a cdc event; dead-lettered");
        let mut steps = format!("{:?}", event.steps);
        if steps.len() > DEAD_LETTER_STEPS_BYTES {
            let cut = (0..=DEAD_LETTER_STEPS_BYTES)
                .rev()
                .find(|&i| steps.is_char_boundary(i))
                .unwrap_or(0);
            steps.truncate(cut);
            steps.push_str(&format!(" … ({} steps)", event.steps.len()));
        }
        self.sink
            .send(
                &requests::reject(self.fence, &event.cursor, &steps, &error),
                true,
            )
            .await
            .context("dead-lettering a cdc event")?;
        self.stats
            .cdc_rejected
            .fetch_add(1, std::sync::atomic::Ordering::Relaxed);
        Ok(())
    }

    /// Apply `events` and move the cursor to the last one, in as few
    /// transactions as Helix accepts. An event Helix rejects outright (a value
    /// a mirrored index refuses) is recorded as a dead letter, so replay never
    /// wedges on it.
    pub(crate) async fn flush(&self, events: &[Pending]) -> anyhow::Result<()> {
        let Some(last) = events.last() else {
            return Ok(());
        };
        let steps: Vec<Step> = events
            .iter()
            .flat_map(|e| e.steps.iter().cloned())
            .collect();
        if events.len() == 1 && steps.len() > MAX_STEPS {
            return self.flush_chunked(last).await;
        }
        match self.send(&steps, Some(&last.cursor)).await {
            Ok(()) => {
                self.stats.add_cdc(events.len() as u64, 0);
                Ok(())
            }
            Err(SendError::TooLarge(_)) if events.len() > 1 => {
                let (a, b) = events.split_at(events.len() / 2);
                Box::pin(self.flush(a)).await?;
                Box::pin(self.flush(b)).await
            }
            Err(err @ SendError::Rejected { .. }) if !dead_letterable(&err) => {
                Err(err).context("applying cdc batch")
            }
            Err(SendError::Rejected { .. }) if events.len() > 1 => {
                let (a, b) = events.split_at(events.len() / 2);
                Box::pin(self.flush(a)).await?;
                Box::pin(self.flush(b)).await
            }
            Err(SendError::TooLarge(_)) if last.steps.len() > 1 => self.flush_chunked(last).await,
            Err(err @ SendError::Rejected { .. }) => self.dead_letter(last, &err).await,
            Err(err) => Err(err).context("applying cdc batch"),
        }
    }

    /// Apply one event's steps in chunks; only the last chunk moves the
    /// cursor. If Helix refuses any chunk for the event's values, the whole
    /// event is dead-lettered and the cursor moves past it (chunks applied
    /// before stay applied: each step is idempotent and the dead letter
    /// keeps every step).
    async fn flush_chunked(&self, event: &Pending) -> anyhow::Result<()> {
        let chunks: Vec<&[Step]> = event
            .steps
            .chunks(CHUNK_STEPS.min(event.steps.len().div_ceil(2)).max(1))
            .collect();
        let (last, rest) = chunks.split_last().context("event without steps")?;
        let applied = async {
            for chunk in rest {
                self.send_chunk(chunk).await?;
            }
            self.send_last(last, &event.cursor).await
        }
        .await;
        match applied {
            Ok(()) => {
                self.stats.add_cdc(1, 0);
                Ok(())
            }
            Err(err) if dead_letterable(&err) => self.dead_letter(event, &err).await,
            Err(err) => Err(err).context("applying a chunked cdc event"),
        }
    }

    /// Send idempotent steps without moving the cursor, halving on TooLarge.
    async fn send_chunk(&self, steps: &[Step]) -> Result<(), SendError> {
        match self.send(steps, None).await {
            Err(SendError::TooLarge(_)) if steps.len() > 1 => {
                let (a, b) = steps.split_at(steps.len() / 2);
                Box::pin(self.send_chunk(a)).await?;
                Box::pin(self.send_chunk(b)).await
            }
            result => result,
        }
    }

    /// Send an event's final steps with its cursor, halving on TooLarge
    /// (the first half then goes without the cursor).
    async fn send_last(&self, steps: &[Step], cursor: &str) -> Result<(), SendError> {
        match self.send(steps, Some(cursor)).await {
            Err(SendError::TooLarge(_)) if steps.len() > 1 => {
                let (a, b) = steps.split_at(steps.len() / 2);
                self.send_chunk(a).await?;
                Box::pin(self.send_last(b, cursor)).await
            }
            result => result,
        }
    }
}

/// Keep tailing until an index wait completes. Drain the writer even on a
/// timeout or a stop request before replacing the checkpoint or releasing
/// the lease. A replay failure cancels the wait immediately.
pub(crate) async fn follow_during<T, Replay>(
    follow: impl FnOnce(tokio::sync::watch::Receiver<bool>) -> Replay,
    work: impl Future<Output = T>,
) -> anyhow::Result<(String, T)>
where
    Replay: Future<Output = anyhow::Result<String>>,
{
    let (done, stop) = tokio::sync::watch::channel(false);
    let finish = async {
        let result = work.await;
        done.send_replace(true);
        anyhow::Ok(result)
    };
    futures::try_join!(follow(stop), finish)
}

impl Replayer<'_> {
    fn applier(&self) -> Applier<'_> {
        Applier {
            sink: self.sink,
            fence: self.fence,
            stats: self.stats,
        }
    }

    /// Replay from `cursor`. Without `follow`, returns once a pass finds less
    /// than one batch of events (replay lag is then about one poll). With
    /// `follow`, tails until `stop`. Returns the last applied cursor.
    ///
    /// Reading and planning the next batch overlaps with applying the
    /// previous one; batches still apply strictly in order.
    pub async fn run(
        &self,
        ensurer: &mut Ensurer,
        cursor: String,
        stop: tokio::sync::watch::Receiver<bool>,
    ) -> anyhow::Result<String> {
        let (tx, mut rx) = tokio::sync::mpsc::channel::<Handover>(1);
        let reader = self.read(ensurer, cursor.clone(), stop, tx);
        let applier = self.applier();
        let writer = async move {
            let mut applied = cursor;
            while let Some(handover) = rx.recv().await {
                match handover {
                    Handover::Batch(batch) => {
                        applier.flush(&batch).await?;
                        if let Some(last) = batch.last() {
                            applied = last.cursor.clone();
                        }
                    }
                    // Reported only once everything read before it is applied.
                    Handover::PassEnd { caught_up } => self.stats.set_cdc_caught_up(caught_up),
                }
            }
            anyhow::Ok(applied)
        };
        // A failed write drops the reader at once (its cursor is committed
        // with the data, so nothing is lost); a finished reader closes the
        // channel and lets the writer drain.
        let ((), applied) = futures::try_join!(reader, writer)?;
        Ok(applied)
    }

    /// Stream events after `cursor`, plan them and hand over batches.
    async fn read(
        &self,
        ensurer: &mut Ensurer,
        mut cursor: String,
        mut stop: tokio::sync::watch::Receiver<bool>,
        batches: tokio::sync::mpsc::Sender<Handover>,
    ) -> anyhow::Result<()> {
        let vectors = self.source.vectors().clone();
        loop {
            let started = Instant::now();
            let stream = self.source.cdc_query(&cursor).await.with_context(|| {
                format!("reading cdc from cursor {cursor}; if it expired (older than db.cdc.earliest()), restart the migration")
            })?;
            futures::pin_mut!(stream);
            let mut pending: Vec<Pending> = Vec::new();
            let mut steps_in_batch = 0usize;
            let mut bytes_in_batch = 0usize;
            let mut events = 0usize;
            while let Some(row) = stream.try_next().await? {
                let id: String = row.get("id")?;
                let event: BoltMap = row.get("event")?;
                let change =
                    parse_event(&event, &vectors).with_context(|| format!("cdc event {id}"))?;
                let rels = match needs_rehome(self.policy, &change) {
                    true => {
                        let Change::NodeUpsert { after, .. } = &change else {
                            unreachable!("only node upserts re-home");
                        };
                        self.stats.add_rehomed();
                        self.source.node_relationships(&after.element_id).await?
                    }
                    false => Vec::new(),
                };
                let steps = plan_steps(self.policy, &change, &rels);
                let (labels, types) = targets(&steps);
                ensurer.ensure_targets(self.sink, &labels, &types).await?;
                steps_in_batch += steps.len();
                bytes_in_batch += steps.iter().map(step_len).sum::<usize>();
                cursor = id.clone();
                pending.push(Pending { cursor: id, steps });
                events += 1;
                if pending.len() >= self.config.batch_events.get()
                    || steps_in_batch >= MAX_STEPS
                    || bytes_in_batch >= self.config.batch_bytes.get()
                {
                    if batches
                        .send(Handover::Batch(std::mem::take(&mut pending)))
                        .await
                        .is_err()
                    {
                        return Ok(());
                    }
                    steps_in_batch = 0;
                    bytes_in_batch = 0;
                    // Everything read so far is handed over: stopping loses nothing.
                    if *stop.borrow() {
                        return Ok(());
                    }
                }
            }
            if !pending.is_empty() && batches.send(Handover::Batch(pending)).await.is_err() {
                return Ok(());
            }
            let caught_up = events < self.config.batch_events.get();
            if batches.send(Handover::PassEnd { caught_up }).await.is_err() {
                return Ok(());
            }
            if (caught_up && !self.config.follow) || *stop.borrow() {
                return Ok(());
            }
            if events == 0 {
                let wait = self.config.poll_interval.saturating_sub(started.elapsed());
                tokio::select! {
                    _ = tokio::time::sleep(wait) => {}
                    _ = stop.changed() => {}
                }
            }
        }
    }
}

/// Map an event's labels to its stored label, for callers that only have the raw labels.
pub fn primary_counts(policy: &LabelPolicy, sets: &[(Vec<String>, u64)]) -> BTreeMap<String, u64> {
    sets.iter()
        .fold(BTreeMap::new(), |mut acc, (labels, count)| {
            *acc.entry(policy.primary(labels).to_string()).or_default() += count;
            acc
        })
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::model::NEO4J_ID;
    use helix_ast::prelude::PropertyValue;
    use neo4rs::{BoltInteger, BoltString};

    fn s(v: &str) -> BoltType {
        BoltType::String(BoltString::new(v))
    }
    fn map(entries: Vec<(&str, BoltType)>) -> BoltMap {
        let mut m = BoltMap::new();
        for (k, v) in entries {
            m.put(BoltString::new(k), v);
        }
        m
    }
    fn list(items: Vec<&str>) -> BoltType {
        BoltType::List(BoltList {
            value: items.into_iter().map(s).collect(),
        })
    }
    fn node_state(labels: Vec<&str>, props: Vec<(&str, BoltType)>) -> BoltType {
        BoltType::Map(map(vec![
            ("labels", list(labels)),
            ("properties", BoltType::Map(map(props))),
        ]))
    }
    fn int(v: i64) -> BoltType {
        BoltType::Integer(BoltInteger::new(v))
    }
    fn null() -> BoltType {
        BoltType::Null(neo4rs::BoltNull)
    }

    fn node_event(op: &str, before: BoltType, after: BoltType) -> BoltMap {
        map(vec![
            ("eventType", s("n")),
            ("operation", s(op)),
            ("elementId", s("4:db:1")),
            ("labels", list(vec!["Person"])),
            (
                "state",
                BoltType::Map(map(vec![("before", before), ("after", after)])),
            ),
        ])
    }

    fn policy() -> LabelPolicy {
        LabelPolicy::new(vec![], "Node".into())
    }

    #[test]
    fn node_updates_replay_only_the_diff() {
        let event = node_event(
            "u",
            node_state(
                vec!["Person"],
                vec![("a", int(1)), ("b", int(2)), ("gone", int(3))],
            ),
            node_state(
                vec!["Person"],
                vec![("a", int(1)), ("b", int(5)), ("new", int(7))],
            ),
        );
        let change = parse_event(&event, &VectorPolicy::default()).unwrap();
        let steps = plan_steps(&policy(), &change, &[]);
        let [Step::UpsertNode {
            label,
            create,
            set,
            remove,
            ..
        }] = steps.as_slice()
        else {
            panic!("one upsert expected: {steps:?}");
        };
        assert_eq!(label, "Person");
        assert_eq!(
            create.len(),
            4,
            "create carries the full after state plus the id"
        );
        assert_eq!(
            create.get(NEO4J_ID),
            Some(&PropertyValue::String("4:db:1".into()))
        );
        assert_eq!(
            set,
            &Properties::from([
                ("b".to_string(), PropertyValue::I64(5)),
                ("new".to_string(), PropertyValue::I64(7)),
            ])
        );
        assert_eq!(remove, &vec!["gone".to_string()]);
    }

    #[test]
    fn node_creates_set_everything() {
        let event = node_event("c", null(), node_state(vec!["Person"], vec![("a", int(1))]));
        let change = parse_event(&event, &VectorPolicy::default()).unwrap();
        let steps = plan_steps(&policy(), &change, &[]);
        let [Step::UpsertNode {
            create,
            set,
            remove,
            ..
        }] = steps.as_slice()
        else {
            panic!("one upsert expected");
        };
        assert_eq!(create, set);
        assert!(remove.is_empty());
    }

    #[test]
    fn primary_label_changes_rehome_the_node_and_its_edges() {
        let event = node_event(
            "u",
            node_state(vec!["Person"], vec![("a", int(1))]),
            node_state(vec!["Person", "Admin"], vec![("a", int(1))]),
        );
        let change = parse_event(&event, &VectorPolicy::default()).unwrap();
        assert!(needs_rehome(&policy(), &change));
        let rel = RelRecord {
            element_id: "5:db:9".into(),
            rel_type: "KNOWS".into(),
            start: Endpoint {
                element_id: "4:db:1".into(),
                labels: vec!["Person".into(), "Admin".into()],
            },
            end: Endpoint {
                element_id: "4:db:2".into(),
                labels: vec!["Person".into()],
            },
            properties: Properties::new(),
        };
        let steps = plan_steps(&policy(), &change, std::slice::from_ref(&rel));
        assert!(matches!(&steps[0], Step::DropNode { label, .. } if label == "Person"));
        assert!(matches!(&steps[1], Step::UpsertNode { label, .. } if label == "Admin"));
        assert!(matches!(&steps[2], Step::UpsertRel { start, .. } if start.0 == "Admin"));
    }

    #[test]
    fn secondary_label_changes_only_touch_the_label_list() {
        let event = node_event(
            "u",
            node_state(vec!["A", "B"], vec![]),
            node_state(vec!["A", "C"], vec![]),
        );
        let change = parse_event(&event, &VectorPolicy::default()).unwrap();
        assert!(!needs_rehome(&policy(), &change));
        let steps = plan_steps(&policy(), &change, &[]);
        let [Step::UpsertNode { set, .. }] = steps.as_slice() else {
            panic!("one upsert expected");
        };
        assert_eq!(
            set.get(crate::model::NEO4J_LABELS),
            Some(&PropertyValue::StringArray(vec!["A".into(), "C".into()]))
        );
    }

    #[test]
    fn node_deletes_use_the_before_labels() {
        let event = node_event("d", node_state(vec!["Doc"], vec![]), null());
        let change = parse_event(&event, &VectorPolicy::default()).unwrap();
        assert_eq!(
            change,
            Change::NodeDelete {
                element_id: "4:db:1".into(),
                labels: vec!["Doc".into()]
            }
        );
    }

    fn rel_event(op: &str, before: BoltType, after: BoltType) -> BoltMap {
        let end = |id: &str| {
            BoltType::Map(map(vec![
                ("elementId", s(id)),
                ("labels", list(vec!["Person"])),
                ("keys", BoltType::Map(BoltMap::new())),
            ]))
        };
        map(vec![
            ("eventType", s("r")),
            ("operation", s(op)),
            ("elementId", s("5:db:7")),
            ("type", s("KNOWS")),
            ("start", end("4:db:1")),
            ("end", end("4:db:2")),
            (
                "state",
                BoltType::Map(map(vec![("before", before), ("after", after)])),
            ),
        ])
    }

    fn rel_state(props: Vec<(&str, BoltType)>) -> BoltType {
        BoltType::Map(map(vec![("properties", BoltType::Map(map(props)))]))
    }

    #[test]
    fn relationship_updates_diff_properties_and_keep_their_id() {
        let event = rel_event(
            "u",
            rel_state(vec![("since", int(1)), ("x", int(1))]),
            rel_state(vec![("since", int(2))]),
        );
        let change = parse_event(&event, &VectorPolicy::default()).unwrap();
        let steps = plan_steps(&policy(), &change, &[]);
        let [Step::UpsertRel {
            start,
            end,
            set,
            remove,
            create,
            ..
        }] = steps.as_slice()
        else {
            panic!("one rel upsert expected");
        };
        assert_eq!(start, &("Person".to_string(), "4:db:1".to_string()));
        assert_eq!(end, &("Person".to_string(), "4:db:2".to_string()));
        assert_eq!(
            set,
            &Properties::from([("since".to_string(), PropertyValue::I64(2))])
        );
        assert_eq!(remove, &vec!["x".to_string()]);
        assert_eq!(
            create.get(NEO4J_ID),
            Some(&PropertyValue::String("5:db:7".into()))
        );
    }

    #[test]
    fn relationship_deletes_need_only_type_and_id() {
        let event = rel_event("d", rel_state(vec![]), null());
        let change = parse_event(&event, &VectorPolicy::default()).unwrap();
        assert_eq!(
            plan_steps(&policy(), &change, &[]),
            vec![Step::DropRel {
                rel_type: "KNOWS".into(),
                element_id: "5:db:7".into()
            }]
        );
    }

    #[test]
    fn events_without_state_explain_the_enrichment_requirement() {
        let event = map(vec![
            ("eventType", s("n")),
            ("operation", s("c")),
            ("elementId", s("4:db:1")),
        ]);
        let err = parse_event(&event, &VectorPolicy::default()).unwrap_err();
        assert!(err.to_string().contains("FULL"));
    }

    #[tokio::test]
    async fn retry_waits_keep_tailing_and_drain_the_last_batch_even_on_timeout() {
        let (read, batch) = tokio::sync::oneshot::channel();
        let work = async {
            batch.await.unwrap();
            Err::<(), _>("index timeout")
        };
        let (cursor, result) = follow_during(
            |mut stop| async move {
                assert!(!*stop.borrow());
                read.send(()).unwrap();
                stop.wait_for(|stop| *stop).await.unwrap();
                // The writer commits even the batch read just before stop.
                tokio::task::yield_now().await;
                Ok("cursor-2".into())
            },
            work,
        )
        .await
        .unwrap();
        assert_eq!(cursor, "cursor-2");
        assert_eq!(result, Err("index timeout"));

        let failure = follow_during(
            |_| async { bail!("replay failed") },
            std::future::pending::<()>(),
        )
        .await
        .unwrap_err();
        assert_eq!(failure.to_string(), "replay failed");
    }

    #[test]
    fn only_value_errors_are_dead_lettered() {
        let rejected = |code: &str| SendError::Rejected {
            status: 400,
            code: code.to_string(),
            message: String::new(),
        };
        assert!(dead_letterable(&rejected("invalid_vector_dimension")));
        assert!(!dead_letterable(&rejected("storage_error")));
        assert!(!dead_letterable(&rejected("unique_constraint_violation")));
        assert!(!dead_letterable(&rejected("lease_lost")));
        assert!(!dead_letterable(&SendError::OutcomeUnknown("x".into())));
    }

    #[test]
    fn targets_cover_endpoint_labels() {
        let steps = vec![Step::UpsertRel {
            rel_type: "T".into(),
            element_id: "e".into(),
            start: ("A".into(), "1".into()),
            end: ("B".into(), "2".into()),
            create: Properties::new(),
            set: Properties::new(),
            remove: vec![],
        }];
        let (labels, types) = targets(&steps);
        assert_eq!(labels.into_iter().collect::<Vec<_>>(), vec!["A", "B"]);
        assert_eq!(types.into_iter().collect::<Vec<_>>(), vec!["T"]);
    }

    #[test]
    fn primary_counts_fold_label_sets() {
        let counts = primary_counts(
            &policy(),
            &[
                (vec!["A".into()], 2),
                (vec!["A".into(), "B".into()], 3),
                (vec![], 1),
            ],
        );
        assert_eq!(counts.get("A"), Some(&5));
        assert_eq!(counts.get("Node"), Some(&1));
    }
}
