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
use std::time::{Duration, Instant};

use anyhow::{bail, Context};
use futures::TryStreamExt;
use neo4rs::{BoltList, BoltMap, BoltType};

use crate::indexes::Ensurer;
use crate::model::{Change, Endpoint, LabelPolicy, NodeRecord, Properties, RelRecord};
use crate::requests::{self, Step};
use crate::sink::{SendError, Sink};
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
    match get(map, key) {
        Some(BoltType::Map(m)) => Some(m),
        _ => None,
    }
}

fn get_strings(map: &BoltMap, key: &str) -> Vec<String> {
    match get(map, key) {
        Some(BoltType::List(BoltList { value })) => value
            .iter()
            .filter_map(|v| match v {
                BoltType::String(s) => Some(s.value.clone()),
                _ => None,
            })
            .collect(),
        _ => Vec::new(),
    }
}

fn properties(state: &BoltMap, vectors: &VectorPolicy) -> anyhow::Result<Properties> {
    let Some(props) = get_map(state, "properties") else {
        return Ok(Properties::new());
    };
    Ok(convert_map(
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
                Ok(NodeRecord {
                    element_id: element_id.clone(),
                    labels: get_strings(s, "labels"),
                    properties: properties(s, vectors)?,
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
                        before: before.map(|b| properties(b, vectors)).transpose()?,
                        after: RelRecord {
                            element_id,
                            rel_type,
                            start: endpoint("start")?,
                            end: endpoint("end")?,
                            properties: properties(after, vectors)?,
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
    pub state_key: String,
    /// Most events per replay request.
    pub batch_events: usize,
    /// Pause between polls once caught up.
    pub poll_interval: Duration,
    /// Keep tailing after catching up (until SIGTERM / ctrl-c).
    pub follow: bool,
}

/// Steps of one event, kept apart so oversized batches split at event boundaries.
struct Pending {
    cursor: String,
    steps: Vec<Step>,
}

/// Send `events` as one transaction ending at the last event's cursor,
/// splitting in half when Helix says the batch is too large.
async fn flush(
    sink: &Sink,
    config: &ReplayConfig,
    events: &[Pending],
    stats: &Stats,
) -> anyhow::Result<()> {
    let Some(last) = events.last() else {
        return Ok(());
    };
    let steps: Vec<Step> = events
        .iter()
        .flat_map(|e| e.steps.iter().cloned())
        .collect();
    let request = requests::replay(&steps, &config.state_key, &last.cursor);
    let body = Sink::encode(&request);
    let bytes = body.len() as u64;
    let mut attempts = 0u32;
    loop {
        attempts += 1;
        match sink.send_bytes(body.clone(), true).await {
            Ok(_) => {
                stats.add_cdc(events.len() as u64, bytes);
                return Ok(());
            }
            // Steps are idempotent and the cursor commits with them, so a
            // resend after an unknown outcome is safe.
            Err(SendError::OutcomeUnknown(detail)) if attempts < 20 => {
                tracing::warn!(%detail, attempts, "cdc batch outcome unknown; resending");
                tokio::time::sleep(Duration::from_secs(1)).await;
            }
            Err(SendError::TooLarge(_)) if events.len() > 1 => {
                let (a, b) = events.split_at(events.len() / 2);
                Box::pin(flush(sink, config, a, stats)).await?;
                return Box::pin(flush(sink, config, b, stats)).await;
            }
            Err(err) => return Err(err).context("applying cdc batch"),
        }
    }
}

/// Replay from `cursor` until caught up (and keep tailing with `follow`).
/// Returns the last applied cursor.
pub async fn replay(
    source: &Source,
    sink: &Sink,
    policy: &LabelPolicy,
    ensurer: &mut Ensurer,
    config: &ReplayConfig,
    mut cursor: String,
    stats: &Stats,
    mut stop: tokio::sync::watch::Receiver<bool>,
) -> anyhow::Result<String> {
    let vectors = source.vectors().clone();
    loop {
        let started = Instant::now();
        let stream = source.cdc_query(&cursor).await.with_context(|| {
            format!("reading cdc from cursor {cursor}; if it expired (older than db.cdc.earliest()), restart the migration")
        })?;
        futures::pin_mut!(stream);
        let mut pending: Vec<Pending> = Vec::new();
        let mut steps_in_batch = 0usize;
        let mut events = 0u64;
        while let Some(row) = stream.try_next().await? {
            let id: String = row.get("id")?;
            let event: BoltMap = row.get("event")?;
            let change = parse_event(&event, &vectors)?;
            let rels = match needs_rehome(policy, &change) {
                true => {
                    let Change::NodeUpsert { after, .. } = &change else {
                        unreachable!("only node upserts re-home");
                    };
                    stats.add_rehomed();
                    source.node_relationships(&after.element_id).await?
                }
                false => Vec::new(),
            };
            let steps = plan_steps(policy, &change, &rels);
            let (labels, types) = targets(&steps);
            ensurer.ensure_targets(sink, &labels, &types).await?;
            steps_in_batch += steps.len();
            pending.push(Pending { cursor: id, steps });
            events += 1;
            if pending.len() >= config.batch_events || steps_in_batch >= config.batch_events * 4 {
                flush(sink, config, &pending, stats).await?;
                cursor = pending.last().map(|p| p.cursor.clone()).unwrap_or(cursor);
                pending.clear();
                steps_in_batch = 0;
            }
        }
        flush(sink, config, &pending, stats).await?;
        if let Some(last) = pending.last() {
            cursor = last.cursor.clone();
        }
        let caught_up = events == 0;
        stats.set_cdc_caught_up(caught_up);
        if caught_up && (!config.follow || *stop.borrow()) {
            return Ok(cursor);
        }
        if caught_up {
            let wait = config.poll_interval.saturating_sub(started.elapsed());
            tokio::select! {
                _ = tokio::time::sleep(wait) => {}
                _ = stop.changed() => {}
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
