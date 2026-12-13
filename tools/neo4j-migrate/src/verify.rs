//! Compares Neo4j with Helix: counts per label and type, plus a sample of
//! nodes and relationships compared property by property.
//!
//! Run it after a catch-up with the source quiet (e.g. read-only at cutover):
//! while Neo4j still takes writes, counts drift by the replay lag.

use std::collections::BTreeMap;
use std::num::NonZeroU64;

use helix_ast::prelude::PropertyValue;
use serde::Serialize;
use serde_json::Value;

use crate::cdc::primary_counts;
use crate::model::{LabelPolicy, Properties, NEO4J_ID};
use crate::requests;
use crate::sink::Sink;
use crate::source::Source;

#[derive(Debug, Default, Serialize)]
pub struct Report {
    /// label -> (neo4j, helix), only where they differ.
    pub node_count_mismatches: BTreeMap<String, (u64, u64)>,
    pub rel_count_mismatches: BTreeMap<String, (u64, u64)>,
    pub nodes_total: (u64, u64),
    pub rels_total: (u64, u64),
    pub sampled_nodes: usize,
    pub sampled_rels: usize,
    /// Compared entities missing in Helix, or with differing properties.
    pub sample_mismatches: Vec<String>,
    /// CDC events Helix refused and the migrator dead-lettered.
    pub dead_letters: u64,
}

impl Report {
    pub fn ok(&self) -> bool {
        self.node_count_mismatches.is_empty()
            && self.rel_count_mismatches.is_empty()
            && self.sample_mismatches.is_empty()
            && self.dead_letters == 0
    }
}

/// Whether Helix's JSON for a property is exactly the stored value:
/// integers, datetimes (epoch ms or RFC 3339) and f64 compare exactly; f32
/// values compare after narrowing the returned number to f32.
fn matches(expected: &PropertyValue, actual: &Value) -> bool {
    let f32_of = |v: &Value| v.as_f64().map(|f| f as f32);
    let all = |items: &[PropertyValue], actual: &Value| {
        actual.as_array().is_some_and(|a| {
            a.len() == items.len() && items.iter().zip(a).all(|(e, a)| matches(e, a))
        })
    };
    match expected {
        PropertyValue::Null => actual.is_null(),
        PropertyValue::Bool(b) => actual.as_bool() == Some(*b),
        PropertyValue::I64(i) => actual.as_i64() == Some(*i),
        PropertyValue::DateTime(ms) => {
            actual.as_i64() == Some(*ms)
                || actual
                    .as_str()
                    .and_then(|t| chrono::DateTime::parse_from_rfc3339(t).ok())
                    .is_some_and(|t| t.timestamp_millis() == *ms)
        }
        PropertyValue::F64(f) => actual.as_f64() == Some(*f),
        PropertyValue::F32(f) => f32_of(actual) == Some(*f),
        PropertyValue::String(text) => actual.as_str() == Some(text),
        PropertyValue::Bytes(bytes) => all(
            &bytes
                .iter()
                .map(|b| PropertyValue::I64(i64::from(*b)))
                .collect::<Vec<_>>(),
            actual,
        ),
        PropertyValue::I64Array(v) => all(
            &v.iter().map(|i| PropertyValue::I64(*i)).collect::<Vec<_>>(),
            actual,
        ),
        PropertyValue::F64Array(v) => all(
            &v.iter().map(|f| PropertyValue::F64(*f)).collect::<Vec<_>>(),
            actual,
        ),
        PropertyValue::F32Array(v) => actual.as_array().is_some_and(|a| {
            a.len() == v.len() && v.iter().zip(a).all(|(e, a)| f32_of(a) == Some(*e))
        }),
        PropertyValue::StringArray(v) => all(
            &v.iter()
                .map(|t| PropertyValue::String(t.clone()))
                .collect::<Vec<_>>(),
            actual,
        ),
        PropertyValue::Array(items) => all(items, actual),
        PropertyValue::Object(map) => actual.as_object().is_some_and(|a| {
            a.len() == map.len()
                && map
                    .iter()
                    .all(|(k, e)| a.get(k).is_some_and(|a| matches(e, a)))
        }),
    }
}

fn compare(id: &str, expected: &Properties, actual: Option<&Value>, out: &mut Vec<String>) {
    let Some(actual) = actual else {
        out.push(format!("{id}: missing in helix"));
        return;
    };
    for (key, value) in expected {
        let found = &actual[key.as_str()];
        if !matches(value, found) {
            out.push(format!("{id}.{key}: neo4j {value:?} vs helix {found}"));
        }
    }
    let extra: Vec<&String> = actual
        .as_object()
        .into_iter()
        .flat_map(|m| m.keys())
        .filter(|k| !k.starts_with('$') && !expected.contains_key(*k))
        .collect();
    if !extra.is_empty() {
        out.push(format!("{id}: helix has extra properties {extra:?}"));
    }
}

fn rows_by_id(rows: &Value) -> BTreeMap<String, Value> {
    rows.as_array()
        .into_iter()
        .flatten()
        .filter_map(|row| Some((row[NEO4J_ID].as_str()?.to_string(), row.clone())))
        .collect()
}

async fn helix_count(
    sink: &Sink,
    request: helix_ast::prelude::QueryRequest,
) -> anyhow::Result<u64> {
    let response = sink.send(&request, false).await?;
    let count = &response["count"];
    Ok(count
        .as_u64()
        .or_else(|| count.as_array()?.first()?.as_u64())
        .unwrap_or(0))
}

/// Deterministic sample of `n` ids below `end`.
fn sample_ids(end: u64, n: usize, seed: u64) -> Vec<i64> {
    let mut x = seed | 1;
    (0..n)
        .map(|_| {
            x ^= x << 13;
            x ^= x >> 7;
            x ^= x << 17;
            (x % end.max(1)) as i64
        })
        .collect()
}

/// Node ids per batch of a full verification.
const FULL_BATCH: NonZeroU64 = NonZeroU64::new(2_000).unwrap();

/// The ids `0..end` in consecutive batches of at most `size`, each built
/// only when reached: memory stays one batch, however large the id space.
fn id_batches(end: u64, size: NonZeroU64) -> impl Iterator<Item = Vec<i64>> {
    let size = size.get();
    (0..end.div_ceil(size)).map(move |batch| {
        let start = batch * size;
        (start..start.saturating_add(size).min(end))
            .map(|id| i64::try_from(id).expect("neo4j node ids fit in i64"))
            .collect()
    })
}

/// How much of the graph `run` compares entity by entity.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Scope {
    /// About this many random nodes, and up to two relationships of as many.
    Sample(usize),
    /// Every node and every relationship.
    Full,
}

pub async fn run(
    source: &Source,
    sink: &Sink,
    policy: &LabelPolicy,
    node_id_end: u64,
    scope: Scope,
) -> anyhow::Result<Report> {
    let mut report = Report::default();

    let neo_nodes = primary_counts(policy, &source.node_counts().await?);
    for (label, expected) in &neo_nodes {
        let actual = helix_count(sink, requests::count_nodes(label)).await?;
        report.nodes_total.0 += expected;
        report.nodes_total.1 += actual;
        if actual != *expected {
            report
                .node_count_mismatches
                .insert(label.clone(), (*expected, actual));
        }
    }
    for (rel_type, expected) in &source.rel_counts().await? {
        let actual = helix_count(sink, requests::count_edges(rel_type)).await?;
        report.rels_total.0 += expected;
        report.rels_total.1 += actual;
        if actual != *expected {
            report
                .rel_count_mismatches
                .insert(rel_type.clone(), (*expected, actual));
        }
    }

    match scope {
        Scope::Sample(n) => {
            let nodes = source
                .nodes_at(sample_ids(node_id_end, n, 0x9e37_79b9))
                .await?;
            compare_nodes(sink, policy, &nodes, &mut report).await?;
            let rels = source
                .rels_from(sample_ids(node_id_end, n, 0x85eb_ca6b))
                .await?;
            compare_rels(sink, policy, &rels, &mut report).await?;
        }
        Scope::Full => {
            // Every node id, and every relationship by its start node.
            for ids in id_batches(node_id_end, FULL_BATCH) {
                let nodes = source.nodes_at(ids.clone()).await?;
                compare_nodes(sink, policy, &nodes, &mut report).await?;
                let rels = source.all_rels_from(ids).await?;
                compare_rels(sink, policy, &rels, &mut report).await?;
            }
        }
    }
    report.dead_letters =
        helix_count(sink, requests::count_nodes(requests::REJECTED_LABEL)).await?;
    Ok(report)
}

async fn compare_nodes(
    sink: &Sink,
    policy: &LabelPolicy,
    nodes: &[crate::model::NodeRecord],
    report: &mut Report,
) -> anyhow::Result<()> {
    report.sampled_nodes += nodes.len();
    let mut by_label: BTreeMap<&str, Vec<_>> = BTreeMap::new();
    for node in nodes {
        by_label
            .entry(policy.primary(&node.labels))
            .or_default()
            .push(node);
    }
    for (label, nodes) in by_label {
        let ids = nodes.iter().map(|n| n.element_id.clone()).collect();
        let found =
            rows_by_id(&sink.send(&requests::fetch_nodes(label, ids), false).await?["rows"]);
        for node in nodes {
            compare(
                &node.element_id,
                &policy.stored_properties(node),
                found.get(&node.element_id),
                &mut report.sample_mismatches,
            );
        }
    }
    Ok(())
}

async fn compare_rels(
    sink: &Sink,
    policy: &LabelPolicy,
    rels: &[crate::model::RelRecord],
    report: &mut Report,
) -> anyhow::Result<()> {
    report.sampled_rels += rels.len();
    let mut by_type: BTreeMap<&str, Vec<_>> = BTreeMap::new();
    for rel in rels {
        by_type.entry(rel.rel_type.as_str()).or_default().push(rel);
    }
    for (rel_type, rels) in by_type {
        let ids = rels.iter().map(|r| r.element_id.clone()).collect();
        let response = sink
            .send(&requests::fetch_edges(rel_type, ids), false)
            .await?;
        let found = rows_by_id(&response["rows"]);
        let ends = rows_by_id(&response["ends"]);
        let endpoints: BTreeMap<String, Vec<String>> = rels
            .iter()
            .flat_map(|r| [&r.start, &r.end])
            .fold(BTreeMap::new(), |mut acc, e| {
                acc.entry(policy.primary(&e.labels).to_string())
                    .or_default()
                    .push(e.element_id.clone());
                acc
            });
        let resolved: BTreeMap<String, u64> = sink
            .send(&requests::resolve_nodes(&endpoints), false)
            .await?
            .as_object()
            .into_iter()
            .flat_map(|vars| vars.values())
            .flat_map(|rows| rows.as_array().cloned().unwrap_or_default())
            .filter_map(|row| Some((row[NEO4J_ID].as_str()?.to_string(), row["$id"].as_u64()?)))
            .collect();
        for rel in rels {
            let row = found.get(&rel.element_id);
            compare(
                &rel.element_id,
                &requests::edge_properties(rel),
                row,
                &mut report.sample_mismatches,
            );
            let Some(row) = row else { continue };
            let row = ends.get(&rel.element_id).unwrap_or(row);
            let ends = (row["$from"].as_u64(), row["$to"].as_u64());
            let expected = (
                resolved.get(&rel.start.element_id).copied(),
                resolved.get(&rel.end.element_id).copied(),
            );
            if ends != expected || expected.0.is_none() || expected.1.is_none() {
                report.sample_mismatches.push(format!(
                    "{}: endpoints {ends:?} in helix, expected {expected:?}",
                    rel.element_id
                ));
            }
        }
    }
    Ok(())
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn floats_compare_at_f32_precision() {
        let expected = PropertyValue::F32Array(vec![0.1, 0.2]);
        assert!(matches(&expected, &serde_json::json!([0.1, 0.2])));
        assert!(!matches(&expected, &serde_json::json!([0.1, 0.3])));
        assert!(!matches(&expected, &serde_json::json!([0.1])));
    }

    #[test]
    fn integers_and_f64_compare_exactly() {
        assert!(matches(
            &PropertyValue::I64(1_000_000_000),
            &serde_json::json!(1_000_000_000)
        ));
        assert!(!matches(
            &PropertyValue::I64(1_000_000_000),
            &serde_json::json!(1_000_000_001)
        ));
        assert!(!matches(
            &PropertyValue::I64(1),
            &serde_json::json!(1.0000001)
        ));
        assert!(!matches(
            &PropertyValue::F64(0.1),
            &serde_json::json!(0.10000001)
        ));
    }

    #[test]
    fn datetimes_match_millis_or_rfc3339() {
        let expected = PropertyValue::DateTime(1_700_000_000_123);
        assert!(matches(&expected, &serde_json::json!(1_700_000_000_123i64)));
        assert!(matches(
            &expected,
            &serde_json::json!("2023-11-14T22:13:20.123Z")
        ));
        assert!(!matches(
            &expected,
            &serde_json::json!("2023-11-14T22:13:20.124Z")
        ));
    }

    #[test]
    fn nested_values_compare_structurally() {
        let expected = PropertyValue::object([
            ("x", PropertyValue::F64(1.0)),
            ("srid", PropertyValue::I64(7)),
        ]);
        assert!(matches(
            &expected,
            &serde_json::json!({"x": 1.0, "srid": 7})
        ));
        assert!(!matches(
            &expected,
            &serde_json::json!({"x": 1.0, "srid": 7, "y": 2})
        ));
        assert!(matches(
            &PropertyValue::StringArray(vec!["a".into()]),
            &serde_json::json!(["a"])
        ));
    }

    #[test]
    fn missing_and_extra_properties_are_reported() {
        let expected = Properties::from([("a".to_string(), PropertyValue::I64(1))]);
        let mut out = Vec::new();
        compare("x", &expected, None, &mut out);
        compare(
            "y",
            &expected,
            Some(&serde_json::json!({"a": 1, "b": 2, "$id": 3})),
            &mut out,
        );
        compare("z", &expected, Some(&serde_json::json!({"a": 1})), &mut out);
        assert_eq!(out.len(), 2, "{out:?}");
    }

    #[test]
    fn full_batches_cover_the_id_space_exactly_once() {
        let two = NonZeroU64::new(2).unwrap();
        assert_eq!(
            id_batches(5, two).collect::<Vec<_>>(),
            [vec![0, 1], vec![2, 3], vec![4]]
        );
        assert_eq!(
            id_batches(4, two).collect::<Vec<_>>(),
            [vec![0, 1], vec![2, 3]]
        );
        assert_eq!(id_batches(0, two).count(), 0);
        assert_eq!(id_batches(1, FULL_BATCH).collect::<Vec<_>>(), [vec![0]]);
        let all: Vec<i64> = id_batches(4_321, FULL_BATCH).flatten().collect();
        assert_eq!(all, (0..4_321).collect::<Vec<_>>());
    }

    #[test]
    fn full_batches_are_built_lazily() {
        // A sparse id space near one trillion: materializing it would need
        // about 8 TB; batches cost one batch each.
        let end = 1u64 << 40;
        let mut batches = id_batches(end, FULL_BATCH);
        let batches_total = end.div_ceil(FULL_BATCH.get()) as usize;
        assert_eq!(batches.size_hint(), (batches_total, Some(batches_total)));
        let first = batches.next().unwrap();
        assert_eq!(first.len(), 2_000);
        assert_eq!((first[0], first[1_999]), (0, 1_999));
        assert_eq!(batches.next().unwrap()[0], 2_000);
    }

    #[test]
    fn samples_are_deterministic_and_bounded() {
        let a = sample_ids(1000, 50, 7);
        assert_eq!(a, sample_ids(1000, 50, 7));
        assert!(a.iter().all(|&i| (0..1000).contains(&i)));
        assert!(sample_ids(0, 3, 7).iter().all(|&i| i == 0));
    }
}
