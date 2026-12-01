//! Compares Neo4j with Helix: counts per label and type, plus a sample of
//! nodes and relationships compared property by property.
//!
//! Run it after a catch-up with the source quiet (e.g. read-only at cutover):
//! while Neo4j still takes writes, counts drift by the replay lag.

use std::collections::BTreeMap;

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
    /// Sampled entities missing in Helix, or with differing properties.
    pub sample_mismatches: Vec<String>,
}

impl Report {
    pub fn ok(&self) -> bool {
        self.node_count_mismatches.is_empty()
            && self.rel_count_mismatches.is_empty()
            && self.sample_mismatches.is_empty()
    }
}

/// Expected Helix JSON for a stored value.
fn expected_json(value: &PropertyValue) -> Value {
    match value {
        PropertyValue::Null => Value::Null,
        PropertyValue::Bool(b) => Value::Bool(*b),
        PropertyValue::I64(i) | PropertyValue::DateTime(i) => Value::from(*i),
        PropertyValue::F64(f) => Value::from(*f),
        PropertyValue::F32(f) => Value::from(*f as f64),
        PropertyValue::String(s) => Value::from(s.clone()),
        PropertyValue::Bytes(b) => Value::from(b.clone()),
        PropertyValue::I64Array(v) => Value::from(v.clone()),
        PropertyValue::F64Array(v) => Value::from(v.clone()),
        PropertyValue::F32Array(v) => Value::from(v.iter().map(|f| *f as f64).collect::<Vec<_>>()),
        PropertyValue::StringArray(v) => Value::from(v.clone()),
        PropertyValue::Array(v) => Value::from(v.iter().map(expected_json).collect::<Vec<_>>()),
        PropertyValue::Object(m) => Value::Object(
            m.iter()
                .map(|(k, v)| (k.clone(), expected_json(v)))
                .collect(),
        ),
    }
}

/// Loose equality: numbers within f32 precision; datetimes may come back as
/// epoch ms or RFC 3339 text.
fn same(expected: &Value, actual: &Value) -> bool {
    match (expected, actual) {
        (Value::Number(e), Value::Number(a)) => {
            let (e, a) = (
                e.as_f64().unwrap_or(f64::NAN),
                a.as_f64().unwrap_or(f64::NAN),
            );
            e == a || (e - a).abs() <= 1e-6 * e.abs().max(a.abs()).max(1.0)
        }
        (Value::Number(e), Value::String(a)) => chrono::DateTime::parse_from_rfc3339(a)
            .is_ok_and(|t| Some(t.timestamp_millis()) == e.as_i64()),
        (Value::Array(e), Value::Array(a)) => {
            e.len() == a.len() && e.iter().zip(a).all(|(e, a)| same(e, a))
        }
        (Value::Object(e), Value::Object(a)) => {
            e.len() == a.len() && e.iter().all(|(k, v)| a.get(k).is_some_and(|a| same(v, a)))
        }
        (e, a) => e == a,
    }
}

fn compare(id: &str, expected: &Properties, actual: Option<&Value>, out: &mut Vec<String>) {
    let Some(actual) = actual else {
        out.push(format!("{id}: missing in helix"));
        return;
    };
    for (key, value) in expected {
        let found = &actual[key.as_str()];
        if !same(&expected_json(value), found) {
            out.push(format!(
                "{id}.{key}: neo4j {} vs helix {found}",
                expected_json(value)
            ));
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

fn rows_by_id(response: &Value) -> BTreeMap<String, Value> {
    response["rows"]
        .as_array()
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

pub async fn run(
    source: &Source,
    sink: &Sink,
    policy: &LabelPolicy,
    node_id_end: u64,
    sample: usize,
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

    let nodes = source
        .nodes_at(sample_ids(node_id_end, sample, 0x9e37_79b9))
        .await?;
    report.sampled_nodes = nodes.len();
    let mut by_label: BTreeMap<&str, Vec<_>> = BTreeMap::new();
    for node in &nodes {
        by_label
            .entry(policy.primary(&node.labels))
            .or_default()
            .push(node);
    }
    for (label, nodes) in by_label {
        let ids = nodes.iter().map(|n| n.element_id.clone()).collect();
        let found = rows_by_id(&sink.send(&requests::fetch_nodes(label, ids), false).await?);
        for node in nodes {
            compare(
                &node.element_id,
                &policy.stored_properties(node),
                found.get(&node.element_id),
                &mut report.sample_mismatches,
            );
        }
    }

    let rels = source
        .rels_from(sample_ids(node_id_end, sample, 0x85eb_ca6b))
        .await?;
    report.sampled_rels = rels.len();
    let mut by_type: BTreeMap<&str, Vec<_>> = BTreeMap::new();
    for rel in &rels {
        by_type.entry(rel.rel_type.as_str()).or_default().push(rel);
    }
    for (rel_type, rels) in by_type {
        let ids = rels.iter().map(|r| r.element_id.clone()).collect();
        let found = rows_by_id(
            &sink
                .send(&requests::fetch_edges(rel_type, ids), false)
                .await?,
        );
        for rel in rels {
            compare(
                &rel.element_id,
                &requests::edge_properties(rel),
                found.get(&rel.element_id),
                &mut report.sample_mismatches,
            );
        }
    }
    Ok(report)
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn floats_compare_at_f32_precision() {
        let expected = expected_json(&PropertyValue::F32Array(vec![0.1, 0.2]));
        let actual = serde_json::json!([0.1, 0.2]);
        assert!(same(&expected, &actual));
        assert!(!same(&expected, &serde_json::json!([0.1, 0.3])));
        assert!(!same(&expected, &serde_json::json!([0.1])));
    }

    #[test]
    fn datetimes_match_millis_or_rfc3339() {
        let expected = expected_json(&PropertyValue::DateTime(1_700_000_000_123));
        assert!(same(&expected, &serde_json::json!(1_700_000_000_123i64)));
        assert!(same(
            &expected,
            &serde_json::json!("2023-11-14T22:13:20.123Z")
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
    fn samples_are_deterministic_and_bounded() {
        let a = sample_ids(1000, 50, 7);
        assert_eq!(a, sample_ids(1000, 50, 7));
        assert!(a.iter().all(|&i| (0..1000).contains(&i)));
        assert!(sample_ids(0, 3, 7).iter().all(|&i| i == 0));
    }
}
