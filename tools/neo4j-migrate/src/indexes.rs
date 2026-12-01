//! Creates the indexes the migration depends on, and mirrors the source's own.
//!
//! Migration indexes (created before any data, waited on until active):
//! - unique `node_equality(label, _neo4j_id)` per label: makes node creates
//!   fail on duplicates and gives replay an index seek per node;
//! - `edge_equality(type, _neo4j_id)` per relationship type: replay's edge seek.
//!
//! Mirrored indexes (after the snapshot and first CDC catch-up, not waited on):
//! Neo4j uniqueness constraints, range, vector and full-text indexes become
//! their Helix counterparts. Vector and text indexes are built after the bulk
//! load because their asynchronous publishers would otherwise backpressure it.

use std::collections::BTreeSet;
use std::num::NonZeroUsize;
use std::time::Duration;

use anyhow::{bail, Context};
use helix_ast::prelude::{IndexSpec, VectorDistanceMetric};
use serde_json::Value;

use crate::model::NEO4J_ID;
use crate::requests::{self, STATE_KEY, STATE_LABEL};
use crate::sink::Sink;
use crate::source::SourceIndex;

/// Find the first string field named `key` anywhere in a JSON value.
fn find_str<'a>(value: &'a Value, key: &str) -> Option<&'a str> {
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
    Ok(find_str(&response, "operation_id").map(str::to_string))
}

/// Wait until an index build succeeds; fails if it blocks or aborts.
pub async fn wait(sink: &Sink, operation_id: &str) -> anyhow::Result<()> {
    let mut delay = Duration::from_millis(50);
    loop {
        let response = sink
            .send(&requests::index_operation(operation_id), false)
            .await?;
        match find_str(&response, "status") {
            Some("succeeded") => return Ok(()),
            Some("blocked" | "aborted") => {
                bail!("index operation {operation_id} stopped: {response}")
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
    /// Create and wait for the checkpoint node's unique key index.
    pub async fn ensure_state_index(&mut self, sink: &Sink) -> anyhow::Result<()> {
        let spec = IndexSpec::NodeEquality {
            label: STATE_LABEL.into(),
            property: STATE_KEY.into(),
            unique: true,
        };
        if let Some(op) = create(sink, spec).await? {
            wait(sink, &op).await?;
        }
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
        SourceIndex::Unique { label, property } => Some(IndexSpec::NodeEquality {
            label: label.clone(),
            property: crate::model::helix_property_name(property),
            unique: true,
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
        }),
    }
}

/// Start building every mirrored index; returns `(spec, operation id)` pairs.
pub async fn mirror(
    sink: &Sink,
    indexes: &[SourceIndex],
) -> anyhow::Result<Vec<(IndexSpec, Option<String>)>> {
    let mut started = Vec::new();
    for spec in indexes.iter().filter_map(mirror_spec) {
        let op = create(sink, spec.clone()).await?;
        tracing::info!(?spec, ?op, "mirrored index build started");
        started.push((spec, op));
    }
    Ok(started)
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
            Some(IndexSpec::NodeEquality { unique: true, .. })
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
