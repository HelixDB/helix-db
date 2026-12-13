//! Source-agnostic records the migrator moves, and how Neo4j identity maps onto Helix.
//!
//! Contract:
//! - Every migrated node keeps its Neo4j `elementId` in [`NEO4J_ID`], under one
//!   Helix label chosen by [`LabelPolicy::primary`]. A unique index on
//!   `(label, NEO4J_ID)` makes that the lookup key for edges and CDC replay.
//! - A node with more than one Neo4j label also stores every label, sorted, in
//!   [`NEO4J_LABELS`].
//! - Every migrated relationship keeps its `elementId` in [`NEO4J_ID`] under its
//!   relationship type, backed by a non-unique edge equality index.

use std::collections::BTreeMap;

use helix_ast::prelude::PropertyValue;

/// Property holding the Neo4j `elementId` on every migrated node and edge.
pub const NEO4J_ID: &str = "_neo4j_id";
/// Property holding every Neo4j label of a multi-label node.
pub const NEO4J_LABELS: &str = "_neo4j_labels";

/// Ordered property map of one entity, already converted to Helix values.
pub type Properties = BTreeMap<String, PropertyValue>;

/// One Neo4j node.
#[derive(Debug, Clone, PartialEq)]
pub struct NodeRecord {
    pub element_id: String,
    pub labels: Vec<String>,
    pub properties: Properties,
}

/// One end of a Neo4j relationship.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Endpoint {
    pub element_id: String,
    pub labels: Vec<String>,
}

/// One Neo4j relationship.
#[derive(Debug, Clone, PartialEq)]
pub struct RelRecord {
    pub element_id: String,
    pub rel_type: String,
    pub start: Endpoint,
    pub end: Endpoint,
    pub properties: Properties,
}

/// One replayable change, derived from a Neo4j CDC event.
#[derive(Debug, Clone, PartialEq)]
pub enum Change {
    /// Create or update a node so that it holds `after`.
    ///
    /// `before` is `None` for a create. A primary-label change makes the
    /// applier re-home the node (see `cdc`).
    NodeUpsert {
        before: Option<NodeRecord>,
        after: NodeRecord,
    },
    /// Delete a node and, in Helix, its incident edges.
    NodeDelete {
        element_id: String,
        labels: Vec<String>,
    },
    /// Create or update a relationship so that it holds `after`.
    RelUpsert {
        before: Option<Properties>,
        after: RelRecord,
    },
    /// Delete a relationship.
    RelDelete {
        element_id: String,
        rel_type: String,
    },
}

/// Chooses the single Helix label for a Neo4j node.
///
/// Helix nodes carry exactly one immutable label, Neo4j nodes carry any number.
///
/// ```
/// use helix_neo4j_migrate::model::LabelPolicy;
/// let policy = LabelPolicy::new(vec!["Employee".into()], "Node".into());
/// let labels = |l: &[&str]| l.iter().map(|s| s.to_string()).collect::<Vec<_>>();
/// assert_eq!(policy.primary(&labels(&["Person", "Employee"])), "Employee");
/// assert_eq!(policy.primary(&labels(&["Person", "Admin"])), "Admin");
/// assert_eq!(policy.primary(&[]), "Node");
/// ```
#[derive(Debug, Clone, PartialEq, Eq, serde::Serialize, serde::Deserialize)]
pub struct LabelPolicy {
    priority: Vec<String>,
    unlabeled: String,
}

impl LabelPolicy {
    pub fn new(priority: Vec<String>, unlabeled: String) -> Self {
        Self {
            priority,
            unlabeled,
        }
    }

    pub fn priority(&self) -> &[String] {
        &self.priority
    }

    /// This policy with `labels` appended to the priority list (skipping
    /// labels already in it).
    pub fn then_prefer(mut self, labels: impl IntoIterator<Item = String>) -> Self {
        for label in labels {
            if !self.priority.contains(&label) {
                self.priority.push(label);
            }
        }
        self
    }

    /// The first label of `priority` the node has, else its lexicographically
    /// smallest label, else the label for unlabeled nodes.
    pub fn primary<'a>(&'a self, labels: &'a [String]) -> &'a str {
        self.priority
            .iter()
            .find(|preferred| labels.contains(preferred))
            .or_else(|| labels.iter().min())
            .unwrap_or(&self.unlabeled)
    }

    /// Properties a node is stored with in Helix: its own, its element id and,
    /// for multi-label nodes, all its labels.
    pub fn stored_properties(&self, node: &NodeRecord) -> Properties {
        let mut stored = node.properties.clone();
        stored.insert(
            NEO4J_ID.to_string(),
            PropertyValue::String(node.element_id.clone()),
        );
        if node.labels.len() > 1 {
            let mut labels = node.labels.clone();
            labels.sort();
            stored.insert(NEO4J_LABELS.to_string(), PropertyValue::StringArray(labels));
        }
        stored
    }
}

/// Property names Helix rejects (`$`-prefixed are reserved) get an `_` prefix.
///
/// ```
/// use helix_neo4j_migrate::model::helix_property_name;
/// assert_eq!(helix_property_name("name"), "name");
/// assert_eq!(helix_property_name("$weird"), "_$weird");
/// ```
pub fn helix_property_name(name: &str) -> String {
    match name.starts_with('$') {
        true => format!("_{name}"),
        false => name.to_string(),
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn node(labels: &[&str]) -> NodeRecord {
        NodeRecord {
            element_id: "4:db:1".into(),
            labels: labels.iter().map(|s| s.to_string()).collect(),
            properties: Properties::from([("a".to_string(), PropertyValue::I64(1))]),
        }
    }

    #[test]
    fn single_label_nodes_store_only_their_id() {
        let policy = LabelPolicy::new(vec![], "Node".into());
        let stored = policy.stored_properties(&node(&["Person"]));
        assert_eq!(stored.len(), 2);
        assert_eq!(
            stored.get(NEO4J_ID),
            Some(&PropertyValue::String("4:db:1".into()))
        );
    }

    #[test]
    fn multi_label_nodes_store_sorted_labels() {
        let policy = LabelPolicy::new(vec![], "Node".into());
        let stored = policy.stored_properties(&node(&["Person", "Employee"]));
        assert_eq!(
            stored.get(NEO4J_LABELS),
            Some(&PropertyValue::StringArray(vec![
                "Employee".into(),
                "Person".into()
            ]))
        );
    }

    #[test]
    fn appended_preferences_rank_after_explicit_ones() {
        let policy = LabelPolicy::new(vec!["B".into()], "Node".into())
            .then_prefer(["C".to_string(), "B".to_string()]);
        let labels = |l: &[&str]| l.iter().map(|s| s.to_string()).collect::<Vec<_>>();
        assert_eq!(policy.primary(&labels(&["A", "C"])), "C");
        assert_eq!(policy.primary(&labels(&["B", "C"])), "B");
        assert_eq!(policy.primary(&labels(&["A", "D"])), "A");
    }

    #[test]
    fn primary_label_is_independent_of_label_order() {
        let policy = LabelPolicy::new(vec![], "Node".into());
        let a = node(&["B", "A", "C"]);
        let b = node(&["C", "B", "A"]);
        assert_eq!(policy.primary(&a.labels), policy.primary(&b.labels));
    }
}
