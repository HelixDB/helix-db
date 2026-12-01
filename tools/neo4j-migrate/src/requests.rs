//! Builds every Helix `/v2/query` request the migrator sends.
//!
//! All values travel as typed literals (`{"value": {"f32_array": [...]}}`)
//! rather than parameters: literals keep each property's exact type, so
//! embeddings are stored as compact `f32_array`, datetimes as `date_time`,
//! and rows of one batch may have different property sets.
//!
//! Each request is one Helix transaction: it commits whole or not at all.

use std::collections::BTreeMap;

use helix_ast::prelude::{
    g, read_batch, write_batch, BatchCondition, BatchEntry, EdgeRef, IndexSpec, NamedQuery, NodeId,
    NodeRef, OnEdges, OnNodes, Predicate, PropertyValue, QueryRequest, Traversal, WriteBatch,
    WriteEnabled,
};

use crate::model::{LabelPolicy, NodeRecord, Properties, RelRecord, NEO4J_ID};

/// Label of the node that holds the migration's checkpoint.
pub const STATE_LABEL: &str = "_HelixMigration";
/// Unique key property of the checkpoint node.
pub const STATE_KEY: &str = "key";

/// One idempotent step of a CDC replay batch. See `cdc::plan_steps`.
#[derive(Debug, Clone, PartialEq)]
pub enum Step {
    /// Create `node` (with `create` properties) when no node with its id exists
    /// under `label`; otherwise apply `set` and `remove` to the existing one.
    UpsertNode {
        label: String,
        element_id: String,
        create: Properties,
        set: Properties,
        remove: Vec<String>,
    },
    /// Delete the node with this id under `label`, if any.
    DropNode { label: String, element_id: String },
    /// Create `rel` when no edge with its id exists, provided both endpoints
    /// exist; otherwise apply `set` and `remove` to the existing edge.
    UpsertRel {
        rel_type: String,
        element_id: String,
        start: (String, String),
        end: (String, String),
        create: Properties,
        set: Properties,
        remove: Vec<String>,
    },
    /// Delete the edge with this id, if any.
    DropRel {
        rel_type: String,
        element_id: String,
    },
}

fn lookup_node(label: &str, element_id: &str) -> Traversal<OnNodes> {
    g().n_with_label_where(
        label,
        Predicate::eq(NEO4J_ID, PropertyValue::String(element_id.to_string())),
    )
}

fn lookup_edge(rel_type: &str, element_id: &str) -> Traversal<OnEdges> {
    g().e_with_label_where(
        rel_type,
        Predicate::eq(NEO4J_ID, PropertyValue::String(element_id.to_string())),
    )
}

fn entry(
    name: Option<String>,
    condition: Option<BatchCondition>,
    root: helix_ast::prelude::AstNode,
) -> BatchEntry {
    BatchEntry::Query(Box::new(NamedQuery {
        name,
        root,
        condition,
    }))
}

fn props_vec(props: &Properties) -> Vec<(String, PropertyValue)> {
    props.iter().map(|(k, v)| (k.clone(), v.clone())).collect()
}

/// Plain creates of snapshot nodes. Fails whole on a duplicate id, which the
/// unique `(label, _neo4j_id)` index turns into `unique_constraint_violation`.
pub fn create_nodes(policy: &LabelPolicy, nodes: &[NodeRecord]) -> QueryRequest {
    let entries = nodes
        .iter()
        .map(|node| {
            entry(
                None,
                None,
                g().add_n(
                    policy.primary(&node.labels),
                    props_vec(&policy.stored_properties(node)),
                )
                .into_ast(),
            )
        })
        .collect();
    QueryRequest::write(WriteBatch {
        entries,
        returns: Vec::new(),
    })
    .with_query_name("neo4j_migrate_nodes")
}

/// Ids grouped by Helix label (nodes) or relationship type (edges).
pub type IdsByLabel = BTreeMap<String, Vec<String>>;

/// Read which of `ids` exist, per label. Response: one variable `l{i}` per
/// label in iteration order, each a list of `{"_neo4j_id": ..}` rows.
pub fn existing_nodes(ids: &IdsByLabel) -> QueryRequest {
    let batch = ids
        .iter()
        .enumerate()
        .fold(read_batch(), |batch, (i, (label, ids))| {
            batch.var_as(
                &format!("l{i}"),
                g().n_with_label_where(
                    label.as_str(),
                    Predicate::is_in(NEO4J_ID, PropertyValue::StringArray(ids.clone())),
                )
                .value_map(Some(vec![NEO4J_ID])),
            )
        });
    let names = (0..ids.len()).map(|i| format!("l{i}"));
    QueryRequest::read(batch.returning(names)).with_query_name("neo4j_migrate_existing_nodes")
}

/// Read which edge ids exist, per relationship type. Same response shape as
/// [`existing_nodes`].
pub fn existing_edges(ids: &IdsByLabel) -> QueryRequest {
    let batch = ids
        .iter()
        .enumerate()
        .fold(read_batch(), |batch, (i, (rel_type, ids))| {
            batch.var_as(
                &format!("l{i}"),
                g().e_with_label_where(
                    rel_type.as_str(),
                    Predicate::is_in(NEO4J_ID, PropertyValue::StringArray(ids.clone())),
                )
                .value_map(Some(vec![NEO4J_ID])),
            )
        });
    let names = (0..ids.len()).map(|i| format!("l{i}"));
    QueryRequest::read(batch.returning(names)).with_query_name("neo4j_migrate_existing_edges")
}

/// Resolve node element ids to Helix node ids, per label. Response: one
/// variable `l{i}` per label, rows `{"$id": n, "_neo4j_id": ..}`.
pub fn resolve_nodes(ids: &IdsByLabel) -> QueryRequest {
    let batch = ids
        .iter()
        .enumerate()
        .fold(read_batch(), |batch, (i, (label, ids))| {
            batch.var_as(
                &format!("l{i}"),
                g().n_with_label_where(
                    label.as_str(),
                    Predicate::is_in(NEO4J_ID, PropertyValue::StringArray(ids.clone())),
                )
                .value_map(Some(vec!["$id", NEO4J_ID])),
            )
        });
    let names = (0..ids.len()).map(|i| format!("l{i}"));
    QueryRequest::read(batch.returning(names)).with_query_name("neo4j_migrate_resolve_nodes")
}

/// Create snapshot edges between already-resolved Helix node ids. `guarded`
/// skips each edge whose id already exists, checked in the same transaction.
pub fn create_edges(edges: &[(&RelRecord, NodeId, NodeId)], guarded: bool) -> QueryRequest {
    let entries = edges
        .iter()
        .enumerate()
        .flat_map(|(i, (rel, from, to))| {
            let create = g()
                .n(NodeRef::id(*from))
                .add_e(
                    rel.rel_type.as_str(),
                    NodeRef::id(*to),
                    props_vec(&edge_properties(rel)),
                )
                .into_ast();
            match guarded {
                false => vec![entry(None, None, create)],
                true => {
                    let existing = format!("e{i}");
                    vec![
                        entry(
                            Some(existing.clone()),
                            None,
                            lookup_edge(&rel.rel_type, &rel.element_id).into_ast(),
                        ),
                        entry(None, Some(BatchCondition::VarEmpty(existing)), create),
                    ]
                }
            }
        })
        .collect();
    QueryRequest::write(WriteBatch {
        entries,
        returns: Vec::new(),
    })
    .with_query_name("neo4j_migrate_edges")
}

/// Properties an edge is stored with: its own plus its element id.
pub fn edge_properties(rel: &RelRecord) -> Properties {
    let mut props = rel.properties.clone();
    props.insert(
        NEO4J_ID.to_string(),
        PropertyValue::String(rel.element_id.clone()),
    );
    props
}

fn apply_node_changes(
    mut t: Traversal<OnNodes, WriteEnabled>,
    set: &Properties,
    remove: &[String],
) -> Traversal<OnNodes, WriteEnabled> {
    for (k, v) in set {
        t = t.set_property(k.as_str(), v.clone());
    }
    for k in remove {
        t = t.remove_property(k.as_str());
    }
    t
}

fn apply_edge_changes(
    mut t: Traversal<OnEdges, WriteEnabled>,
    set: &Properties,
    remove: &[String],
) -> Traversal<OnEdges, WriteEnabled> {
    for (k, v) in set {
        t = t.set_property(k.as_str(), v.clone());
    }
    for k in remove {
        t = t.remove_property(k.as_str());
    }
    t
}

/// One atomic CDC replay request: every step in order, then (if given) the
/// checkpoint cursor. Committing data and cursor together makes replay
/// exactly-once; requests without a cursor must only hold idempotent steps of
/// an event whose cursor commits later.
pub fn replay(steps: &[Step], state_key: &str, cursor: Option<&str>) -> QueryRequest {
    let mut entries = Vec::new();
    let mut var = 0usize;
    let mut fresh = || {
        var += 1;
        format!("v{var}")
    };
    for step in steps {
        match step {
            Step::UpsertNode {
                label,
                element_id,
                create,
                set,
                remove,
            } => {
                let x = fresh();
                entries.push(entry(
                    Some(x.clone()),
                    None,
                    lookup_node(label, element_id).into_ast(),
                ));
                entries.push(entry(
                    None,
                    Some(BatchCondition::VarEmpty(x.clone())),
                    g().add_n(label.as_str(), props_vec(create)).into_ast(),
                ));
                if !set.is_empty() || !remove.is_empty() {
                    let t = apply_node_changes_from(NodeRef::var(x.clone()), set, remove);
                    entries.push(entry(
                        None,
                        Some(BatchCondition::VarNotEmpty(x)),
                        t.into_ast(),
                    ));
                }
            }
            Step::DropNode { label, element_id } => {
                let x = fresh();
                entries.push(entry(
                    Some(x.clone()),
                    None,
                    lookup_node(label, element_id).into_ast(),
                ));
                entries.push(entry(
                    None,
                    Some(BatchCondition::VarNotEmpty(x.clone())),
                    g().n(NodeRef::var(x)).drop().into_ast(),
                ));
            }
            Step::UpsertRel {
                rel_type,
                element_id,
                start,
                end,
                create,
                set,
                remove,
            } => {
                let r = fresh();
                let s = fresh();
                let d = fresh();
                entries.push(entry(
                    Some(r.clone()),
                    None,
                    lookup_edge(rel_type, element_id).into_ast(),
                ));
                entries.push(entry(
                    Some(s.clone()),
                    Some(BatchCondition::VarEmpty(r.clone())),
                    lookup_node(&start.0, &start.1).into_ast(),
                ));
                entries.push(entry(
                    Some(d.clone()),
                    Some(BatchCondition::VarNotEmpty(s.clone())),
                    lookup_node(&end.0, &end.1).into_ast(),
                ));
                entries.push(entry(
                    None,
                    Some(BatchCondition::VarNotEmpty(d.clone())),
                    g().n(NodeRef::var(s))
                        .add_e(rel_type.as_str(), NodeRef::var(d), props_vec(create))
                        .into_ast(),
                ));
                if !set.is_empty() || !remove.is_empty() {
                    let t = apply_edge_changes_from(EdgeRef::var(r.clone()), set, remove);
                    entries.push(entry(
                        None,
                        Some(BatchCondition::VarNotEmpty(r)),
                        t.into_ast(),
                    ));
                }
            }
            Step::DropRel {
                rel_type,
                element_id,
            } => {
                let r = fresh();
                entries.push(entry(
                    Some(r.clone()),
                    None,
                    lookup_edge(rel_type, element_id).into_ast(),
                ));
                entries.push(entry(
                    None,
                    Some(BatchCondition::VarNotEmpty(r.clone())),
                    g().e(EdgeRef::var(r)).drop().into_ast(),
                ));
            }
        }
    }
    let returns = match cursor {
        Some(cursor) => {
            entries.extend(cursor_entries(&fresh(), state_key, cursor));
            vec!["cursor".to_string()]
        }
        None => Vec::new(),
    };
    QueryRequest::write(WriteBatch { entries, returns }).with_query_name("neo4j_migrate_cdc")
}

/// Entries that move the stored CDC cursor; the `cursor` variable holds the
/// number of checkpoint nodes updated (1).
fn cursor_entries(var: &str, state_key: &str, cursor: &str) -> [BatchEntry; 2] {
    [
        entry(
            Some(var.to_string()),
            None,
            g().n_with_label_where(
                STATE_LABEL,
                Predicate::eq(STATE_KEY, PropertyValue::String(state_key.to_string())),
            )
            .into_ast(),
        ),
        entry(
            Some("cursor".to_string()),
            None,
            g().n(NodeRef::var(var))
                .set_property("cdc_cursor", PropertyValue::String(cursor.to_string()))
                .count()
                .into_ast(),
        ),
    ]
}

/// Label of dead-lettered CDC events.
pub const REJECTED_LABEL: &str = "_HelixMigrationRejected";

/// Record a CDC event Helix refused and move the cursor past it, atomically.
pub fn reject(state_key: &str, cursor: &str, steps: &str, error: &str) -> QueryRequest {
    let mut entries = vec![entry(
        None,
        None,
        g().add_n(
            REJECTED_LABEL,
            vec![
                ("state_key", PropertyValue::String(state_key.to_string())),
                ("cursor", PropertyValue::String(cursor.to_string())),
                ("steps", PropertyValue::String(steps.to_string())),
                ("error", PropertyValue::String(error.to_string())),
            ],
        )
        .into_ast(),
    )];
    entries.extend(cursor_entries("state", state_key, cursor));
    QueryRequest::write(WriteBatch {
        entries,
        returns: vec!["cursor".to_string()],
    })
    .with_query_name("neo4j_migrate_reject")
}

fn apply_node_changes_from(
    nodes: NodeRef,
    set: &Properties,
    remove: &[String],
) -> Traversal<OnNodes, WriteEnabled> {
    let mut props = set.iter();
    let t = match props.next() {
        Some((k, v)) => g().n(nodes).set_property(k.as_str(), v.clone()),
        None => {
            // `remove` is non-empty here (caller checks).
            let first = &remove[0];
            return apply_node_changes(
                g().n(nodes).remove_property(first.as_str()),
                &Properties::new(),
                &remove[1..],
            );
        }
    };
    let rest: Properties = props.map(|(k, v)| (k.clone(), v.clone())).collect();
    apply_node_changes(t, &rest, remove)
}

fn apply_edge_changes_from(
    edges: EdgeRef,
    set: &Properties,
    remove: &[String],
) -> Traversal<OnEdges, WriteEnabled> {
    let mut props = set.iter();
    let t = match props.next() {
        Some((k, v)) => g().e(edges).set_property(k.as_str(), v.clone()),
        None => {
            let first = &remove[0];
            return apply_edge_changes(
                g().e(edges).remove_property(first.as_str()),
                &Properties::new(),
                &remove[1..],
            );
        }
    };
    let rest: Properties = props.map(|(k, v)| (k.clone(), v.clone())).collect();
    apply_edge_changes(t, &rest, remove)
}

/// Create an index if it does not exist. Response variable `index` holds the
/// lifecycle receipt (`accepted`, `existing_operation` or `already_active`).
pub fn create_index(spec: IndexSpec) -> QueryRequest {
    QueryRequest::write(
        write_batch()
            .var_as("index", g().create_index_if_not_exists(spec))
            .returning(["index"]),
    )
    .with_query_name("neo4j_migrate_create_index")
}

/// Drop an index. Response variable `index` holds the lifecycle receipt.
pub fn drop_index(spec: IndexSpec) -> QueryRequest {
    QueryRequest::write(
        write_batch()
            .var_as("index", g().drop_index(spec))
            .returning(["index"]),
    )
    .with_query_name("neo4j_migrate_drop_index")
}

/// Abort an index build. Response variable `op`.
pub fn abort_index_operation(operation_id: &str) -> QueryRequest {
    QueryRequest::write(
        write_batch()
            .var_as("op", g().abort_index_operation(operation_id))
            .returning(["op"]),
    )
    .with_query_name("neo4j_migrate_abort_index")
}

/// Read an index operation's status. Response variable `op`.
pub fn index_operation(operation_id: &str) -> QueryRequest {
    QueryRequest::read(
        read_batch()
            .var_as("op", g().get_index_operation(operation_id))
            .returning(["op"]),
    )
    .with_query_name("neo4j_migrate_index_status")
}

/// Read the checkpoint node. Response variable `state`: zero or one row with
/// `state` (JSON text) and `cdc_cursor`.
pub fn read_state(state_key: &str) -> QueryRequest {
    QueryRequest::read(
        read_batch()
            .var_as(
                "state",
                g().n_with_label_where(
                    STATE_LABEL,
                    Predicate::eq(STATE_KEY, PropertyValue::String(state_key.to_string())),
                )
                .value_map(Some(vec!["state", "cdc_cursor"])),
            )
            .returning(["state"]),
    )
    .with_query_name("neo4j_migrate_read_state")
}

/// Create or overwrite the checkpoint document (not the CDC cursor, which only
/// replay batches move).
pub fn write_state(state_key: &str, state_json: &str, cursor: Option<&str>) -> QueryRequest {
    let key = PropertyValue::String(state_key.to_string());
    let json = PropertyValue::String(state_json.to_string());
    let mut create = vec![
        (STATE_KEY.to_string(), key),
        ("state".to_string(), json.clone()),
    ];
    let mut update = g().n(NodeRef::var("existing")).set_property("state", json);
    if let Some(cursor) = cursor {
        let cursor = PropertyValue::String(cursor.to_string());
        create.push(("cdc_cursor".to_string(), cursor.clone()));
        update = update.set_property("cdc_cursor", cursor);
    }
    QueryRequest::write(
        write_batch()
            .var_as(
                "existing",
                g().n_with_label_where(
                    STATE_LABEL,
                    Predicate::eq(STATE_KEY, PropertyValue::String(state_key.to_string())),
                ),
            )
            .var_as_if(
                "created",
                BatchCondition::VarEmpty("existing".into()),
                g().add_n(STATE_LABEL, create),
            )
            .var_as_if(
                "updated",
                BatchCondition::VarNotEmpty("existing".into()),
                update,
            ),
    )
    .with_query_name("neo4j_migrate_write_state")
}

fn state_node(state_key: &str) -> Traversal<OnNodes> {
    g().n_with_label_where(
        STATE_LABEL,
        Predicate::eq(STATE_KEY, PropertyValue::String(state_key.to_string())),
    )
}

/// Read the lease (`lease`: zero or one row with `owner`, `heartbeat_ms`).
pub fn read_lease(state_key: &str) -> QueryRequest {
    QueryRequest::read(
        read_batch()
            .var_as(
                "lease",
                state_node(state_key).value_map(Some(vec!["owner", "heartbeat_ms"])),
            )
            .returning(["lease"]),
    )
    .with_query_name("neo4j_migrate_read_lease")
}

/// Take the lease unconditionally, creating the checkpoint node if needed.
pub fn take_lease(state_key: &str, owner: &str, now_ms: i64) -> QueryRequest {
    let owner = PropertyValue::String(owner.to_string());
    let now = PropertyValue::I64(now_ms);
    QueryRequest::write(
        write_batch()
            .var_as("existing", state_node(state_key))
            .var_as_if(
                "created",
                BatchCondition::VarEmpty("existing".into()),
                g().add_n(
                    STATE_LABEL,
                    vec![
                        (
                            STATE_KEY.to_string(),
                            PropertyValue::String(state_key.to_string()),
                        ),
                        ("owner".to_string(), owner.clone()),
                        ("heartbeat_ms".to_string(), now.clone()),
                    ],
                ),
            )
            .var_as_if(
                "updated",
                BatchCondition::VarNotEmpty("existing".into()),
                g().n(NodeRef::var("existing"))
                    .set_property("owner", owner)
                    .set_property("heartbeat_ms", now),
            ),
    )
    .with_query_name("neo4j_migrate_take_lease")
}

/// Extend the lease only if `owner` still holds it (`renewed`: 1 or 0).
pub fn renew_lease(state_key: &str, owner: &str, now_ms: i64) -> QueryRequest {
    QueryRequest::write(
        write_batch()
            .var_as(
                "mine",
                g().n_with_label_where(
                    STATE_LABEL,
                    Predicate::and(vec![
                        Predicate::eq(STATE_KEY, PropertyValue::String(state_key.to_string())),
                        Predicate::eq("owner", PropertyValue::String(owner.to_string())),
                    ]),
                ),
            )
            .var_as(
                "renewed",
                g().n(NodeRef::var("mine"))
                    .set_property("heartbeat_ms", PropertyValue::I64(now_ms))
                    .count(),
            )
            .returning(["renewed"]),
    )
    .with_query_name("neo4j_migrate_renew_lease")
}

/// Whether any node exists under a label (`any`: 0 or 1).
pub fn any_node(label: &str) -> QueryRequest {
    QueryRequest::read(
        read_batch()
            .var_as("any", g().n_with_label(label).limit(1).count())
            .returning(["any"]),
    )
    .with_query_name("neo4j_migrate_any_node")
}

/// Count nodes under a label (`count` variable).
pub fn count_nodes(label: &str) -> QueryRequest {
    QueryRequest::read(
        read_batch()
            .var_as("count", g().n_with_label(label).count())
            .returning(["count"]),
    )
    .with_query_name("neo4j_migrate_count_nodes")
}

/// Count edges under a relationship type (`count` variable).
pub fn count_edges(rel_type: &str) -> QueryRequest {
    QueryRequest::read(
        read_batch()
            .var_as("count", g().e_with_label(rel_type).count())
            .returning(["count"]),
    )
    .with_query_name("neo4j_migrate_count_edges")
}

/// Fetch every property of the nodes with these ids under a label (`rows`).
pub fn fetch_nodes(label: &str, ids: Vec<String>) -> QueryRequest {
    QueryRequest::read(
        read_batch()
            .var_as(
                "rows",
                g().n_with_label_where(
                    label,
                    Predicate::is_in(NEO4J_ID, PropertyValue::StringArray(ids)),
                )
                .value_map(None::<Vec<String>>),
            )
            .returning(["rows"]),
    )
    .with_query_name("neo4j_migrate_fetch_nodes")
}

/// Fetch every property of the edges with these ids under a type (`rows`),
/// and their endpoint node ids (`ends`: `$from`, `$to`, `_neo4j_id`).
pub fn fetch_edges(rel_type: &str, ids: Vec<String>) -> QueryRequest {
    let edges = || {
        g().e_with_label_where(
            rel_type,
            Predicate::is_in(NEO4J_ID, PropertyValue::StringArray(ids.clone())),
        )
    };
    QueryRequest::read(
        read_batch()
            .var_as("rows", edges().value_map(None::<Vec<String>>))
            .var_as(
                "ends",
                edges().value_map(Some(vec!["$from", "$to", NEO4J_ID])),
            )
            .returning(["rows", "ends"]),
    )
    .with_query_name("neo4j_migrate_fetch_edges")
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::model::Endpoint;

    fn json(request: &QueryRequest) -> serde_json::Value {
        serde_json::to_value(request).unwrap()
    }

    fn node() -> NodeRecord {
        NodeRecord {
            element_id: "4:db:1".into(),
            labels: vec!["Doc".into()],
            properties: Properties::from([(
                "embedding".to_string(),
                PropertyValue::F32Array(vec![0.5, -0.25]),
            )]),
        }
    }

    #[test]
    fn node_creates_carry_typed_literals() {
        let policy = LabelPolicy::new(vec![], "Node".into());
        let body = json(&create_nodes(&policy, &[node()]));
        let add = &body["query"]["write"]["entries"][0]["query"]["root"];
        let text = add.to_string();
        assert!(text.contains("\"f32_array\":[0.5,-0.25]"), "{text}");
        assert!(text.contains("\"_neo4j_id\""), "{text}");
        assert!(text.contains("\"Doc\""), "{text}");
    }

    #[test]
    fn replay_ends_with_the_cursor_update() {
        let steps = vec![Step::DropNode {
            label: "Doc".into(),
            element_id: "4:db:1".into(),
        }];
        let body = json(&replay(&steps, "neo4j", Some("CURSOR")));
        let entries = body["query"]["write"]["entries"].as_array().unwrap();
        // lookup, guarded drop, state lookup, cursor write
        assert_eq!(entries.len(), 4);
        assert!(entries[3].to_string().contains("CURSOR"));
        assert_eq!(body["query"]["write"]["returns"][0], "cursor");
    }

    #[test]
    fn rel_upserts_guard_every_create_on_its_endpoints() {
        let rel = RelRecord {
            element_id: "5:db:9".into(),
            rel_type: "KNOWS".into(),
            start: Endpoint {
                element_id: "4:db:1".into(),
                labels: vec!["P".into()],
            },
            end: Endpoint {
                element_id: "4:db:2".into(),
                labels: vec!["P".into()],
            },
            properties: Properties::new(),
        };
        let steps = vec![Step::UpsertRel {
            rel_type: rel.rel_type.clone(),
            element_id: rel.element_id.clone(),
            start: ("P".into(), "4:db:1".into()),
            end: ("P".into(), "4:db:2".into()),
            create: edge_properties(&rel),
            set: Properties::from([("w".to_string(), PropertyValue::I64(1))]),
            remove: vec!["old".into()],
        }];
        let body = json(&replay(&steps, "neo4j", Some("C")));
        let entries = body["query"]["write"]["entries"].as_array().unwrap();
        let conditions: Vec<_> = entries
            .iter()
            .map(|e| e["query"]["condition"].clone())
            .collect();
        assert_eq!(conditions[0], serde_json::Value::Null);
        assert_eq!(conditions[1]["var_empty"], "v1");
        assert_eq!(conditions[2]["var_not_empty"], "v2");
        assert_eq!(conditions[3]["var_not_empty"], "v3");
        assert_eq!(conditions[4]["var_not_empty"], "v1");
    }

    #[test]
    fn upserts_without_changes_skip_the_update_entry() {
        let steps = vec![Step::UpsertNode {
            label: "Doc".into(),
            element_id: "4:db:1".into(),
            create: Properties::new(),
            set: Properties::new(),
            remove: vec![],
        }];
        let body = json(&replay(&steps, "neo4j", Some("C")));
        // lookup, guarded create, state lookup, cursor write
        assert_eq!(
            body["query"]["write"]["entries"].as_array().unwrap().len(),
            4
        );
    }

    #[test]
    fn remove_only_updates_are_supported() {
        let steps = vec![Step::UpsertNode {
            label: "Doc".into(),
            element_id: "4:db:1".into(),
            create: Properties::new(),
            set: Properties::new(),
            remove: vec!["a".into(), "b".into()],
        }];
        let text = json(&replay(&steps, "neo4j", Some("C"))).to_string();
        assert_eq!(text.matches("remove_property").count(), 2, "{text}");
    }
}
