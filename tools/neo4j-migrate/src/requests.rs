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
    g, read_batch, write_batch, BatchCondition, BatchEntry, DateTime, EdgeRef, IndexSpec,
    NamedQuery, NodeId, NodeRef, ObjectFields, OnEdges, OnNodes, Predicate, PropertyInput,
    PropertyValue, QueryParamType, QueryRequest, QueryValue, Traversal, WriteBatch, WriteEnabled,
};

use crate::model::{LabelPolicy, NodeRecord, Properties, RelRecord, NEO4J_ID};

/// Label of the node that holds the migration's checkpoint.
pub const STATE_LABEL: &str = "_HelixMigration";
/// Unique key property of the checkpoint, lease and heartbeat nodes.
pub const STATE_KEY: &str = "key";
/// Label of the node naming the migrator allowed to write (`owner`). Only a
/// lease take or release writes it, so the fence every write batch reads
/// never conflicts with checkpoints or renewals.
pub const LEASE_LABEL: &str = "_HelixMigrationLease";
/// Label of the node the lease owner renews (`owner`, `heartbeat_ms`).
pub const HEARTBEAT_LABEL: &str = "_HelixMigrationHeartbeat";
/// Label of the node and edge a refused fence tries to create; never committed.
pub const FENCE_LABEL: &str = "_HelixMigrationFence";

/// Proof of lease ownership that every data write carries (see
/// [`fence_entries`]).
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Fence {
    pub state_key: String,
    pub owner: String,
}

fn keyed(label: &str, state_key: &str) -> Traversal<OnNodes> {
    g().n_with_label_where(
        label,
        Predicate::eq(STATE_KEY, PropertyValue::String(state_key.to_string())),
    )
}

fn owned(label: &str, state_key: &str, owner: &str) -> Traversal<OnNodes> {
    g().n_with_label_where(
        label,
        Predicate::and(vec![
            Predicate::eq(STATE_KEY, PropertyValue::String(state_key.to_string())),
            Predicate::eq("owner", PropertyValue::String(owner.to_string())),
        ]),
    )
}

/// The first entries of every data write: they fail the whole transaction
/// unless `fence.owner` holds the lease.
///
/// `fence` holds the lease node only while this migrator owns it. When it is
/// empty, the second entry creates a node and adds an edge from it to
/// `fence`; Helix refuses an edge without a target ("addE() requires at least
/// one target vertex"), so the transaction rolls back whole, that node
/// included. The owner is read inside the transaction: a takeover committed
/// before it refuses the batch, and one committing while it runs conflicts
/// with it (serializable isolation).
pub fn fence_entries(fence: &Fence) -> [BatchEntry; 2] {
    [
        entry(
            Some("fence".to_string()),
            None,
            owned(LEASE_LABEL, &fence.state_key, &fence.owner).into_ast(),
        ),
        entry(
            None,
            Some(BatchCondition::VarEmpty("fence".to_string())),
            g().add_n(FENCE_LABEL, Vec::<(String, PropertyValue)>::new())
                .add_e(
                    FENCE_LABEL,
                    NodeRef::var("fence"),
                    Vec::<(String, PropertyValue)>::new(),
                )
                .into_ast(),
        ),
    ]
}

/// A write batch of `entries` behind the fence.
fn fenced(fence: &Fence, entries: Vec<BatchEntry>, returns: Vec<String>) -> WriteBatch {
    WriteBatch {
        entries: fence_entries(fence).into_iter().chain(entries).collect(),
        returns,
    }
}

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
/// Response: variable `n{i}` holds the new Helix id of `nodes[i]` (see
/// [`created_ids`]).
pub fn create_nodes<'a>(
    fence: &Fence,
    policy: &LabelPolicy,
    nodes: impl IntoIterator<Item = &'a NodeRecord>,
) -> QueryRequest {
    let entries: Vec<BatchEntry> = nodes
        .into_iter()
        .enumerate()
        .map(|(i, node)| {
            entry(
                Some(format!("n{i}")),
                None,
                g().add_n(
                    policy.primary(&node.labels),
                    props_vec(&policy.stored_properties(node)),
                )
                .id()
                .into_ast(),
            )
        })
        .collect();
    let returns = (0..entries.len()).map(|i| format!("n{i}")).collect();
    QueryRequest::write(fenced(fence, entries, returns)).with_query_name("neo4j_migrate_nodes")
}

/// The Helix ids a [`create_nodes`] response reports, in request order; `None`
/// where a variable is missing or not one id.
///
/// ```
/// use helix_neo4j_migrate::requests::created_ids;
/// let response = serde_json::json!({"n0": 7, "n1": [8], "n2": "9", "n3": [1, 2]});
/// assert_eq!(created_ids(&response, 5), vec![Some(7), Some(8), Some(9), None, None]);
/// ```
pub fn created_ids(response: &serde_json::Value, count: usize) -> Vec<Option<NodeId>> {
    (0..count)
        .map(|i| {
            let value = &response[format!("n{i}")];
            let one = match value.as_array() {
                Some(items) if items.len() == 1 => &items[0],
                Some(_) => return None,
                None => value,
            };
            one.as_u64().or_else(|| one.as_str()?.parse().ok())
        })
        .collect()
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

/// The typed `for_each_param` field a property value travels in, when that
/// field stores it exactly as its literal would. Arrays, maps, bytes, null and
/// non-finite floats only travel as literals: a parameter array is stored as a
/// generic array, not as `f32_array` and the like. So do `±f32::MAX`, whose
/// shortest JSON form reads back as an f64 just above the f32 range, and
/// datetimes whose RFC 3339 text does not parse back (years outside 0-9999).
fn scalar_param(value: &PropertyValue) -> Option<(QueryParamType, QueryValue)> {
    match value {
        PropertyValue::Bool(v) => Some((QueryParamType::Bool, QueryValue::Bool(*v))),
        PropertyValue::I64(v) => Some((QueryParamType::I64, QueryValue::I64(*v))),
        PropertyValue::F64(v) if v.is_finite() => Some((QueryParamType::F64, QueryValue::F64(*v))),
        PropertyValue::F32(v) if v.is_finite() && v.abs() < f32::MAX => {
            Some((QueryParamType::F32, QueryValue::F32(*v)))
        }
        PropertyValue::String(v) => Some((QueryParamType::String, QueryValue::String(v.clone()))),
        // Typed datetime parameters travel as RFC 3339 text.
        PropertyValue::DateTime(ms) => DateTime::from_millis(*ms)
            .to_rfc3339()
            .and_then(|text| DateTime::parse_rfc3339(&text).ok())
            .filter(|parsed| parsed.millis() == *ms)
            .map(|_| (QueryParamType::DateTime, QueryValue::DateTime(*ms))),
        PropertyValue::Null
        | PropertyValue::F64(_)
        | PropertyValue::F32(_)
        | PropertyValue::Bytes(_)
        | PropertyValue::I64Array(_)
        | PropertyValue::F64Array(_)
        | PropertyValue::F32Array(_)
        | PropertyValue::StringArray(_)
        | PropertyValue::Array(_)
        | PropertyValue::Object(_) => None,
    }
}

/// Create snapshot edges between already-resolved Helix node ids. `guarded`
/// skips each edge whose id already exists, checked in the same transaction.
///
/// Unguarded edges whose properties are all scalars go in one
/// `for_each_param` entry per relationship type and property signature, so
/// Helix plans each group once instead of once per edge; any other edge is a
/// literal entry of its own.
///
/// ```
/// use helix_neo4j_migrate::model::{Endpoint, Properties, RelRecord};
/// use helix_neo4j_migrate::requests::{create_edges, Fence};
/// use helix_ast::prelude::PropertyValue;
/// let rel = |id: &str, w: PropertyValue| RelRecord {
///     element_id: id.into(),
///     rel_type: "KNOWS".into(),
///     start: Endpoint { element_id: "a".into(), labels: vec![] },
///     end: Endpoint { element_id: "b".into(), labels: vec![] },
///     properties: Properties::from([("w".to_string(), w)]),
/// };
/// let (a, b, c) = (
///     rel("r1", PropertyValue::I64(1)),
///     rel("r2", PropertyValue::I64(2)),
///     rel("r3", PropertyValue::F32Array(vec![0.5])),
/// );
/// let fence = Fence { state_key: "neo4j".into(), owner: "me".into() };
/// let edges = [(&a, 1, 2), (&b, 2, 3), (&c, 3, 1)];
/// let body = serde_json::to_value(create_edges(&fence, &edges, false)).unwrap();
/// let entries = body["query"]["write"]["entries"].as_array().unwrap();
/// // The two fence entries, one planned group for the two scalar edges, one
/// // literal for the array edge.
/// assert_eq!(entries.len(), 2 + 2);
/// assert_eq!(body["parameters"]["g0"].as_array().unwrap().len(), 2);
/// ```
pub fn create_edges(
    fence: &Fence,
    edges: &[(&RelRecord, NodeId, NodeId)],
    guarded: bool,
) -> QueryRequest {
    type Signature = (String, Vec<(String, QueryParamType)>);
    let mut groups: Vec<(Signature, Vec<QueryValue>)> = Vec::new();
    // Group index by relationship type and `name:type` field list.
    let mut group_of: BTreeMap<(String, Vec<String>), usize> = BTreeMap::new();
    let mut entries = Vec::new();
    for (i, (rel, from, to)) in edges.iter().enumerate() {
        let props = edge_properties(rel);
        let params: Option<Vec<(String, QueryParamType, QueryValue)>> = match guarded {
            true => None,
            false => props
                .iter()
                .map(|(k, v)| scalar_param(v).map(|(ty, value)| (k.clone(), ty, value)))
                .collect(),
        };
        let Some(params) = params else {
            let create = g()
                .n(NodeRef::id(*from))
                .add_e(rel.rel_type.as_str(), NodeRef::id(*to), props_vec(&props))
                .into_ast();
            match guarded {
                false => entries.push(entry(None, None, create)),
                true => {
                    let existing = format!("e{i}");
                    entries.push(entry(
                        Some(existing.clone()),
                        None,
                        lookup_edge(&rel.rel_type, &rel.element_id).into_ast(),
                    ));
                    entries.push(entry(
                        None,
                        Some(BatchCondition::VarEmpty(existing)),
                        create,
                    ));
                }
            }
            continue;
        };
        let signature: Signature = (
            rel.rel_type.clone(),
            params
                .iter()
                .map(|(k, ty, _)| (k.clone(), ty.clone()))
                .collect(),
        );
        // Ids fit i64: Helix allocates them from zero.
        let row = QueryValue::Object(
            [
                ("f".to_string(), QueryValue::I64(*from as i64)),
                ("t".to_string(), QueryValue::I64(*to as i64)),
            ]
            .into_iter()
            .chain(
                params
                    .into_iter()
                    .enumerate()
                    .map(|(j, (_, _, value))| (format!("p{j}"), value)),
            )
            .collect(),
        );
        let key = (
            signature.0.clone(),
            signature
                .1
                .iter()
                .map(|(k, ty)| format!("{k}:{ty}"))
                .collect(),
        );
        match group_of.get(&key) {
            Some(&index) => groups[index].1.push(row),
            None => {
                group_of.insert(key, groups.len());
                groups.push((signature, vec![row]));
            }
        }
    }
    let mut request_params = Vec::new();
    for (g_index, ((rel_type, fields), rows)) in groups.into_iter().enumerate() {
        let param = format!("g{g_index}");
        let body = WriteBatch {
            entries: vec![entry(
                None,
                None,
                g().n(NodeRef::param("f"))
                    .add_e(
                        rel_type.as_str(),
                        NodeRef::param("t"),
                        fields
                            .iter()
                            .enumerate()
                            .map(|(j, (k, _))| (k.clone(), PropertyInput::param(format!("p{j}"))))
                            .collect(),
                    )
                    .into_ast(),
            )],
            returns: Vec::new(),
        };
        entries.push(BatchEntry::ForEach {
            param: param.clone(),
            body: body.entries,
        });
        let row_type = ObjectFields::new(
            [
                ("f".to_string(), QueryParamType::I64),
                ("t".to_string(), QueryParamType::I64),
            ]
            .into_iter()
            .chain(
                fields
                    .into_iter()
                    .enumerate()
                    .map(|(j, (_, ty))| (format!("p{j}"), ty)),
            ),
        )
        .expect("field names are distinct and non-empty");
        request_params.push((
            param,
            QueryParamType::Array(Box::new(QueryParamType::Record(row_type))),
            QueryValue::Array(rows),
        ));
    }
    request_params.into_iter().fold(
        QueryRequest::write(fenced(fence, entries, Vec::new()))
            .with_query_name("neo4j_migrate_edges"),
        |request, (name, ty, value)| {
            request
                .with_typed_parameter(name, ty, value)
                .expect("rows match the declared row type")
        },
    )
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
pub fn replay(fence: &Fence, steps: &[Step], cursor: Option<&str>) -> QueryRequest {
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
            entries.extend(cursor_entries(&fresh(), &fence.state_key, cursor));
            vec!["cursor".to_string()]
        }
        None => Vec::new(),
    };
    QueryRequest::write(fenced(fence, entries, returns)).with_query_name("neo4j_migrate_cdc")
}

/// Entries that move the stored CDC cursor; the `cursor` variable holds the
/// number of checkpoint nodes updated (1).
fn cursor_entries(var: &str, state_key: &str, cursor: &str) -> [BatchEntry; 2] {
    [
        entry(
            Some(var.to_string()),
            None,
            keyed(STATE_LABEL, state_key).into_ast(),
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
pub fn reject(fence: &Fence, cursor: &str, steps: &str, error: &str) -> QueryRequest {
    let mut entries = vec![entry(
        None,
        None,
        g().add_n(
            REJECTED_LABEL,
            vec![
                ("state_key", PropertyValue::String(fence.state_key.clone())),
                ("cursor", PropertyValue::String(cursor.to_string())),
                ("steps", PropertyValue::String(steps.to_string())),
                ("error", PropertyValue::String(error.to_string())),
            ],
        )
        .into_ast(),
    )];
    entries.extend(cursor_entries("state", &fence.state_key, cursor));
    QueryRequest::write(fenced(fence, entries, vec!["cursor".to_string()]))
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

/// Requeue a blocked unique build at its existing durable position.
pub fn retry_index_operation(operation_id: &str) -> QueryRequest {
    QueryRequest::write(
        write_batch()
            .var_as("op", g().retry_index_operation(operation_id))
            .returning(["op"]),
    )
    .with_query_name("neo4j_migrate_retry_index")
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

/// Read the current build for this exact definition without creating one.
pub fn index_build(spec: IndexSpec) -> QueryRequest {
    QueryRequest::read(
        read_batch()
            .var_as("op", g().get_index_build(spec))
            .returning(["op"]),
    )
    .with_query_name("neo4j_migrate_index_build")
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
                keyed(STATE_LABEL, state_key).value_map(Some(vec!["state", "cdc_cursor"])),
            )
            .returning(["state"]),
    )
    .with_query_name("neo4j_migrate_read_state")
}

/// Create or overwrite the checkpoint document, and the CDC cursor when given
/// (otherwise only replay batches move it).
pub fn write_state(fence: &Fence, state_json: &str, cursor: Option<&str>) -> QueryRequest {
    let json = PropertyValue::String(state_json.to_string());
    let mut create = vec![
        (
            STATE_KEY.to_string(),
            PropertyValue::String(fence.state_key.clone()),
        ),
        ("state".to_string(), json.clone()),
    ];
    let mut update = g().n(NodeRef::var("existing")).set_property("state", json);
    if let Some(cursor) = cursor {
        let cursor = PropertyValue::String(cursor.to_string());
        create.push(("cdc_cursor".to_string(), cursor.clone()));
        update = update.set_property("cdc_cursor", cursor);
    }
    let entries = vec![
        entry(
            Some("existing".to_string()),
            None,
            keyed(STATE_LABEL, &fence.state_key).into_ast(),
        ),
        entry(
            None,
            Some(BatchCondition::VarEmpty("existing".into())),
            g().add_n(STATE_LABEL, create).into_ast(),
        ),
        entry(
            None,
            Some(BatchCondition::VarNotEmpty("existing".into())),
            update.into_ast(),
        ),
    ];
    QueryRequest::write(fenced(fence, entries, Vec::new()))
        .with_query_name("neo4j_migrate_write_state")
}

/// Read the lease. Response: `lease` (the gate node: `owner`) and `heartbeat`
/// (`owner`, `heartbeat_ms`), zero or one row each.
pub fn read_lease(state_key: &str) -> QueryRequest {
    QueryRequest::read(
        read_batch()
            .var_as(
                "lease",
                keyed(LEASE_LABEL, state_key).value_map(Some(vec!["owner"])),
            )
            .var_as(
                "heartbeat",
                keyed(HEARTBEAT_LABEL, state_key).value_map(Some(vec!["owner", "heartbeat_ms"])),
            )
            .returning(["lease", "heartbeat"]),
    )
    .with_query_name("neo4j_migrate_read_lease")
}

/// The heartbeat a lease take expects to replace, as last read.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum Seen {
    /// No lease was ever taken under this key.
    Nothing,
    /// The heartbeat node, with its owner and heartbeat (absent once released).
    Heartbeat {
        owner: Option<String>,
        heartbeat_ms: Option<i64>,
    },
}

/// Take the lease if it is still exactly as `seen` (compare-and-set), in one
/// transaction. Response variable `held`: 1 if `owner` holds the lease
/// afterwards, else 0. Two takers that saw the same value conflict, so at most
/// one wins; a resend after an unknown outcome also reports 1.
pub fn take_lease(state_key: &str, owner: &str, now_ms: i64, seen: &Seen) -> QueryRequest {
    let key = PropertyValue::String(state_key.to_string());
    let owner_value = PropertyValue::String(owner.to_string());
    let now = PropertyValue::I64(now_ms);
    let batch = match seen {
        Seen::Nothing => write_batch()
            .var_as("existing", keyed(HEARTBEAT_LABEL, state_key))
            .var_as_if(
                "created",
                BatchCondition::VarEmpty("existing".into()),
                g().add_n(
                    HEARTBEAT_LABEL,
                    vec![
                        (STATE_KEY, key.clone()),
                        ("owner", owner_value.clone()),
                        ("heartbeat_ms", now),
                    ],
                ),
            )
            .var_as_if(
                "gate",
                BatchCondition::VarEmpty("existing".into()),
                g().add_n(LEASE_LABEL, vec![(STATE_KEY, key), ("owner", owner_value)]),
            ),
        Seen::Heartbeat {
            owner: seen_owner,
            heartbeat_ms,
        } => {
            let same = |property: &str, value: Option<PropertyValue>| match value {
                Some(value) => Predicate::eq(property, value),
                None => Predicate::is_null(property),
            };
            write_batch()
                .var_as(
                    "expected",
                    g().n_with_label_where(
                        HEARTBEAT_LABEL,
                        Predicate::and(vec![
                            Predicate::eq(STATE_KEY, key),
                            same("owner", seen_owner.clone().map(PropertyValue::String)),
                            same("heartbeat_ms", heartbeat_ms.map(PropertyValue::I64)),
                        ]),
                    ),
                )
                .var_as("gate", keyed(LEASE_LABEL, state_key))
                .var_as(
                    "taken",
                    g().n(NodeRef::var("expected"))
                        .set_property("owner", owner_value.clone())
                        .set_property("heartbeat_ms", now),
                )
                .var_as_if(
                    "moved",
                    BatchCondition::VarNotEmpty("expected".into()),
                    g().n(NodeRef::var("gate"))
                        .set_property("owner", owner_value),
                )
        }
    };
    QueryRequest::write(
        batch
            .var_as("held", owned(HEARTBEAT_LABEL, state_key, owner).count())
            .returning(["held"]),
    )
    .with_query_name("neo4j_migrate_take_lease")
}

/// Extend the lease only if `owner` still holds it (`renewed`: 1 or 0).
pub fn renew_lease(state_key: &str, owner: &str, now_ms: i64) -> QueryRequest {
    QueryRequest::write(
        write_batch()
            .var_as("mine", owned(HEARTBEAT_LABEL, state_key, owner))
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

/// Give the lease up if `owner` holds it, so the next run takes it at once.
pub fn release_lease(state_key: &str, owner: &str) -> QueryRequest {
    QueryRequest::write(
        write_batch()
            .var_as(
                "heartbeat",
                owned(HEARTBEAT_LABEL, state_key, owner)
                    .remove_property("owner")
                    .remove_property("heartbeat_ms"),
            )
            .var_as(
                "gate",
                owned(LEASE_LABEL, state_key, owner).remove_property("owner"),
            ),
    )
    .with_query_name("neo4j_migrate_release_lease")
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

    fn fence() -> Fence {
        Fence {
            state_key: "neo4j".into(),
            owner: "me".into(),
        }
    }

    /// Entries every fenced batch starts with.
    const GATE: usize = 2;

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
        let body = json(&create_nodes(&fence(), &policy, &[node()]));
        let add = &body["query"]["write"]["entries"][GATE]["query"]["root"];
        let text = add.to_string();
        assert!(text.contains("\"f32_array\":[0.5,-0.25]"), "{text}");
        assert!(text.contains("\"_neo4j_id\""), "{text}");
        assert!(text.contains("\"Doc\""), "{text}");
    }

    fn rel(id: &str, rel_type: &str, props: Vec<(&str, PropertyValue)>) -> RelRecord {
        RelRecord {
            element_id: id.into(),
            rel_type: rel_type.into(),
            start: Endpoint {
                element_id: "4:db:1".into(),
                labels: vec!["P".into()],
            },
            end: Endpoint {
                element_id: "4:db:2".into(),
                labels: vec!["P".into()],
            },
            properties: props.into_iter().map(|(k, v)| (k.to_string(), v)).collect(),
        }
    }

    #[test]
    fn scalar_edges_group_by_type_and_signature() {
        let rels = [
            rel("r1", "KNOWS", vec![("since", PropertyValue::I64(1))]),
            rel("r2", "KNOWS", vec![("since", PropertyValue::I64(2))]),
            // Same key, other type: its own group.
            rel(
                "r3",
                "KNOWS",
                vec![("since", PropertyValue::String("x".into()))],
            ),
            rel(
                "r4",
                "CITES",
                vec![("at", PropertyValue::DateTime(86_400_000))],
            ),
            rel(
                "r5",
                "CITES",
                vec![("at", PropertyValue::DateTime(86_400_000))],
            ),
            // The last and first instants RFC 3339 text holds, and the largest
            // f32 below the max.
            rel(
                "r6",
                "SPAN",
                vec![("at", PropertyValue::DateTime(253_402_300_799_999))],
            ),
            rel(
                "r7",
                "SPAN",
                vec![("at", PropertyValue::DateTime(-62_167_219_200_000))],
            ),
            rel(
                "r8",
                "F32",
                vec![("f", PropertyValue::F32(f32::MAX.next_down()))],
            ),
        ];
        let edges: Vec<_> = rels
            .iter()
            .enumerate()
            .map(|(i, r)| (r, i as u64, 9))
            .collect();
        let body = json(&create_edges(&fence(), &edges, false));
        let entries = &body["query"]["write"]["entries"].as_array().unwrap()[GATE..];
        assert_eq!(entries.len(), 5, "{body}");
        assert!(
            entries.iter().all(|e| e.get("for_each").is_some()),
            "{body}"
        );
        let g0 = body["parameters"]["g0"].as_array().unwrap();
        assert_eq!(g0.len(), 2);
        assert_eq!(g0[1]["f"], 1);
        assert_eq!(g0[1]["t"], 9);
        // Keys are sorted: `_neo4j_id` before `since`.
        assert_eq!(g0[1]["p0"], "r2");
        assert_eq!(g0[1]["p1"], 2);
        assert_eq!(
            body["parameters"]["g2"][0]["p1"],
            "1970-01-02T00:00:00.000Z"
        );
        let types = body["parameter_types"].to_string();
        assert!(types.contains("date_time"), "{types}");
        let add = entries[0]["for_each"]["body"][0].to_string();
        assert!(
            add.contains("\"KNOWS\"") && add.contains("\"since\""),
            "{add}"
        );
    }

    #[test]
    fn non_scalar_and_guarded_edges_stay_literal() {
        let rels = [
            rel(
                "r1",
                "KNOWS",
                vec![("v", PropertyValue::F32Array(vec![0.5]))],
            ),
            rel("r2", "KNOWS", vec![("w", PropertyValue::F64(f64::NAN))]),
            rel("r3", "KNOWS", vec![("n", PropertyValue::Null)]),
            rel("r4", "KNOWS", vec![("b", PropertyValue::Bytes(vec![1]))]),
            rel(
                "r5",
                "KNOWS",
                vec![("d", PropertyValue::DateTime(i64::MAX))],
            ),
            rel(
                "r6",
                "KNOWS",
                vec![("s", PropertyValue::StringArray(vec![]))],
            ),
            // Years 10000 and -1: their RFC 3339 text does not parse back.
            rel(
                "r8",
                "KNOWS",
                vec![("d", PropertyValue::DateTime(253_402_300_800_000))],
            ),
            rel(
                "r9",
                "KNOWS",
                vec![("d", PropertyValue::DateTime(-62_198_755_200_000))],
            ),
            // Their shortest JSON reads back outside the f32 range.
            rel("r10", "KNOWS", vec![("f", PropertyValue::F32(f32::MAX))]),
            rel("r11", "KNOWS", vec![("f", PropertyValue::F32(f32::MIN))]),
        ];
        let edges: Vec<_> = rels.iter().map(|r| (r, 1, 2)).collect();
        let body = json(&create_edges(&fence(), &edges, false));
        let entries = &body["query"]["write"]["entries"].as_array().unwrap()[GATE..];
        assert_eq!(entries.len(), rels.len());
        assert!(entries.iter().all(|e| e.get("query").is_some()), "{body}");
        assert!(body.get("parameters").is_none());
        assert!(body.to_string().contains("\"f32_array\":[0.5]"));

        let scalar = rel("r7", "KNOWS", vec![("since", PropertyValue::I64(1))]);
        let body = json(&create_edges(&fence(), &[(&scalar, 1, 2)], true));
        let entries = &body["query"]["write"]["entries"].as_array().unwrap()[GATE..];
        // lookup, then the create guarded on it
        assert_eq!(entries.len(), 2);
        assert_eq!(entries[1]["query"]["condition"]["var_empty"], "e0");
    }

    #[test]
    fn replay_ends_with_the_cursor_update() {
        let steps = vec![Step::DropNode {
            label: "Doc".into(),
            element_id: "4:db:1".into(),
        }];
        let body = json(&replay(&fence(), &steps, Some("CURSOR")));
        let entries = body["query"]["write"]["entries"].as_array().unwrap();
        // fence, lookup, guarded drop, state lookup, cursor write
        assert_eq!(entries.len(), GATE + 4);
        assert!(entries[GATE + 3].to_string().contains("CURSOR"));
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
        let body = json(&replay(&fence(), &steps, Some("C")));
        let entries = body["query"]["write"]["entries"].as_array().unwrap();
        let conditions: Vec<_> = entries[GATE..]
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
        let body = json(&replay(&fence(), &steps, Some("C")));
        // fence, lookup, guarded create, state lookup, cursor write
        assert_eq!(
            body["query"]["write"]["entries"].as_array().unwrap().len(),
            GATE + 4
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
        let text = json(&replay(&fence(), &steps, Some("C"))).to_string();
        assert_eq!(text.matches("remove_property").count(), 2, "{text}");
    }

    #[test]
    fn every_data_write_starts_with_the_fence() {
        let policy = LabelPolicy::new(vec![], "Node".into());
        let fence = fence();
        let requests = [
            create_nodes(&fence, &policy, &[node()]),
            create_edges(&fence, &[], true),
            replay(&fence, &[], Some("C")),
            replay(&fence, &[], None),
            reject(&fence, "C", "[]", "e"),
            write_state(&fence, "{}", None),
        ];
        let gate = fence_entries(&fence).map(|e| serde_json::to_value(e).unwrap());
        for request in &requests {
            let body = json(request);
            let entries = body["query"]["write"]["entries"].as_array().unwrap();
            assert_eq!(&entries[..GATE], &gate, "{body}");
        }
    }

    #[test]
    fn the_fence_reads_this_owner_and_fails_only_when_absent() {
        let [lookup, refuse] = fence_entries(&fence()).map(|e| serde_json::to_value(e).unwrap());
        let text = lookup.to_string();
        assert!(
            text.contains(LEASE_LABEL) && text.contains("\"me\""),
            "{text}"
        );
        assert_eq!(lookup["query"]["name"], "fence");
        assert_eq!(refuse["query"]["condition"]["var_empty"], "fence");
        let text = refuse.to_string();
        assert!(text.contains(FENCE_LABEL), "{text}");
    }

    #[test]
    fn lease_takes_compare_the_heartbeat_they_saw() {
        let seen = Seen::Heartbeat {
            owner: Some("old".into()),
            heartbeat_ms: Some(42),
        };
        let text = json(&take_lease("neo4j", "me", 7, &seen)).to_string();
        assert!(text.contains("\"old\"") && text.contains("42"), "{text}");
        let released = Seen::Heartbeat {
            owner: None,
            heartbeat_ms: None,
        };
        let text = json(&take_lease("neo4j", "me", 7, &released)).to_string();
        assert_eq!(text.matches("is_null").count(), 2, "{text}");
        let body = json(&take_lease("neo4j", "me", 7, &Seen::Nothing));
        assert_eq!(body["query"]["write"]["returns"][0], "held");
    }
}
