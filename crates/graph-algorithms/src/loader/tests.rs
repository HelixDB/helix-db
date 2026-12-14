use serde_json::json;

use super::*;
use crate::NodeId;

fn response(nodes: Value, edges: Value) -> Vec<u8> {
    serde_json::to_vec(&json!({ "nodes": nodes, "edges": edges })).expect("fixture JSON")
}

fn response_with_metadata(nodes: Value, edges: Value, metadata: Value) -> Vec<u8> {
    serde_json::to_vec(&json!({
        "nodes": nodes,
        "edges": edges,
        "metadata": metadata,
    }))
    .expect("fixture JSON")
}

fn spec() -> GraphLoadSpec {
    GraphLoadSpec {
        kind: GraphKind::DiGraph,
        node_identity: IdentitySelection::ScalarProperty(
            crate::GraphProperty::new("external_id").unwrap(),
        ),
        edge_key_identity: Some(IdentitySelection::ScalarProperty(
            crate::GraphProperty::new("key").unwrap(),
        )),
        node_limit: None,
        edge_limit: None,
    }
}

#[test]
fn loader_preserves_identity_topology_properties_and_weights() {
    let bytes = response(
        json!([
            { (NODE_ID): "n1", (EXTERNAL_ID): "a", (NODE_LABEL): "File", "name": "A" },
            { (NODE_ID): "n2", (EXTERNAL_ID): "b", (NODE_LABEL): "File", "name": "B" }
        ]),
        json!([{
            (EDGE_ID): "e1", (EDGE_SOURCE): "n1", (EDGE_TARGET): "n2",
            (EDGE_KEY): "imports", (EDGE_LABEL): "DEPENDS_ON", (EDGE_WEIGHT): 2.5,
            "relation": "import"
        }]),
    );
    let graph = graph_from_response(spec(), &bytes).expect("valid graph response");
    assert_eq!(graph.node_count(), 2);
    let edge = graph.edge("e1").expect("edge");
    assert_eq!(
        (&edge.source, &edge.target),
        (&NodeId::from("a"), &NodeId::from("b"))
    );
    assert_eq!(edge.weight, Some(2.5));
}

#[test]
fn loader_rejects_duplicate_external_identity_and_missing_endpoint() {
    let duplicate = response(
        json!([
            { (NODE_ID): "n1", (EXTERNAL_ID): "same", (NODE_LABEL): null },
            { (NODE_ID): "n2", (EXTERNAL_ID): "same", (NODE_LABEL): null }
        ]),
        json!([]),
    );
    assert!(matches!(
        graph_from_response(spec(), &duplicate),
        Err(GraphLoadError::DuplicateExternalIdentity(id)) if id == "same"
    ));

    let outside = response(
        json!([{ (NODE_ID): "n1", (EXTERNAL_ID): "a", (NODE_LABEL): null }]),
        json!([{
            (EDGE_ID): "e1", (EDGE_SOURCE): "n1", (EDGE_TARGET): "missing",
            (EDGE_LABEL): null
        }]),
    );
    assert!(matches!(
        graph_from_response(spec(), &outside),
        Err(GraphLoadError::InvalidRow { kind: "edge", .. })
    ));
}

#[test]
fn loader_rejects_malformed_rows_invalid_weights_and_truncation() {
    assert!(matches!(
        graph_from_response(spec(), b"[]"),
        Err(GraphLoadError::InvalidResponse(_))
    ));
    let bad_weight = response(
        json!([{ (NODE_ID): "n1", (EXTERNAL_ID): "a", (NODE_LABEL): null }]),
        json!([{
            (EDGE_ID): "e1", (EDGE_SOURCE): "n1", (EDGE_TARGET): "n1",
            (EDGE_LABEL): null, (EDGE_WEIGHT): "heavy"
        }]),
    );
    assert!(matches!(
        graph_from_response(spec(), &bad_weight),
        Err(GraphLoadError::InvalidRow { kind: "edge", .. })
    ));

    let nodes = response(
        json!([
            { (NODE_ID): "n1", (EXTERNAL_ID): "a", (NODE_LABEL): null },
            { (NODE_ID): "n2", (EXTERNAL_ID): "b", (NODE_LABEL): null }
        ]),
        json!([]),
    );
    assert!(matches!(
        graph_from_response(
            GraphLoadSpec {
                node_limit: Some(1),
                ..spec()
            },
            &nodes
        ),
        Err(GraphLoadError::IncompleteSelection {
            kind: "node",
            limit: 1
        })
    ));

    let edges = response(
        json!([{ (NODE_ID): 1, (EXTERNAL_ID): 10, (NODE_LABEL): null }]),
        json!([{
            (EDGE_ID): 2, (EDGE_SOURCE): 1, (EDGE_TARGET): 1,
            (EDGE_LABEL): null
        }]),
    );
    let graph = graph_from_response(spec(), &edges).expect("numeric identities are scalar");
    assert!(graph.contains_node(10_i64));
    assert!(matches!(
        graph_from_response(
            GraphLoadSpec {
                edge_limit: Some(0),
                ..spec()
            },
            &edges
        ),
        Err(GraphLoadError::IncompleteSelection {
            kind: "edge",
            limit: 0
        })
    ));
}

#[test]
fn loader_rejects_duplicate_internal_ids_missing_sources_and_invalid_optional_fields() {
    let duplicate = response(
        json!([
            { (NODE_ID): "n1", (EXTERNAL_ID): "a", (NODE_LABEL): null },
            { (NODE_ID): "n1", (EXTERNAL_ID): "b", (NODE_LABEL): null }
        ]),
        json!([]),
    );
    assert!(matches!(
        graph_from_response(spec(), &duplicate),
        Err(GraphLoadError::InvalidRow { kind: "node", .. })
    ));
    let missing_source = response(
        json!([{ (NODE_ID): "n1", (EXTERNAL_ID): "a", (NODE_LABEL): null }]),
        json!([{
            (EDGE_ID): "e", (EDGE_SOURCE): "missing", (EDGE_TARGET): "n1",
            (EDGE_LABEL): null
        }]),
    );
    assert!(matches!(
        graph_from_response(spec(), &missing_source),
        Err(GraphLoadError::InvalidRow { kind: "edge", .. })
    ));
    let invalid_key = response(
        json!([{ (NODE_ID): "n1", (EXTERNAL_ID): "a", (NODE_LABEL): null }]),
        json!([{
            (EDGE_ID): "e", (EDGE_SOURCE): "n1", (EDGE_TARGET): "n1",
            (EDGE_KEY): {}, (EDGE_LABEL): 1
        }]),
    );
    assert!(matches!(
        graph_from_response(spec(), &invalid_key),
        Err(GraphLoadError::InvalidRow { kind: "edge", .. })
    ));
}

#[test]
fn scalar_and_tagged_identities_preserve_types_without_collisions() {
    let scalar = response(
        json!([
            { (NODE_ID): "n1", (EXTERNAL_ID): 1, (NODE_LABEL): null },
            { (NODE_ID): "n2", (EXTERNAL_ID): "1", (NODE_LABEL): null }
        ]),
        json!([]),
    );
    let graph = graph_from_response(spec(), &scalar).unwrap();
    assert!(graph.contains_node(1_i64));
    assert!(graph.contains_node("1"));

    let tuple = ExternalId::tuple(vec![ExternalId::from(1_i64), ExternalId::from("1")]).unwrap();
    let bytes = ExternalId::Bytes(vec![0, 255]);
    let tagged = response(
        json!([
            {
                (NODE_ID): "n1",
                (EXTERNAL_ID): serde_json::to_value(&tuple).unwrap(),
                (NODE_LABEL): null
            },
            {
                (NODE_ID): "n2",
                (EXTERNAL_ID): serde_json::to_value(&bytes).unwrap(),
                (NODE_LABEL): null
            }
        ]),
        json!([]),
    );
    let graph = graph_from_response(
        GraphLoadSpec {
            node_identity: IdentitySelection::TaggedProperty(
                crate::GraphProperty::new("external_id").unwrap(),
            ),
            edge_key_identity: None,
            ..spec()
        },
        &tagged,
    )
    .unwrap();
    assert!(graph.contains_node(tuple));
    assert!(graph.contains_node(bytes));
}

#[test]
fn internal_identity_and_no_edge_key_selection_are_explicit() {
    let bytes = response(
        json!([
            { (NODE_ID): "n1", (EXTERNAL_ID): "n1", (NODE_LABEL): null },
            { (NODE_ID): "n2", (EXTERNAL_ID): "n2", (NODE_LABEL): null }
        ]),
        json!([{
            (EDGE_ID): "e1", (EDGE_SOURCE): "n1", (EDGE_TARGET): "n2",
            (EDGE_KEY): {"ignored": true}, (EDGE_LABEL): null, (EDGE_WEIGHT): null
        }]),
    );
    let graph = graph_from_response(
        GraphLoadSpec {
            node_identity: IdentitySelection::InternalId,
            edge_key_identity: None,
            ..spec()
        },
        &bytes,
    )
    .unwrap();
    assert!(graph.contains_node("n1"));
    assert_eq!(graph.edge("e1").unwrap().graphify_key, None);
    assert!(!graph.edge("e1").unwrap().attributes.contains_key(EDGE_KEY));

    let invalid_label = response(
        json!([{ (NODE_ID): "n1", (EXTERNAL_ID): "n1", (NODE_LABEL): null }]),
        json!([{
            (EDGE_ID): "e1", (EDGE_SOURCE): "n1", (EDGE_TARGET): "n1",
            (EDGE_LABEL): 1
        }]),
    );
    assert!(matches!(
        graph_from_response(spec(), &invalid_label),
        Err(GraphLoadError::InvalidRow { kind: "edge", .. })
    ));
}

#[test]
fn declared_kind_controls_parallel_edges_even_for_small_graphs() {
    let parallel = response(
        json!([
            { (NODE_ID): "n1", (EXTERNAL_ID): "a", (NODE_LABEL): null },
            { (NODE_ID): "n2", (EXTERNAL_ID): "b", (NODE_LABEL): null }
        ]),
        json!([
            {
                (EDGE_ID): "e1", (EDGE_SOURCE): "n1", (EDGE_TARGET): "n2",
                (EDGE_LABEL): null
            },
            {
                (EDGE_ID): "e2", (EDGE_SOURCE): "n1", (EDGE_TARGET): "n2",
                (EDGE_LABEL): null
            }
        ]),
    );
    assert!(matches!(
        graph_from_response(spec(), &parallel),
        Err(GraphLoadError::Graph(GraphError::ParallelEdge { .. }))
    ));
    let multigraph = graph_from_response(
        GraphLoadSpec {
            kind: GraphKind::MultiDiGraph,
            ..spec()
        },
        &parallel,
    )
    .unwrap();
    assert!(multigraph.is_multigraph());

    let empty = graph_from_response(
        GraphLoadSpec {
            kind: GraphKind::MultiGraph,
            ..spec()
        },
        &response(json!([]), json!([])),
    )
    .unwrap();
    assert!(empty.is_multigraph());
}

#[test]
fn metadata_loads_once_and_rejects_multiple_or_reserved_rows() {
    let graph = graph_from_response(
        spec(),
        &response_with_metadata(json!([]), json!([]), json!([{"name": "demo"}])),
    )
    .unwrap();
    assert_eq!(graph.attributes()["name"], json!("demo"));

    assert!(matches!(
        graph_from_response(
            spec(),
            &response_with_metadata(
                json!([]),
                json!([]),
                json!([{"name": "one"}, {"name": "two"}])
            )
        ),
        Err(GraphLoadError::MultipleGraphMetadataRows { count: 2 })
    ));
    assert!(matches!(
        graph_from_response(
            spec(),
            &response_with_metadata(json!([]), json!([]), json!([{(NODE_ID): "private"}]))
        ),
        Err(GraphLoadError::InvalidRow {
            kind: "metadata",
            ..
        })
    ));
}
