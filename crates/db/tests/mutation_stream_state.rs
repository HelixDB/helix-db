//! The stream state the DSL declares after a mutation must match the rows the engine returns.
//!
//! Every traversal here continues past the mutation with a step that exists only on the
//! declared state, so it compiles only while the DSL declares that state and returns the
//! asserted rows only while the engine produces it.
use db::{HelixDB, HelixDbSource};
use helix_ast::{batch, graph, query, traversal, value};

/// Opens a fresh in-memory database holding three `Item` nodes and returns their IDs in
/// `a`, `b`, `c` order.
async fn seed(name: &str) -> (HelixDB, [u64; 3]) {
    let db = HelixDB::open(HelixDbSource::InMemory {
        database: name.into(),
    })
    .await
    .unwrap();
    let created = db
        .query(query::QueryRequest::write(
            batch::write_batch()
                .var_as(
                    "a",
                    traversal::g()
                        .add_n("Item", vec![("key", value::PropertyInput::from("a"))])
                        .id(),
                )
                .var_as(
                    "b",
                    traversal::g()
                        .add_n("Item", vec![("key", value::PropertyInput::from("b"))])
                        .id(),
                )
                .var_as(
                    "c",
                    traversal::g()
                        .add_n("Item", vec![("key", value::PropertyInput::from("c"))])
                        .id(),
                )
                .returning(["a", "b", "c"]),
        ))
        .await
        .unwrap();
    let ids = ["a", "b", "c"].map(|key| {
        let [id]: [u64; 1] = serde_json::from_value(created[key].clone()).unwrap();
        id
    });
    (db, ids)
}

#[tokio::test]
async fn add_e_returns_the_new_edges() {
    let (db, [a, b, c]) = seed("mutation-stream-add-e").await;
    let add = |label: &str| {
        traversal::g().n(a).add_e(
            label,
            graph::NodeRef::Ids(vec![b, c]),
            vec![("rank", value::PropertyInput::from(1_i64))],
        )
    };
    let result = db
        .query(query::QueryRequest::write(
            batch::write_batch()
                .var_as("count", add("COUNTED").count())
                .var_as("ids", add("IDENTIFIED").id())
                .var_as("stored_ids", traversal::g().e_with_label("IDENTIFIED").id())
                .var_as("targets", add("TARGETS").out_n().id())
                .var_as("sources", add("SOURCES").in_n().id())
                .var_as(
                    "ranks",
                    add("RANKED").edge_has("rank", 1_i64).values(vec!["rank"]),
                )
                .returning(["count", "ids", "stored_ids", "targets", "sources", "ranks"]),
        ))
        .await
        .unwrap();

    assert_eq!(result["count"], serde_json::json!(2));
    let ids: Vec<u64> = serde_json::from_value(result["ids"].clone()).unwrap();
    let stored_ids: Vec<u64> = serde_json::from_value(result["stored_ids"].clone()).unwrap();
    assert_eq!(ids.len(), 2);
    assert_eq!(ids, stored_ids);
    assert_eq!(result["targets"], serde_json::json!([b, c]));
    assert_eq!(result["sources"], serde_json::json!([a, a]));
    assert_eq!(
        result["ranks"],
        serde_json::json!([{"rank": 1}, {"rank": 1}])
    );
    db.close().await.unwrap();
}

#[tokio::test]
async fn property_mutations_return_their_input_rows() {
    let (db, [a, b, c]) = seed("mutation-stream-properties").await;
    let result = db
        .query(query::QueryRequest::write(
            batch::write_batch()
                .var_as(
                    "set_on_new_edge",
                    traversal::g()
                        .n(a)
                        .add_e(
                            "LINK",
                            graph::NodeRef::Ids(vec![b, c]),
                            Vec::<(&str, value::PropertyInput)>::new(),
                        )
                        .set_property("rank", 7_i64)
                        .out_n()
                        .id(),
                )
                .var_as(
                    "edge_ranks",
                    traversal::g().e_with_label("LINK").values(vec!["rank"]),
                )
                .var_as(
                    "nodes_with_rank",
                    traversal::g().n_with_label("Item").has_key("rank").count(),
                )
                .var_as(
                    "removed_on_edge",
                    traversal::g()
                        .e_with_label("LINK")
                        .remove_property("rank")
                        .in_n()
                        .id(),
                )
                .var_as(
                    "edges_with_rank",
                    traversal::g().e_with_label("LINK").has_key("rank").count(),
                )
                .var_as(
                    "set_on_node",
                    traversal::g()
                        .n(a)
                        .set_property("seen", true)
                        .out(Some("LINK"))
                        .id(),
                )
                .var_as(
                    "removed_on_node",
                    traversal::g()
                        .n(a)
                        .remove_property("seen")
                        .out(Some("LINK"))
                        .id(),
                )
                .returning([
                    "set_on_new_edge",
                    "edge_ranks",
                    "nodes_with_rank",
                    "removed_on_edge",
                    "edges_with_rank",
                    "set_on_node",
                    "removed_on_node",
                ]),
        ))
        .await
        .unwrap();

    assert_eq!(
        result,
        serde_json::json!({
            "set_on_new_edge": [b, c],
            "edge_ranks": [{"rank": 7}, {"rank": 7}],
            "nodes_with_rank": 0,
            "removed_on_edge": [a, a],
            "edges_with_rank": 0,
            "set_on_node": [b, c],
            "removed_on_node": [b, c],
        })
    );
    db.close().await.unwrap();
}
