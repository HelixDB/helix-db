//! Differential regression comparing unindexed and indexed stable-key lookups
//! (`has("namespace", ...).has("stableKey", ...)` and `is_in` / `is_in_param`)
//! across present/absent keys, duplicate keys, multiple namespaces, mutations,
//! and `explain_query` access/residual diagnostics.

use std::time::Duration;

use db::{HelixDB, HelixDbSource};
use helix_ast::error_code::QueryErrorCode;
use helix_ast::expr::Predicate;
use helix_ast::graph::NodeRef;
use helix_ast::index::IndexSpec;
use helix_ast::projection::PropertyProjection;
use helix_ast::query::{QueryRequest, QueryValue};
use helix_ast::value::{PropertyInput, PropertyValue};
use helix_ast::{batch, traversal};
use helix_planner::catalog::ElementKind;
use helix_planner::diagnostics::{AccessStrategy, SelectedIndex};
use helix_planner::ir::NonEmptyString;
use serde_json::{json, Value};

const EDGE_LABEL: &str = "REL";
const NODE_LABEL: &str = "Entity";
const NAMESPACE_PROP: &str = "namespace";
const STABLE_KEY_PROP: &str = "stableKey";

fn row_projections() -> Vec<PropertyProjection> {
    vec![
        PropertyProjection::new("namespace"),
        PropertyProjection::new("stableKey"),
        PropertyProjection::new("tag"),
    ]
}

fn non_empty(value: &str) -> NonEmptyString {
    NonEmptyString::new(value).expect("non-empty identifier")
}

async fn open_memory(name: &str) -> HelixDB {
    HelixDB::open(HelixDbSource::InMemory {
        database: name.to_owned(),
    })
    .await
    .expect("in-memory database opens")
}

async fn create_index_and_wait(db: &HelixDB, spec: IndexSpec) {
    let receipt = db
        .query(QueryRequest::write(
            batch::write_batch()
                .var_as("op", traversal::g().create_index_if_not_exists(spec))
                .returning(["op"]),
        ))
        .await
        .expect("index DDL succeeds");
    let operation_id = receipt["op"]["operation_id"]
        .as_str()
        .expect("operation id present")
        .to_owned();
    tokio::time::timeout(Duration::from_secs(60), async {
        loop {
            let status = db
                .query(QueryRequest::read(
                    batch::read_batch()
                        .var_as("status", traversal::g().get_index_operation(&operation_id))
                        .returning(["status"]),
                ))
                .await
                .expect("index operation query succeeds");
            match status["status"]["status"].as_str() {
                Some("succeeded") => break,
                Some("queued" | "running") => tokio::time::sleep(Duration::from_millis(5)).await,
                other => panic!("index operation reached unexpected state: {other:?}"),
            }
        }
    })
    .await
    .expect("index becomes active");
}

async fn add_endpoint_pair(db: &HelixDB) -> (u64, u64) {
    let created = db
        .query(QueryRequest::write(
            batch::write_batch()
                .var_as(
                    "src",
                    traversal::g()
                        .add_n("Endpoint", Vec::<(&str, PropertyInput)>::new())
                        .id(),
                )
                .var_as(
                    "dst",
                    traversal::g()
                        .add_n("Endpoint", Vec::<(&str, PropertyInput)>::new())
                        .id(),
                )
                .returning(["src", "dst"]),
        ))
        .await
        .expect("endpoints created");
    (
        created["src"][0].as_u64().expect("src id"),
        created["dst"][0].as_u64().expect("dst id"),
    )
}

async fn insert_rel_edge(
    db: &HelixDB,
    src: u64,
    dst: u64,
    namespace: &str,
    stable_key: &str,
    tag: &str,
) -> u64 {
    let inserted = db
        .query(QueryRequest::write(
            batch::write_batch()
                .var_as(
                    "e",
                    traversal::g()
                        .n(NodeRef::id(src))
                        .add_e(
                            EDGE_LABEL,
                            NodeRef::id(dst),
                            vec![
                                (NAMESPACE_PROP, PropertyInput::from(namespace)),
                                (STABLE_KEY_PROP, PropertyInput::from(stable_key)),
                                ("tag", PropertyInput::from(tag)),
                            ],
                        )
                        .id(),
                )
                .returning(["e"]),
        ))
        .await
        .expect("edge inserted");
    inserted["e"][0].as_u64().expect("edge id")
}

async fn insert_entity_node(db: &HelixDB, namespace: &str, stable_key: &str, tag: &str) -> u64 {
    let inserted = db
        .query(QueryRequest::write(
            batch::write_batch()
                .var_as(
                    "n",
                    traversal::g()
                        .add_n(
                            NODE_LABEL,
                            vec![
                                (NAMESPACE_PROP, PropertyInput::from(namespace)),
                                (STABLE_KEY_PROP, PropertyInput::from(stable_key)),
                                ("tag", PropertyInput::from(tag)),
                            ],
                        )
                        .id(),
                )
                .returning(["n"]),
        ))
        .await
        .expect("node inserted");
    inserted["n"][0].as_u64().expect("node id")
}

fn edge_point_request(namespace: &str, stable_key: &str) -> QueryRequest {
    QueryRequest::read(
        batch::read_batch()
            .var_as(
                "rows",
                traversal::g()
                    .e_with_label(EDGE_LABEL)
                    .has(NAMESPACE_PROP, namespace)
                    .has(STABLE_KEY_PROP, stable_key)
                    .project(row_projections()),
            )
            .var_as(
                "count",
                traversal::g()
                    .e_with_label(EDGE_LABEL)
                    .has(NAMESPACE_PROP, namespace)
                    .has(STABLE_KEY_PROP, stable_key)
                    .count(),
            )
            .returning(["rows", "count"]),
    )
}

fn edge_is_in_request(namespace: &str, keys: &[&str]) -> QueryRequest {
    let values: Vec<PropertyValue> = keys.iter().map(|key| PropertyValue::from(*key)).collect();
    QueryRequest::read(
        batch::read_batch()
            .var_as(
                "rows",
                traversal::g()
                    .e_with_label(EDGE_LABEL)
                    .has(NAMESPACE_PROP, namespace)
                    .where_(Predicate::is_in(STABLE_KEY_PROP, values.clone()))
                    .project(row_projections()),
            )
            .var_as(
                "count",
                traversal::g()
                    .e_with_label(EDGE_LABEL)
                    .has(NAMESPACE_PROP, namespace)
                    .where_(Predicate::is_in(STABLE_KEY_PROP, values))
                    .count(),
            )
            .returning(["rows", "count"]),
    )
}

fn edge_is_in_param_request(namespace: &str, keys: &[&str]) -> QueryRequest {
    QueryRequest::read(
        batch::read_batch()
            .var_as(
                "rows",
                traversal::g()
                    .e_with_label(EDGE_LABEL)
                    .has(NAMESPACE_PROP, namespace)
                    .where_(Predicate::is_in_param(STABLE_KEY_PROP, "keys"))
                    .project(row_projections()),
            )
            .var_as(
                "count",
                traversal::g()
                    .e_with_label(EDGE_LABEL)
                    .has(NAMESPACE_PROP, namespace)
                    .where_(Predicate::is_in_param(STABLE_KEY_PROP, "keys"))
                    .count(),
            )
            .returning(["rows", "count"]),
    )
    .with_parameter_value(
        "keys",
        QueryValue::Array(
            keys.iter()
                .map(|key| QueryValue::String((*key).to_owned()))
                .collect(),
        ),
    )
}

fn node_point_request(namespace: &str, stable_key: &str) -> QueryRequest {
    QueryRequest::read(
        batch::read_batch()
            .var_as(
                "rows",
                traversal::g()
                    .n_with_label(NODE_LABEL)
                    .has(NAMESPACE_PROP, namespace)
                    .has(STABLE_KEY_PROP, stable_key)
                    .project(row_projections()),
            )
            .var_as(
                "count",
                traversal::g()
                    .n_with_label(NODE_LABEL)
                    .has(NAMESPACE_PROP, namespace)
                    .has(STABLE_KEY_PROP, stable_key)
                    .count(),
            )
            .returning(["rows", "count"]),
    )
}

fn node_is_in_param_request(namespace: &str, keys: &[&str]) -> QueryRequest {
    QueryRequest::read(
        batch::read_batch()
            .var_as(
                "rows",
                traversal::g()
                    .n_with_label(NODE_LABEL)
                    .has(NAMESPACE_PROP, namespace)
                    .where_(Predicate::is_in_param(STABLE_KEY_PROP, "keys"))
                    .project(row_projections()),
            )
            .var_as(
                "count",
                traversal::g()
                    .n_with_label(NODE_LABEL)
                    .has(NAMESPACE_PROP, namespace)
                    .where_(Predicate::is_in_param(STABLE_KEY_PROP, "keys"))
                    .count(),
            )
            .returning(["rows", "count"]),
    )
    .with_parameter_value(
        "keys",
        QueryValue::Array(
            keys.iter()
                .map(|key| QueryValue::String((*key).to_owned()))
                .collect(),
        ),
    )
}

fn sorted_row_multiset(response: &Value) -> (Vec<(String, String, String)>, u64) {
    let mut rows: Vec<(String, String, String)> = response["rows"]
        .as_array()
        .expect("rows array")
        .iter()
        .map(|row| {
            (
                row["namespace"].as_str().expect("namespace").to_owned(),
                row["stableKey"].as_str().expect("stableKey").to_owned(),
                row["tag"].as_str().expect("tag").to_owned(),
            )
        })
        .collect();
    rows.sort();
    let count = response["count"].as_u64().expect("count u64");
    assert_eq!(rows.len() as u64, count, "row multiset matches count");
    (rows, count)
}

async fn assert_same_multiset(
    unindexed: &HelixDB,
    indexed: &HelixDB,
    request: QueryRequest,
    expected_namespace: &str,
) -> Vec<(String, String, String)> {
    let left = unindexed
        .query(request.clone())
        .await
        .expect("unindexed query succeeds");
    let right = indexed
        .query(request)
        .await
        .expect("indexed query succeeds");
    let (left_rows, left_count) = sorted_row_multiset(&left);
    let (right_rows, right_count) = sorted_row_multiset(&right);
    assert_eq!(left_rows, right_rows, "indexed multiset must match scan");
    assert_eq!(left_count, right_count, "indexed count must match scan");
    for (namespace, _, _) in &right_rows {
        assert_eq!(
            namespace, expected_namespace,
            "namespace isolation must hold"
        );
    }
    right_rows
}

#[tokio::test]
async fn non_unique_edge_index_matches_unindexed_scan_and_reports_diagnostics() {
    let unindexed = open_memory("stable-key-edge-unindexed").await;
    let indexed = open_memory("stable-key-edge-indexed").await;

    let (u_src, u_dst) = add_endpoint_pair(&unindexed).await;
    let (i_src, i_dst) = add_endpoint_pair(&indexed).await;

    let seed = [
        ("ns-alpha", "k-single", "alpha-single"),
        ("ns-alpha", "k-dup", "alpha-dup-1"),
        ("ns-alpha", "k-dup", "alpha-dup-2"),
        ("ns-alpha", "k-shared", "alpha-shared"),
        ("ns-beta", "k-shared", "beta-shared"),
        ("ns-beta", "k-beta-only", "beta-only"),
        ("ns-gamma", "k-gamma-only", "gamma-only"),
    ];
    let mut unindexed_ids = Vec::new();
    let mut indexed_ids = Vec::new();
    for (ns, key, tag) in seed {
        unindexed_ids.push(insert_rel_edge(&unindexed, u_src, u_dst, ns, key, tag).await);
        indexed_ids.push(insert_rel_edge(&indexed, i_src, i_dst, ns, key, tag).await);
    }

    create_index_and_wait(
        &indexed,
        IndexSpec::edge_equality(EDGE_LABEL, STABLE_KEY_PROP),
    )
    .await;

    let unindexed_plan = unindexed
        .explain_query(edge_point_request("ns-alpha", "k-single"))
        .await
        .expect("unindexed explain succeeds");
    assert_eq!(unindexed_plan.accesses.len(), 2);
    for access in &unindexed_plan.accesses {
        assert_eq!(access.element, ElementKind::Edge);
        assert_eq!(access.label.as_deref(), Some(EDGE_LABEL));
        assert_eq!(access.strategy, AccessStrategy::LabelScan);
        assert!(access.indexes.is_empty());
        assert_eq!(
            access.residual_predicates,
            vec!["namespace = ?".to_owned(), "stableKey = ?".to_owned()]
        );
    }

    let indexed_point_plan = indexed
        .explain_query(edge_point_request("ns-alpha", "k-single"))
        .await
        .expect("indexed point explain succeeds");
    assert_eq!(indexed_point_plan.accesses.len(), 2);
    for access in &indexed_point_plan.accesses {
        assert_eq!(access.element, ElementKind::Edge);
        assert_eq!(access.label.as_deref(), Some(EDGE_LABEL));
        assert_eq!(access.strategy, AccessStrategy::EqualityIndex);
        assert_eq!(
            access.indexes,
            vec![SelectedIndex::Equality {
                property: non_empty(STABLE_KEY_PROP),
                unique: false,
            }]
        );
        assert_eq!(access.residual_predicates, vec!["namespace = ?".to_owned()]);
    }

    for plan in [
        indexed
            .explain_query(edge_is_in_request("ns-alpha", &["k-single", "k-dup"]))
            .await
            .expect("is_in explain succeeds"),
        indexed
            .explain_query(edge_is_in_param_request("ns-alpha", &["k-single", "k-dup"]))
            .await
            .expect("is_in_param explain succeeds"),
    ] {
        assert_eq!(plan.accesses.len(), 2);
        for access in &plan.accesses {
            assert_eq!(access.strategy, AccessStrategy::EqualityIndex);
            assert_eq!(
                access.indexes,
                vec![SelectedIndex::Equality {
                    property: non_empty(STABLE_KEY_PROP),
                    unique: false,
                }]
            );
            assert_eq!(access.residual_predicates, vec!["namespace = ?".to_owned()]);
        }
    }

    assert_eq!(
        assert_same_multiset(
            &unindexed,
            &indexed,
            edge_point_request("ns-alpha", "k-single"),
            "ns-alpha"
        )
        .await,
        vec![(
            "ns-alpha".to_owned(),
            "k-single".to_owned(),
            "alpha-single".to_owned()
        )]
    );
    assert!(assert_same_multiset(
        &unindexed,
        &indexed,
        edge_point_request("ns-alpha", "k-absent"),
        "ns-alpha"
    )
    .await
    .is_empty());
    assert!(assert_same_multiset(
        &unindexed,
        &indexed,
        edge_point_request("ns-alpha", "k-beta-only"),
        "ns-alpha"
    )
    .await
    .is_empty());
    assert_eq!(
        assert_same_multiset(
            &unindexed,
            &indexed,
            edge_point_request("ns-alpha", "k-dup"),
            "ns-alpha"
        )
        .await,
        vec![
            (
                "ns-alpha".to_owned(),
                "k-dup".to_owned(),
                "alpha-dup-1".to_owned()
            ),
            (
                "ns-alpha".to_owned(),
                "k-dup".to_owned(),
                "alpha-dup-2".to_owned()
            ),
        ]
    );
    assert_eq!(
        assert_same_multiset(
            &unindexed,
            &indexed,
            edge_point_request("ns-alpha", "k-shared"),
            "ns-alpha"
        )
        .await,
        vec![(
            "ns-alpha".to_owned(),
            "k-shared".to_owned(),
            "alpha-shared".to_owned()
        )]
    );
    assert_eq!(
        assert_same_multiset(
            &unindexed,
            &indexed,
            edge_point_request("ns-beta", "k-shared"),
            "ns-beta"
        )
        .await,
        vec![(
            "ns-beta".to_owned(),
            "k-shared".to_owned(),
            "beta-shared".to_owned()
        )]
    );

    let membership_cases: &[(&str, &[&str])] = &[
        ("ns-alpha", &[]),
        ("ns-alpha", &["k-absent"]),
        (
            "ns-alpha",
            &[
                "k-single",
                "k-dup",
                "k-dup",
                "k-shared",
                "k-beta-only",
                "k-absent",
            ],
        ),
        ("ns-beta", &["k-shared", "k-beta-only", "k-gamma-only"]),
        ("ns-gamma", &["k-shared", "k-gamma-only"]),
    ];
    for &(ns, keys) in membership_cases {
        assert_same_multiset(&unindexed, &indexed, edge_is_in_request(ns, keys), ns).await;
        assert_same_multiset(&unindexed, &indexed, edge_is_in_param_request(ns, keys), ns).await;
    }

    insert_rel_edge(
        &unindexed,
        u_src,
        u_dst,
        "ns-alpha",
        "k-added",
        "alpha-added",
    )
    .await;
    insert_rel_edge(&indexed, i_src, i_dst, "ns-alpha", "k-added", "alpha-added").await;

    for (db, edge_id) in [(&unindexed, unindexed_ids[0]), (&indexed, indexed_ids[0])] {
        db.query(QueryRequest::write(
            batch::write_batch()
                .var_as(
                    "updated",
                    traversal::g()
                        .e(helix_ast::graph::EdgeRef::id(edge_id))
                        .set_property(STABLE_KEY_PROP, "k-moved"),
                )
                .returning(["updated"]),
        ))
        .await
        .expect("edge update succeeds");
    }
    for (db, edge_id) in [(&unindexed, unindexed_ids[1]), (&indexed, indexed_ids[1])] {
        db.query(QueryRequest::write(
            batch::write_batch()
                .var_as(
                    "dropped",
                    traversal::g()
                        .e(helix_ast::graph::EdgeRef::id(edge_id))
                        .drop(),
                )
                .returning(["dropped"]),
        ))
        .await
        .expect("edge delete succeeds");
    }

    for (ns, key) in [
        ("ns-alpha", "k-single"),
        ("ns-alpha", "k-moved"),
        ("ns-alpha", "k-dup"),
        ("ns-alpha", "k-added"),
    ] {
        assert_same_multiset(&unindexed, &indexed, edge_point_request(ns, key), ns).await;
    }
    assert_same_multiset(
        &unindexed,
        &indexed,
        edge_is_in_param_request("ns-alpha", &["k-single", "k-moved", "k-dup", "k-added"]),
        "ns-alpha",
    )
    .await;

    unindexed.close().await.unwrap();
    indexed.close().await.unwrap();
}

#[tokio::test]
async fn non_unique_node_index_matches_unindexed_scan_and_reports_diagnostics() {
    let unindexed = open_memory("stable-key-node-unindexed").await;
    let indexed = open_memory("stable-key-node-indexed").await;

    let seed = [
        ("ns-a", "node-1", "a-1"),
        ("ns-a", "node-dup", "a-dup-1"),
        ("ns-a", "node-dup", "a-dup-2"),
        ("ns-b", "node-1", "b-1"),
        ("ns-b", "node-b-only", "b-only"),
    ];
    for (ns, key, tag) in seed {
        insert_entity_node(&unindexed, ns, key, tag).await;
        insert_entity_node(&indexed, ns, key, tag).await;
    }

    create_index_and_wait(
        &indexed,
        IndexSpec::node_equality(NODE_LABEL, STABLE_KEY_PROP),
    )
    .await;

    let plan = indexed
        .explain_query(node_is_in_param_request("ns-a", &["node-1", "node-dup"]))
        .await
        .expect("node explain succeeds");
    assert_eq!(plan.accesses.len(), 2);
    for access in &plan.accesses {
        assert_eq!(access.element, ElementKind::Node);
        assert_eq!(access.label.as_deref(), Some(NODE_LABEL));
        assert_eq!(access.strategy, AccessStrategy::EqualityIndex);
        assert_eq!(
            access.indexes,
            vec![SelectedIndex::Equality {
                property: non_empty(STABLE_KEY_PROP),
                unique: false,
            }]
        );
        assert_eq!(access.residual_predicates, vec!["namespace = ?".to_owned()]);
    }

    assert_same_multiset(
        &unindexed,
        &indexed,
        node_point_request("ns-a", "node-1"),
        "ns-a",
    )
    .await;
    assert_same_multiset(
        &unindexed,
        &indexed,
        node_point_request("ns-a", "node-dup"),
        "ns-a",
    )
    .await;
    assert_same_multiset(
        &unindexed,
        &indexed,
        node_point_request("ns-a", "node-b-only"),
        "ns-a",
    )
    .await;
    assert_same_multiset(
        &unindexed,
        &indexed,
        node_is_in_param_request("ns-a", &["node-1", "node-dup", "node-b-only", "missing"]),
        "ns-a",
    )
    .await;

    unindexed.close().await.unwrap();
    indexed.close().await.unwrap();
}

#[tokio::test]
async fn unique_edge_index_prefers_unique_owner_lookup_and_enforces_label_wide_uniqueness() {
    let unindexed = open_memory("stable-key-unique-unindexed").await;
    let unique = open_memory("stable-key-unique-indexed").await;

    let (u_src, u_dst) = add_endpoint_pair(&unindexed).await;
    let (q_src, q_dst) = add_endpoint_pair(&unique).await;

    let seed = [
        ("ns-alpha", "alpha::k-1", "a1"),
        ("ns-alpha", "alpha::k-2", "a2"),
        ("ns-beta", "beta::k-1", "b1"),
    ];
    for (ns, key, tag) in seed {
        insert_rel_edge(&unindexed, u_src, u_dst, ns, key, tag).await;
        insert_rel_edge(&unique, q_src, q_dst, ns, key, tag).await;
    }

    create_index_and_wait(
        &unique,
        IndexSpec::edge_unique_equality(EDGE_LABEL, STABLE_KEY_PROP),
    )
    .await;
    create_index_and_wait(
        &unique,
        IndexSpec::edge_equality(EDGE_LABEL, NAMESPACE_PROP),
    )
    .await;

    for plan in [
        unique
            .explain_query(edge_point_request("ns-alpha", "alpha::k-1"))
            .await
            .expect("unique point explain succeeds"),
        unique
            .explain_query(edge_is_in_request("ns-alpha", &["alpha::k-1", "beta::k-1"]))
            .await
            .expect("unique is_in explain succeeds"),
        unique
            .explain_query(edge_is_in_param_request(
                "ns-alpha",
                &["alpha::k-1", "beta::k-1"],
            ))
            .await
            .expect("unique is_in_param explain succeeds"),
    ] {
        assert_eq!(plan.accesses.len(), 2);
        for access in &plan.accesses {
            assert_eq!(access.strategy, AccessStrategy::UniqueEqualityIndex);
            assert_eq!(
                access.indexes,
                vec![SelectedIndex::Equality {
                    property: non_empty(STABLE_KEY_PROP),
                    unique: true,
                }]
            );
            assert_eq!(access.residual_predicates, vec!["namespace = ?".to_owned()]);
        }
    }

    assert_same_multiset(
        &unindexed,
        &unique,
        edge_point_request("ns-alpha", "alpha::k-1"),
        "ns-alpha",
    )
    .await;
    assert_same_multiset(
        &unindexed,
        &unique,
        edge_point_request("ns-beta", "alpha::k-1"),
        "ns-beta",
    )
    .await;
    assert_same_multiset(
        &unindexed,
        &unique,
        edge_is_in_param_request("ns-alpha", &["alpha::k-1", "beta::k-1", "missing"]),
        "ns-alpha",
    )
    .await;

    let duplicate_err = unique
        .query(QueryRequest::write(
            batch::write_batch()
                .var_as(
                    "dup",
                    traversal::g().n(NodeRef::id(q_src)).add_e(
                        EDGE_LABEL,
                        NodeRef::id(q_dst),
                        vec![
                            (NAMESPACE_PROP, PropertyInput::from("ns-beta")),
                            (STABLE_KEY_PROP, PropertyInput::from("alpha::k-1")),
                            ("tag", PropertyInput::from("cross-namespace-collision")),
                        ],
                    ),
                )
                .returning(["dup"]),
        ))
        .await
        .expect_err("label-wide unique edge index rejects cross-namespace duplicate stableKey");
    assert_eq!(
        duplicate_err.error_code(),
        QueryErrorCode::UniqueConstraintViolation
    );

    let count_beta = unique
        .query(edge_point_request("ns-beta", "alpha::k-1"))
        .await
        .expect("read after rejected insert succeeds");
    assert_eq!(count_beta["count"], json!(0));

    unindexed.close().await.unwrap();
    unique.close().await.unwrap();
}
