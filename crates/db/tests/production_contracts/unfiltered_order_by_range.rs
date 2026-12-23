//! Unfiltered `orderBy(p, Asc|Desc).limit(K)` parity against unindexed full scans.

use std::collections::BTreeMap;

use db::{HelixDB, HelixDbSource};
use helix_ast::batch;
use helix_ast::expr::{Expr, Predicate, StreamBound};
use helix_ast::graph::NodeRef;
use helix_ast::index::IndexSpec;
use helix_ast::query::{QueryRequest, QueryValue};
use helix_ast::traversal::{self, Order, Terminal, Traversal};
use helix_ast::value::{PropertyInput, PropertyValue};

async fn create_active_index(db: &HelixDB, spec: IndexSpec, label: &str) {
    let receipt = db
        .query(QueryRequest::write(
            batch::write_batch()
                .var_as("operation", traversal::g().create_index_if_not_exists(spec))
                .returning(["operation"]),
        ))
        .await
        .expect("range index creation is accepted");
    let operation_id = receipt["operation"]["operation_id"]
        .as_str()
        .expect("range index receipt carries operation_id");
    super::await_index_operation_success(db, operation_id, label).await;
}

fn node_queries(label: &str, property: &str) -> Vec<(String, Traversal<Terminal>, Option<i64>)> {
    let mut queries = Vec::new();
    for order in [Order::Asc, Order::Desc] {
        let tag = match order {
            Order::Asc => "asc",
            Order::Desc => "desc",
        };
        for limit in [0_usize, 1, 3, 7, 20, 100] {
            queries.push((
                format!("{label}_{tag}_limit_{limit}"),
                traversal::g()
                    .n_with_label(label)
                    .order_by(property, order)
                    .limit(limit)
                    .id(),
                None,
            ));
            queries.push((
                format!("{label}_{tag}_id_tie_limit_{limit}"),
                traversal::g()
                    .n_with_label(label)
                    .order_by_multiple(vec![(property, order), ("$id", Order::Asc)])
                    .limit(limit)
                    .id(),
                None,
            ));
        }
        queries.push((
            format!("{label}_{tag}_skip_limit"),
            traversal::g()
                .n_with_label(label)
                .order_by(property, order)
                .skip(4)
                .limit(6)
                .id(),
            None,
        ));
        queries.push((
            format!("{label}_{tag}_range"),
            traversal::g()
                .n_with_label(label)
                .order_by_multiple(vec![(property, order), ("$id", Order::Asc)])
                .range(2, 9)
                .id(),
            None,
        ));
        queries.push((
            format!("{label}_{tag}_dedup_before"),
            traversal::g()
                .n_with_label(label)
                .dedup()
                .order_by(property, order)
                .limit(10)
                .id(),
            None,
        ));
        queries.push((
            format!("{label}_{tag}_dedup_after"),
            traversal::g()
                .n_with_label(label)
                .order_by(property, order)
                .dedup()
                .limit(10)
                .id(),
            None,
        ));
        queries.push((
            format!("{label}_{tag}_residual_filter"),
            traversal::g()
                .n_with_label_where(label, Predicate::neq("flag", "skip"))
                .order_by(property, order)
                .limit(8)
                .id(),
            None,
        ));
        queries.push((
            format!("{label}_{tag}_is_not_null"),
            traversal::g()
                .n_with_label_where(label, Predicate::is_not_null(property))
                .order_by(property, order)
                .limit(10)
                .id(),
            None,
        ));
        queries.push((
            format!("{label}_{tag}_has_key"),
            traversal::g()
                .n_with_label_where(label, Predicate::has_key(property))
                .order_by(property, order)
                .limit(10)
                .id(),
            None,
        ));
        queries.push((
            format!("{label}_{tag}_dynamic_limit"),
            traversal::g()
                .n_with_label(label)
                .order_by(property, order)
                .limit(StreamBound::expr(Expr::param("k")))
                .id(),
            Some(6),
        ));
    }
    queries
}

fn edge_queries(label: &str, property: &str) -> Vec<(String, Traversal<Terminal>, Option<i64>)> {
    let mut queries = Vec::new();
    for order in [Order::Asc, Order::Desc] {
        let tag = match order {
            Order::Asc => "asc",
            Order::Desc => "desc",
        };
        for limit in [0_usize, 1, 5, 25] {
            queries.push((
                format!("edge_{label}_{tag}_limit_{limit}"),
                traversal::g()
                    .e_with_label(label)
                    .order_by(property, order)
                    .limit(limit)
                    .id(),
                None,
            ));
        }
        queries.push((
            format!("edge_{label}_{tag}_id_tie_range"),
            traversal::g()
                .e_with_label(label)
                .order_by_multiple(vec![(property, order), ("$id", Order::Asc)])
                .range(2, 10)
                .id(),
            None,
        ));
        queries.push((
            format!("edge_{label}_{tag}_dedup"),
            traversal::g()
                .e_with_label(label)
                .dedup()
                .order_by(property, order)
                .limit(8)
                .id(),
            None,
        ));
        queries.push((
            format!("edge_{label}_{tag}_residual"),
            traversal::g()
                .e_with_label_where(label, Predicate::neq("flag", "skip"))
                .order_by(property, order)
                .limit(8)
                .id(),
            None,
        ));
        queries.push((
            format!("edge_{label}_{tag}_is_not_null"),
            traversal::g()
                .e_with_label_where(label, Predicate::is_not_null(property))
                .order_by(property, order)
                .limit(8)
                .id(),
            None,
        ));
    }
    queries
}

async fn run_suite(
    db: &HelixDB,
    queries: &[(String, Traversal<Terminal>, Option<i64>)],
) -> BTreeMap<String, Vec<u64>> {
    let mut results = BTreeMap::new();
    for (name, query, param_k) in queries {
        let mut request = QueryRequest::read(
            batch::read_batch()
                .var_as("rows", query.clone())
                .returning(["rows"]),
        );
        if let Some(k) = param_k {
            request = request.with_parameter_value("k", QueryValue::I64(*k));
        }
        let response = db
            .query(request)
            .await
            .unwrap_or_else(|error| panic!("query {name} failed: {error:?}"));
        let ids: Vec<u64> = serde_json::from_value(response["rows"].clone())
            .unwrap_or_else(|error| panic!("query {name} returned non-IDs: {error:?}"));
        results.insert(name.clone(), ids);
    }
    results
}

#[tokio::test]
async fn unfiltered_order_by_matches_full_scan_across_domains_missing_rows_and_directions() {
    let db = HelixDB::open(HelixDbSource::InMemory {
        database: "unfiltered-order-by-parity".to_owned(),
    })
    .await
    .expect("parity fixture opens");

    let mixed_values: Vec<Option<PropertyInput>> = vec![
        None,
        Some(PropertyInput::from(i64::MIN)),
        Some(PropertyInput::from(-10_i64)),
        Some(PropertyInput::from(-0.0_f64)),
        Some(PropertyInput::from(0_i64)),
        Some(PropertyInput::from(0.0_f64)),
        Some(PropertyInput::from(1.5_f64)),
        Some(PropertyInput::from(42_i64)),
        Some(PropertyInput::from(42.0_f64)),
        Some(PropertyInput::from(42_i64)),
        Some(PropertyInput::from(i64::MAX)),
        None,
        Some(PropertyInput::Value(PropertyValue::DateTime(
            1_735_689_600_000,
        ))),
        Some(PropertyInput::Value(PropertyValue::DateTime(
            1_781_526_600_000,
        ))),
        Some(PropertyInput::from("")),
        Some(PropertyInput::from("a")),
        Some(PropertyInput::from("a\0")),
        Some(PropertyInput::from("a\0b")),
        Some(PropertyInput::from("alpha")),
        Some(PropertyInput::from("alpha")),
        Some(PropertyInput::from("é")),
        Some(PropertyInput::from("🚀")),
        None,
    ];

    let mut write = batch::write_batch();
    for (idx, value) in mixed_values.iter().enumerate() {
        for label in ["MixedAsc", "MixedDesc"] {
            let mut props = vec![(
                "flag",
                PropertyInput::from(if idx % 3 == 0 { "skip" } else { "keep" }),
            )];
            if let Some(value) = value {
                props.push(("k", value.clone()));
            }
            write = write.var_as(
                &format!("{label}_{idx}"),
                traversal::g().add_n(label, props),
            );
        }
    }
    for idx in 0..12 {
        let mut props = vec![(
            "flag",
            PropertyInput::from(if idx % 4 == 0 { "skip" } else { "keep" }),
        )];
        if idx >= 9 {
            props.push(("k", PropertyInput::from((idx as i64) * 10)));
        }
        write = write.var_as(
            &format!("ManyMissing_{idx}"),
            traversal::g().add_n("ManyMissing", props),
        );
    }
    for idx in 0..8 {
        write = write.var_as(
            &format!("AllMissing_{idx}"),
            traversal::g().add_n("AllMissing", vec![("flag", PropertyInput::from("keep"))]),
        );
    }
    for idx in 0..10 {
        write = write.var_as(
            &format!("NoMissing_{idx}"),
            traversal::g().add_n(
                "NoMissing",
                vec![
                    ("flag", PropertyInput::from("keep")),
                    ("k", PropertyInput::from(((idx * 3) % 5) as i64)),
                ],
            ),
        );
    }
    for idx in 0..16 {
        let from = format!("MixedAsc_{idx}");
        let to = format!("MixedAsc_{}", idx + 1);
        for label in ["REL_ASC", "REL_DESC"] {
            let mut props = vec![(
                "flag",
                PropertyInput::from(if idx % 3 == 0 { "skip" } else { "keep" }),
            )];
            if idx % 4 != 0 {
                props.push(("w", PropertyInput::from(((idx * 5) % 4) as i64)));
            }
            write = write.var_as(
                &format!("{label}_{idx}"),
                traversal::g().n(NodeRef::var(from.clone())).add_e(
                    label,
                    NodeRef::var(to.clone()),
                    props,
                ),
            );
        }
    }
    db.query(QueryRequest::write(write.returning(Vec::<String>::new())))
        .await
        .expect("parity dataset commits");

    let mut queries = Vec::new();
    for label in [
        "MixedAsc",
        "MixedDesc",
        "ManyMissing",
        "AllMissing",
        "NoMissing",
        "EmptyLabel",
    ] {
        queries.extend(node_queries(label, "k"));
    }
    for label in ["REL_ASC", "REL_DESC"] {
        queries.extend(edge_queries(label, "w"));
    }

    let before = run_suite(&db, &queries).await;

    for (spec, name) in [
        (IndexSpec::node_range("MixedAsc", "k"), "MixedAsc"),
        (IndexSpec::node_range_desc("MixedDesc", "k"), "MixedDesc"),
        (IndexSpec::node_range("ManyMissing", "k"), "ManyMissing"),
        (IndexSpec::node_range("AllMissing", "k"), "AllMissing"),
        (IndexSpec::node_range_desc("NoMissing", "k"), "NoMissing"),
        (IndexSpec::node_range("EmptyLabel", "k"), "EmptyLabel"),
        (IndexSpec::edge_range("REL_ASC", "w"), "REL_ASC"),
        (IndexSpec::edge_range_desc("REL_DESC", "w"), "REL_DESC"),
    ] {
        create_active_index(&db, spec, name).await;
    }

    let after = run_suite(&db, &queries).await;
    for (name, expected) in &before {
        let actual = &after[name];
        assert_eq!(
            actual, expected,
            "indexed orderBy diverged from full-scan orderBy for {name}"
        );
    }

    let null_write = db
        .query(QueryRequest::write(
            batch::write_batch()
                .var_as(
                    "bad",
                    traversal::g().add_n(
                        "MixedAsc",
                        vec![("k", PropertyInput::Value(PropertyValue::Null))],
                    ),
                )
                .returning(["bad"]),
        ))
        .await;
    assert!(
        null_write.is_err(),
        "active range index must reject Null property values rather than diverging"
    );

    db.close().await.expect("parity fixture closes");
}

#[tokio::test]
async fn unfiltered_order_by_observes_staged_writes_updates_and_deletes_in_write_batch() {
    let db = HelixDB::open(HelixDbSource::InMemory {
        database: "unfiltered-order-by-ryw".to_owned(),
    })
    .await
    .expect("ryw fixture opens");

    create_active_index(&db, IndexSpec::node_range("Doc", "score"), "Doc.score").await;

    let seed = db
        .query(QueryRequest::write(
            batch::write_batch()
                .var_as(
                    "a",
                    traversal::g().add_n("Doc", vec![("score", PropertyInput::from(10_i64))]),
                )
                .var_as(
                    "b",
                    traversal::g().add_n("Doc", vec![("score", PropertyInput::from(20_i64))]),
                )
                .var_as(
                    "c",
                    traversal::g().add_n("Doc", vec![("score", PropertyInput::from(30_i64))]),
                )
                .var_as(
                    "m",
                    traversal::g().add_n("Doc", Vec::<(&str, PropertyInput)>::new()),
                )
                .returning(["a", "b", "c", "m"]),
        ))
        .await
        .expect("seed commits");
    let id_a = seed["a"][0]["$id"].as_u64().unwrap();
    let id_b = seed["b"][0]["$id"].as_u64().unwrap();
    let id_c = seed["c"][0]["$id"].as_u64().unwrap();
    let id_m = seed["m"][0]["$id"].as_u64().unwrap();

    let response = db
        .query(QueryRequest::write(
            batch::write_batch()
                .var_as(
                    "new_top",
                    traversal::g().add_n("Doc", vec![("score", PropertyInput::from(100_i64))]),
                )
                .var_as(
                    "new_missing",
                    traversal::g().add_n("Doc", Vec::<(&str, PropertyInput)>::new()),
                )
                .var_as(
                    "promote_a",
                    traversal::g()
                        .n(NodeRef::id(id_a))
                        .set_property("score", PropertyInput::from(50_i64)),
                )
                .var_as("drop_c", traversal::g().n(NodeRef::id(id_c)).drop())
                .var_as(
                    "top_desc",
                    traversal::g()
                        .n_with_label("Doc")
                        .order_by("score", Order::Desc)
                        .limit(5)
                        .id(),
                )
                .var_as(
                    "top_asc",
                    traversal::g()
                        .n_with_label("Doc")
                        .order_by("score", Order::Asc)
                        .limit(5)
                        .id(),
                )
                .returning(["new_top", "new_missing", "top_desc", "top_asc"]),
        ))
        .await
        .expect("write batch commits");

    let id_new_top = response["new_top"][0]["$id"].as_u64().unwrap();
    let id_new_missing = response["new_missing"][0]["$id"].as_u64().unwrap();
    let top_desc: Vec<u64> = serde_json::from_value(response["top_desc"].clone()).unwrap();
    let top_asc: Vec<u64> = serde_json::from_value(response["top_asc"].clone()).unwrap();

    let mut missing = [id_m, id_new_missing];
    missing.sort_unstable();
    assert_eq!(
        top_desc,
        vec![id_new_top, id_a, id_b, missing[0], missing[1]]
    );
    assert_eq!(
        top_asc,
        vec![missing[0], missing[1], id_b, id_a, id_new_top]
    );

    db.close().await.expect("ryw fixture closes");
}
