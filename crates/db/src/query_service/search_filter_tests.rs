//! End-to-end filters behind a vector or text search through `HelixDB::query`.
//!
//! A search's rows are ranked and carry `$distance` or `$score`. A filter
//! behind the search keeps the rows it accepts, in rank order and with those
//! values, whether or not an index serves its predicate. Every property a
//! filter reads here has an unindexed copy holding the same value (`status`
//! and `status_copy`), so each query runs twice against one database, on the
//! indexed property and on its copy, and both must return the same response
//! in the same order. The indexed plans never intersect the search with an
//! index set, whose rows carry neither value.

use std::num::NonZeroUsize;

use helix_ast::{batch, expr, graph, index, query, traversal, value};
use helix_planner::{context, planning};

use crate::encoding::keys::scope::DataScope;
use crate::{HelixDB, HelixDbSource};

const DOCS: i64 = 40;

/// The properties one run filters on: the indexed ones or their copies.
#[derive(Clone, Copy)]
struct Filtered {
    status: &'static str,
    uid: &'static str,
    rank: &'static str,
    kind: &'static str,
}

const INDEXED: Filtered = Filtered {
    status: "status",
    uid: "uid",
    rank: "rank",
    kind: "kind",
};

const COPIES: Filtered = Filtered {
    status: "status_copy",
    uid: "uid_copy",
    rank: "rank_copy",
    kind: "kind_copy",
};

async fn create_index(db: &HelixDB, spec: index::IndexSpec) {
    let receipt = db
        .query(query::QueryRequest::write(
            batch::write_batch()
                .var_as("index", traversal::g().create_index_if_not_exists(spec))
                .returning(["index"]),
        ))
        .await
        .unwrap();
    let operation = receipt["index"]["operation_id"]
        .as_str()
        .unwrap()
        .to_owned();
    tokio::time::timeout(std::time::Duration::from_secs(30), async {
        loop {
            let status = db
                .query(query::QueryRequest::read(
                    batch::read_batch()
                        .var_as("status", traversal::g().get_index_operation(&operation))
                        .returning(["status"]),
                ))
                .await
                .unwrap();
            match status["status"]["status"].as_str().unwrap() {
                "succeeded" => break,
                "queued" | "running" => tokio::task::yield_now().await,
                other => panic!("index failed: {other}"),
            }
        }
    })
    .await
    .unwrap();
}

/// `Doc` `d{n}` is `active` when `n` is even and `archived` otherwise, with
/// `uid` `u{n}`, `rank` `n` and an unindexed `weight` `n`. Its embedding
/// moves away from `[1, 0, 0]` as `n` grows, so a vector search for that
/// point ranks the documents by `n`. `LINKS` `l{n}` joins `d{n}` to its
/// successor and is `common` when `n` is even and `rare` otherwise.
fn seed() -> batch::WriteBatch {
    let docs = (0..DOCS).fold(batch::write_batch(), |write, n| {
        let status = if n % 2 == 0 { "active" } else { "archived" };
        write.var_as(
            &format!("d{n}"),
            traversal::g().add_n(
                "Doc",
                vec![
                    ("name", value::PropertyInput::from(format!("d{n}"))),
                    ("status", value::PropertyInput::from(status)),
                    ("status_copy", value::PropertyInput::from(status)),
                    ("uid", value::PropertyInput::from(format!("u{n}"))),
                    ("uid_copy", value::PropertyInput::from(format!("u{n}"))),
                    ("rank", value::PropertyInput::from(n)),
                    ("rank_copy", value::PropertyInput::from(n)),
                    ("weight", value::PropertyInput::from(n)),
                    ("body", value::PropertyInput::from("alpha beta gamma")),
                    (
                        "embedding",
                        value::PropertyInput::from(vec![1.0_f32, n as f32 / DOCS as f32, 0.0]),
                    ),
                ],
            ),
        )
    });
    (0..DOCS - 1).fold(docs, |write, n| {
        let kind = if n % 2 == 0 { "common" } else { "rare" };
        write.var_as(
            &format!("l{n}"),
            traversal::g()
                .n(graph::NodeRef::var(format!("d{n}")))
                .add_e(
                    "LINKS",
                    graph::NodeRef::var(format!("d{}", n + 1)),
                    vec![
                        ("name", value::PropertyInput::from(format!("l{n}"))),
                        ("note", value::PropertyInput::from("alpha beta")),
                        ("kind", value::PropertyInput::from(kind)),
                        ("kind_copy", value::PropertyInput::from(kind)),
                    ],
                ),
        )
    })
}

async fn seeded(name: &str) -> HelixDB {
    let db = HelixDB::open(HelixDbSource::InMemory {
        database: name.into(),
    })
    .await
    .unwrap();
    for spec in [
        index::IndexSpec::node_vector(
            "Doc",
            "embedding",
            NonZeroUsize::new(3).unwrap(),
            index::VectorDistanceMetric::Cosine,
            None::<String>,
        ),
        index::IndexSpec::node_text("Doc", "body", None::<String>),
        index::IndexSpec::edge_text("LINKS", "note", None::<String>),
        index::IndexSpec::node_equality("Doc", "status"),
        index::IndexSpec::node_unique_equality("Doc", "uid"),
        index::IndexSpec::node_range("Doc", "rank"),
        index::IndexSpec::edge_equality("LINKS", "kind"),
    ] {
        create_index(&db, spec).await;
    }
    db.query(query::QueryRequest::write(seed())).await.unwrap();
    db
}

/// Every search-then-filter shape on `filtered`, with the rows it returns.
fn shapes(filtered: Filtered) -> Vec<(traversal::Traversal<traversal::Terminal>, usize)> {
    let vector =
        || traversal::g().vector_search_nodes("Doc", "embedding", vec![1.0, 0.0, 0.0], 10, None);
    let text = || traversal::g().text_search_nodes("Doc", "body", "alpha beta", 30, None);
    let links = || traversal::g().text_search_edges("LINKS", "note", "alpha beta", 30, None);
    let active = || expr::Predicate::eq(filtered.status, "active");
    let distance = || Some(vec!["name", "$distance"]);
    let score = || Some(vec!["name", "$score"]);
    vec![
        (vector().where_(active()).value_map(distance()), 5),
        (text().where_(active()).value_map(score()), 15),
        (
            vector()
                .where_(expr::Predicate::is_in(
                    filtered.status,
                    value::PropertyValue::StringArray(vec!["active".into(), "archived".into()]),
                ))
                .value_map(distance()),
            10,
        ),
        (
            vector()
                .where_(expr::Predicate::or(vec![
                    active(),
                    expr::Predicate::eq(filtered.status, "archived"),
                ]))
                .value_map(distance()),
            10,
        ),
        (
            text()
                .where_(expr::Predicate::gt(filtered.rank, 10))
                .value_map(score()),
            19,
        ),
        (vector().where_(active()).count(), 5),
        (
            text()
                .where_(active())
                .order_by(filtered.rank, traversal::Order::Asc)
                .limit(3usize)
                .value_map(score()),
            3,
        ),
        // An indexed conjunct beside one no index serves.
        (
            vector()
                .where_(expr::Predicate::and(vec![
                    active(),
                    expr::Predicate::gt("weight", 2),
                ]))
                .value_map(distance()),
            3,
        ),
        (
            vector()
                .where_(expr::Predicate::eq(filtered.uid, "u4"))
                .value_map(distance()),
            1,
        ),
        (
            links()
                .where_(expr::Predicate::eq(filtered.kind, "common"))
                .value_map(score()),
            15,
        ),
    ]
}

fn read(result: traversal::Traversal<traversal::Terminal>) -> batch::ReadBatch {
    batch::read_batch()
        .var_as("result", result)
        .returning(["result"])
}

#[tokio::test]
async fn filters_behind_a_search_match_the_per_row_filter_in_rank_order() {
    let db = seeded("search-filters").await;
    for ((indexed, rows), (copy, _)) in shapes(INDEXED).into_iter().zip(shapes(COPIES)) {
        let (indexed, copy) = (read(indexed), read(copy));
        let prepared = db
            .planner_context_scoped_prepared(
                context::ParamBindings::default(),
                DataScope::LegacyUnscoped,
            )
            .await
            .unwrap();
        let plan = planning::plan_read_batch(&indexed, prepared.context()).unwrap();
        assert!(
            !serde_json::to_string(&plan).unwrap().contains("intersect"),
            "{:?}",
            plan.steps()
        );
        let expected = db
            .query(query::QueryRequest::read(copy.clone()))
            .await
            .unwrap();
        let result = &expected["result"];
        let returned = result.as_array().map_or_else(
            || result.as_u64().expect("a count"),
            |found| found.len() as u64,
        );
        assert_eq!(returned, rows as u64, "{copy:?}: {expected}");
        let actual = db
            .query(query::QueryRequest::read(indexed.clone()))
            .await
            .unwrap();
        assert_eq!(actual, expected, "{indexed:?}");
    }
    db.close().await.unwrap();
}
