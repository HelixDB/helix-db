//! Hybrid search sources and prefiltered steps end to end: each returns
//! exactly the reciprocal rank fusion of the vector and text searches it
//! names, as those searches answer in the same request. Downstream windows
//! only take a prefix of the fused list, parameter-bound counts are checked
//! when they are read, and the request's consistency applies to both arms.
//! A prefiltered step ranks only its input's elements and keeps the first
//! input row of each.

use std::collections::BTreeMap;
use std::num::NonZeroU64;

use helix_ast::expr::StreamBound;
use helix_ast::hybrid::{HybridTextArm, HybridVectorArm, RrfK};
use helix_ast::{batch, query, traversal, value};
use helix_planner::error::PlannerError;

use super::support::*;
use crate::error::{HelixDbError, IndexBackpressureResource};

const QUERY_VECTOR: [f32; 2] = [1.0, 0.0];
const QUERY_TEXT: &str = "graph";

/// One fused row as the response carries it: `$id`, `$rrf_score`, and the
/// `$distance` and `$score` of the arms that found it.
type Hit = (u64, f64, Option<f64>, Option<f64>);

/// Vector and text indexes on `Doc` nodes or `CITES` edges, unscoped or
/// scoped by `tenant`, with the writer's publication paused.
async fn open(
    name: &str,
    tuning: config::IndexOperationQueueTuning,
    element: properties::ElementKind,
    tenant: Option<&str>,
) -> HelixDB {
    let (vector, text) = match element {
        properties::ElementKind::Node => (
            config::VectorIndexDefinition::new_node(
                "Doc",
                "embedding",
                2,
                search::vector::VectorDistanceMetric::Euclidean,
            ),
            config::TextIndexDefinition::new_node("Doc", "body"),
        ),
        properties::ElementKind::Edge => (
            config::VectorIndexDefinition::new_edge(
                "CITES",
                "embedding",
                2,
                search::vector::VectorDistanceMetric::Euclidean,
            ),
            config::TextIndexDefinition::new_edge("CITES", "body"),
        ),
    };
    let (vector, text) = (vector.unwrap(), text.unwrap());
    let indexes = match tenant {
        None => [index(vector), index(text)],
        Some(tenant) => [
            index(vector.with_tenant_property(tenant).unwrap()),
            index(text.with_tenant_property(tenant).unwrap()),
        ],
    };
    open_queued(name, tuning, indexes).await
}

/// A document's properties: its body, its embedding when it has one, and its
/// tenant.
fn doc(
    body: &str,
    embedding: Option<[f32; 2]>,
    tenant: &str,
) -> Vec<(&'static str, value::PropertyInput)> {
    [
        Some(("body", value::PropertyInput::from(body))),
        embedding.map(|embedding| ("embedding", value::PropertyInput::from(embedding.to_vec()))),
        Some(("tenant", value::PropertyInput::from(tenant))),
    ]
    .into_iter()
    .flatten()
    .collect()
}

/// Creates one `Doc` node per document, returning their IDs in order.
async fn add_docs(db: &HelixDB, docs: &[Vec<(&'static str, value::PropertyInput)>]) -> Vec<u64> {
    let created = write(
        db,
        docs.iter()
            .enumerate()
            .fold(batch::write_batch(), |write, (rank, props)| {
                write.var_as(
                    &format!("d{rank}"),
                    traversal::g().add_n("Doc", props.clone()),
                )
            })
            .returning((0..docs.len()).map(|rank| format!("d{rank}"))),
    )
    .await;
    (0..docs.len())
        .map(|rank| created[format!("d{rank}")][0]["$id"].as_u64().unwrap())
        .collect()
}

/// Creates one `CITES` edge per document between two fresh nodes, returning
/// the edge IDs in order.
async fn add_cites(db: &HelixDB, docs: &[Vec<(&'static str, value::PropertyInput)>]) -> Vec<u64> {
    let [from, to] = add_docs(db, &[Vec::new(), Vec::new()]).await[..] else {
        unreachable!("two endpoints");
    };
    let created = write(
        db,
        docs.iter()
            .enumerate()
            .fold(batch::write_batch(), |write, (rank, props)| {
                write.var_as(
                    &format!("e{rank}"),
                    traversal::g().n(from).add_e("CITES", to, props.clone()),
                )
            })
            .returning((0..docs.len()).map(|rank| format!("e{rank}"))),
    )
    .await;
    (0..docs.len())
        .map(|rank| created[format!("e{rank}")][0]["$id"].as_u64().unwrap())
        .collect()
}

/// Eight documents whose arms rank differently: some only match one arm.
fn mixed_docs(
    tenant: impl Fn(usize) -> &'static str,
) -> Vec<Vec<(&'static str, value::PropertyInput)>> {
    [
        ("graph databases", Some([1.0, 0.0])),
        ("graph graph search", Some([0.8, 0.2])),
        ("vector search", Some([0.0, 1.0])),
        ("graph", None),
        ("hybrid graph vector", Some([0.95, 0.1])),
        ("nothing here", Some([0.2, 0.9])),
        ("graph rank fusion", Some([0.7, 0.6])),
        ("search engines", Some([0.1, 0.1])),
    ]
    .into_iter()
    .enumerate()
    .map(|(rank, (body, embedding))| doc(body, embedding, tenant(rank)))
    .collect()
}

fn vector_arm(k: impl Into<StreamBound>) -> HybridVectorArm {
    HybridVectorArm::with("embedding", QUERY_VECTOR.to_vec(), k)
}

fn text_arm(query_text: &str, k: impl Into<StreamBound>) -> HybridTextArm {
    HybridTextArm::with("body", query_text, k)
}

/// The hybrid search of `Doc` nodes and the single searches it fuses.
fn doc_searches(
    query_text: &str,
    [vector_k, text_k, limit]: [usize; 3],
    rrf_k: u32,
    tenant: Option<&str>,
) -> [traversal::Traversal<traversal::OnNodes>; 3] {
    let tenant = || tenant.map(value::PropertyInput::from);
    [
        traversal::g().hybrid_search_nodes(
            "Doc",
            vector_arm(vector_k),
            text_arm(query_text, text_k),
            limit,
            RrfK::new(rrf_k).unwrap(),
            tenant(),
        ),
        traversal::g().vector_search_nodes_with(
            "Doc",
            "embedding",
            QUERY_VECTOR.to_vec(),
            vector_k,
            tenant(),
        ),
        traversal::g().text_search_nodes_with("Doc", "body", query_text, text_k, tenant()),
    ]
}

/// The hybrid search of `CITES` edges and the single searches it fuses.
fn cites_searches(
    [vector_k, text_k, limit]: [usize; 3],
    rrf_k: u32,
    tenant: Option<&str>,
) -> [traversal::Traversal<traversal::OnEdges>; 3] {
    let tenant = || tenant.map(value::PropertyInput::from);
    [
        traversal::g().hybrid_search_edges(
            "CITES",
            vector_arm(vector_k),
            text_arm(QUERY_TEXT, text_k),
            limit,
            RrfK::new(rrf_k).unwrap(),
            tenant(),
        ),
        traversal::g().vector_search_edges_with(
            "CITES",
            "embedding",
            QUERY_VECTOR.to_vec(),
            vector_k,
            tenant(),
        ),
        traversal::g().text_search_edges_with("CITES", "body", QUERY_TEXT, text_k, tenant()),
    ]
}

fn hits(rows: &serde_json::Value) -> Vec<Hit> {
    rows.as_array()
        .unwrap_or_else(|| panic!("search rows: {rows}"))
        .iter()
        .map(|row| {
            (
                row["$id"].as_u64().unwrap(),
                row["$rrf_score"].as_f64().unwrap(),
                row["$distance"].as_f64(),
                row["$score"].as_f64(),
            )
        })
        .collect()
}

/// The reciprocal rank fusion of the `vector` and `text` rows: each row
/// scores `1 / (rrf_k + rank)` per arm that ranks it, best first, ties by ID.
fn fusion(
    vector: &serde_json::Value,
    text: &serde_json::Value,
    rrf_k: u32,
    limit: usize,
) -> Vec<Hit> {
    let ranked = |rows: &serde_json::Value, annotation: &str| {
        rows.as_array()
            .unwrap()
            .iter()
            .zip(1_u32..)
            .map(|(row, rank)| {
                (
                    row["$id"].as_u64().unwrap(),
                    (
                        1.0 / f64::from(rrf_k + rank),
                        row[annotation].as_f64().unwrap(),
                    ),
                )
            })
            .collect::<BTreeMap<_, _>>()
    };
    let (vector, text) = (ranked(vector, "$distance"), ranked(text, "$score"));
    let mut fused = vector
        .keys()
        .chain(text.keys())
        .copied()
        .collect::<std::collections::BTreeSet<_>>()
        .into_iter()
        .map(|id| {
            let (vector, text) = (vector.get(&id), text.get(&id));
            let score =
                vector.map_or(0.0, |(score, _)| *score) + text.map_or(0.0, |(score, _)| *score);
            (
                id,
                score,
                vector.map(|(_, distance)| *distance),
                text.map(|(_, score)| *score),
            )
        })
        .collect::<Vec<_>>();
    fused.sort_by(|left, right| right.1.total_cmp(&left.1).then(left.0.cmp(&right.0)));
    fused.truncate(limit);
    fused
}

/// Runs the hybrid search and the single searches it fuses in one request at
/// `consistency` with `params`, asserts the hybrid rows are their fusion and
/// returns them.
async fn assert_fuses_its_arms<S: traversal::TraversalState>(
    db: &HelixDB,
    [hybrid, vector, text]: [traversal::Traversal<S>; 3],
    consistency: query::SearchConsistency,
    params: &[(&str, query::QueryValue)],
    (rrf_k, limit): (u32, usize),
) -> Vec<Hit> {
    let request = params.iter().cloned().fold(
        query::QueryRequest::read(
            batch::read_batch()
                .var_as("hybrid", hybrid)
                .var_as("vector", vector)
                .var_as("text", text)
                .returning(["hybrid", "vector", "text"]),
        )
        .with_search_consistency(consistency)
        .unwrap(),
        |request, (name, value)| request.with_parameter_value(name, value),
    );
    let result = db.query(request).await.unwrap();
    let fused = hits(&result["hybrid"]);
    assert_eq!(
        fused,
        fusion(&result["vector"], &result["text"], rrf_k, limit),
        "{consistency:?}: {result}"
    );
    fused
}

/// The `hits` read at `consistency` with `params`.
async fn query_hits<S: traversal::TraversalState>(
    db: &HelixDB,
    hits: traversal::Traversal<S>,
    consistency: query::SearchConsistency,
    params: &[(&str, query::QueryValue)],
) -> crate::error::Result<serde_json::Value> {
    let request = params.iter().cloned().fold(
        query::QueryRequest::read(read(hits))
            .with_search_consistency(consistency)
            .unwrap(),
        |request, (name, value)| request.with_parameter_value(name, value),
    );
    db.query(request).await.map(|result| result["hits"].clone())
}

const CONSISTENCIES: [query::SearchConsistency; 2] = [
    query::SearchConsistency::Strong,
    query::SearchConsistency::Eventual,
];

/// Node and edge hybrid rows are the fusion of their arms for every `limit`,
/// so a shorter `limit` returns a prefix of a longer one, for any `rrf_k`
/// and whether the writes are published or still queued.
#[tokio::test]
async fn hybrid_rows_fuse_the_single_searches_of_the_same_request() {
    for published in [false, true] {
        let nodes = open(
            &format!("hybrid-fuses-nodes-{published}"),
            config::IndexOperationQueueTuning::default(),
            properties::ElementKind::Node,
            None,
        )
        .await;
        add_docs(&nodes, &mixed_docs(|_| "t0")).await;
        let edges = open(
            &format!("hybrid-fuses-edges-{published}"),
            config::IndexOperationQueueTuning::default(),
            properties::ElementKind::Edge,
            None,
        )
        .await;
        add_cites(&edges, &mixed_docs(|_| "t0")).await;
        if published {
            for db in [&nodes, &edges] {
                publish(db, QueueFamily::Vector).await;
                publish(db, QueueFamily::Text).await;
            }
        }

        for consistency in CONSISTENCIES {
            for rrf_k in [60, 1] {
                let mut longest = Vec::new();
                for limit in (1..=9).rev() {
                    let fused = assert_fuses_its_arms(
                        &nodes,
                        doc_searches(QUERY_TEXT, [5, 4, limit], rrf_k, None),
                        consistency,
                        &[],
                        (rrf_k, limit),
                    )
                    .await;
                    if limit == 9 {
                        // Every row of both arms, some found by one arm only.
                        assert!(fused.len() > 5, "{fused:?}");
                        assert!(fused.iter().any(|hit| hit.2.is_none()), "{fused:?}");
                        assert!(fused.iter().any(|hit| hit.3.is_none()), "{fused:?}");
                        longest = fused;
                    } else {
                        assert_eq!(fused, longest[..fused.len()], "limit {limit}");
                    }
                }
                let fused = assert_fuses_its_arms(
                    &edges,
                    cites_searches([5, 4, 9], rrf_k, None),
                    consistency,
                    &[],
                    (rrf_k, 9),
                )
                .await;
                assert!(fused.len() > 5, "{fused:?}");
            }
        }
        nodes.close().await.unwrap();
        edges.close().await.unwrap();
    }
}

/// `A` ranks first by vector only, `B` first by text only and `X` second in
/// both, so `X` fuses first, then `A` and `B` tied, ordered by ID. Each
/// returns its single searches' annotations.
async fn seed_tie(db: &HelixDB) -> [u64; 4] {
    let [a, b, x] = add_docs(
        db,
        &[
            doc("vector only", Some([1.0, 0.0]), "t0"),
            doc("graph graph", None, "t0"),
            doc("graph theory notes", Some([0.9, 0.0]), "t0"),
        ],
    )
    .await[..] else {
        unreachable!("three docs");
    };
    let created = write(
        db,
        batch::write_batch()
            .var_as(
                "topic",
                traversal::g().add_n("Topic", Vec::<(&str, value::PropertyInput)>::new()),
            )
            .returning(["topic"]),
    )
    .await;
    let topic = created["topic"][0]["$id"].as_u64().unwrap();
    write(
        db,
        batch::write_batch().var_as(
            "about",
            traversal::g()
                .n(x)
                .add_e("ABOUT", topic, Vec::<(&str, value::PropertyInput)>::new()),
        ),
    )
    .await;
    [a, b, x, topic]
}

fn tie_search() -> traversal::Traversal<traversal::OnNodes> {
    let [hybrid, ..] = doc_searches(QUERY_TEXT, [2, 2, 4], 60, None);
    hybrid
}

/// Downstream windows, counts and traversals read a prefix of the fused list:
/// they never shrink an arm, so `limit(1)` returns `X`, the best fused row,
/// not the best row of either arm.
#[tokio::test]
async fn downstream_steps_read_the_best_fused_rows() {
    let db = open(
        "hybrid-downstream",
        config::IndexOperationQueueTuning::default(),
        properties::ElementKind::Node,
        None,
    )
    .await;
    let [a, b, x, topic] = seed_tie(&db).await;
    let strong = query::SearchConsistency::Strong;
    let ids =
        |rows: serde_json::Value| hits(&rows).into_iter().map(|hit| hit.0).collect::<Vec<_>>();

    let fused = assert_fuses_its_arms(
        &db,
        doc_searches(QUERY_TEXT, [2, 2, 4], 60, None),
        strong,
        &[],
        (60, 4),
    )
    .await;
    assert_eq!(fused.iter().map(|hit| hit.0).collect::<Vec<_>>(), [x, a, b]);
    assert_eq!(fused[1].1, fused[2].1, "A and B tie");
    assert!(a < b);

    for (shape, search, expected) in [
        ("limit", tie_search().limit(1usize), vec![x]),
        (
            "skip-limit",
            tie_search().skip(0usize).limit(1usize),
            vec![x],
        ),
        ("range", tie_search().range(1usize, 3usize), vec![a, b]),
        ("skip", tie_search().skip(2usize), vec![b]),
        (
            "order-elided",
            tie_search().order_by("$rrf_score", traversal::Order::Desc),
            vec![x, a, b],
        ),
    ] {
        assert_eq!(
            ids(query_hits(&db, search, strong, &[]).await.unwrap()),
            expected,
            "{shape}"
        );
    }
    assert_eq!(
        ids(query_hits(
            &db,
            tie_search().order_by("$rrf_score", traversal::Order::Asc),
            strong,
            &[]
        )
        .await
        .unwrap()),
        [a, b, x],
        "an explicit ascending order sorts the fused rows"
    );

    let neighbours = query_hits(
        &db,
        tie_search().limit(1usize).out(None::<&str>),
        strong,
        &[],
    )
    .await
    .unwrap();
    assert_eq!(
        neighbours
            .as_array()
            .unwrap()
            .iter()
            .map(|row| row["$id"].as_u64().unwrap())
            .collect::<Vec<_>>(),
        [topic]
    );
    for (shape, counted, expected) in [
        ("count", tie_search().count(), serde_json::json!(3)),
        (
            "limit-count",
            tie_search().limit(2usize).count(),
            serde_json::json!(2),
        ),
        (
            "out-count",
            tie_search().out(None::<&str>).count(),
            serde_json::json!(1),
        ),
        ("exists", tie_search().exists(), serde_json::json!(true)),
    ] {
        assert_eq!(
            query_hits(&db, counted, strong, &[]).await.unwrap(),
            expected,
            "{shape}"
        );
    }
    db.close().await.unwrap();
}

/// An arm that finds nothing leaves the other arm's ranking; with both empty
/// the step is empty. A query that tokenizes to no term behaves like the
/// text search it names. Both forms behave alike.
#[tokio::test]
async fn empty_arms_leave_the_other_arm_ranking() {
    let empty = open(
        "hybrid-both-empty",
        config::IndexOperationQueueTuning::default(),
        properties::ElementKind::Node,
        None,
    )
    .await;
    let db = open(
        "hybrid-one-empty",
        config::IndexOperationQueueTuning::default(),
        properties::ElementKind::Node,
        None,
    )
    .await;
    add_docs(&db, &mixed_docs(|_| "t0")).await;
    let unembedded = open(
        "hybrid-vector-empty",
        config::IndexOperationQueueTuning::default(),
        properties::ElementKind::Node,
        None,
    )
    .await;
    add_docs(
        &unembedded,
        &mixed_docs(|_| "t0")
            .into_iter()
            .map(|props| {
                props
                    .into_iter()
                    .filter(|(property, _)| *property != "embedding")
                    .collect()
            })
            .collect::<Vec<_>>(),
    )
    .await;

    for (form, consistency) in FORMS
        .into_iter()
        .flat_map(|form| CONSISTENCIES.map(|consistency| (form, consistency)))
    {
        let fused = assert_fuses_its_arms(
            &unembedded,
            doc_form(form, QUERY_TEXT, [3, 3, 6]),
            consistency,
            &[],
            (60, 6),
        )
        .await;
        assert_eq!(fused.len(), 3, "{form:?}: the text arm's hits: {fused:?}");
        assert!(
            fused.iter().all(|hit| hit.2.is_none()),
            "{form:?}: {fused:?}"
        );
        assert!(
            fused.iter().all(|hit| hit.3.is_some()),
            "{form:?}: {fused:?}"
        );

        assert!(assert_fuses_its_arms(
            &empty,
            doc_form(form, QUERY_TEXT, [3, 3, 6]),
            consistency,
            &[],
            (60, 6)
        )
        .await
        .is_empty());
        for query_text in ["absent", "!!!"] {
            let fused = assert_fuses_its_arms(
                &db,
                doc_form(form, query_text, [3, 3, 6]),
                consistency,
                &[],
                (60, 6),
            )
            .await;
            assert_eq!(fused.len(), 3, "{form:?} {query_text}: {fused:?}");
            assert!(
                fused.iter().all(|hit| hit.3.is_none()),
                "{form:?} {query_text}"
            );
        }
    }
    empty.close().await.unwrap();
    db.close().await.unwrap();
    unembedded.close().await.unwrap();
}

/// An eventual read that does not overlay a delete still finds the deleted
/// document in both published indexes; the source drops it from both arms
/// before ranking, as each single search does.
#[tokio::test]
async fn deleted_documents_leave_both_arms_before_ranking() {
    let db = open(
        "hybrid-deleted",
        unpublished(),
        properties::ElementKind::Node,
        None,
    )
    .await;
    let ids = add_docs(&db, &mixed_docs(|_| "t0")).await;
    publish(&db, QueueFamily::Vector).await;
    publish(&db, QueueFamily::Text).await;
    // The first document ranks first in both arms.
    write(
        &db,
        batch::write_batch().var_as("deleted", traversal::g().n(ids[0]).drop()),
    )
    .await;

    for consistency in CONSISTENCIES {
        let fused = assert_fuses_its_arms(
            &db,
            doc_searches(QUERY_TEXT, [3, 3, 6], 60, None),
            consistency,
            &[],
            (60, 6),
        )
        .await;
        assert!(!fused.is_empty());
        assert!(
            fused.iter().all(|hit| hit.0 != ids[0]),
            "{consistency:?}: {fused:?}"
        );
    }
    db.close().await.unwrap();
}

/// A strong read overlays queued inserts, text edits and deletes in both
/// arms of either form.
#[tokio::test]
async fn strong_reads_overlay_queued_writes_in_both_arms() {
    for form in FORMS {
        let db = open(
            &format!("hybrid-strong-overlay-{form:?}"),
            config::IndexOperationQueueTuning::default(),
            properties::ElementKind::Node,
            None,
        )
        .await;
        let ids = add_docs(&db, &mixed_docs(|_| "t0")).await;
        publish(&db, QueueFamily::Vector).await;
        publish(&db, QueueFamily::Text).await;
        let [added] = add_docs(&db, &[doc("graph graph graph", Some([1.0, 0.0]), "t0")]).await[..]
        else {
            unreachable!("one doc");
        };
        write(
            &db,
            batch::write_batch()
                .var_as("deleted", traversal::g().n(ids[0]).drop())
                .var_as(
                    "edited",
                    traversal::g().n(ids[1]).set_property("body", "unrelated"),
                ),
        )
        .await;

        let fused = assert_fuses_its_arms(
            &db,
            doc_form(form, QUERY_TEXT, [3, 3, 6]),
            query::SearchConsistency::Strong,
            &[],
            (60, 6),
        )
        .await;
        assert_eq!(
            fused[0].0, added,
            "{form:?}: the queued insert ranks first in both arms"
        );
        assert!(fused.iter().all(|hit| hit.0 != ids[0]), "{form:?}");
        let edited = fused
            .iter()
            .find(|hit| hit.0 == ids[1])
            .expect("the edited doc keeps its vector");
        assert_eq!(edited.3, None, "{form:?}: its new body no longer matches");
        db.close().await.unwrap();
    }
}

/// Past the suppression limit of either arm's queue, a strong hybrid read
/// fails exactly as that arm's single search does, with retryable
/// backpressure (the vector arm's error when both fail), and an eventual
/// read answers. Prefiltered arms drop superseded candidates before their
/// physical read, so they never skip past them and never cross the limit.
#[tokio::test]
async fn either_arm_past_its_suppression_limit_fails_strong_reads() {
    for (form, expected) in [
        (Form::Source, &["embedding", "delete"][..]),
        (Form::Within, &[][..]),
    ] {
        let mut failed = Vec::new();
        for (shape, change) in [
            (
                "body",
                Some(("body", value::PropertyInput::from("unrelated"))),
            ),
            (
                "embedding",
                Some((
                    "embedding",
                    value::PropertyInput::from(vec![100.0_f32, 0.0]),
                )),
            ),
            ("delete", None),
        ] {
            let db = open(
                &format!("hybrid-suppressed-{form:?}-{shape}"),
                config::IndexOperationQueueTuning::default()
                    .with_max_suppressed_search_results_for_tests(1),
                properties::ElementKind::Node,
                None,
            )
            .await;
            let ids = add_docs(&db, &mixed_docs(|_| "t0")).await;
            publish(&db, QueueFamily::Vector).await;
            publish(&db, QueueFamily::Text).await;
            let best = traversal::g().n(vec![ids[0], ids[1], ids[3], ids[4]]);
            let changed = match change {
                Some((property, value)) => write(
                    &db,
                    batch::write_batch().var_as("changed", best.set_property(property, value)),
                ),
                None => write(&db, batch::write_batch().var_as("changed", best.drop())),
            };
            changed.await;

            let strong = query::SearchConsistency::Strong;
            let [hybrid, vector, text] = doc_form(form, QUERY_TEXT, [5, 5, 10]);
            let hybrid = query_hits(&db, hybrid, strong, &[]).await;
            let arm_error = [
                query_hits(&db, vector, strong, &[]).await,
                query_hits(&db, text, strong, &[]).await,
            ]
            .into_iter()
            .find_map(Result::err);
            match arm_error {
                None => {
                    hybrid.unwrap();
                    assert_fuses_its_arms(
                        &db,
                        doc_form(form, QUERY_TEXT, [5, 5, 10]),
                        strong,
                        &[],
                        (60, 10),
                    )
                    .await;
                }
                Some(arm_error) => {
                    assert!(
                        arm_error.is_index_backpressure(),
                        "{form:?} {shape}: {arm_error}"
                    );
                    let error = hybrid.expect_err("an arm past its suppression limit fails");
                    assert_eq!(error.to_string(), arm_error.to_string(), "{form:?} {shape}");
                    failed.push(shape);
                }
            }
            assert_fuses_its_arms(
                &db,
                doc_form(form, QUERY_TEXT, [5, 5, 10]),
                query::SearchConsistency::Eventual,
                &[],
                (60, 10),
            )
            .await;
            db.close().await.unwrap();
        }
        // A strong text search re-ranks a queued body change rather than skip
        // the published result, so only the moved embeddings and the deletes
        // cross the limit, and only in the source form.
        assert_eq!(failed, expected, "{form:?}");
    }
}

/// Past either arm's strong pending-byte limit, a strong hybrid read of
/// either form fails with that arm's retryable backpressure (the vector
/// arm's when both trip, every time) and an eventual read answers.
#[tokio::test]
async fn strong_byte_limits_fail_the_arm_that_trips() {
    use IndexBackpressureResource::{PendingTextAnalysisBytes, PendingVectorBytes};
    let one_byte = NonZeroU64::new(1).unwrap();
    let tuning = config::IndexOperationQueueTuning::default;
    for form in FORMS {
        for (shape, tuning, [vector_trips, text_trips], hybrid_resource) in [
            (
                "vector",
                tuning().with_strong_vector_search_max_pending_bytes(one_byte),
                [true, false],
                PendingVectorBytes,
            ),
            (
                "text",
                tuning().with_strong_text_search_max_analysis_bytes(one_byte),
                [false, true],
                PendingTextAnalysisBytes,
            ),
            (
                "both",
                tuning()
                    .with_strong_vector_search_max_pending_bytes(one_byte)
                    .with_strong_text_search_max_analysis_bytes(one_byte),
                [true, true],
                PendingVectorBytes,
            ),
        ] {
            let db = open(
                &format!("hybrid-strong-bytes-{form:?}-{shape}"),
                tuning,
                properties::ElementKind::Node,
                None,
            )
            .await;
            add_docs(&db, &mixed_docs(|_| "t0")).await;
            let strong = query::SearchConsistency::Strong;

            let [_, vector, text] = doc_form(form, QUERY_TEXT, [3, 3, 6]);
            for (search, trips, resource) in [
                (vector, vector_trips, PendingVectorBytes),
                (text, text_trips, PendingTextAnalysisBytes),
            ] {
                match query_hits(&db, search, strong, &[]).await {
                    Ok(_) => assert!(!trips, "{form:?} {shape}: {resource:?} must trip"),
                    Err(error) => assert!(
                        trips
                            && matches!(
                                error,
                                HelixDbError::IndexBackpressure { resource: found, .. } if found == resource
                            ),
                        "{form:?} {shape}: {error}"
                    ),
                }
            }
            for _ in 0..20 {
                let [hybrid, ..] = doc_form(form, QUERY_TEXT, [3, 3, 6]);
                let error = query_hits(&db, hybrid, strong, &[])
                    .await
                    .expect_err("an arm past its byte limit fails the read");
                assert!(
                    matches!(
                        error,
                        HelixDbError::IndexBackpressure { resource, .. } if resource == hybrid_resource
                    ),
                    "{form:?} {shape}: {error}"
                );
            }
            assert!(!assert_fuses_its_arms(
                &db,
                doc_form(form, QUERY_TEXT, [3, 3, 6]),
                query::SearchConsistency::Eventual,
                &[],
                (60, 6),
            )
            .await
            .is_empty());
            db.close().await.unwrap();
        }
    }
}

/// An arm whose index is Dropping or Building again fails either hybrid form
/// with the code its single search returns, while the other arm's index
/// stays Active: neither is in the planning catalog.
#[tokio::test]
async fn an_arm_whose_index_is_not_active_fails_like_its_single_search() {
    use crate::encoding::v2::keys::{scope::DataScope, ManagedIndexKey, ScopedKey};
    use crate::index_lifecycle::{
        repository, IndexOperationId, IndexStateTransition, PhysicalGeneration,
    };
    let vector = index(
        config::VectorIndexDefinition::new_node(
            "Doc",
            "embedding",
            2,
            search::vector::VectorDistanceMetric::Euclidean,
        )
        .unwrap(),
    );
    let text = index(config::TextIndexDefinition::new_node("Doc", "body").unwrap());
    // Each arm's position in `doc_searches`.
    for (arm, identity, single) in [
        ("vector", vector.identity(), 1),
        ("text", text.identity(), 2),
    ] {
        for building in [false, true] {
            let state = if building { "building" } else { "dropping" };
            let db = open(
                &format!("hybrid-{arm}-{state}"),
                config::IndexOperationQueueTuning::default(),
                properties::ElementKind::Node,
                None,
            )
            .await;
            add_docs(&db, &mixed_docs(|_| "t0")).await;
            publish(&db, QueueFamily::Vector).await;
            publish(&db, QueueFamily::Text).await;

            let active = repository::load_index_record(
                db.inner_db().as_ref(),
                DataScope::LegacyUnscoped,
                &identity,
            )
            .await
            .unwrap()
            .expect("the installed index has a record");
            let physical = active.state().physical().expect("Active").clone();
            let next = physical.generation().checked_next().unwrap();
            let dropping = active
                .transition(IndexStateTransition::BeginDrop {
                    drop_operation_id: IndexOperationId::new_v4(),
                })
                .unwrap();
            let record = if building {
                dropping
                    .transition(IndexStateTransition::CompleteDrop)
                    .unwrap()
                    .transition(IndexStateTransition::Recreate {
                        physical: match physical {
                            PhysicalGeneration::Vector {
                                layout, descriptor, ..
                            } => PhysicalGeneration::Vector {
                                generation: next,
                                layout,
                                descriptor,
                            },
                            PhysicalGeneration::Text { .. } => {
                                PhysicalGeneration::Text { generation: next }
                            }
                            PhysicalGeneration::Secondary { .. } => {
                                unreachable!("hybrid arms index vectors and text")
                            }
                        },
                        build_operation_id: IndexOperationId::new_v4(),
                    })
                    .unwrap()
            } else {
                dropping
            };
            db.inner_db()
                .put(
                    ManagedIndexKey::Data {
                        scope: DataScope::LegacyUnscoped,
                        kind: ScopedKey::index_record(identity.clone()),
                    }
                    .to_bytes(),
                    crate::encoding::v2::values::encode_index_record(&record),
                )
                .await
                .unwrap();
            db.refresh_runtime_catalog(DataScope::LegacyUnscoped)
                .await
                .unwrap();

            for form in FORMS {
                let single = query_hits(
                    &db,
                    doc_form(form, QUERY_TEXT, [3, 3, 6])
                        .into_iter()
                        .nth(single)
                        .unwrap(),
                    query::SearchConsistency::Strong,
                    &[],
                )
                .await
                .expect_err("the single search on the inactive index fails");
                assert_eq!(
                    single.error_code(),
                    helix_ast::error_code::QueryErrorCode::IndexNotFound,
                    "{form:?} {arm} {state}: {single:?}"
                );
                for consistency in CONSISTENCIES {
                    let [hybrid, ..] = doc_form(form, QUERY_TEXT, [3, 3, 6]);
                    let error = query_hits(&db, hybrid, consistency, &[])
                        .await
                        .expect_err("the hybrid step fails like its arm");
                    assert_eq!(
                        error.error_code(),
                        single.error_code(),
                        "{form:?} {arm} {state} {consistency:?}: {error:?}"
                    );
                }
            }
            db.close().await.unwrap();
        }
    }
}

/// A tenant, written or bound through a parameter, scopes both arms of node
/// and edge sources.
#[tokio::test]
async fn tenants_scope_both_arms() {
    let tenant = |rank: usize| if rank.is_multiple_of(2) { "t0" } else { "t9" };
    let nodes = open(
        "hybrid-tenant-nodes",
        config::IndexOperationQueueTuning::default(),
        properties::ElementKind::Node,
        Some("tenant"),
    )
    .await;
    let node_ids = add_docs(&nodes, &mixed_docs(tenant)).await;
    let edges = open(
        "hybrid-tenant-edges",
        config::IndexOperationQueueTuning::default(),
        properties::ElementKind::Edge,
        Some("tenant"),
    )
    .await;
    let edge_ids = add_cites(&edges, &mixed_docs(tenant)).await;

    for consistency in CONSISTENCIES {
        for scope in ["t0", "t9"] {
            let in_scope = |ids: &[u64]| {
                ids.iter()
                    .enumerate()
                    .filter(|(rank, _)| tenant(*rank) == scope)
                    .map(|(_, id)| *id)
                    .collect::<Vec<_>>()
            };
            let fused = assert_fuses_its_arms(
                &nodes,
                doc_searches(QUERY_TEXT, [4, 4, 8], 60, Some(scope)),
                consistency,
                &[],
                (60, 8),
            )
            .await;
            assert!(!fused.is_empty());
            assert!(
                fused.iter().all(|hit| in_scope(&node_ids).contains(&hit.0)),
                "{scope}"
            );

            let param = || Some(value::PropertyInput::param("tenant"));
            let bound = [
                traversal::g().hybrid_search_nodes(
                    "Doc",
                    vector_arm(4usize),
                    text_arm(QUERY_TEXT, 4usize),
                    8usize,
                    RrfK::DEFAULT,
                    param(),
                ),
                traversal::g().vector_search_nodes_with(
                    "Doc",
                    "embedding",
                    QUERY_VECTOR.to_vec(),
                    4usize,
                    param(),
                ),
                traversal::g().text_search_nodes_with("Doc", "body", QUERY_TEXT, 4usize, param()),
            ];
            assert_eq!(
                assert_fuses_its_arms(
                    &nodes,
                    bound,
                    consistency,
                    &[("tenant", query::QueryValue::String(scope.to_string()))],
                    (60, 8),
                )
                .await,
                fused
            );

            let fused = assert_fuses_its_arms(
                &edges,
                cites_searches([4, 4, 8], 60, Some(scope)),
                consistency,
                &[],
                (60, 8),
            )
            .await;
            assert!(!fused.is_empty());
            assert!(
                fused.iter().all(|hit| in_scope(&edge_ids).contains(&hit.0)),
                "{scope}"
            );
        }
    }
    nodes.close().await.unwrap();
    edges.close().await.unwrap();
}

/// Tenant-scoped indexes searched without a tenant value plan, then fail
/// both arms when they run; the vector arm's error is returned every time,
/// in either form and consistency.
#[tokio::test]
async fn partitioned_arms_without_a_tenant_value_fail_with_the_vector_error() {
    let db = open(
        "hybrid-missing-tenant",
        config::IndexOperationQueueTuning::default(),
        properties::ElementKind::Node,
        Some("tenant"),
    )
    .await;
    add_docs(&db, &mixed_docs(|_| "t0")).await;
    let expected = HelixDbError::Query(
        "vector search for Doc:embedding requires tenant value for partition property 'tenant'"
            .to_string(),
    );
    for form in FORMS {
        for consistency in CONSISTENCIES {
            for _ in 0..20 {
                let [hybrid, ..] = doc_form(form, QUERY_TEXT, [3, 3, 6]);
                let error = query_hits(&db, hybrid, consistency, &[])
                    .await
                    .expect_err("both arms need a tenant value");
                assert!(
                    matches!(error, HelixDbError::Query(_)),
                    "{form:?} {consistency:?}: {error:?}"
                );
                assert_eq!(
                    error.to_string(),
                    expected.to_string(),
                    "{form:?} {consistency:?}"
                );
            }
        }
    }
    db.close().await.unwrap();
}

/// Counts bound through parameters are read once and checked when the
/// source runs: each `k` is at most 800 and positive, `limit` at most their
/// sum, and each an integer.
#[tokio::test]
async fn parameter_bounds_are_checked_when_read() {
    let db = open(
        "hybrid-param-bounds",
        config::IndexOperationQueueTuning::default(),
        properties::ElementKind::Node,
        None,
    )
    .await;
    add_docs(&db, &mixed_docs(|_| "t0")).await;
    let search = || {
        traversal::g().hybrid_search_nodes(
            "Doc",
            vector_arm(helix_ast::expr::Expr::param("vk")),
            text_arm(QUERY_TEXT, helix_ast::expr::Expr::param("tk")),
            helix_ast::expr::Expr::param("limit"),
            RrfK::DEFAULT,
            None,
        )
    };
    let int = |value| query::QueryValue::I64(value);
    let strong = query::SearchConsistency::Strong;

    // The bounds themselves are accepted, as literals and as parameters:
    // `k` 800, and `limit` the arms' sum.
    for [vk, tk, limit] in [[3, 4, 5], [3, 4, 7], [800, 800, 1600]] {
        let [literal, ..] = doc_searches(QUERY_TEXT, [vk, tk, limit], 60, None);
        let param = |value: usize| int(i64::try_from(value).unwrap());
        assert_eq!(
            query_hits(
                &db,
                search(),
                strong,
                &[
                    ("vk", param(vk)),
                    ("tk", param(tk)),
                    ("limit", param(limit))
                ]
            )
            .await
            .unwrap(),
            query_hits(&db, literal, strong, &[]).await.unwrap(),
            "{vk} {tk} {limit}"
        );
    }

    // A parameter `k` leaves no hard bound, so a window past any literal
    // limit still runs the source and reads its parameters.
    let skipped = traversal::g()
        .hybrid_search_nodes(
            "Doc",
            vector_arm(helix_ast::expr::Expr::param("vk")),
            text_arm(QUERY_TEXT, helix_ast::expr::Expr::param("tk")),
            10usize,
            RrfK::DEFAULT,
            None,
        )
        .skip(20usize);
    let error = query_hits(&db, skipped, strong, &[("vk", int(0)), ("tk", int(4))])
        .await
        .expect_err("a zero k past the window");
    let zero_k = |kind| PlannerError::InvalidSearchResultCount { kind, actual: 0 };
    assert!(
        matches!(
            &error,
            HelixDbError::Planner(actual)
                if *actual == zero_k(catalog::SearchIndexKind::Vector)
        ),
        "{error:?}"
    );

    // Breaking a count rule fails with the typed error a literal gets.
    let hybrid = PlannerError::InvalidHybridSearch;
    let vk_801 = hybrid(ir::HybridSearchPlanError::ArmCountExceeded {
        kind: catalog::SearchIndexKind::Vector,
        actual: 801,
    });
    let tk_801 = hybrid(ir::HybridSearchPlanError::ArmCountExceeded {
        kind: catalog::SearchIndexKind::Text,
        actual: 801,
    });
    let limit_8 = hybrid(ir::HybridSearchPlanError::LimitExceedsArms { limit: 8, arms: 7 });
    for (shape, params, expected) in [
        (
            "vector k above 800",
            [("vk", int(801)), ("tk", int(4)), ("limit", int(5))],
            vk_801,
        ),
        (
            "text k above 800",
            [("vk", int(3)), ("tk", int(801)), ("limit", int(5))],
            tk_801,
        ),
        (
            "zero k",
            [("vk", int(0)), ("tk", int(4)), ("limit", int(1))],
            zero_k(catalog::SearchIndexKind::Vector),
        ),
        (
            "limit above the arms",
            [("vk", int(3)), ("tk", int(4)), ("limit", int(8))],
            limit_8,
        ),
        (
            "non-integer limit",
            [
                ("vk", int(3)),
                ("tk", int(4)),
                ("limit", query::QueryValue::String("5".into())),
            ],
            hybrid(ir::HybridSearchPlanError::LimitExpression {
                expected: ir::SearchLimitExpected::PositiveInteger,
            }),
        ),
        (
            "negative limit",
            [("vk", int(3)), ("tk", int(4)), ("limit", int(-1))],
            hybrid(ir::HybridSearchPlanError::LimitExpression {
                expected: ir::SearchLimitExpected::PositiveInteger,
            }),
        ),
        (
            "zero limit",
            [("vk", int(3)), ("tk", int(4)), ("limit", int(0))],
            hybrid(ir::HybridSearchPlanError::NonPositiveLimit),
        ),
    ] {
        let error = query_hits(&db, search(), strong, &params)
            .await
            .expect_err(shape);
        assert!(
            matches!(&error, HelixDbError::Planner(actual) if *actual == expected),
            "{shape}: {error:?}"
        );
    }
    let error = query_hits(&db, search(), strong, &[("vk", int(3)), ("tk", int(4))])
        .await
        .expect_err("an unbound limit");
    assert!(
        matches!(error, HelixDbError::UnboundParameter { .. }),
        "{error:?}"
    );

    let wrong_dimension = traversal::g().hybrid_search_nodes(
        "Doc",
        HybridVectorArm::new("embedding", vec![1.0, 0.0, 0.0], 3),
        text_arm(QUERY_TEXT, 3usize),
        3usize,
        RrfK::DEFAULT,
        None,
    );
    let error = query_hits(&db, wrong_dimension, strong, &[])
        .await
        .expect_err("a query vector of the wrong dimension");
    assert!(
        matches!(
            error,
            HelixDbError::InvalidVector(
                crate::search::vector::VectorValidationError::DimensionMismatch(_)
            )
        ),
        "{error:?}"
    );
    db.close().await.unwrap();
}

/// A write batch's hybrid search ranks the documents it created earlier in
/// the same batch, as its single searches do.
#[tokio::test]
async fn write_batches_rank_their_own_writes() {
    let db = open(
        "hybrid-write-batch",
        config::IndexOperationQueueTuning::default(),
        properties::ElementKind::Node,
        None,
    )
    .await;
    add_docs(&db, &mixed_docs(|_| "t0")).await;
    let [hybrid, vector, text] = doc_searches(QUERY_TEXT, [3, 3, 6], 60, None);
    let result = write(
        &db,
        batch::write_batch()
            .var_as(
                "added",
                traversal::g().add_n("Doc", doc("graph graph graph", Some([1.0, 0.0]), "t0")),
            )
            .var_as("hybrid", hybrid)
            .var_as("vector", vector)
            .var_as("text", text)
            .returning(["added", "hybrid", "vector", "text"]),
    )
    .await;
    let fused = hits(&result["hybrid"]);
    assert_eq!(
        fused,
        fusion(&result["vector"], &result["text"], 60, 6),
        "{result}"
    );
    assert_eq!(fused[0].0, result["added"][0]["$id"].as_u64().unwrap());
    db.close().await.unwrap();
}

/// The same request returns the same rows every time.
#[tokio::test]
async fn hybrid_rows_are_deterministic() {
    let db = open(
        "hybrid-deterministic",
        config::IndexOperationQueueTuning::default(),
        properties::ElementKind::Node,
        None,
    )
    .await;
    seed_tie(&db).await;
    add_docs(&db, &mixed_docs(|_| "t0")).await;
    let run = || async {
        let [hybrid, ..] = doc_searches(QUERY_TEXT, [6, 6, 12], 60, None);
        query_hits(&db, hybrid, query::SearchConsistency::Strong, &[])
            .await
            .unwrap()
    };
    let first = run().await;
    for _ in 0..20 {
        assert_eq!(run().await, first);
    }
    db.close().await.unwrap();
}

/// The prefiltered hybrid search of `input`'s `Doc` nodes and the
/// prefiltered single searches it fuses.
fn doc_within(
    input: impl Fn() -> traversal::Traversal<traversal::OnNodes>,
    query_text: &str,
    [vector_k, text_k, limit]: [usize; 3],
    rrf_k: u32,
    tenant: Option<&str>,
) -> [traversal::Traversal<traversal::OnNodes>; 3] {
    let tenant = || tenant.map(value::PropertyInput::from);
    [
        input().hybrid_search(
            "Doc",
            vector_arm(vector_k),
            text_arm(query_text, text_k),
            limit,
            RrfK::new(rrf_k).unwrap(),
            tenant(),
        ),
        input().vector_search_with(
            "Doc",
            "embedding",
            QUERY_VECTOR.to_vec(),
            vector_k,
            tenant(),
        ),
        input().text_search_with("Doc", "body", query_text, text_k, tenant()),
    ]
}

/// Where a test's `Doc` hybrid search reads its candidates.
#[derive(Debug, Clone, Copy)]
enum Form {
    /// The source form, over the whole index.
    Source,
    /// The prefiltered form, over every `Doc` node.
    Within,
}

const FORMS: [Form; 2] = [Form::Source, Form::Within];

/// The `Doc` hybrid search of `form` and the single searches it fuses, at
/// `rrf_k` 60 and without a tenant.
fn doc_form(
    form: Form,
    query_text: &str,
    counts: [usize; 3],
) -> [traversal::Traversal<traversal::OnNodes>; 3] {
    match form {
        Form::Source => doc_searches(query_text, counts, 60, None),
        Form::Within => doc_within(
            || traversal::g().n_with_label("Doc"),
            query_text,
            counts,
            60,
            None,
        ),
    }
}

/// The prefiltered hybrid search of `input`'s `CITES` edges and the
/// prefiltered single searches it fuses.
fn cites_within(
    input: impl Fn() -> traversal::Traversal<traversal::OnEdges>,
    [vector_k, text_k, limit]: [usize; 3],
    rrf_k: u32,
    tenant: Option<&str>,
) -> [traversal::Traversal<traversal::OnEdges>; 3] {
    let tenant = || tenant.map(value::PropertyInput::from);
    [
        input().hybrid_search(
            "CITES",
            vector_arm(vector_k),
            text_arm(QUERY_TEXT, text_k),
            limit,
            RrfK::new(rrf_k).unwrap(),
            tenant(),
        ),
        input().vector_search_with(
            "CITES",
            "embedding",
            QUERY_VECTOR.to_vec(),
            vector_k,
            tenant(),
        ),
        input().text_search_with("CITES", "body", QUERY_TEXT, text_k, tenant()),
    ]
}

/// Node and edge prefiltered rows are the fusion of the prefiltered single
/// searches over the same input, contain only input elements, and shorten
/// to a prefix with `limit`, whether the writes are published or queued.
#[tokio::test]
async fn within_rows_fuse_the_restricted_searches_of_the_same_request() {
    for published in [false, true] {
        let nodes = open(
            &format!("hybrid-within-nodes-{published}"),
            config::IndexOperationQueueTuning::default(),
            properties::ElementKind::Node,
            None,
        )
        .await;
        let node_ids = add_docs(&nodes, &mixed_docs(|_| "t0")).await;
        let edges = open(
            &format!("hybrid-within-edges-{published}"),
            config::IndexOperationQueueTuning::default(),
            properties::ElementKind::Edge,
            None,
        )
        .await;
        let edge_ids = add_cites(&edges, &mixed_docs(|_| "t0")).await;
        if published {
            for db in [&nodes, &edges] {
                publish(db, QueueFamily::Vector).await;
                publish(db, QueueFamily::Text).await;
            }
        }
        // Leave out the best document of both arms.
        let node_candidates = node_ids[1..].to_vec();
        let edge_candidates = edge_ids[1..].to_vec();
        let node_input = || traversal::g().n(node_candidates.clone());
        let edge_input =
            || traversal::g().e(helix_ast::graph::EdgeRef::ids(edge_candidates.clone()));

        for consistency in CONSISTENCIES {
            for rrf_k in [60, 1] {
                let mut longest = Vec::new();
                for limit in (1..=8).rev() {
                    let fused = assert_fuses_its_arms(
                        &nodes,
                        doc_within(node_input, QUERY_TEXT, [4, 4, limit], rrf_k, None),
                        consistency,
                        &[],
                        (rrf_k, limit),
                    )
                    .await;
                    assert!(
                        fused.iter().all(|hit| node_candidates.contains(&hit.0)),
                        "{fused:?}"
                    );
                    if limit == 8 {
                        assert!(fused.len() > 4, "{fused:?}");
                        assert!(fused.iter().any(|hit| hit.2.is_none()), "{fused:?}");
                        assert!(fused.iter().any(|hit| hit.3.is_none()), "{fused:?}");
                        longest = fused;
                    } else {
                        assert_eq!(fused, longest[..fused.len()], "limit {limit}");
                    }
                }
                let fused = assert_fuses_its_arms(
                    &edges,
                    cites_within(edge_input, [4, 4, 8], rrf_k, None),
                    consistency,
                    &[],
                    (rrf_k, 8),
                )
                .await;
                assert!(fused.len() > 4, "{fused:?}");
                assert!(
                    fused.iter().all(|hit| edge_candidates.contains(&hit.0)),
                    "{fused:?}"
                );
            }
        }
        nodes.close().await.unwrap();
        edges.close().await.unwrap();
    }
}

/// Each output row is the first input row of its element, with its
/// bindings, and only this step's annotations: an upstream search's
/// `$distance` or `$score` never survives on a row the arm did not find.
#[tokio::test]
async fn within_rows_keep_the_first_input_row_and_fresh_annotations() {
    let db = open(
        "hybrid-within-rows",
        config::IndexOperationQueueTuning::default(),
        properties::ElementKind::Node,
        None,
    )
    .await;
    let [a, _, x, topic] = seed_tie(&db).await;
    let created = write(
        &db,
        batch::write_batch()
            .var_as(
                "other",
                traversal::g().add_n("Topic", Vec::<(&str, value::PropertyInput)>::new()),
            )
            .returning(["other"]),
    )
    .await;
    let other = created["other"][0]["$id"].as_u64().unwrap();
    write(
        &db,
        batch::write_batch()
            .var_as(
                "x",
                traversal::g().n(x).add_e(
                    "ABOUT",
                    other,
                    Vec::<(&str, value::PropertyInput)>::new(),
                ),
            )
            .var_as(
                "a",
                traversal::g().n(a).add_e(
                    "ABOUT",
                    other,
                    Vec::<(&str, value::PropertyInput)>::new(),
                ),
            ),
    )
    .await;

    // `X` arrives from both topics, `A` only from the second.
    let projected = query_hits(
        &db,
        traversal::g()
            .n(vec![topic, other])
            .bind("topic")
            .in_(Some("ABOUT"))
            .hybrid_search(
                "Doc",
                vector_arm(2usize),
                text_arm(QUERY_TEXT, 2usize),
                4usize,
                RrfK::DEFAULT,
                None,
            )
            .project_bindings(vec![
                helix_ast::projection::BindingProjection::binding("topic", "$id", "topic"),
                helix_ast::projection::BindingProjection::current("$id", "id"),
            ]),
        query::SearchConsistency::Strong,
        &[],
    )
    .await
    .unwrap();
    assert_eq!(
        projected,
        serde_json::json!([
            {"topic": topic, "id": x},
            {"topic": other, "id": a},
        ]),
        "B is not an input row; X keeps its first row"
    );

    // Rows reaching the step carry an upstream search's annotations, from a
    // different query so their values differ from the arms'. The fusion
    // overwrites them on rows its arm found and removes them elsewhere:
    // `assert_fuses_its_arms` compares every annotation with the arms'.
    for consistency in CONSISTENCIES {
        // `A` and `X`, scored against another vector.
        let vector_input =
            || traversal::g().vector_search_nodes("Doc", "embedding", vec![0.0, 1.0], 8, None);
        // `A` and `X`, scored for other words.
        let text_input =
            || traversal::g().text_search_nodes("Doc", "body", "vector notes", 8, None);
        let fused = assert_fuses_its_arms(
            &db,
            doc_within(vector_input, QUERY_TEXT, [1, 3, 4], 60, None),
            consistency,
            &[],
            (60, 4),
        )
        .await;
        assert!(fused.iter().any(|hit| hit.2.is_none()), "{fused:?}");
        let fused = assert_fuses_its_arms(
            &db,
            doc_within(text_input, QUERY_TEXT, [3, 1, 4], 60, None),
            consistency,
            &[],
            (60, 4),
        )
        .await;
        assert!(fused.iter().any(|hit| hit.3.is_none()), "{fused:?}");
    }
    db.close().await.unwrap();
}

/// Downstream windows, counts and traversals over a prefiltered step read a
/// prefix of its fused list: `limit(1)` returns `X`, not either arm's best.
#[tokio::test]
async fn downstream_steps_read_the_best_fused_input_rows() {
    let db = open(
        "hybrid-within-downstream",
        config::IndexOperationQueueTuning::default(),
        properties::ElementKind::Node,
        None,
    )
    .await;
    let [a, b, x, topic] = seed_tie(&db).await;
    let strong = query::SearchConsistency::Strong;
    let ids =
        |rows: serde_json::Value| hits(&rows).into_iter().map(|hit| hit.0).collect::<Vec<_>>();
    let tie = || {
        let [hybrid, ..] = doc_within(
            || traversal::g().n_with_label("Doc"),
            QUERY_TEXT,
            [2, 2, 4],
            60,
            None,
        );
        hybrid
    };

    for (shape, search, expected) in [
        ("all", tie(), vec![x, a, b]),
        ("limit", tie().limit(1usize), vec![x]),
        ("skip-limit", tie().skip(0usize).limit(1usize), vec![x]),
        ("range", tie().range(1usize, 3usize), vec![a, b]),
        ("skip", tie().skip(2usize), vec![b]),
        (
            "order-elided",
            tie().order_by("$rrf_score", traversal::Order::Desc),
            vec![x, a, b],
        ),
        (
            "order-ascending",
            tie().order_by("$rrf_score", traversal::Order::Asc),
            vec![a, b, x],
        ),
    ] {
        assert_eq!(
            ids(query_hits(&db, search, strong, &[]).await.unwrap()),
            expected,
            "{shape}"
        );
    }
    assert_eq!(
        query_hits(&db, tie().limit(1usize).out(None::<&str>), strong, &[])
            .await
            .unwrap()
            .as_array()
            .unwrap()
            .iter()
            .map(|row| row["$id"].as_u64().unwrap())
            .collect::<Vec<_>>(),
        [topic]
    );
    for (shape, counted, expected) in [
        ("count", tie().count(), serde_json::json!(3)),
        (
            "limit-count",
            tie().limit(2usize).count(),
            serde_json::json!(2),
        ),
        (
            "out-count",
            tie().out(None::<&str>).count(),
            serde_json::json!(1),
        ),
        ("exists", tie().exists(), serde_json::json!(true)),
    ] {
        assert_eq!(
            query_hits(&db, counted, strong, &[]).await.unwrap(),
            expected,
            "{shape}"
        );
    }
    db.close().await.unwrap();
}

/// An empty input returns no rows without reading a parameter, as the single
/// prefiltered searches do; a non-empty one checks its counts when read.
#[tokio::test]
async fn within_parameters_are_read_only_for_a_non_empty_input() {
    let db = open(
        "hybrid-within-params",
        config::IndexOperationQueueTuning::default(),
        properties::ElementKind::Node,
        None,
    )
    .await;
    add_docs(&db, &mixed_docs(|_| "t0")).await;
    let search = |input: traversal::Traversal<traversal::OnNodes>| {
        input.hybrid_search(
            "Doc",
            vector_arm(helix_ast::expr::Expr::param("vk")),
            text_arm(QUERY_TEXT, helix_ast::expr::Expr::param("tk")),
            helix_ast::expr::Expr::param("limit"),
            RrfK::DEFAULT,
            None,
        )
    };
    let docs = || traversal::g().n_with_label("Doc");
    let none = || {
        traversal::g()
            .n_with_label("Doc")
            .where_(helix_ast::expr::Predicate::eq("body", "no such body"))
    };
    let int = |value| query::QueryValue::I64(value);
    let strong = query::SearchConsistency::Strong;

    for params in [
        Vec::new(),
        vec![("vk", int(801)), ("tk", int(0)), ("limit", int(5000))],
    ] {
        assert_eq!(
            query_hits(&db, search(none()), strong, &params)
                .await
                .unwrap(),
            serde_json::json!([])
        );
    }

    // The bounds themselves are accepted, as literals and as parameters:
    // `k` 800, and `limit` the arms' sum.
    for [vk, tk, limit] in [[3, 4, 5], [3, 4, 7], [800, 800, 1600]] {
        let [literal, ..] = doc_within(docs, QUERY_TEXT, [vk, tk, limit], 60, None);
        let param = |value: usize| int(i64::try_from(value).unwrap());
        assert_eq!(
            query_hits(
                &db,
                search(docs()),
                strong,
                &[
                    ("vk", param(vk)),
                    ("tk", param(tk)),
                    ("limit", param(limit))
                ]
            )
            .await
            .unwrap(),
            query_hits(&db, literal, strong, &[]).await.unwrap(),
            "{vk} {tk} {limit}"
        );
    }

    // A parameter `k` leaves no hard bound, so a window past any literal
    // limit still runs the step and reads its parameters.
    let skipped = docs()
        .hybrid_search(
            "Doc",
            vector_arm(helix_ast::expr::Expr::param("vk")),
            text_arm(QUERY_TEXT, helix_ast::expr::Expr::param("tk")),
            10usize,
            RrfK::DEFAULT,
            None,
        )
        .skip(20usize);
    let error = query_hits(&db, skipped, strong, &[("vk", int(0)), ("tk", int(4))])
        .await
        .expect_err("a zero k past the window");
    let zero_k = |kind| PlannerError::InvalidSearchResultCount { kind, actual: 0 };
    assert!(
        matches!(
            &error,
            HelixDbError::Planner(actual)
                if *actual == zero_k(catalog::SearchIndexKind::Vector)
        ),
        "{error:?}"
    );
    let hybrid = PlannerError::InvalidHybridSearch;
    let vk_801 = hybrid(ir::HybridSearchPlanError::ArmCountExceeded {
        kind: catalog::SearchIndexKind::Vector,
        actual: 801,
    });
    let limit_8 = hybrid(ir::HybridSearchPlanError::LimitExceedsArms { limit: 8, arms: 7 });
    for (shape, params, expected) in [
        (
            "vector k above 800",
            [("vk", int(801)), ("tk", int(4)), ("limit", int(5))],
            vk_801,
        ),
        (
            "zero k",
            [("vk", int(3)), ("tk", int(0)), ("limit", int(1))],
            zero_k(catalog::SearchIndexKind::Text),
        ),
        (
            "limit above the arms",
            [("vk", int(3)), ("tk", int(4)), ("limit", int(8))],
            limit_8,
        ),
        (
            "non-integer k",
            [
                ("vk", query::QueryValue::String("3".into())),
                ("tk", int(4)),
                ("limit", int(5)),
            ],
            PlannerError::InvalidSearchResultCountExpression {
                kind: catalog::SearchIndexKind::Vector,
                expected: ir::SearchLimitExpected::PositiveInteger,
            },
        ),
        (
            "negative k",
            [("vk", int(3)), ("tk", int(-1)), ("limit", int(1))],
            PlannerError::InvalidSearchResultCountExpression {
                kind: catalog::SearchIndexKind::Text,
                expected: ir::SearchLimitExpected::PositiveInteger,
            },
        ),
    ] {
        let error = query_hits(&db, search(docs()), strong, &params)
            .await
            .expect_err(shape);
        assert!(
            matches!(&error, HelixDbError::Planner(actual) if *actual == expected),
            "{shape}: {error:?}"
        );
    }
    let error = query_hits(
        &db,
        search(docs()),
        strong,
        &[("vk", int(3)), ("tk", int(4))],
    )
    .await
    .expect_err("an unbound limit");
    assert!(
        matches!(error, HelixDbError::UnboundParameter { .. }),
        "{error:?}"
    );

    let wrong_dimension = docs().hybrid_search(
        "Doc",
        HybridVectorArm::new("embedding", vec![1.0, 0.0, 0.0], 3),
        text_arm(QUERY_TEXT, 3usize),
        3usize,
        RrfK::DEFAULT,
        None,
    );
    let error = query_hits(&db, wrong_dimension, strong, &[])
        .await
        .expect_err("a query vector of the wrong dimension");
    assert!(
        matches!(
            error,
            HelixDbError::InvalidVector(
                crate::search::vector::VectorValidationError::DimensionMismatch(_)
            )
        ),
        "{error:?}"
    );
    db.close().await.unwrap();
}

/// An edge step over node rows (only reachable from a hand-built plan) fails
/// before any arm runs.
#[tokio::test]
async fn within_edges_over_node_rows_fail_with_a_query_error() {
    let db = open(
        "hybrid-within-kind",
        config::IndexOperationQueueTuning::default(),
        properties::ElementKind::Node,
        None,
    )
    .await;
    add_docs(&db, &mixed_docs(|_| "t0")).await;
    let catalog = catalog::IndexCatalogSnapshot::default()
        .with_vector(
            catalog::SearchIndexKey::try_new(catalog::ElementKind::Edge, "CITES", "embedding")
                .unwrap(),
            catalog::SearchIndexScope::Unscoped,
        )
        .with_text(
            catalog::SearchIndexKey::try_new(catalog::ElementKind::Edge, "CITES", "body").unwrap(),
            catalog::SearchIndexScope::Unscoped,
        );
    let vector = vector_arm(2usize);
    let text = text_arm(QUERY_TEXT, 2usize);
    let plan = helix_planner::planning::search::edge_hybrid_search(
        &catalog,
        helix_planner::planning::search::HybridSearchAst {
            label: "CITES",
            tenant_value: None,
            vector: &vector,
            text: &text,
            rrf_k: RrfK::DEFAULT,
            limit: &StreamBound::Literal(2),
        },
    )
    .unwrap();
    let executable = test_support::executable(
        ir::PlanKind::Read,
        vec![
            test_support::step(
                1,
                Vec::new(),
                exec::ExecOp::Access {
                    plan: Box::new(exec::ExecAccessPlan::Node(
                        exec::ExecNodeAccessPlan::LabelScan {
                            label: test_support::name("Doc"),
                        },
                    )),
                },
            ),
            test_support::step(
                2,
                vec![exec::ExecStepId::new(1).unwrap()],
                exec::ExecOp::HybridSearch {
                    plan: Box::new(ir::RestrictedHybridSearchPlan::Edges(plan)),
                },
            ),
        ],
        2,
    );
    let error = db
        .execute(&executable, context::ParamBindings::default())
        .await
        .expect_err("edge ranking rejects node rows");
    assert_eq!(
        error.to_string(),
        HelixDbError::Query("hybrid_search index kind does not match the input stream".into())
            .to_string()
    );
    db.close().await.unwrap();
}

/// A tenant, written or bound through a parameter, scopes both arms of node
/// and edge prefiltered steps; the other partition's rows never rank.
#[tokio::test]
async fn tenants_scope_both_within_arms() {
    let tenant = |rank: usize| if rank.is_multiple_of(2) { "t0" } else { "t9" };
    let nodes = open(
        "hybrid-within-tenant-nodes",
        config::IndexOperationQueueTuning::default(),
        properties::ElementKind::Node,
        Some("tenant"),
    )
    .await;
    let node_ids = add_docs(&nodes, &mixed_docs(tenant)).await;
    let edges = open(
        "hybrid-within-tenant-edges",
        config::IndexOperationQueueTuning::default(),
        properties::ElementKind::Edge,
        Some("tenant"),
    )
    .await;
    let edge_ids = add_cites(&edges, &mixed_docs(tenant)).await;
    let node_input = || traversal::g().n(node_ids.clone());
    let edge_input = || traversal::g().e(helix_ast::graph::EdgeRef::ids(edge_ids.clone()));

    for consistency in CONSISTENCIES {
        for scope in ["t0", "t9"] {
            let in_scope = |ids: &[u64]| {
                ids.iter()
                    .enumerate()
                    .filter(|(rank, _)| tenant(*rank) == scope)
                    .map(|(_, id)| *id)
                    .collect::<Vec<_>>()
            };
            let fused = assert_fuses_its_arms(
                &nodes,
                doc_within(node_input, QUERY_TEXT, [4, 4, 8], 60, Some(scope)),
                consistency,
                &[],
                (60, 8),
            )
            .await;
            assert!(!fused.is_empty());
            assert!(
                fused.iter().all(|hit| in_scope(&node_ids).contains(&hit.0)),
                "{scope}"
            );
            let bound = node_input().hybrid_search(
                "Doc",
                vector_arm(4usize),
                text_arm(QUERY_TEXT, 4usize),
                8usize,
                RrfK::DEFAULT,
                Some(value::PropertyInput::param("tenant")),
            );
            assert_eq!(
                hits(
                    &query_hits(
                        &nodes,
                        bound,
                        consistency,
                        &[("tenant", query::QueryValue::String(scope.to_string()))],
                    )
                    .await
                    .unwrap()
                ),
                fused
            );

            let fused = assert_fuses_its_arms(
                &edges,
                cites_within(edge_input, [4, 4, 8], 60, Some(scope)),
                consistency,
                &[],
                (60, 8),
            )
            .await;
            assert!(!fused.is_empty());
            assert!(
                fused.iter().all(|hit| in_scope(&edge_ids).contains(&hit.0)),
                "{scope}"
            );
        }
    }
    nodes.close().await.unwrap();
    edges.close().await.unwrap();
}

/// A write batch's prefiltered step ranks documents created earlier in the
/// batch, and the same read returns the same rows every time.
#[tokio::test]
async fn within_steps_rank_batch_writes_and_are_deterministic() {
    let db = open(
        "hybrid-within-write-batch",
        config::IndexOperationQueueTuning::default(),
        properties::ElementKind::Node,
        None,
    )
    .await;
    seed_tie(&db).await;
    add_docs(&db, &mixed_docs(|_| "t0")).await;
    let docs = || traversal::g().n_with_label("Doc");
    let [hybrid, vector, text] = doc_within(docs, QUERY_TEXT, [3, 3, 6], 60, None);
    let result = write(
        &db,
        batch::write_batch()
            .var_as(
                "added",
                traversal::g().add_n("Doc", doc("graph graph graph", Some([1.0, 0.0]), "t0")),
            )
            .var_as("hybrid", hybrid)
            .var_as("vector", vector)
            .var_as("text", text)
            .returning(["added", "hybrid", "vector", "text"]),
    )
    .await;
    let fused = hits(&result["hybrid"]);
    assert_eq!(
        fused,
        fusion(&result["vector"], &result["text"], 60, 6),
        "{result}"
    );
    assert_eq!(fused[0].0, result["added"][0]["$id"].as_u64().unwrap());

    let run = || async {
        let [hybrid, ..] = doc_within(docs, QUERY_TEXT, [6, 6, 12], 60, None);
        query_hits(&db, hybrid, query::SearchConsistency::Strong, &[])
            .await
            .unwrap()
    };
    let first = run().await;
    for _ in 0..20 {
        assert_eq!(run().await, first);
    }
    db.close().await.unwrap();
}
