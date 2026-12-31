//! Hybrid search contracts reached through public request JSON.
//!
//! Every request here is serialized and parsed back as wire JSON before it
//! runs. A hybrid step returns exactly the reciprocal rank fusion of the
//! vector and BM25 searches it names, as those searches answer in the same
//! request: rows carry `$rrf_score`, plus `$distance` / `$score` from the arms
//! that found them, in sorted key order. A count outside the hybrid count
//! rules fails with `invalid_search_result_count`, and one that is negative or
//! not an integer with `invalid_search_result_count_expression`, whether
//! literal or bound through parameters. Tenant-scoped indexes created through
//! DDL partition both arms, and results survive a disk reopen.

use std::collections::BTreeMap;
use std::num::NonZeroUsize;
use std::sync::Arc;

use db::query_service::HelixQueryService;
use db::{HelixDB, HelixDbSource};
use helix_ast::batch;
use helix_ast::error_code::QueryErrorCode;
use helix_ast::expr::{Expr, StreamBound};
use helix_ast::graph::{EdgeRef, NodeRef};
use helix_ast::hybrid::{HybridTextArm, HybridVectorArm, RrfK};
use helix_ast::index::VectorDistanceMetric;
use helix_ast::projection::BindingProjection;
use helix_ast::query::{QueryRequest, QueryValue};
use helix_ast::traversal::{self, OnEdges, OnNodes, ReadOnly, Traversal, TraversalState};
use helix_ast::value::{PropertyInput, PropertyValue};

const QUERY_VECTOR: [f32; 2] = [1.0, 0.0];
const QUERY_TEXT: &str = "graph";

/// The documents, in creation order. Node `i` is document `i`; `CITES` edge
/// `i` runs from node `i` to node `(i + 1) % 5` and carries the same
/// properties.
///
/// For the vector `[1, 0]` and the text `graph`, the two best vectors are
/// documents 0 and 1 and the two best BM25 matches are documents 2 and 0, so
/// a hybrid search with both `k = 2` ranks document 0 from both arms,
/// document 2 from text alone and document 1 from vector alone.
const DOCS: [(&str, Option<[f32; 2]>, &str); 5] = [
    ("graph databases", Some([1.0, 0.0]), "acme"),
    ("vector search engines", Some([0.9, 0.1]), "acme"),
    ("graph graph graph", None, "acme"),
    ("graph rank fusion", Some([0.0, 1.0]), "globex"),
    ("unrelated words", Some([0.5, 0.5]), "globex"),
];

/// A request as a client sends it: serialized and parsed back.
fn wire(request: QueryRequest) -> QueryRequest {
    let json = request.to_json_string().expect("request serializes");
    QueryRequest::from_json_slice(json.as_bytes()).expect("wire request parses")
}

/// Opens an in-memory database named `name` with the documents as `Doc`
/// nodes and `CITES` edges, then creates vector and text indexes on both
/// through DDL, scoped by `tenant` when it is set.
async fn open_seeded(name: &str, tenant: Option<&str>) -> HelixDB {
    let db = HelixDB::open(HelixDbSource::InMemory {
        database: name.to_owned(),
    })
    .await
    .expect("hybrid fixture opens");
    seed(&db, tenant).await;
    db
}

/// Writes the documents, then creates and activates their indexes.
async fn seed(db: &HelixDB, tenant: Option<&str>) {
    let properties = |(body, embedding, tenant): (&str, Option<[f32; 2]>, &str)| {
        [
            Some(("body", PropertyInput::from(body))),
            embedding.map(|embedding| ("embedding", PropertyInput::from(embedding.to_vec()))),
            Some(("tenant", PropertyInput::from(tenant))),
        ]
        .into_iter()
        .flatten()
        .collect::<Vec<_>>()
    };
    let write = DOCS
        .into_iter()
        .enumerate()
        .fold(batch::write_batch(), |write, (id, doc)| {
            write.var_as(
                &format!("d{id}"),
                traversal::g().add_n("Doc", properties(doc)),
            )
        });
    let write = DOCS
        .into_iter()
        .enumerate()
        .fold(write, |write, (id, doc)| {
            write.var_as(
                &format!("c{id}"),
                traversal::g().n(NodeRef::var(format!("d{id}"))).add_e(
                    "CITES",
                    NodeRef::var(format!("d{}", (id + 1) % DOCS.len())),
                    properties(doc),
                ),
            )
        });
    db.query(wire(QueryRequest::write(
        write.returning(Vec::<String>::new()),
    )))
    .await
    .expect("documents are committed");
    create_indexes(db, "Doc", "CITES", tenant, tenant).await;
}

/// Creates a vector index on `embedding` scoped by `vector_tenant` and a
/// text index on `body` scoped by `text_tenant`, for `node_label` nodes and
/// `edge_label` edges, and waits for each to activate.
async fn create_indexes(
    db: &HelixDB,
    node_label: &str,
    edge_label: &str,
    vector_tenant: Option<&str>,
    text_tenant: Option<&str>,
) {
    let dimension = NonZeroUsize::new(2).expect("nonzero dimension");
    let metric = VectorDistanceMetric::Euclidean;
    let ddl = [
        traversal::g().create_vector_index_nodes(
            node_label,
            "embedding",
            dimension,
            metric,
            vector_tenant,
        ),
        traversal::g().create_text_index_nodes(node_label, "body", text_tenant),
        traversal::g().create_vector_index_edges(
            edge_label,
            "embedding",
            dimension,
            metric,
            vector_tenant,
        ),
        traversal::g().create_text_index_edges(edge_label, "body", text_tenant),
    ];
    for create in ddl {
        let receipt = db
            .query(wire(QueryRequest::write(
                batch::write_batch()
                    .var_as("operation", create)
                    .returning(["operation"]),
            )))
            .await
            .expect("index is accepted");
        let Some(operation_id) = receipt["operation"]["operation_id"].as_str() else {
            panic!("an accepted index has an operation ID: {receipt}");
        };
        super::await_index_operation_success(db, operation_id, "hybrid index").await;
    }
}

/// Reads each `(name, traversal)` in one request with `params`.
async fn read_all<S: TraversalState>(
    db: &HelixDB,
    reads: impl IntoIterator<Item = (&'static str, Traversal<S, ReadOnly>)>,
    params: &[(&str, QueryValue)],
) -> db::error::Result<serde_json::Value> {
    let (read, names) = reads.into_iter().fold(
        (batch::read_batch(), Vec::new()),
        |(read, mut names), (name, traversal)| {
            names.push(name.to_owned());
            (read.var_as(name, traversal), names)
        },
    );
    let request = params.iter().cloned().fold(
        QueryRequest::read(read.returning(names)),
        |request, (name, value)| request.with_parameter_value(name, value),
    );
    db.query(wire(request)).await
}

/// The reciprocal rank fusion of the `vector` and `text` rows, as response
/// rows: each scores `Σ 1 / (rrf_k + rank)` over the arms that rank it,
/// vector first, and carries those arms' `$distance` / `$score`; best first,
/// ties by ID, at most `limit`.
fn fusion(
    vector: &serde_json::Value,
    text: &serde_json::Value,
    rrf_k: u32,
    limit: usize,
) -> serde_json::Value {
    let mut fused = BTreeMap::<u64, serde_json::Map<String, serde_json::Value>>::new();
    for (rows, annotation) in [(vector, "$distance"), (text, "$score")] {
        let rows = rows
            .as_array()
            .unwrap_or_else(|| panic!("search rows: {rows}"));
        for (row, rank) in rows.iter().zip(1_u32..) {
            let id = row["$id"].as_u64().expect("row ID");
            let hit = fused.entry(id).or_insert_with(|| {
                serde_json::Map::from_iter([
                    ("$id".to_owned(), id.into()),
                    ("$rrf_score".to_owned(), 0.0.into()),
                ])
            });
            let score = hit["$rrf_score"].as_f64().expect("score") + 1.0 / f64::from(rrf_k + rank);
            hit.insert("$rrf_score".to_owned(), score.into());
            hit.insert(annotation.to_owned(), row[annotation].clone());
        }
    }
    let key = |row: &serde_json::Map<String, serde_json::Value>| {
        (
            row["$rrf_score"].as_f64().expect("score"),
            row["$id"].as_u64().expect("ID"),
        )
    };
    let mut rows = fused.into_values().collect::<Vec<_>>();
    rows.sort_by(|left, right| {
        let ((left_score, left_id), (right_score, right_id)) = (key(left), key(right));
        right_score
            .total_cmp(&left_score)
            .then(left_id.cmp(&right_id))
    });
    rows.truncate(limit);
    serde_json::Value::Array(rows.into_iter().map(serde_json::Value::Object).collect())
}

/// Runs `[hybrid, vector, text]` in one request with `params`, asserts the
/// hybrid rows are the fusion of the single searches, and returns them.
async fn assert_fuses<S: TraversalState>(
    db: &HelixDB,
    [hybrid, vector, text]: [Traversal<S, ReadOnly>; 3],
    params: &[(&str, QueryValue)],
    (rrf_k, limit): (u32, usize),
) -> serde_json::Value {
    let result = read_all(
        db,
        [("hybrid", hybrid), ("vector", vector), ("text", text)],
        params,
    )
    .await
    .unwrap_or_else(|error| panic!("hybrid read fails: {error}"));
    assert_eq!(
        result["hybrid"],
        fusion(&result["vector"], &result["text"], rrf_k, limit),
        "{result}"
    );
    result["hybrid"].clone()
}

fn ids(rows: &serde_json::Value) -> Vec<u64> {
    rows.as_array()
        .unwrap_or_else(|| panic!("rows: {rows}"))
        .iter()
        .map(|row| row["$id"].as_u64().expect("row ID"))
        .collect()
}

/// A hybrid `Doc` source over `tenant`, with the single searches it fuses.
fn doc_searches(
    [vector_k, text_k, limit]: [usize; 3],
    rrf_k: u32,
    tenant: Option<PropertyInput>,
) -> [Traversal<OnNodes, ReadOnly>; 3] {
    [
        traversal::g().hybrid_search_nodes(
            "Doc",
            HybridVectorArm::new("embedding", QUERY_VECTOR.to_vec(), vector_k),
            HybridTextArm::new("body", QUERY_TEXT, text_k),
            limit,
            RrfK::new(rrf_k).expect("positive rrf_k"),
            tenant.clone(),
        ),
        traversal::g().vector_search_nodes_with(
            "Doc",
            "embedding",
            QUERY_VECTOR.to_vec(),
            vector_k,
            tenant.clone(),
        ),
        traversal::g().text_search_nodes_with("Doc", "body", QUERY_TEXT, text_k, tenant),
    ]
}

/// A hybrid `CITES` source over `tenant`, with the single searches it fuses.
fn cites_searches(
    [vector_k, text_k, limit]: [usize; 3],
    tenant: Option<PropertyInput>,
) -> [Traversal<OnEdges, ReadOnly>; 3] {
    [
        traversal::g().hybrid_search_edges(
            "CITES",
            HybridVectorArm::new("embedding", QUERY_VECTOR.to_vec(), vector_k),
            HybridTextArm::new("body", QUERY_TEXT, text_k),
            limit,
            RrfK::DEFAULT,
            tenant.clone(),
        ),
        traversal::g().vector_search_edges_with(
            "CITES",
            "embedding",
            QUERY_VECTOR.to_vec(),
            vector_k,
            tenant.clone(),
        ),
        traversal::g().text_search_edges_with("CITES", "body", QUERY_TEXT, text_k, tenant),
    ]
}

/// A prefiltered hybrid search over the `scope` nodes, with the restricted
/// single searches it fuses.
fn doc_within(
    scope: &[u64],
    [vector_k, text_k, limit]: [usize; 3],
    tenant: Option<&str>,
) -> [Traversal<OnNodes, ReadOnly>; 3] {
    let scope = || traversal::g().n(NodeRef::ids(scope.to_vec()));
    let tenant = || tenant.map(PropertyValue::from);
    [
        scope().hybrid_search(
            "Doc",
            HybridVectorArm::new("embedding", QUERY_VECTOR.to_vec(), vector_k),
            HybridTextArm::new("body", QUERY_TEXT, text_k),
            limit,
            RrfK::DEFAULT,
            tenant().map(PropertyInput::Value),
        ),
        scope().vector_search(
            "Doc",
            "embedding",
            QUERY_VECTOR.to_vec(),
            vector_k,
            tenant(),
        ),
        scope().text_search("Doc", "body", QUERY_TEXT, text_k, tenant()),
    ]
}

/// The response bytes list each row's annotations in sorted key order
/// (`$distance`, `$id`, `$rrf_score`, `$score`), omitting the annotation of
/// an arm that did not find the row; scores are the fusion of the single
/// searches' ranks, bit for bit.
#[tokio::test]
async fn hybrid_rows_serialize_their_annotations_in_sorted_key_order() {
    let db = Arc::new(open_seeded("hybrid-response-bytes", None).await);
    let [hybrid, vector, text] = doc_searches([2, 2, 4], 60, None);
    let request = QueryRequest::read(
        batch::read_batch()
            .var_as("hits", hybrid)
            .var_as("vector", vector)
            .var_as("text", text)
            .returning(["hits", "text", "vector"]),
    );
    let response = HelixQueryService::new(Arc::clone(&db))
        .execute_query(wire(request))
        .await
        .expect("hybrid read succeeds");
    let bytes = std::str::from_utf8(response.json_bytes()).expect("UTF-8 response");
    let parsed: serde_json::Value = serde_json::from_str(bytes).expect("JSON response");
    assert_eq!(ids(&parsed["vector"]), [0, 1]);
    assert_eq!(ids(&parsed["text"]), [2, 0]);

    let number = |value: &serde_json::Value| serde_json::to_string(value).expect("number");
    let (distance, score) = (
        |id: usize| number(&parsed["vector"][id]["$distance"]),
        |id: usize| number(&parsed["text"][id]["$score"]),
    );
    let rrf = |terms: &[u32]| {
        number(
            &terms
                .iter()
                .fold(0.0, |sum, rank| sum + 1.0 / f64::from(60 + rank))
                .into(),
        )
    };
    let expected = format!(
        concat!(
            r#"{{"hits":["#,
            r#"{{"$distance":{d0},"$id":0,"$rrf_score":{r0},"$score":{s0}}},"#,
            r#"{{"$id":2,"$rrf_score":{r2},"$score":{s2}}},"#,
            r#"{{"$distance":{d1},"$id":1,"$rrf_score":{r1}}}"#,
            r#"],"text":"#,
        ),
        d0 = distance(0),
        r0 = rrf(&[1, 2]),
        s0 = score(1),
        r2 = rrf(&[1]),
        s2 = score(0),
        d1 = distance(1),
        r1 = rrf(&[2]),
    );
    assert!(bytes.starts_with(&expected), "{bytes}\n{expected}");
    assert_eq!(
        parsed["hits"],
        fusion(&parsed["vector"], &parsed["text"], 60, 4)
    );
    db.close().await.expect("hybrid fixture closes");
}

/// Node and edge sources and the prefiltered form fuse their single searches
/// for any `rrf_k` and `limit`; a request that omits `rrf_k` uses 60, and a
/// zero `rrf_k` is not a valid request.
#[tokio::test]
async fn hybrid_steps_fuse_the_single_searches_of_the_same_request() {
    let db = open_seeded("hybrid-fusion", None).await;
    for rrf_k in [1, 60, 1_000] {
        for limit in [1, 3, 8] {
            assert_fuses(
                &db,
                doc_searches([4, 4, limit], rrf_k, None),
                &[],
                (rrf_k, limit),
            )
            .await;
        }
    }
    let edges = assert_fuses(&db, cites_searches([3, 3, 6], None), &[], (60, 6)).await;
    assert!(!ids(&edges).is_empty());
    let within = assert_fuses(
        &db,
        doc_within(&[4, 3, 2, 1], [3, 3, 6], None),
        &[],
        (60, 6),
    )
    .await;
    assert!(
        ids(&within).iter().all(|id| [1, 2, 3, 4].contains(id)),
        "{within}"
    );
    let edge_scope = ids(&edges);
    let [hybrid, vector, text] = [
        traversal::g()
            .e(EdgeRef::ids(edge_scope.clone()))
            .hybrid_search(
                "CITES",
                HybridVectorArm::new("embedding", QUERY_VECTOR.to_vec(), 2),
                HybridTextArm::new("body", QUERY_TEXT, 2),
                4,
                RrfK::DEFAULT,
                None,
            ),
        traversal::g()
            .e(EdgeRef::ids(edge_scope.clone()))
            .vector_search("CITES", "embedding", QUERY_VECTOR.to_vec(), 2, None),
        traversal::g()
            .e(EdgeRef::ids(edge_scope))
            .text_search("CITES", "body", QUERY_TEXT, 2, None),
    ];
    assert_fuses(&db, [hybrid, vector, text], &[], (60, 4)).await;

    let [with_default, ..] = doc_searches([4, 4, 6], 60, None);
    let json = QueryRequest::read(
        batch::read_batch()
            .var_as("hits", with_default)
            .returning(["hits"]),
    )
    .to_json_string()
    .expect("request serializes");
    assert!(json.contains(r#""rrf_k":60,"#), "{json}");
    let omitted = json.replace(r#""rrf_k":60,"#, "");
    let omitted = db
        .query(QueryRequest::from_json_slice(omitted.as_bytes()).expect("rrf_k is optional"))
        .await
        .expect("omitted rrf_k runs");
    let explicit = db
        .query(QueryRequest::from_json_slice(json.as_bytes()).expect("request parses"))
        .await
        .expect("explicit rrf_k runs");
    assert_eq!(omitted, explicit);
    let zero = json.replace(r#""rrf_k":60,"#, r#""rrf_k":0,"#);
    assert!(
        QueryRequest::from_json_slice(zero.as_bytes()).is_err(),
        "a zero rrf_k is rejected while parsing"
    );
    db.close().await.expect("hybrid fixture closes");
}

/// A binding after a hybrid step keeps `$rrf_score` and the arms'
/// annotations for binding projections; a binding made before it snapshots
/// the row without them.
#[tokio::test]
async fn bindings_after_a_hybrid_step_project_its_scores() {
    let db = open_seeded("hybrid-bindings", None).await;
    let alias =
        |binding: &str, property: &str| format!("{binding}_{}", property.trim_start_matches('$'));
    let projections = |binding: &str| {
        ["$id", "$rrf_score", "$distance", "$score"]
            .into_iter()
            .map(|property| BindingProjection::binding(binding, property, alias(binding, property)))
            .collect::<Vec<_>>()
    };
    // The unbound hybrid rows, each key renamed to its `hit` projection alias.
    let projected_as_hit = |rows: &serde_json::Value| {
        rows.as_array()
            .expect("hybrid rows")
            .iter()
            .map(|row| {
                row.as_object()
                    .expect("hybrid row")
                    .iter()
                    .map(|(key, value)| (alias("hit", key), value.clone()))
                    .collect::<serde_json::Map<_, _>>()
            })
            .collect::<Vec<_>>()
    };
    let scope = [0, 1, 2, 3, 4];
    let within = || {
        traversal::g()
            .n(NodeRef::ids(scope))
            .bind("before")
            .hybrid_search(
                "Doc",
                HybridVectorArm::new("embedding", QUERY_VECTOR.to_vec(), 2),
                HybridTextArm::new("body", QUERY_TEXT, 2),
                4,
                RrfK::DEFAULT,
                None,
            )
    };
    // Unbound rows: a returned row that carries bindings serializes as its
    // bindings and current element, without annotations.
    let [source, ..] = doc_searches([2, 2, 4], 60, None);
    let [unbound_within, ..] = doc_within(&scope, [2, 2, 4], None);
    let rows = read_all(&db, [("source", source), ("within", unbound_within)], &[])
        .await
        .expect("hybrid rows read");
    assert_eq!(ids(&rows["source"]), [0, 2, 1]);
    assert_eq!(ids(&rows["within"]), [0, 2, 1]);

    let [source, ..] = doc_searches([2, 2, 4], 60, None);
    let projected = db
        .query(wire(QueryRequest::read(
            batch::read_batch()
                .var_as(
                    "source",
                    source.bind("hit").project_bindings(projections("hit")),
                )
                .var_as(
                    "within",
                    within().bind("hit").project_bindings(
                        projections("hit")
                            .into_iter()
                            .chain(projections("before"))
                            .collect(),
                    ),
                )
                .returning(["source", "within"]),
        )))
        .await
        .expect("projected hybrid rows read");
    assert_eq!(
        projected["source"],
        serde_json::json!(projected_as_hit(&rows["source"]))
    );
    let within = projected_as_hit(&rows["within"])
        .into_iter()
        .map(|mut row| {
            let id = row["hit_id"].clone();
            row.insert("before_id".to_owned(), id);
            row
        })
        .collect::<Vec<_>>();
    assert_eq!(projected["within"], serde_json::json!(within));
    db.close().await.expect("hybrid fixture closes");
}

/// The source and prefiltered forms share one validation contract: a count
/// outside the hybrid count rules fails with `invalid_search_result_count`,
/// and one that is negative or not an integer with
/// `invalid_search_result_count_expression`, whether literal (at planning) or
/// bound through parameters (when read).
#[tokio::test]
async fn hybrid_counts_fail_with_the_search_result_count_codes() {
    let db = open_seeded("hybrid-count-errors", None).await;
    // The source form, then the prefiltered form over `scope`.
    let form = |scope: Option<[u64; 3]>,
                vector: HybridVectorArm,
                text: HybridTextArm,
                limit: StreamBound| match scope {
        None => traversal::g().hybrid_search_nodes("Doc", vector, text, limit, RrfK::DEFAULT, None),
        Some(scope) => traversal::g().n(NodeRef::ids(scope)).hybrid_search(
            "Doc",
            vector,
            text,
            limit,
            RrfK::DEFAULT,
            None,
        ),
    };
    let vector = |k: StreamBound| HybridVectorArm::with("embedding", QUERY_VECTOR.to_vec(), k);
    let text = |k: StreamBound| HybridTextArm::with("body", QUERY_TEXT, k);
    let literal = StreamBound::Literal;
    let param = |name: &str| StreamBound::Expr(Expr::param(name));
    let int = QueryValue::I64;

    for scope in [None, Some([0, 1, 2])] {
        for (shape, [vector_k, text_k, limit], code, message) in [
            (
                "zero vector k",
                [literal(0), literal(5), literal(1)],
                QueryErrorCode::InvalidSearchResultCount,
                "vector search result count must be positive, got 0",
            ),
            (
                "text k above 800",
                [literal(5), literal(801), literal(1)],
                QueryErrorCode::InvalidSearchResultCount,
                "hybrid search text k must be at most 800, got 801",
            ),
            (
                "zero limit",
                [literal(5), literal(5), literal(0)],
                QueryErrorCode::InvalidSearchResultCount,
                "hybrid search limit must be positive, got 0",
            ),
            (
                "limit above the arms",
                [literal(5), literal(5), literal(11)],
                QueryErrorCode::InvalidSearchResultCount,
                "hybrid search limit must be at most the 10 results its arms return, got 11",
            ),
            (
                "limit above any parameter-bound arms",
                [param("vk"), literal(10), literal(811)],
                QueryErrorCode::InvalidSearchResultCount,
                "hybrid search limit must be at most the 810 results its arms return, got 811",
            ),
            (
                "string limit",
                [
                    literal(5),
                    literal(5),
                    StreamBound::Expr(Expr::Constant(PropertyValue::from("5"))),
                ],
                QueryErrorCode::InvalidSearchResultCountExpression,
                "hybrid search limit must be",
            ),
        ] {
            let error = read_all(
                &db,
                [("hits", form(scope, vector(vector_k), text(text_k), limit))],
                &[],
            )
            .await
            .expect_err(shape);
            assert_eq!(error.error_code(), code, "{shape}: {error}");
            assert!(error.to_string().contains(message), "{shape}: {error}");
        }

        let search = || {
            form(
                scope,
                vector(param("vk")),
                text(param("tk")),
                param("limit"),
            )
        };
        let literal_rows = read_all(
            &db,
            [(
                "hits",
                form(scope, vector(literal(2)), text(literal(3)), literal(4)),
            )],
            &[],
        )
        .await
        .expect("literal counts read");
        let bound_rows = read_all(
            &db,
            [("hits", search())],
            &[("vk", int(2)), ("tk", int(3)), ("limit", int(4))],
        )
        .await
        .expect("bound counts read");
        assert_eq!(bound_rows, literal_rows);
        for (shape, params, code, message) in [
            (
                "vector k above 800",
                [int(801), int(4), int(5)],
                QueryErrorCode::InvalidSearchResultCount,
                "hybrid search vector k must be at most 800, got 801",
            ),
            (
                "text k above 800",
                [int(4), int(801), int(5)],
                QueryErrorCode::InvalidSearchResultCount,
                "hybrid search text k must be at most 800, got 801",
            ),
            (
                "zero text k",
                [int(4), int(0), int(1)],
                QueryErrorCode::InvalidSearchResultCount,
                "text search result count must be positive, got 0",
            ),
            (
                "negative vector k",
                [int(-1), int(4), int(1)],
                QueryErrorCode::InvalidSearchResultCountExpression,
                "vector search result count must be positive integer",
            ),
            (
                "zero limit",
                [int(4), int(5), int(0)],
                QueryErrorCode::InvalidSearchResultCount,
                "hybrid search limit must be positive, got 0",
            ),
            (
                "limit above the arms",
                [int(4), int(5), int(10)],
                QueryErrorCode::InvalidSearchResultCount,
                "hybrid search limit must be at most the 9 results its arms return, got 10",
            ),
            (
                "string limit",
                [int(4), int(5), QueryValue::String("5".to_owned())],
                QueryErrorCode::InvalidSearchResultCountExpression,
                "hybrid search limit must be positive integer",
            ),
        ] {
            let [vk, tk, limit] = params;
            let error = read_all(
                &db,
                [("hits", search())],
                &[("vk", vk), ("tk", tk), ("limit", limit)],
            )
            .await
            .expect_err(shape);
            assert_eq!(error.error_code(), code, "{shape}: {error}");
            assert!(error.to_string().contains(message), "{shape}: {error}");
        }
        let error = read_all(&db, [("hits", search())], &[("vk", int(4)), ("tk", int(5))])
            .await
            .expect_err("an unbound limit");
        assert_eq!(
            error.error_code(),
            QueryErrorCode::UnboundParameter,
            "{error}"
        );
    }
    db.close().await.expect("hybrid fixture closes");
}

/// Arms fail planning like their single searches, in the source and the
/// prefiltered form: a missing index, a query of the wrong kind, or a tenant
/// the indexes cannot take. Arms whose indexes are scoped differently cannot
/// be fused.
#[tokio::test]
async fn hybrid_arms_fail_planning_with_their_index_and_tenant_codes() {
    let db = open_seeded("hybrid-arm-errors", None).await;
    create_indexes(&db, "Mixed", "MIXED", Some("org"), Some("tenant")).await;
    create_indexes(&db, "Scoped", "SCOPED", Some("tenant"), Some("tenant")).await;
    create_indexes(&db, "Half", "HALF", Some("tenant"), None).await;
    for scope in [None, Some([0, 1, 2])] {
        // The source form, then the prefiltered form over `scope`.
        let search = |label: &str, vector: HybridVectorArm, text: HybridTextArm, tenant| match scope
        {
            None => {
                traversal::g().hybrid_search_nodes(label, vector, text, 5, RrfK::DEFAULT, tenant)
            }
            Some(scope) => traversal::g().n(NodeRef::ids(scope)).hybrid_search(
                label,
                vector,
                text,
                5,
                RrfK::DEFAULT,
                tenant,
            ),
        };
        let vector = || HybridVectorArm::new("embedding", QUERY_VECTOR.to_vec(), 5);
        let text = || HybridTextArm::new("body", QUERY_TEXT, 5);
        let acme = || Some(PropertyInput::from("acme"));
        for (shape, hits, code) in [
            (
                "missing vector index",
                search(
                    "Doc",
                    HybridVectorArm::new("missing", QUERY_VECTOR.to_vec(), 5),
                    text(),
                    None,
                ),
                QueryErrorCode::IndexNotFound,
            ),
            (
                "missing text index",
                search(
                    "Doc",
                    vector(),
                    HybridTextArm::new("missing", QUERY_TEXT, 5),
                    None,
                ),
                QueryErrorCode::IndexNotFound,
            ),
            (
                "numeric query text",
                search(
                    "Doc",
                    vector(),
                    HybridTextArm::with("body", PropertyInput::from(7_i64), 5),
                    None,
                ),
                QueryErrorCode::InvalidSearchInput,
            ),
            (
                "tenant on unscoped indexes",
                search("Doc", vector(), text(), acme()),
                QueryErrorCode::InvalidSearchTenant,
            ),
            (
                "indexes scoped by different properties",
                search("Mixed", vector(), text(), acme()),
                QueryErrorCode::InvalidSearchTenant,
            ),
            (
                "a scoped and an unscoped index",
                search("Half", vector(), text(), None),
                QueryErrorCode::InvalidSearchTenant,
            ),
            (
                "null tenant",
                search(
                    "Scoped",
                    vector(),
                    text(),
                    Some(PropertyInput::Value(PropertyValue::Null)),
                ),
                QueryErrorCode::InvalidSearchTenantValue,
            ),
        ] {
            let error = read_all(&db, [("hits", hits)], &[]).await.expect_err(shape);
            assert_eq!(error.error_code(), code, "{scope:?} {shape}: {error}");
        }
    }
    db.close().await.expect("hybrid fixture closes");
}

/// Tenant-scoped indexes created through DDL partition both arms of node and
/// edge sources and of the prefiltered form, for literal and parameter-bound
/// tenants; a tenant with no documents gets no rows.
#[tokio::test]
async fn ddl_tenant_indexes_partition_both_arms() {
    let db = open_seeded("hybrid-tenants", Some("tenant")).await;
    let tenant_of = |id: u64| DOCS[usize::try_from(id).expect("small ID")].2;
    for tenant in ["acme", "globex"] {
        let literal = Some(PropertyInput::from(tenant));
        let nodes = assert_fuses(
            &db,
            doc_searches([5, 5, 10], 60, literal.clone()),
            &[],
            (60, 10),
        )
        .await;
        assert!(!ids(&nodes).is_empty(), "{tenant}");
        assert!(
            ids(&nodes).into_iter().all(|id| tenant_of(id) == tenant),
            "{tenant}: {nodes}"
        );
        let bound = assert_fuses(
            &db,
            doc_searches([5, 5, 10], 60, Some(PropertyInput::param("tenant"))),
            &[("tenant", QueryValue::String(tenant.to_owned()))],
            (60, 10),
        )
        .await;
        assert_eq!(bound, nodes, "{tenant}");

        // Edge `i` carries document `i`'s tenant.
        let edges = assert_fuses(&db, cites_searches([5, 5, 10], literal), &[], (60, 10)).await;
        assert_eq!(ids(&edges).len(), ids(&nodes).len(), "{tenant}: {edges}");

        let within = assert_fuses(
            &db,
            doc_within(&[0, 1, 2, 3, 4], [5, 5, 10], Some(tenant)),
            &[],
            (60, 10),
        )
        .await;
        assert_eq!(ids(&within), ids(&nodes), "{tenant}");
    }
    for empty in [
        doc_searches([5, 5, 10], 60, Some(PropertyInput::from("nobody"))),
        doc_within(&[0, 1, 2, 3, 4], [5, 5, 10], Some("nobody")),
    ] {
        assert_eq!(
            assert_fuses(&db, empty, &[], (60, 10)).await,
            serde_json::json!([])
        );
    }

    // Without a tenant value both arms fail when they run, and the vector
    // arm's error is returned.
    for [hybrid, ..] in [
        doc_searches([5, 5, 10], 60, None),
        doc_within(&[0, 1, 2, 3, 4], [5, 5, 10], None),
    ] {
        let error = read_all(&db, [("hits", hybrid)], &[])
            .await
            .expect_err("partitioned indexes need a tenant value");
        assert_eq!(error.error_code(), QueryErrorCode::InvalidQuery, "{error}");
        assert!(
            error.to_string().contains(
                "vector search for Doc:embedding requires tenant value for partition property 'tenant'"
            ),
            "{error}"
        );
    }
    db.close().await.expect("hybrid fixture closes");
}

/// A disk-backed database answers the same hybrid rows after it is closed
/// and reopened.
#[tokio::test]
async fn hybrid_rows_survive_a_disk_reopen() {
    let root = tempfile::tempdir().expect("temporary database root");
    let source = || HelixDbSource::Disk {
        root: root.path().to_path_buf(),
        database: "hybrid-disk".to_owned(),
    };

    let db = HelixDB::open(source()).await.expect("disk database opens");
    seed(&db, None).await;
    let before = disk_rows(&db).await;
    assert!(
        before.iter().all(|rows| !ids(rows).is_empty()),
        "{before:?}"
    );
    db.close().await.expect("disk database closes");

    let db = HelixDB::open(source())
        .await
        .expect("disk database reopens");
    assert_eq!(disk_rows(&db).await, before);
    db.close().await.expect("disk database closes");
}

/// The node source, prefiltered and edge source hybrid rows, each checked
/// against the fusion of its single searches.
async fn disk_rows(db: &HelixDB) -> [serde_json::Value; 3] {
    [
        assert_fuses(db, doc_searches([3, 3, 5], 60, None), &[], (60, 5)).await,
        assert_fuses(
            db,
            doc_within(&[0, 1, 2, 3, 4], [3, 3, 5], None),
            &[],
            (60, 5),
        )
        .await,
        assert_fuses(db, cites_searches([3, 3, 5], None), &[], (60, 5)).await,
    ]
}
