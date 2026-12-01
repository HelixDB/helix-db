//! Grep step contracts reached through public requests.
//!
//! Grep is a row-preserving filter: these tests pin that it keeps scope order,
//! duplicates and upstream annotations, drops other labels and non-string
//! values, annotates kept rows with code-point spans, validates literal and
//! parameter patterns with one error code, and returns the same rows whether
//! it runs whole (dispatch) or under a downstream window (pull).

use db::{HelixDB, HelixDbSource};
use helix_ast::batch;
use helix_ast::error_code::QueryErrorCode;
use helix_ast::expr::Predicate;
use helix_ast::graph::NodeRef;
use helix_ast::grep::GrepPattern;
use helix_ast::index::IndexSpec;
use helix_ast::projection::{BindingProjection, PropertyProjection};
use helix_ast::query::{QueryRequest, QueryValue};
use helix_ast::traversal::{self, OnNodes, ReadOnly, Traversal};
use helix_ast::value::{PropertyInput, PropertyValue};

/// Node and edge IDs follow creation order in a fresh database.
///
/// | node | label     | parent | section    | text                                            |
/// |------|-----------|--------|------------|-------------------------------------------------|
/// | 0    | Paper     |        |            | abstract `olaparib in BRCA1 carriers trial`     |
/// | 1    | Paper     |        |            | abstract `olaparib olaparib olaparib BRCA2`     |
/// | 2    | Paragraph | 0      | METHODS    | `Patients were enrolled (NCT01234567) ...`      |
/// | 3    | Paragraph | 0      | RESULTS    | `The variant c.68_69delAG was found; ...`       |
/// | 4    | Paragraph | 0      | RESULTS    | `No variants. cX68_69delAG is a decoy.`         |
/// | 5    | Paragraph | 0      | DISCUSSION | `Café 😀 NCT07654321 and nct00000001.`          |
/// | 6    | Paragraph | 0      | RESULTS    | (no text)                                       |
/// | 7    | Paragraph | 1      | METHODS    | I64 `42`                                        |
/// | 8    | Paragraph | 1      | RESULTS    | three `c.68_69delAG`                            |
/// | 9    | Figure    | 1      | RESULTS    | `c.68_69delAG in a figure`                      |
///
/// Edges: `0: CITES 0->1 note "cites NCT01234567"`, then `HAS_PARAGRAPH`
/// from each paper to its paragraphs in ID order, then `NEXT` chains
/// `2->3->4->5->6` and `7->8`. Paper abstracts carry an active text index.
pub(super) async fn seed_papers(db: &HelixDB) {
    let paper = |pmcid: &str, text: &str| {
        traversal::g().add_n(
            "Paper",
            vec![
                ("pmcid", PropertyInput::from(pmcid)),
                ("abstract", PropertyInput::from(text)),
            ],
        )
    };
    let paragraph = |label: &str, section: &str, ordinal: i64, text: Option<PropertyValue>| {
        let mut properties = vec![
            ("section_type", PropertyInput::from(section)),
            ("ordinal", PropertyInput::from(ordinal)),
        ];
        properties.extend(text.map(|text| ("text", PropertyInput::Value(text))));
        traversal::g().add_n(label, properties)
    };
    let text = |text: &str| Some(PropertyValue::String(text.to_owned()));
    let link = |from: &str, label: &str, to: &str| {
        traversal::g().n(NodeRef::var(from)).add_e(
            label,
            NodeRef::var(to),
            Vec::<(&str, PropertyInput)>::new(),
        )
    };
    let mut write = batch::write_batch()
        .var_as("p0", paper("PMC1", "olaparib in BRCA1 carriers trial"))
        .var_as("p1", paper("PMC2", "olaparib olaparib olaparib BRCA2"))
        .var_as(
            "n2",
            paragraph(
                "Paragraph",
                "METHODS",
                0,
                text("Patients were enrolled (NCT01234567) between March and May."),
            ),
        )
        .var_as(
            "n3",
            paragraph(
                "Paragraph",
                "RESULTS",
                1,
                text("The variant c.68_69delAG was found; also c.5266dupC."),
            ),
        )
        .var_as(
            "n4",
            paragraph(
                "Paragraph",
                "RESULTS",
                2,
                text("No variants. cX68_69delAG is a decoy."),
            ),
        )
        .var_as(
            "n5",
            paragraph(
                "Paragraph",
                "DISCUSSION",
                3,
                text("Café 😀 NCT07654321 and nct00000001."),
            ),
        )
        .var_as("n6", paragraph("Paragraph", "RESULTS", 4, None))
        .var_as(
            "n7",
            paragraph("Paragraph", "METHODS", 0, Some(PropertyValue::I64(42))),
        )
        .var_as(
            "n8",
            paragraph(
                "Paragraph",
                "RESULTS",
                1,
                text("BRCA1 c.68_69delAG c.68_69delAG c.68_69delAG"),
            ),
        )
        .var_as(
            "n9",
            paragraph("Figure", "RESULTS", 2, text("c.68_69delAG in a figure")),
        )
        .var_as(
            "cites",
            traversal::g().n(NodeRef::var("p0")).add_e(
                "CITES",
                NodeRef::var("p1"),
                vec![("note", PropertyInput::from("cites NCT01234567"))],
            ),
        );
    for (paper, paragraphs) in [
        ("p0", ["n2", "n3", "n4", "n5", "n6"].as_slice()),
        ("p1", ["n7", "n8", "n9"].as_slice()),
    ] {
        for paragraph in paragraphs {
            write = write.var_as(
                &format!("{paper}_{paragraph}"),
                link(paper, "HAS_PARAGRAPH", paragraph),
            );
        }
    }
    for (from, to) in [
        ("n2", "n3"),
        ("n3", "n4"),
        ("n4", "n5"),
        ("n5", "n6"),
        ("n7", "n8"),
    ] {
        write = write.var_as(&format!("{from}_{to}"), link(from, "NEXT", to));
    }
    db.query(QueryRequest::write(write.returning(Vec::<String>::new())))
        .await
        .expect("paper fixture is committed");
    let receipt = db
        .query(QueryRequest::write(
            batch::write_batch()
                .var_as(
                    "operation",
                    traversal::g().create_index_if_not_exists(IndexSpec::node_text(
                        "Paper",
                        "abstract",
                        None::<String>,
                    )),
                )
                .returning(["operation"]),
        ))
        .await
        .expect("paper text index is accepted");
    let Some(operation_id) = receipt["operation"]["operation_id"].as_str() else {
        panic!("accepted paper text index has an operation ID: {receipt}");
    };
    super::await_index_operation_success(db, operation_id, "paper text index").await;
}

pub(super) async fn open(name: &str) -> HelixDB {
    HelixDB::open(HelixDbSource::InMemory {
        database: name.to_owned(),
    })
    .await
    .expect("grep fixture opens")
}

pub(super) async fn read(
    db: &HelixDB,
    traversal: Traversal<impl traversal::TraversalState, ReadOnly>,
) -> serde_json::Value {
    let response = db
        .query(QueryRequest::read(
            batch::read_batch()
                .var_as("rows", traversal)
                .returning(["rows"]),
        ))
        .await
        .unwrap_or_else(|error| panic!("grep read fails: {error}"));
    response["rows"].clone()
}

pub(super) fn paragraphs() -> Traversal<OnNodes, ReadOnly> {
    traversal::g()
        .n(NodeRef::ids([0, 1]))
        .out(Some("HAS_PARAGRAPH"))
}

fn span(start: u64, end: u64, text: &str) -> serde_json::Value {
    serde_json::json!({ "start": start, "end": end, "text": text })
}

/// Literal and regex patterns keep matching rows in scope order with their
/// code-point spans, drop other labels and non-string or missing values, and
/// honour case folding.
#[tokio::test]
async fn grep_keeps_matching_rows_in_scope_order_with_code_point_spans() {
    let db = open("grep-scope-order").await;
    seed_papers(&db).await;

    let regex = read(
        &db,
        paragraphs().grep(
            "Paragraph",
            "text",
            GrepPattern::regex(r"c\.\d+_\d+del[ACGT]+"),
        ),
    )
    .await;
    assert_eq!(
        regex,
        serde_json::json!([
            { "$id": 3, "$match_count": 1, "$matches": [span(12, 24, "c.68_69delAG")] },
            {
                "$id": 8,
                "$match_count": 3,
                "$matches": [
                    span(6, 18, "c.68_69delAG"),
                    span(19, 31, "c.68_69delAG"),
                    span(32, 44, "c.68_69delAG"),
                ],
            },
        ])
    );

    // A literal has no metacharacters: `.` matches only a dot, so the decoy
    // in node 4 stays out, and the figure (node 9) is another label.
    let literal = read(
        &db,
        paragraphs().grep("Paragraph", "text", GrepPattern::literal("c.68_69delAG")),
    )
    .await;
    let ids = |rows: &serde_json::Value| {
        rows.as_array()
            .unwrap()
            .iter()
            .map(|row| row["$id"].as_u64().unwrap())
            .collect::<Vec<_>>()
    };
    assert_eq!(ids(&literal), vec![3, 8]);
    let dot_regex = read(
        &db,
        paragraphs().grep("Paragraph", "text", GrepPattern::regex("c.68_69delAG")),
    )
    .await;
    assert_eq!(ids(&dot_regex), vec![3, 4, 8]);
    let figures = read(
        &db,
        paragraphs().grep("Figure", "text", GrepPattern::literal("c.68_69delAG")),
    )
    .await;
    assert_eq!(ids(&figures), vec![9]);

    // Offsets count code points: `é` and `😀` are one each.
    let sensitive = read(
        &db,
        paragraphs().grep("Paragraph", "text", GrepPattern::regex(r"nct\d{8}")),
    )
    .await;
    assert_eq!(
        sensitive,
        serde_json::json!([
            { "$id": 5, "$match_count": 1, "$matches": [span(23, 34, "nct00000001")] },
        ])
    );
    let insensitive = read(
        &db,
        paragraphs().grep(
            "Paragraph",
            "text",
            GrepPattern::regex(r"nct\d{8}").case_insensitive(),
        ),
    )
    .await;
    assert_eq!(
        insensitive,
        serde_json::json!([
            { "$id": 2, "$match_count": 1, "$matches": [span(24, 35, "NCT01234567")] },
            {
                "$id": 5,
                "$match_count": 2,
                "$matches": [span(7, 18, "NCT07654321"), span(23, 34, "nct00000001")],
            },
        ])
    );

    // Duplicate input rows stay duplicated, in input order.
    let duplicated = read(
        &db,
        traversal::g()
            .n(NodeRef::ids([8, 2, 3]))
            .union(vec![traversal::sub(), traversal::sub()])
            .grep("Paragraph", "text", GrepPattern::literal("c.68_69delAG")),
    )
    .await;
    assert_eq!(ids(&duplicated), vec![8, 8, 3, 3]);

    // Filters downstream read the annotations without another record read.
    let busy = read(
        &db,
        paragraphs()
            .grep("Paragraph", "text", GrepPattern::literal("c.68_69delAG"))
            .where_(Predicate::gt("$match_count", 1_i64)),
    )
    .await;
    assert_eq!(ids(&busy), vec![8]);

    // Edges grep through their own label.
    let cites = read(
        &db,
        traversal::g().n(NodeRef::id(0)).out_e(Some("CITES")).grep(
            "CITES",
            "note",
            GrepPattern::regex(r"NCT\d{8}"),
        ),
    )
    .await;
    assert_eq!(
        cites,
        serde_json::json!([
            { "$id": 0, "$match_count": 1, "$matches": [span(6, 17, "NCT01234567")] },
        ])
    );
    db.close().await.expect("grep fixture closes");
}

/// Grep after BM25 search keeps the search order and `$score`, whether the
/// search is a source or traversal-scoped.
#[tokio::test]
async fn grep_preserves_search_order_and_scores() {
    let db = open("grep-search-scores").await;
    seed_papers(&db).await;
    for search in [
        traversal::g().text_search_nodes("Paper", "abstract", "olaparib", 10, None),
        traversal::g()
            .n(NodeRef::ids([0, 1]))
            .text_search("Paper", "abstract", "olaparib", 10, None),
    ] {
        let ranked = read(&db, search.clone()).await;
        let ranked = ranked.as_array().unwrap();
        assert_eq!(ranked.len(), 2, "{ranked:?}");
        let grepped = read(
            &db,
            search.grep("Paper", "abstract", GrepPattern::regex(r"BRCA\d")),
        )
        .await;
        let grepped = grepped.as_array().unwrap();
        assert_eq!(grepped.len(), 2, "{grepped:?}");
        for (ranked, grepped) in ranked.iter().zip(grepped) {
            assert_eq!(grepped["$id"], ranked["$id"]);
            assert_eq!(grepped["$score"], ranked["$score"]);
            assert!(grepped["$score"].as_f64().is_some(), "{grepped}");
            assert_eq!(grepped["$match_count"], 1);
        }
    }
    db.close().await.expect("grep fixture closes");
}

/// Ordering and terminal projections read the annotations like any other row
/// property, straight after grep and without a binding.
#[tokio::test]
async fn grep_annotations_order_and_project_like_row_properties() {
    let db = open("grep-annotations-project").await;
    seed_papers(&db).await;
    let hits = || paragraphs().grep("Paragraph", "text", GrepPattern::literal("c.68_69delAG"));
    let ordered = read(&db, hits().order_by("$match_count", traversal::Order::Desc)).await;
    assert_eq!(
        ordered
            .as_array()
            .unwrap()
            .iter()
            .map(|row| row["$id"].as_u64().unwrap())
            .collect::<Vec<_>>(),
        vec![8, 3]
    );
    let projected = read(
        &db,
        hits().project(vec![
            PropertyProjection::new("$id"),
            PropertyProjection::renamed("$match_count", "count"),
            PropertyProjection::renamed("$matches", "matches"),
        ]),
    )
    .await;
    assert_eq!(
        projected,
        serde_json::json!([
            { "$id": 3, "count": 1, "matches": [span(12, 24, "c.68_69delAG")] },
            {
                "$id": 8,
                "count": 3,
                "matches": [
                    span(6, 18, "c.68_69delAG"),
                    span(19, 31, "c.68_69delAG"),
                    span(32, 44, "c.68_69delAG"),
                ],
            },
        ])
    );
    db.close().await.expect("grep fixture closes");
}

/// Literal patterns fail planning and parameter patterns fail execution with
/// the same code, even when no row reaches the step; a valid parameter
/// pattern runs like a literal one.
#[tokio::test]
async fn grep_patterns_are_validated_with_one_error_code() {
    let db = open("grep-pattern-errors").await;
    seed_papers(&db).await;
    let run = |traversal: Traversal<OnNodes, ReadOnly>, pattern: Option<QueryValue>| {
        let mut request = QueryRequest::read(
            batch::read_batch()
                .var_as("rows", traversal)
                .returning(["rows"]),
        );
        if let Some(pattern) = pattern {
            request = request.with_parameter_value("pattern", pattern);
        }
        db.query(request)
    };

    for pattern in [GrepPattern::regex("("), GrepPattern::regex("a*")] {
        let error = run(paragraphs().grep("Paragraph", "text", pattern), None)
            .await
            .expect_err("invalid literal pattern fails");
        assert_eq!(
            error.error_code(),
            QueryErrorCode::InvalidGrepPattern,
            "{error}"
        );
    }
    let empty_scope = || {
        paragraphs()
            .where_(Predicate::eq("section_type", "NONE"))
            .grep("Paragraph", "text", GrepPattern::regex_param("pattern"))
    };
    for (scope, pattern) in [
        (
            paragraphs().grep("Paragraph", "text", GrepPattern::regex_param("pattern")),
            QueryValue::String("(".to_owned()),
        ),
        (empty_scope(), QueryValue::String("x*".to_owned())),
        (empty_scope(), QueryValue::I64(7)),
    ] {
        let error = run(scope, Some(pattern))
            .await
            .expect_err("invalid parameter pattern fails");
        assert_eq!(
            error.error_code(),
            QueryErrorCode::InvalidGrepPattern,
            "{error}"
        );
    }

    let rows = run(
        paragraphs().grep(
            "Paragraph",
            "text",
            GrepPattern::literal_param("pattern").case_insensitive(),
        ),
        Some(QueryValue::String("C.68_69DELAG".to_owned())),
    )
    .await
    .expect("parameter pattern runs");
    assert_eq!(
        rows["rows"]
            .as_array()
            .unwrap()
            .iter()
            .map(|row| row["$id"].as_u64().unwrap())
            .collect::<Vec<_>>(),
        vec![3, 8]
    );

    // A node grep over edge rows is an element-kind error. The builders
    // pick the edge form, so the request is rewritten on the wire.
    let edge_grep = QueryRequest::read(
        batch::read_batch()
            .var_as(
                "rows",
                traversal::g().n(NodeRef::id(0)).out_e(Some("CITES")).grep(
                    "CITES",
                    "note",
                    GrepPattern::literal("NCT"),
                ),
            )
            .returning(["rows"]),
    )
    .to_json_string()
    .unwrap();
    assert!(edge_grep.contains("grep_edges_within"), "{edge_grep}");
    let node_grep = QueryRequest::from_json_slice(
        edge_grep
            .replace("grep_edges_within", "grep_nodes_within")
            .as_bytes(),
    )
    .expect("rewritten request parses");
    let error = db
        .query(node_grep)
        .await
        .expect_err("node grep over edges fails");
    assert_eq!(error.error_code(), QueryErrorCode::InvalidQuery, "{error}");
    db.close().await.expect("grep fixture closes");
}

/// The same grep returns the same rows run whole (dispatch) and under a
/// window, count or existence check (pull), across pull batch boundaries.
#[tokio::test]
async fn grep_rows_match_between_dispatch_and_pull() {
    let db = open("grep-dispatch-pull").await;
    let mut write = batch::write_batch();
    for id in 0..60_u64 {
        let (label, text) = match id % 7 {
            0 => ("Other", format!("hit {id}")),
            1 | 4 => ("Doc", format!("hit {id} and hit")),
            2 => ("Doc", format!("miss {id}")),
            _ => ("Doc", format!("{id} hit")),
        };
        write = write.var_as(
            &format!("d{id}"),
            traversal::g().add_n(label, vec![("text", PropertyInput::from(text))]),
        );
    }
    db.query(QueryRequest::write(write.returning(Vec::<String>::new())))
        .await
        .expect("document fixture is committed");
    // A scrambled scope with every node once.
    let scope = (0..60_u64).map(|id| (id * 37) % 60).collect::<Vec<_>>();
    let grep = || {
        traversal::g().n(NodeRef::ids(scope.clone())).grep(
            "Doc",
            "text",
            GrepPattern::regex(r"\bhit\b"),
        )
    };
    let whole = read(&db, grep()).await;
    let whole = whole.as_array().unwrap().clone();
    let expected = scope
        .iter()
        .copied()
        .filter(|id| !matches!(id % 7, 0 | 2))
        .collect::<Vec<_>>();
    assert_eq!(
        whole
            .iter()
            .map(|row| row["$id"].as_u64().unwrap())
            .collect::<Vec<_>>(),
        expected
    );
    for limit in [1_usize, 2, 15, 16, 17, 40, 100] {
        let windowed = read(&db, grep().limit(limit)).await;
        assert_eq!(
            windowed.as_array().unwrap().as_slice(),
            &whole[..limit.min(whole.len())],
            "limit {limit}"
        );
    }
    let ranged = read(&db, grep().range(10_usize, 30_usize)).await;
    assert_eq!(ranged.as_array().unwrap().as_slice(), &whole[10..30]);
    let counted = read(&db, grep().count()).await;
    assert_eq!(counted, serde_json::json!(whole.len()));
    let exists = read(&db, grep().exists()).await;
    assert_eq!(exists, serde_json::json!(true));
    let none = read(
        &db,
        traversal::g()
            .n(NodeRef::ids(scope.clone()))
            .grep("Doc", "text", GrepPattern::literal("absent"))
            .exists(),
    )
    .await;
    assert_eq!(none, serde_json::json!(false));
    db.close().await.expect("grep fixture closes");
}

/// The evidence recipe: discover papers by BM25, scope to section
/// paragraphs, grep, keep 20 hits, expand each hit to its neighbours and
/// cite. A binding made before grep has no match annotations.
#[tokio::test]
async fn the_context_recipe_cites_hits_with_their_neighbours() {
    let db = open("grep-context-recipe").await;
    seed_papers(&db).await;
    let ranked = read(
        &db,
        traversal::g().text_search_nodes("Paper", "abstract", "olaparib", 10, None),
    )
    .await;
    let paper_order = ranked
        .as_array()
        .unwrap()
        .iter()
        .map(|row| row["$id"].as_u64().unwrap())
        .collect::<Vec<_>>();
    assert_eq!(paper_order.len(), 2);

    let recipe = traversal::g()
        .text_search_nodes("Paper", "abstract", "olaparib", 10, None)
        .bind("paper")
        .out(Some("HAS_PARAGRAPH"))
        .bind("before")
        .where_(Predicate::is_in(
            "section_type",
            PropertyValue::StringArray(vec!["METHODS".to_owned(), "RESULTS".to_owned()]),
        ))
        .grep(
            "Paragraph",
            "text",
            GrepPattern::regex(r"c\.\d+_\d+del[ACGT]+"),
        )
        .limit(20_usize)
        .bind("hit")
        .union(vec![
            traversal::sub().in_(Some("NEXT")),
            traversal::sub(),
            traversal::sub().out(Some("NEXT")),
        ])
        .project_bindings(vec![
            BindingProjection::binding("paper", "$id", "paper"),
            BindingProjection::binding("paper", "pmcid", "pmcid"),
            BindingProjection::binding("hit", "$id", "hit"),
            BindingProjection::binding("hit", "$matches", "matches"),
            BindingProjection::binding("hit", "$match_count", "match_count"),
            BindingProjection::binding("before", "$match_count", "before_count"),
            BindingProjection::current("$id", "paragraph"),
            BindingProjection::current("ordinal", "ordinal"),
        ]);
    let rows = read(&db, recipe).await;
    let row = |paper: u64, hit: u64, paragraph: u64, ordinal: i64| {
        let (pmcid, matches, count) = match hit {
            3 => ("PMC1", serde_json::json!([span(12, 24, "c.68_69delAG")]), 1),
            8 => (
                "PMC2",
                serde_json::json!([
                    span(6, 18, "c.68_69delAG"),
                    span(19, 31, "c.68_69delAG"),
                    span(32, 44, "c.68_69delAG"),
                ]),
                3,
            ),
            other => panic!("unexpected hit {other}"),
        };
        serde_json::json!({
            "paper": paper,
            "pmcid": pmcid,
            "hit": hit,
            "matches": matches,
            "match_count": count,
            "paragraph": paragraph,
            "ordinal": ordinal,
        })
    };
    // Each hit expands to (previous, hit, next) in reading order; hits keep
    // the papers' BM25 order. `before` was bound before grep, so its
    // snapshot has no `$match_count` and the projection omits it.
    let expected = paper_order
        .iter()
        .flat_map(|paper| match paper {
            0 => vec![row(0, 3, 2, 0), row(0, 3, 3, 1), row(0, 3, 4, 2)],
            1 => vec![row(1, 8, 7, 0), row(1, 8, 8, 1)],
            other => panic!("unexpected paper {other}"),
        })
        .collect::<Vec<_>>();
    assert_eq!(rows, serde_json::Value::Array(expected));
    db.close().await.expect("grep fixture closes");
}
