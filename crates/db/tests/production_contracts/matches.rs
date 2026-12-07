//! `matches` predicate contracts reached through public requests.
//!
//! `matches` is a boolean: a row's String value has at least one match of a
//! grep pattern. It composes with `not`, `or` and `and` wherever a predicate
//! is allowed, treats missing and non-string values as non-matching, checks
//! literal and parameter patterns with the grep error code, and keeps the
//! same rows whether its filter runs whole (dispatch) or under a window
//! (pull). The fixture is the grep paper fixture.

use helix_ast::batch;
use helix_ast::error_code::QueryErrorCode;
use helix_ast::expr::Predicate;
use helix_ast::graph::NodeRef;
use helix_ast::grep::GrepPattern;
use helix_ast::query::{QueryRequest, QueryValue};
use helix_ast::traversal::{self, ReadOnly, RepeatConfig, Traversal, TraversalState};

use super::grep::{open, paragraphs, read, seed_papers};

fn ids(rows: &serde_json::Value) -> Vec<u64> {
    rows.as_array()
        .unwrap_or_else(|| panic!("rows are an array: {rows}"))
        .iter()
        .map(|row| row["$id"].as_u64().unwrap())
        .collect()
}

#[tokio::test]
async fn matches_filters_rows_and_composes_with_not_or_and() {
    let db = open("matches-composition").await;
    seed_papers(&db).await;
    let hgvs = || Predicate::matches("text", GrepPattern::regex(r"c\.\d+_\d+del[ACGT]+"));
    let nct = || Predicate::matches("text", GrepPattern::regex(r"NCT\d{8}"));
    for (predicate, expected) in [
        // Unlike the grep step, `matches` does not check the label: the
        // figure (node 9) matches too.
        (hgvs(), vec![3, 8, 9]),
        // Missing (node 6) and numeric (node 7) values do not match, so NOT
        // keeps them.
        (Predicate::not(hgvs()), vec![2, 4, 5, 6, 7]),
        (
            Predicate::or(vec![
                nct(),
                Predicate::matches("text", GrepPattern::literal("decoy")),
            ]),
            vec![2, 4, 5],
        ),
        (
            Predicate::and(vec![
                Predicate::eq("section_type", "RESULTS"),
                Predicate::not(Predicate::matches("text", GrepPattern::literal("BRCA1"))),
            ]),
            vec![3, 4, 6, 9],
        ),
        (
            Predicate::matches("text", GrepPattern::regex(r"nct\d{8}").case_insensitive()),
            vec![2, 5],
        ),
        // A literal has no metacharacters.
        (
            Predicate::matches("text", GrepPattern::literal("(NCT01234567)")),
            vec![2],
        ),
    ] {
        let rows = read(&db, paragraphs().where_(predicate.clone())).await;
        assert_eq!(ids(&rows), expected, "{predicate:?}");
    }

    // A source predicate and a branch condition.
    let source = read(
        &db,
        traversal::g().n_where(Predicate::and(vec![
            Predicate::eq("$label", "Paragraph"),
            hgvs(),
        ])),
    )
    .await;
    assert_eq!(ids(&source), vec![3, 8]);
    let branched = read(
        &db,
        paragraphs().choose(nct(), traversal::sub().out(Some("NEXT")), None),
    )
    .await;
    assert_eq!(ids(&branched), vec![3, 6]);

    // The documented wire shape round-trips and runs.
    let json = QueryRequest::read(
        batch::read_batch()
            .var_as(
                "rows",
                paragraphs().where_(Predicate::matches(
                    "text",
                    GrepPattern::literal_param("p").case_insensitive(),
                )),
            )
            .returning(["rows"]),
    )
    .with_parameter_value("p", QueryValue::String("C.68_69DELAG".to_owned()))
    .to_json_string()
    .unwrap();
    assert!(
        json.contains(
            r#"{"matches":{"value":{"property":"text"},"pattern":{"literal":{"text":{"expr":{"param":"p"}},"case_insensitive":true}}}}"#
        ),
        "{json}"
    );
    let request = QueryRequest::from_json_slice(json.as_bytes()).expect("wire request parses");
    let rows = db.query(request).await.expect("parameter pattern runs");
    assert_eq!(ids(&rows["rows"]), vec![3, 8, 9]);
    db.close().await.expect("matches fixture closes");
}

#[tokio::test]
async fn matches_rows_match_between_dispatch_and_pull() {
    let db = open("matches-dispatch-pull").await;
    seed_papers(&db).await;
    let scope = || {
        traversal::g()
            .n(NodeRef::ids([9, 8, 7, 6, 5, 4, 3, 2, 1, 0]))
            .where_(Predicate::or(vec![
                Predicate::matches("text", GrepPattern::regex(r"del[ACGT]+")),
                Predicate::matches("abstract", GrepPattern::literal("BRCA")),
            ]))
    };
    let whole = read(&db, scope()).await;
    assert_eq!(ids(&whole), vec![9, 8, 4, 3, 1, 0]);
    let whole = whole.as_array().unwrap().clone();
    for limit in [1_usize, 2, 5, 6, 10] {
        let windowed = read(&db, scope().limit(limit)).await;
        assert_eq!(
            windowed.as_array().unwrap().as_slice(),
            &whole[..limit.min(whole.len())],
            "limit {limit}"
        );
    }
    let ranged = read(&db, scope().range(1_usize, 4_usize)).await;
    assert_eq!(ranged.as_array().unwrap().as_slice(), &whole[1..4]);
    assert_eq!(read(&db, scope().count()).await, serde_json::json!(6));
    assert_eq!(read(&db, scope().exists()).await, serde_json::json!(true));
    db.close().await.expect("matches fixture closes");
}

#[tokio::test]
async fn matches_patterns_are_validated_with_the_grep_code() {
    let db = open("matches-pattern-errors").await;
    seed_papers(&db).await;
    async fn run<S: TraversalState>(
        db: &db::HelixDB,
        traversal: Traversal<S, ReadOnly>,
        pattern: Option<QueryValue>,
    ) -> db::error::Result<serde_json::Value> {
        let request = QueryRequest::read(
            batch::read_batch()
                .var_as("rows", traversal)
                .returning(["rows"]),
        );
        db.query(match pattern {
            Some(pattern) => request.with_parameter_value("pattern", pattern),
            None => request,
        })
        .await
    }
    let param = || Predicate::matches("text", GrepPattern::regex_param("pattern"));

    // Literal patterns fail planning.
    for pattern in [
        GrepPattern::regex("("),
        GrepPattern::regex("a*"),
        GrepPattern::literal(""),
    ] {
        let error = run(
            &db,
            paragraphs().where_(Predicate::not(Predicate::matches("text", pattern))),
            None,
        )
        .await
        .expect_err("invalid literal pattern fails");
        assert_eq!(
            error.error_code(),
            QueryErrorCode::InvalidGrepPattern,
            "{error}"
        );
    }

    // Bound parameters are specialized and checked at plan time on every
    // lowering, without panicking, and with the same code.
    for pattern in [
        QueryValue::String("(".to_owned()),
        QueryValue::String("x*".to_owned()),
        QueryValue::I64(7),
    ] {
        for result in [
            run(&db, paragraphs().where_(param()), Some(pattern.clone())).await,
            run(
                &db,
                traversal::g().n(NodeRef::ids([2, 3])).where_(param()),
                Some(pattern.clone()),
            )
            .await,
            run(&db, traversal::g().n_where(param()), Some(pattern.clone())).await,
            run(
                &db,
                paragraphs().choose(param(), traversal::sub(), None),
                Some(pattern.clone()),
            )
            .await,
        ] {
            let error = result.expect_err("invalid parameter pattern fails");
            assert_eq!(
                error.error_code(),
                QueryErrorCode::InvalidGrepPattern,
                "{pattern:?}: {error}"
            );
        }
    }

    let rows = run(
        &db,
        paragraphs().where_(param()),
        Some(QueryValue::String(r"\(NCT\d+\)".to_owned())),
    )
    .await
    .expect("valid parameter pattern runs");
    assert_eq!(ids(&rows["rows"]), vec![2]);
    db.close().await.expect("matches fixture closes");
}

/// The four terminals over `traversal`, each a read batch returning `r`. A
/// macro because node and edge traversals share no terminal trait.
macro_rules! terminals {
    ($traversal:expr) => {{
        let traversal = $traversal;
        [
            (
                "rows",
                batch::read_batch()
                    .var_as("r", traversal.clone())
                    .returning(["r"]),
            ),
            (
                "count",
                batch::read_batch()
                    .var_as("r", traversal.clone().count())
                    .returning(["r"]),
            ),
            (
                "exists",
                batch::read_batch()
                    .var_as("r", traversal.clone().exists())
                    .returning(["r"]),
            ),
            (
                "limit_0",
                batch::read_batch()
                    .var_as("r", traversal.limit(0_usize))
                    .returning(["r"]),
            ),
        ]
    }};
}

/// Every position that takes a grep pattern, over the paragraph nodes and
/// over the citation edge (or, when `empty`, over none of them), under every
/// terminal, as `(position/terminal, batch)`.
fn pattern_positions(pattern: GrepPattern, empty: bool) -> Vec<(String, batch::ReadBatch)> {
    let paragraphs = || match empty {
        true => paragraphs().where_(Predicate::eq("section_type", "NONE")),
        false => paragraphs(),
    };
    let citations = || {
        let citations = traversal::g().n(NodeRef::id(0)).out_e(Some("CITES"));
        match empty {
            true => citations.where_(Predicate::eq("note", "NONE")),
            false => citations,
        }
    };
    let matches = || Predicate::matches("text", pattern.clone());
    let next = || traversal::sub().out(Some("NEXT"));
    let nodes = [
        ("where", paragraphs().where_(matches())),
        ("choose", paragraphs().choose(matches(), next(), None)),
        (
            "choose_else",
            paragraphs().choose(matches(), next(), Some(traversal::sub().in_(Some("NEXT")))),
        ),
        (
            "repeat_until",
            paragraphs().repeat(RepeatConfig::new(next()).until(matches()).max_depth(3)),
        ),
        (
            "repeat_emit_if",
            paragraphs().repeat(RepeatConfig::new(next()).times(2).emit_if(matches())),
        ),
        (
            "grep",
            paragraphs().grep("Paragraph", "text", pattern.clone()),
        ),
    ]
    .map(|(position, traversal)| (position, terminals!(traversal)));
    let edges = [
        (
            "edge_where",
            citations().where_(Predicate::matches("note", pattern.clone())),
        ),
        ("edge_grep", citations().grep("CITES", "note", pattern)),
    ]
    .map(|(position, traversal)| (position, terminals!(traversal)));
    nodes
        .into_iter()
        .chain(edges)
        .flat_map(|(position, terminals)| {
            terminals
                .into_iter()
                .map(move |(terminal, batch)| (format!("{position}/{terminal}"), batch))
        })
        .collect()
}

/// An invalid pattern, literal or bound parameter, fails the request with
/// `invalid_grep_pattern` in every position over nodes and edges, under
/// every terminal, whether the scope is empty or not; a valid bound pattern
/// runs in each of them.
#[tokio::test]
async fn invalid_patterns_fail_in_every_position_whatever_the_rows() {
    let db = open("matches-pattern-positions").await;
    seed_papers(&db).await;
    let run = |batch: batch::ReadBatch, pattern: Option<&str>| {
        let request = QueryRequest::read(batch);
        db.query(match pattern {
            Some(pattern) => {
                request.with_parameter_value("pattern", QueryValue::String(pattern.to_owned()))
            }
            None => request,
        })
    };
    for (scope, empty) in [("non_empty", false), ("empty", true)] {
        for (source, pattern, parameter) in [
            ("literal", GrepPattern::regex("("), None),
            ("param", GrepPattern::regex_param("pattern"), Some("(")),
            (
                "param_empty_match",
                GrepPattern::regex_param("pattern"),
                Some("x*"),
            ),
        ] {
            for (position, batch) in pattern_positions(pattern, empty) {
                let error = run(batch, parameter)
                    .await
                    .err()
                    .unwrap_or_else(|| panic!("{position}/{scope}/{source} must fail"));
                assert_eq!(
                    error.error_code(),
                    QueryErrorCode::InvalidGrepPattern,
                    "{position}/{scope}/{source}: {error}"
                );
            }
        }
        for (position, batch) in pattern_positions(GrepPattern::regex_param("pattern"), empty) {
            run(batch, Some(r"NCT\d+"))
                .await
                .unwrap_or_else(|error| panic!("{position}/{scope}/valid: {error}"));
        }
    }
    db.close().await.expect("matches fixture closes");
}

/// A `for_each` body can shadow any parameter with an item field, so its
/// patterns are checked only when the body runs: an empty item list never
/// checks them, and an item with an invalid pattern fails with the grep code.
#[tokio::test]
async fn late_bound_patterns_are_checked_when_the_body_runs() {
    let db = open("matches-late-bound-patterns").await;
    seed_papers(&db).await;
    let body = || {
        batch::read_batch()
            .var_as(
                "grepped",
                paragraphs().grep("Paragraph", "text", GrepPattern::regex_param("pattern")),
            )
            .var_as(
                "chosen",
                paragraphs().choose(
                    Predicate::matches("text", GrepPattern::regex_param("pattern")),
                    traversal::sub(),
                    None,
                ),
            )
    };
    let run = |items: Vec<&str>| {
        let items = items
            .into_iter()
            .map(|pattern| {
                QueryValue::Object(
                    [("pattern".to_owned(), QueryValue::String(pattern.to_owned()))].into(),
                )
            })
            .collect();
        db.query(
            QueryRequest::read(
                batch::read_batch()
                    .for_each_param("items", body())
                    .var_as("done", traversal::g().n(NodeRef::id(0)).count())
                    .returning(["done"]),
            )
            .with_parameter_value("items", QueryValue::Array(items)),
        )
    };
    run(vec![])
        .await
        .expect("an empty body never checks its pattern");
    run(vec![r"NCT\d+"])
        .await
        .expect("a valid item pattern runs");
    let error = run(vec![r"NCT\d+", "("])
        .await
        .expect_err("an invalid item pattern fails");
    assert_eq!(
        error.error_code(),
        QueryErrorCode::InvalidGrepPattern,
        "{error}"
    );
    db.close().await.expect("matches fixture closes");
}
