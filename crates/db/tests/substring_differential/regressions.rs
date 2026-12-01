//! Findings of the adversarial hunts, each kept with its reproduction: the
//! subject answers as the baseline, errors and their cost included, and a
//! build accepts every row its writes accept.

use std::time::{Duration, Instant};

use helix_ast::batch;
use helix_ast::error_code::QueryErrorCode;
use helix_ast::expr::{CompareOp, Expr, Predicate};
use helix_ast::grep::GrepPattern;
use helix_ast::query::{QueryRequest, QueryValue};
use helix_ast::traversal;
use helix_ast::value::{PropertyInput, PropertyValue};

use super::harness::{self, Cost, Coverage, Mode, Pair, Prefilters};
use super::query::Element;

const NO_PREFILTERS: Prefilters = Prefilters {
    tenant: false,
    app: false,
};
const MIB: usize = 1024 * 1024;

fn add(properties: Vec<(&'static str, PropertyValue)>) -> QueryRequest {
    let properties = properties
        .into_iter()
        .map(|(name, value)| (name, PropertyInput::Value(value)))
        .collect::<Vec<_>>();
    QueryRequest::write(
        batch::write_batch()
            .var_as("added", traversal::g().add_n("Doc", properties))
            .returning(Vec::<String>::new()),
    )
}

/// The `key` of every `Doc` row `predicate` accepts.
fn keys(predicate: Predicate) -> QueryRequest {
    QueryRequest::read(
        batch::read_batch()
            .var_as(
                "rows",
                traversal::g()
                    .n_with_label("Doc")
                    .where_(predicate)
                    .values(vec!["key"]),
            )
            .returning(["rows"]),
    )
}

/// [`keys`] in one `for_each_param` frame per item: an item's fields are
/// late-bound parameters, so a pattern read from one stays a runtime
/// parameter until the filter runs.
fn frames(predicate: Predicate, items: Vec<Vec<(&str, QueryValue)>>) -> QueryRequest {
    let frames = batch::read_batch()
        .for_each_param(
            "items",
            batch::read_batch().var_as(
                "rows",
                traversal::g()
                    .n_with_label("Doc")
                    .where_(predicate)
                    .values(vec!["key"]),
            ),
        )
        .returning(["rows"]);
    let items = items
        .into_iter()
        .map(|fields| {
            QueryValue::Object(
                fields
                    .into_iter()
                    .map(|(name, value)| (name.to_owned(), value))
                    .collect(),
            )
        })
        .collect();
    QueryRequest::read(frames).with_parameter_value("items", QueryValue::Array(items))
}

/// An input every row reads alike that fails (a regex that parses and plans
/// grams but compiles to an NFA over 1 MiB, pattern text that is not a
/// String, an unbound parameter) fails the scan at the first row that
/// reaches it. Under the cost rule an Active index with no document (no
/// split, nothing pending) used to be read for free and verify no row, so
/// the subject returned `[]`. A conjunct the scan evaluates first and that
/// is false on every row keeps the input from being reached on both.
#[test]
fn failing_shared_inputs_fail_over_an_index_without_documents() {
    harness::run("regression-documentless-index", || async {
        let pair = Pair::open(
            Mode::Active,
            Coverage::Body,
            Element::Node,
            NO_PREFILTERS,
            Cost::Rule,
        )
        .await;
        // No String body, so the built generation holds no document.
        for key in 0..5 {
            pair.write(
                add(vec![
                    ("key", PropertyValue::I64(key)),
                    ("body", PropertyValue::I64(key)),
                    ("other", PropertyValue::from("abc")),
                ]),
                "add",
            )
            .await
            .expect("adds");
        }
        pair.enter_mode().await;
        let uncompilable = || vec![("p", QueryValue::String(r"\w{200}abc".to_owned()))];
        let number = || vec![("p", QueryValue::I64(5))];
        let matches = |property| Predicate::matches(property, GrepPattern::regex_param("p"));
        let needle = || Predicate::contains("body", "abcdef");
        let unbound = || Predicate::eq_param("other", "absent");
        for (predicate, fails, context) in [
            (matches("body"), true, "leaf"),
            (
                Predicate::and(vec![matches("body"), needle()]),
                true,
                "leaves",
            ),
            (
                Predicate::and(vec![matches("other"), needle()]),
                true,
                "unindexed",
            ),
            (Predicate::and(vec![unbound(), needle()]), true, "unbound"),
            (
                Predicate::and(vec![needle(), matches("other")]),
                false,
                "never reached",
            ),
            (
                Predicate::and(vec![needle(), unbound()]),
                false,
                "unbound never reached",
            ),
        ] {
            for items in [uncompilable(), number()] {
                let answer = pair
                    .compare(frames(predicate.clone(), vec![items]), context)
                    .await;
                assert_eq!(answer.is_err(), fails, "{context}: {answer:?}");
            }
        }
        pair.close().await;
    });
}

/// A `(?i)` literal parameter of megabytes fails the verifier (over 4 KiB)
/// at the first row. The index path used to plan its grams first, with no
/// bound: 28 s and 4.8 GB for 4 MiB of case-orbit scalars, where the scan
/// failed in milliseconds.
#[test]
fn a_long_case_insensitive_parameter_fails_without_planning_it() {
    harness::run("regression-long-literal-parameter", || async {
        let pair = Pair::open(
            Mode::Active,
            Coverage::Body,
            Element::Node,
            NO_PREFILTERS,
            Cost::PreferIndex,
        )
        .await;
        for key in 0..5 {
            pair.write(
                add(vec![
                    ("key", PropertyValue::I64(key)),
                    ("body", PropertyValue::from(format!("kss θσ text {key}"))),
                ]),
                "add",
            )
            .await
            .expect("adds");
        }
        pair.enter_mode().await;
        let orbits = ['k', 's', 'θ', 'ϑ', 'σ', 'µ', 'K', 'S'];
        let long = (0..4 * MIB / 2)
            .map(|index: usize| orbits[index.wrapping_mul(2_654_435_761) % orbits.len()])
            .collect::<String>();
        let pattern = || GrepPattern::literal_param("p").case_insensitive();
        let grep = QueryRequest::read(
            batch::read_batch()
                .var_as(
                    "rows",
                    traversal::g()
                        .n_with_label("Doc")
                        .grep("Doc", "body", pattern())
                        .values(vec!["key"]),
                )
                .returning(["rows"]),
        )
        .with_parameter_value("p", QueryValue::String(long.clone()));
        let native = frames(
            Predicate::matches("body", pattern()),
            vec![vec![("p", QueryValue::String(long))]],
        );
        for (request, context) in [(grep, "grep step"), (native, "native frame")] {
            let started = Instant::now();
            assert_eq!(
                pair.compare(request, context).await,
                Err(QueryErrorCode::InvalidGrepPattern),
                "{context}"
            );
            assert!(
                started.elapsed() < Duration::from_secs(10),
                "{context} took {:?}",
                started.elapsed()
            );
        }
        pair.close().await;
    });
}

/// A residual that fails on some rows only (arithmetic or negation of a
/// value that is not a number) fails the scan at the first such row. The
/// index skipped rows that were neither in its prefix nor candidates, so it
/// used to return rows instead. A residual that cannot fail still reads the
/// index.
#[test]
fn residuals_that_fail_on_some_rows_fail_as_the_scan_does() {
    harness::run("regression-fallible-residual", || async {
        let pair = Pair::open(
            Mode::Active,
            Coverage::Body,
            Element::Node,
            NO_PREFILTERS,
            Cost::PreferIndex,
        )
        .await;
        // Only the last row's score is text, past the prefix the subject
        // verifies (a third of the scope), and only the first rows hold the
        // needle.
        for key in 0..30 {
            let score = match key {
                29 => PropertyValue::from("oops"),
                key => PropertyValue::I64(key),
            };
            let body = match key {
                0..3 => "x needle y",
                _ => "plain words only",
            };
            pair.write(
                add(vec![
                    ("key", PropertyValue::I64(key)),
                    ("score", score),
                    ("body", PropertyValue::from(body)),
                ]),
                "add",
            )
            .await
            .expect("adds");
        }
        pair.enter_mode().await;
        let needle = || Predicate::contains("body", "needle");
        let score = || Expr::prop("score");
        for fallible in [
            Predicate::compare(score().add(Expr::val(1)), CompareOp::Gt, Expr::val(0)),
            Predicate::compare(score().neg(), CompareOp::Lt, Expr::val(1)),
            Predicate::compare(score().modulo(Expr::val(2)), CompareOp::Eq, Expr::val(0)),
            Predicate::not(Predicate::compare(
                score().mul(Expr::val(2)),
                CompareOp::Lt,
                Expr::val(0),
            )),
        ] {
            let answer = pair
                .compare(
                    keys(Predicate::and(vec![fallible.clone(), needle()])),
                    "fallible",
                )
                .await;
            assert!(answer.is_err(), "{fallible:?} fails: {answer:?}");
        }
        let reads = pair.index_reads();
        let answer = pair
            .compare(
                keys(Predicate::and(vec![Predicate::gt("score", -1), needle()])),
                "total",
            )
            .await;
        assert_eq!(
            answer.map(|response| response["rows"].as_array().map(Vec::len)),
            Ok(Some(3))
        );
        assert!(
            pair.index_reads() > reads,
            "a total residual reads the index"
        );
        pair.close().await;
    });
}

/// A row over the build's 8 MiB batch input that writes accept, because
/// they bound each indexed value and not the row: an all-strings row of two
/// 4 MiB values, and a `body` row beside an unindexed 9 MiB value. Builds
/// used to block on such a row (`oversized_entity`) for good, and so did
/// every rebuild after the row was written under an Active index.
#[test]
fn rows_over_the_build_batch_input_build_and_rebuild() {
    for (coverage, big) in [
        (
            Coverage::AllStrings,
            vec![
                ("note", "a".repeat(4 * MIB)),
                ("extra", "b".repeat(4 * MIB)),
            ],
        ),
        (Coverage::Body, vec![("note", "z".repeat(9 * MIB))]),
    ] {
        harness::run("regression-big-rows", move || async move {
            let pair = Pair::open(
                Mode::Active,
                coverage,
                Element::Node,
                NO_PREFILTERS,
                Cost::PreferIndex,
            )
            .await;
            let row = |key: i64, body: &str| {
                let mut properties = vec![
                    ("key", PropertyValue::I64(key)),
                    ("body", PropertyValue::from(body)),
                ];
                properties.extend(
                    big.iter()
                        .map(|(name, value)| (*name, PropertyValue::from(value.as_str()))),
                );
                add(properties)
            };
            let needle = || keys(Predicate::contains("body", "bigrowneedle"));
            pair.write(row(0, "small bigrowneedle"), "big row")
                .await
                .expect("a big row commits");
            pair.write(
                add(vec![
                    ("key", PropertyValue::I64(1)),
                    ("body", PropertyValue::from("small row")),
                ]),
                "small row",
            )
            .await
            .expect("a small row commits");
            // Asserts that the build succeeds.
            pair.enter_mode().await;
            let found = pair.compare(needle(), "after build").await;
            assert_eq!(
                found.map(|response| response["rows"].as_array().map(Vec::len)),
                Ok(Some(1)),
                "{coverage:?}"
            );
            pair.write(row(2, "again bigrowneedle"), "big row while Active")
                .await
                .expect("a big row commits under an Active index");
            let reads = pair.index_reads();
            pair.drop_and_rebuild().await;
            let found = pair.compare(needle(), "after rebuild").await;
            assert_eq!(
                found.map(|response| response["rows"].as_array().map(Vec::len)),
                Ok(Some(2)),
                "{coverage:?}"
            );
            assert!(pair.index_reads() > reads, "{coverage:?} reads the index");
            pair.close().await;
        });
    }
}
