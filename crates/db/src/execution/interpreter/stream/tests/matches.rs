//! The boolean `matches` predicate in row filters.
//!
//! Dispatch and pull keep the same rows in the same order, a pattern is
//! compiled once per request however many rows evaluate it, and a pattern
//! the planner could not check (a parameter it did not specialize) fails at
//! execution with the grep error code.

use helix_ast::grep::GrepPattern;

use super::super::super::ExecutionContext;
use super::support::*;

/// Spans seven of a pull cursor's growing batches (1, 2, 4, ..., 64 rows).
const PARAGRAPHS: usize = 100;

/// Paragraph `index` reads `trial NCT0000000{index % 10} part {index}`; every
/// fourth one has no text and every seventh a numeric one.
async fn paragraphs(database: &str) -> (crate::HelixDB, Vec<u64>) {
    let db = test_support::open_db(database).await;
    let mut ids = Vec::new();
    for index in 0..PARAGRAPHS {
        let text = match (index % 4, index % 7) {
            (0, _) => None,
            (_, 0) => Some(PropertyValue::I64(7)),
            _ => Some(PropertyValue::from(format!(
                "trial NCT0000000{} part {index}",
                index % 10
            ))),
        };
        let properties = text.map(|text| ("text", text)).into_iter().collect();
        ids.push(test_support::add_node_with_properties(&db, "Paragraph", properties).await);
    }
    (db, ids)
}

/// `source(ids) -> filter(predicate)`, then `limit(limit)` when given, which
/// runs the filter as a pull cursor.
fn plan(predicate: Predicate, limit: Option<usize>) -> exec::ExecutablePlan {
    let ops = std::iter::once(exec::ExecOp::Access {
        plan: Box::new(exec::ExecAccessPlan::Node(
            exec::ExecNodeAccessPlan::FromParam { param: name("ids") },
        )),
    })
    .chain([filter(predicate)])
    .chain(limit.map(|count| exec::ExecOp::Limit {
        count: ir::StreamBoundPlan::Literal(count),
    }))
    .collect::<Vec<_>>();
    let root = ops.len();
    let steps = ops
        .into_iter()
        .enumerate()
        .map(|(index, op)| {
            test_support::step(
                index + 1,
                exec::ExecStepId::new(index).into_iter().collect(),
                op,
            )
        })
        .collect();
    test_support::executable(ir::PlanKind::Read, steps, root)
}

/// Run `plan` with `params`, returning its rows, how many patterns the
/// request compiled, and how many records it read.
async fn run(
    db: &crate::HelixDB,
    ids: &[u64],
    plan: &exec::ExecutablePlan,
    params: Vec<(&str, PropertyValue)>,
) -> (crate::Result<Vec<u64>>, usize, usize) {
    let params = params.into_iter().fold(
        context::ParamBindings::default().with_value(name("ids"), ids_value(ids)),
        |params, (key, value)| params.with_value(name(key), value),
    );
    let mut ctx = ExecutionContext::new(db, params);
    let result = async {
        ctx.execute_steps(
            plan.steps(),
            plan.execution_order(),
            plan.root(),
            plan.execution_program(),
        )
        .await?;
        let ExecutionValue::Stream(rows) = ctx
            .finish(plan.root(), &exec::ExecutableReturns::None)?
            .last
            .expect("root result")
        else {
            panic!("a filter returns rows");
        };
        Ok(row_ids(rows))
    }
    .await;
    (
        result,
        ctx.grep_matchers.len(),
        ctx.projection_read_snapshot().property_gets,
    )
}

/// A filter predicate, the rows it keeps, and its request parameters.
type Case = (Predicate, Vec<u64>, Vec<(&'static str, PropertyValue)>);

fn text_of(index: usize) -> Option<String> {
    (!index.is_multiple_of(4) && !index.is_multiple_of(7))
        .then(|| format!("trial NCT0000000{} part {index}", index % 10))
}

#[tokio::test]
async fn dispatch_and_pull_keep_the_same_rows_and_compile_each_pattern_once() {
    let (db, ids) = paragraphs("matches-dispatch-pull").await;
    let expected = |keep: &dyn Fn(usize, Option<String>) -> bool| {
        (0..PARAGRAPHS)
            .filter(|index| keep(*index, text_of(*index)))
            .map(|index| ids[index])
            .collect::<Vec<_>>()
    };
    let contains =
        |text: Option<String>, needle: &str| text.is_some_and(|text| text.contains(needle));
    let regex = |text: &str| Predicate::matches("text", GrepPattern::regex(text));
    let cases: Vec<Case> = vec![
        (
            regex(r"NCT0{7}[37]\b"),
            expected(&|_, text| {
                contains(text.clone(), "NCT00000003") || contains(text, "NCT00000007")
            }),
            Vec::new(),
        ),
        (
            // Literal text is escaped and folds case.
            Predicate::matches("text", GrepPattern::literal("PART 1").case_insensitive()),
            expected(&|_, text| contains(text, "part 1")),
            Vec::new(),
        ),
        (
            Predicate::matches("text", GrepPattern::regex_param("pattern")),
            expected(&|_, text| text.is_some_and(|text| text.ends_with('5'))),
            vec![("pattern", PropertyValue::from(r"5$"))],
        ),
        (
            // Missing and numeric values do not match, so NOT keeps them.
            Predicate::not(regex(r"NCT\d{8}")),
            expected(&|_, text| text.is_none()),
            Vec::new(),
        ),
        (
            Predicate::or(vec![
                regex(r"part 3\d"),
                Predicate::not(Predicate::has_key("text")),
            ]),
            expected(&|index, text| {
                (text.is_some() && (30..40).contains(&index)) || index % 4 == 0
            }),
            Vec::new(),
        ),
        (
            Predicate::and(vec![
                regex(r"NCT\d{8}"),
                Predicate::not(Predicate::matches("text", GrepPattern::literal("part 2"))),
            ]),
            expected(&|_, text| text.is_some_and(|text| !text.contains("part 2"))),
            Vec::new(),
        ),
    ];
    for (predicate, expected, params) in cases {
        let (dispatch, compiled, dispatch_reads) =
            run(&db, &ids, &plan(predicate.clone(), None), params.clone()).await;
        assert_eq!(dispatch.unwrap(), expected, "dispatch {predicate:?}");
        let patterns = format!("{predicate:?}").matches("Matches").count();
        assert_eq!(compiled, patterns, "one compile per pattern: {predicate:?}");

        // A pull cursor stops reading once the limit is met.
        let (pulled, compiled, pulled_reads) =
            run(&db, &ids, &plan(predicate.clone(), Some(3)), params).await;
        assert_eq!(
            pulled.unwrap(),
            expected[..3].to_vec(),
            "pull {predicate:?}"
        );
        assert!(compiled <= patterns, "pull {predicate:?}");
        assert!(
            pulled_reads < dispatch_reads,
            "pull {predicate:?}: {pulled_reads} of {dispatch_reads} reads"
        );
    }
    db.close().await.unwrap();
}

#[tokio::test]
async fn runtime_patterns_that_are_not_valid_fail_in_dispatch_and_pull() {
    let (db, ids) = paragraphs("matches-invalid-runtime").await;
    let predicate = Predicate::matches("text", GrepPattern::regex_param("pattern"));
    for (value, message) in [
        (PropertyValue::from("("), "unclosed group"),
        (PropertyValue::from("x*"), "empty string"),
        (PropertyValue::I64(7), "must be a string"),
        (PropertyValue::Null, "must be a string"),
    ] {
        for limit in [None, Some(1)] {
            let (result, compiled, _) = run(
                &db,
                &ids,
                &plan(predicate.clone(), limit),
                vec![("pattern", value.clone())],
            )
            .await;
            let error = result.expect_err("an invalid pattern fails the request");
            assert!(
                matches!(&error, crate::error::HelixDbError::InvalidGrepPattern(text) if text.contains(message)),
                "{value:?} {limit:?}: {error}"
            );
            assert_eq!(
                error.error_code(),
                helix_ast::error_code::QueryErrorCode::InvalidGrepPattern
            );
            assert_eq!(compiled, 0);
        }
    }
    // The pattern is checked on the first row even when that row's value
    // cannot match (paragraph 0 has no text).
    let (result, _, _) = run(
        &db,
        &ids[..1],
        &plan(predicate.clone(), None),
        vec![("pattern", PropertyValue::from("("))],
    )
    .await;
    assert!(result.is_err());
    // A missing parameter is the ordinary missing-parameter error.
    let (result, _, _) = run(&db, &ids, &plan(predicate, None), Vec::new()).await;
    let error = result.expect_err("a missing parameter fails");
    assert!(error.to_string().contains("pattern"), "{error}");
    db.close().await.unwrap();
}
