//! Planning of the boolean `matches` predicate.

use helix_ast::grep::GrepPattern;

use crate::planning::tests::support::*;

fn plan(root: AstNode, ctx: &PlannerContext) -> Result<ExecutablePlan, PlannerError> {
    let batch = ReadBatch::from_parts_unchecked_for_tests(
        vec![BatchEntry::Query(Box::new(NamedQuery {
            name: Some("result".to_string()),
            root,
            condition: None,
        }))],
        vec!["result".to_string()],
    );
    crate::planning::plan_read_batch(&batch, ctx)
}

fn bound(value: &str) -> PlannerContext {
    let name = NonEmptyString::new("pattern").unwrap();
    PlannerContext {
        params: ParamBindings::default()
            .with_value(name.clone(), value)
            .with_query_value(name, QueryValue::String(value.to_owned()))
            .into(),
        ..PlannerContext::default()
    }
}

/// Every lowering that plans a predicate: a source predicate, a filter on a
/// source-rooted stream, a filter after a hop, an edge filter, and a branch
/// condition.
fn shapes(predicate: Predicate) -> Vec<(&'static str, AstNode)> {
    vec![
        ("source", g().n_where(predicate.clone()).into_ast()),
        (
            "source-rooted filter",
            g().n(NodeRef::ids([1, 2]))
                .where_(predicate.clone())
                .into_ast(),
        ),
        (
            "filter after a hop",
            g().n(NodeRef::ids([1]))
                .out(Some("HAS_PARAGRAPH"))
                .where_(predicate.clone())
                .into_ast(),
        ),
        (
            "edge filter",
            g().e(EdgeRef::ids([1]))
                .where_(predicate.clone())
                .into_ast(),
        ),
        (
            "branch condition",
            g().n(NodeRef::ids([1]))
                .choose(predicate, sub().out(Some("NEXT")), None)
                .into_ast(),
        ),
    ]
}

#[test]
fn matches_plans_as_a_residual_filter_on_every_lowering() {
    let predicate = Predicate::matches("text", GrepPattern::regex(r"NCT\d{8}"));
    for (shape, root) in shapes(predicate) {
        let plan = plan(root, &PlannerContext::default())
            .unwrap_or_else(|error| panic!("{shape}: {error:?}"));
        assert!(
            format!("{:?}", plan.steps()).contains("Matches"),
            "{shape}: {:?}",
            plan.steps()
        );
    }
}

#[test]
fn invalid_literal_patterns_fail_planning_with_the_grep_code() {
    for pattern in [
        GrepPattern::regex("("),
        GrepPattern::regex("a*"),
        GrepPattern::literal(""),
        GrepPattern::Regex {
            text: PropertyInput::Value(PropertyValue::I64(7)),
            case_insensitive: false,
        },
        GrepPattern::Literal {
            text: PropertyInput::Expr(Expr::Constant(PropertyValue::Null)),
            case_insensitive: false,
        },
    ] {
        // Inside NOT, OR and a CASE expression too: validation is recursive.
        let nested = Predicate::not(Predicate::or(vec![
            Predicate::eq("kind", "a"),
            Predicate::Eq {
                left: Expr::Case {
                    when_then: vec![helix_ast::expr::WhenThen {
                        when: Predicate::matches("text", pattern.clone()),
                        then: Expr::val(1),
                    }],
                    else_expr: None,
                },
                right: Expr::val(1),
            },
        ]));
        for predicate in [Predicate::matches("text", pattern.clone()), nested] {
            for (shape, root) in shapes(predicate) {
                let error = plan(root, &PlannerContext::default())
                    .expect_err("invalid pattern must not plan");
                assert!(
                    matches!(error, PlannerError::InvalidGrepPattern { .. }),
                    "{shape} {pattern:?}: {error:?}"
                );
                assert_eq!(
                    error.error_code(),
                    helix_ast::error_code::QueryErrorCode::InvalidGrepPattern
                );
            }
        }
    }
}

/// A bound parameter is specialized into literal text before the predicate
/// plan is built. An invalid one used to reach an `expect` there; it must be
/// the same planner error as an invalid literal.
#[test]
fn bound_invalid_parameter_patterns_are_errors_not_panics() {
    let predicate = Predicate::matches("text", GrepPattern::regex_param("pattern"));
    for (shape, root) in shapes(predicate) {
        let result = plan(root, &bound("("));
        if shape == "branch condition" {
            // Branch conditions are not specialized; execution checks them.
            assert!(result.is_ok(), "{shape}: {result:?}");
            continue;
        }
        let error = result.expect_err("invalid bound pattern must not plan");
        assert!(
            matches!(error, PlannerError::InvalidGrepPattern { .. }),
            "{shape}: {error:?}"
        );
    }
}

#[test]
fn bound_parameter_patterns_become_literal_text() {
    let predicate = Predicate::matches(
        "text",
        GrepPattern::literal_param("pattern").case_insensitive(),
    );
    let plan = plan(
        g().n(NodeRef::ids([1, 2])).where_(predicate).into_ast(),
        &bound("BRCA1"),
    )
    .unwrap();
    let steps = format!("{:?}", plan.steps());
    assert!(steps.contains(r#"Constant(String("BRCA1"))"#), "{steps}");
    assert!(!steps.contains("Param"), "{steps}");
}

#[test]
fn unbound_and_late_bound_parameter_patterns_are_left_for_execution() {
    let predicate = Predicate::matches("text", GrepPattern::regex_param("pattern"));
    for (shape, root) in shapes(predicate.clone()) {
        let plan = plan(root, &PlannerContext::default())
            .unwrap_or_else(|error| panic!("{shape}: {error:?}"));
        assert!(
            format!("{:?}", plan.steps()).contains(r#"Param("pattern")"#),
            "{shape}: {:?}",
            plan.steps()
        );
    }
    let mut late_bound = bound("(");
    late_bound
        .late_bound_params
        .insert(NonEmptyString::new("rows").unwrap());
    plan(
        g().n(NodeRef::ids([1])).where_(predicate).into_ast(),
        &late_bound,
    )
    .expect("a ForEach body keeps every parameter for execution");
}

#[test]
fn constant_matches_fold_away() {
    let constant = |value: &str, pattern: &str| Predicate::Matches {
        value: Expr::val(value),
        pattern: GrepPattern::regex(pattern),
    };
    let tautology = plan(
        g().n(NodeRef::all())
            .where_(constant("NCT01234567", r"NCT\d{8}"))
            .into_ast(),
        &PlannerContext::default(),
    )
    .unwrap();
    assert_no_exec_op_family(&tautology, ExecOpFamily::Filter);
    assert!(!format!("{:?}", tautology.steps()).contains("Matches"));

    let impossible = plan(
        g().n(NodeRef::all())
            .where_(constant("NCT0123", r"NCT\d{8}"))
            .into_ast(),
        &PlannerContext::default(),
    )
    .unwrap();
    assert!(!format!("{:?}", impossible.steps()).contains("Matches"));
    assert!(
        format!("{:?}", impossible.steps()).contains("Empty"),
        "{:?}",
        impossible.steps()
    );
}

#[test]
fn matches_is_never_an_index_atom() {
    let indexes = builtin_label_indexes()
        .with_node_eq(ScopedPropertyKey::try_new("Paragraph", "text").unwrap());
    let plan = plan(
        g().n_where(Predicate::and(vec![
            Predicate::eq("$label", "Paragraph"),
            Predicate::matches("text", GrepPattern::literal("BRCA1")),
        ]))
        .into_ast(),
        &ctx(indexes),
    )
    .unwrap();
    let steps = format!("{:?}", plan.steps());
    assert!(steps.contains("Matches"), "{steps}");
    assert!(!steps.contains("PointRead"), "{steps}");
}
