//! End-to-end planning of the grep step.

use helix_ast::grep::GrepPattern;

use crate::planning::tests::support::*;

fn grep_plan(plan: &ExecutablePlan) -> (&crate::exec::ExecStep, &crate::ir::GrepPlan) {
    plan.steps()
        .iter()
        .find_map(|step| match &step.op {
            ExecOp::Grep { plan } => Some((step, plan.as_ref())),
            _ => None,
        })
        .unwrap_or_else(|| panic!("expected a grep step: {:?}", plan.steps()))
}

fn paragraphs() -> Traversal<helix_ast::traversal::OnNodes, ReadOnly> {
    g().n(NodeRef::ids([1, 2])).out(Some("HAS_PARAGRAPH"))
}

fn text_ctx() -> PlannerContext {
    ctx(IndexCatalogSnapshot::default().with_text(
        SearchIndexKey::try_new(ElementKind::Node, "Paper", "abstract").unwrap(),
        SearchIndexScope::Unscoped,
    ))
}

#[test]
fn node_grep_lowers_to_a_validated_row_preserving_step() {
    let plan = executable_traversal(
        paragraphs().grep("Paragraph", "text", GrepPattern::regex(r"NCT\d{8}")),
        PlannerContext::default(),
    );
    let (_, grep) = grep_plan(&plan);
    assert_eq!(grep.element, ElementKind::Node);
    assert_eq!(grep.label.as_ref(), "Paragraph");
    assert_eq!(grep.property.as_ref(), "text");
    assert_eq!(grep.pattern.kind, crate::ir::GrepPatternKind::Regex);
    assert_eq!(
        grep.pattern.text,
        crate::ir::GrepPatternText::Text(r"NCT\d{8}".to_owned())
    );
    assert!(!grep.pattern.case_insensitive);
    // Grep is a filter: it never adds an order or a sort of its own.
    assert_no_exec_op_family(&plan, ExecOpFamily::Order);
}

#[test]
fn edge_grep_plans_the_edge_variant() {
    let plan = executable_traversal(
        g().n(NodeRef::ids([1])).out_e(Some("CITES")).grep(
            "CITES",
            "note",
            GrepPattern::literal("p.Glu23fs").case_insensitive(),
        ),
        PlannerContext::default(),
    );
    let (_, grep) = grep_plan(&plan);
    assert_eq!(grep.element, ElementKind::Edge);
    assert_eq!(grep.pattern.kind, crate::ir::GrepPatternKind::Literal);
    assert!(grep.pattern.case_insensitive);
}

#[test]
fn a_downstream_limit_pulls_grep_incrementally() {
    let plan = executable_traversal(
        paragraphs()
            .grep("Paragraph", "text", GrepPattern::literal("BRCA1"))
            .limit(3),
        PlannerContext::default(),
    );
    let (step, _) = grep_plan(&plan);
    assert_eq!(
        crate::exec::ExecPullCapability::of(&step.op),
        crate::exec::ExecPullCapability::Incremental
    );
    assert!(
        plan.execution_program()
            .regions()
            .any(|(_, region)| region.steps().contains(&step.id)),
        "grep should run inside the limit's pull region: {:?}",
        plan.steps()
    );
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
    ] {
        let batch = read_batch()
            .var_as("result", paragraphs().grep("Paragraph", "text", pattern))
            .returning(["result"]);
        let error = crate::planning::plan_read_batch(&batch, &PlannerContext::default())
            .expect_err("invalid pattern must not plan");
        assert!(
            matches!(error, PlannerError::InvalidGrepPattern { .. }),
            "{error:?}"
        );
        assert_eq!(
            error.error_code(),
            helix_ast::error_code::QueryErrorCode::InvalidGrepPattern
        );
    }
}

fn bound_pattern(value: QueryValue) -> PlannerContext {
    PlannerContext {
        params: ParamBindings::default()
            .with_query_value(NonEmptyString::new("pattern").unwrap(), value)
            .into(),
        ..PlannerContext::default()
    }
}

/// The four terminals over `traversal`, each a read batch returning `r`. A
/// macro because node and edge traversals share no terminal trait.
macro_rules! terminals {
    ($traversal:expr) => {{
        let traversal = $traversal;
        [
            (
                "rows",
                read_batch().var_as("r", traversal.clone()).returning(["r"]),
            ),
            (
                "count",
                read_batch()
                    .var_as("r", traversal.clone().count())
                    .returning(["r"]),
            ),
            (
                "exists",
                read_batch()
                    .var_as("r", traversal.clone().exists())
                    .returning(["r"]),
            ),
            (
                "limit_0",
                read_batch()
                    .var_as("r", traversal.limit(0_usize))
                    .returning(["r"]),
            ),
        ]
    }};
}

/// Every position that takes a grep pattern, over paragraph nodes and over
/// citation edges, under every terminal, as `(position/terminal, batch)`.
/// Each one plans its pattern the way a `where` filter does.
fn pattern_positions(pattern: GrepPattern) -> Vec<(String, ReadBatch)> {
    let matches = || Predicate::matches("text", pattern.clone());
    let nodes = [
        ("where", paragraphs().where_(matches())),
        (
            "choose",
            paragraphs().choose(matches(), sub().out(Some("NEXT")), None),
        ),
        (
            "choose_else",
            paragraphs().choose(
                matches(),
                sub().out(Some("NEXT")),
                Some(sub().in_(Some("NEXT"))),
            ),
        ),
        (
            "repeat_until",
            paragraphs().repeat(
                RepeatConfig::new(sub().out(Some("NEXT")))
                    .until(matches())
                    .max_depth(3),
            ),
        ),
        (
            "repeat_emit_if",
            paragraphs().repeat(
                RepeatConfig::new(sub().out(Some("NEXT")))
                    .times(2)
                    .emit_if(matches()),
            ),
        ),
        (
            "grep",
            paragraphs().grep("Paragraph", "text", pattern.clone()),
        ),
    ]
    .map(|(position, traversal)| (position, terminals!(traversal)));
    let citations = || g().n(NodeRef::ids([1])).out_e(Some("CITES"));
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

/// An invalid pattern fails planning with the grep code whether it is a
/// literal or a bound parameter, in every position and under every terminal,
/// over nodes and edges, so no outcome depends on how many rows reach the
/// pattern.
#[test]
fn invalid_literal_and_bound_patterns_fail_planning_in_every_position() {
    for (source, pattern, ctx) in [
        (
            "literal",
            GrepPattern::regex("("),
            PlannerContext::default(),
        ),
        (
            "literal_empty_match",
            GrepPattern::regex("x*"),
            PlannerContext::default(),
        ),
        (
            "param",
            GrepPattern::regex_param("pattern"),
            bound_pattern(QueryValue::String("(".to_owned())),
        ),
        (
            "param_empty_match",
            GrepPattern::literal_param("pattern"),
            bound_pattern(QueryValue::String(String::new())),
        ),
        (
            "param_not_a_string",
            GrepPattern::regex_param("pattern"),
            bound_pattern(QueryValue::I64(7)),
        ),
    ] {
        for (position, batch) in pattern_positions(pattern) {
            let error = crate::planning::plan_read_batch(&batch, &ctx).expect_err(&format!(
                "{position}/{source}: invalid pattern must not plan"
            ));
            assert!(
                matches!(error, PlannerError::InvalidGrepPattern { .. }),
                "{position}/{source}: {error:?}"
            );
            assert_eq!(
                error.error_code(),
                helix_ast::error_code::QueryErrorCode::InvalidGrepPattern
            );
        }
    }
}

/// A valid bound pattern plans in every position over nodes and edges; an
/// unbound one plans too and is left for execution, which reports a missing
/// parameter.
#[test]
fn valid_bound_and_unbound_patterns_plan_in_every_position() {
    for (source, ctx) in [
        (
            "bound",
            bound_pattern(QueryValue::String(r"NCT\d+".to_owned())),
        ),
        ("unbound", PlannerContext::default()),
    ] {
        for (position, batch) in pattern_positions(GrepPattern::regex_param("pattern")) {
            crate::planning::plan_read_batch(&batch, &ctx)
                .unwrap_or_else(|error| panic!("{position}/{source}: {error:?}"));
        }
    }
}

#[test]
fn bound_grep_patterns_become_text_and_unbound_ones_stay_expressions() {
    let plan = executable_traversal(
        paragraphs().grep("Paragraph", "text", GrepPattern::regex_param("pattern")),
        bound_pattern(QueryValue::String(r"NCT\d{8}".to_owned())),
    );
    let (_, grep) = grep_plan(&plan);
    assert_eq!(
        grep.pattern.text,
        crate::ir::GrepPatternText::Text(r"NCT\d{8}".to_owned())
    );

    let plan = executable_traversal(
        paragraphs().grep("Paragraph", "text", GrepPattern::regex_param("pattern")),
        PlannerContext::default(),
    );
    let (_, grep) = grep_plan(&plan);
    let crate::ir::GrepPatternText::Expr(expr) = &grep.pattern.text else {
        panic!("expected a runtime pattern: {grep:?}");
    };
    assert_eq!(expr.expr(), &Expr::param("pattern"));
}

/// A `for_each` body can shadow any parameter with an item field, so its
/// patterns stay expressions even when a same-named request parameter is
/// bound to an invalid pattern: they can only be checked when they run.
#[test]
fn late_bound_patterns_are_left_for_execution() {
    let body = read_batch()
        .var_as(
            "grepped",
            paragraphs().grep("Paragraph", "text", GrepPattern::regex_param("pattern")),
        )
        .var_as(
            "chosen",
            paragraphs().choose(
                Predicate::matches("text", GrepPattern::regex_param("pattern")),
                sub(),
                None,
            ),
        );
    let batch = read_batch()
        .for_each_param("items", body)
        .var_as("done", g().n(NodeRef::ids([1])).count())
        .returning(["done"]);
    let plan = crate::planning::plan_read_batch(
        &batch,
        &bound_pattern(QueryValue::String("(".to_owned())),
    )
    .expect("late-bound patterns are checked at run time");
    assert!(
        format!("{plan:?}").contains("Param(\"pattern\")"),
        "late-bound pattern stays a parameter: {plan:?}"
    );
}

#[test]
fn grep_keeps_upstream_search_scores_and_plans_after_text_search() {
    let plan = executable_traversal(
        g().text_search_nodes("Paper", "abstract", "olaparib", 50, None)
            .grep("Paper", "abstract", GrepPattern::literal("BRCA")),
        text_ctx(),
    );
    grep_plan(&plan);
}

#[test]
fn counting_a_grep_runs_the_step_inside_the_count_program() {
    let plan = executable_traversal(
        paragraphs()
            .grep("Paragraph", "text", GrepPattern::literal("BRCA1"))
            .count(),
        PlannerContext::default(),
    );
    let ExecOp::Count { plan: count } =
        first_exec_op(&plan, |op| matches!(op, ExecOp::Count { .. }))
    else {
        unreachable!("first_exec_op returned a count");
    };
    let ExecCountPlan::Stream(stream) = count.as_ref() else {
        panic!("expected a streamed count: {count:?}");
    };
    assert!(
        matches!(
            &stream.cursor,
            crate::exec::ExecCountCursorPlan::Grep { input, .. }
                if matches!(input.as_ref(), crate::exec::ExecCountCursorPlan::Expand { .. })
        ),
        "{:?}",
        stream.cursor
    );
}

/// The evidence recipe: discover papers, scope to section paragraphs, locate
/// matches, keep the first 20 hits, expand each to its neighbours, and cite.
#[test]
fn the_context_recipe_plans_with_grep_before_bind() {
    let recipe = g()
        .text_search_nodes("Paper", "abstract", "olaparib BRCA1", 50, None)
        .bind("paper")
        .out(Some("HAS_PARAGRAPH"))
        .where_(Predicate::is_in(
            "section_type",
            PropertyValue::StringArray(vec!["METHODS".to_owned(), "RESULTS".to_owned()]),
        ))
        .grep(
            "Paragraph",
            "text",
            GrepPattern::regex(r"c\.\d+_\d+del[ACGT]+"),
        )
        .limit(20)
        .bind("hit")
        .union(vec![
            sub().in_(Some("NEXT")),
            sub(),
            sub().out(Some("NEXT")),
        ])
        .project_bindings(vec![
            BindingProjection::binding("paper", "$id", "paper"),
            BindingProjection::binding("paper", "pmcid", "pmcid"),
            BindingProjection::binding("hit", "$id", "hit"),
            BindingProjection::binding("hit", "$matches", "matches"),
            BindingProjection::binding("hit", "$match_count", "match_count"),
            BindingProjection::current("$id", "paragraph"),
            BindingProjection::current("ordinal", "ordinal"),
        ]);
    let plan = executable_traversal(recipe, text_ctx());
    grep_plan(&plan);

    // Grep after a bind is allowed like any row-preserving filter.
    let after_bind = executable_traversal(
        paragraphs()
            .bind("p")
            .grep("Paragraph", "text", GrepPattern::literal("x")),
        PlannerContext::default(),
    );
    grep_plan(&after_bind);
}
