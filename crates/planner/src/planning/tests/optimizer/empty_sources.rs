use helix_ast::traversal::SubTraversal;

use crate::planning::tests::support::*;

#[test]
fn empty_sources_skip_row_reducing_wrappers() {
    let node_filter = executable_traversal(
        g().n(NodeRef::ids(Vec::<u64>::new())).has("active", true),
        PlannerContext::default(),
    );
    let edge_filter = executable_traversal(
        g().e(EdgeRef::ids(Vec::<u64>::new()))
            .edge_has("active", true),
        PlannerContext::default(),
    );
    let node_distinct = executable_traversal(
        g().n(NodeRef::ids(Vec::<u64>::new())).dedup(),
        PlannerContext::default(),
    );
    let edge_distinct = executable_traversal(
        g().e(EdgeRef::ids(Vec::<u64>::new())).dedup(),
        PlannerContext::default(),
    );
    let node_order = executable_traversal(
        g().n(NodeRef::ids(Vec::<u64>::new()))
            .order_by("age", Order::Asc),
        PlannerContext::default(),
    );
    let edge_order = executable_traversal(
        g().e(EdgeRef::ids(Vec::<u64>::new()))
            .order_by("since", Order::Desc),
        PlannerContext::default(),
    );
    let node_multi_order = executable_traversal(
        g().n(NodeRef::ids(Vec::<u64>::new()))
            .order_by_multiple(vec![("age", Order::Asc), ("name", Order::Desc)]),
        PlannerContext::default(),
    );
    let node_within = executable_traversal(
        g().n(NodeRef::ids(Vec::<u64>::new()))
            .within("allowed_nodes"),
        PlannerContext::default(),
    );
    let node_without = executable_traversal(
        g().n(NodeRef::ids(Vec::<u64>::new()))
            .without("blocked_nodes"),
        PlannerContext::default(),
    );

    assert!(matches!(
        first_exec_access(&node_filter),
        ExecAccessPlan::Node(ExecNodeAccessPlan::Empty)
    ));
    assert_no_exec_op_family(&node_filter, ExecOpFamily::Filter);
    assert!(matches!(
        first_exec_access(&edge_filter),
        ExecAccessPlan::Edge(ExecEdgeAccessPlan::Empty)
    ));
    assert_no_exec_op_family(&edge_filter, ExecOpFamily::Filter);
    assert!(matches!(
        first_exec_access(&node_distinct),
        ExecAccessPlan::Node(ExecNodeAccessPlan::Empty)
    ));
    assert_no_exec_op_family(&node_distinct, ExecOpFamily::Distinct);
    assert!(matches!(
        first_exec_access(&edge_distinct),
        ExecAccessPlan::Edge(ExecEdgeAccessPlan::Empty)
    ));
    assert_no_exec_op_family(&edge_distinct, ExecOpFamily::Distinct);
    assert!(matches!(
        first_exec_access(&node_order),
        ExecAccessPlan::Node(ExecNodeAccessPlan::Empty)
    ));
    assert!(matches!(
        first_exec_access(&edge_order),
        ExecAccessPlan::Edge(ExecEdgeAccessPlan::Empty)
    ));
    assert!(matches!(
        first_exec_access(&node_multi_order),
        ExecAccessPlan::Node(ExecNodeAccessPlan::Empty)
    ));
    assert!(matches!(
        first_exec_access(&node_within),
        ExecAccessPlan::Node(ExecNodeAccessPlan::Empty)
    ));
    assert_no_exec_op_family(&node_within, ExecOpFamily::Variable);
    assert!(matches!(
        first_exec_access(&node_without),
        ExecAccessPlan::Node(ExecNodeAccessPlan::Empty)
    ));
    assert_no_exec_op_family(&node_without, ExecOpFamily::Variable);
}

#[test]
fn empty_expansions_plan_empty_access_for_the_output_kind() {
    let node_to_edges = executable_traversal(
        g().n(NodeRef::ids(Vec::<u64>::new())).out_e(None::<&str>),
        PlannerContext::default(),
    );
    let edge_to_nodes = executable_traversal(
        g().e(EdgeRef::ids(Vec::<u64>::new())).out_n(),
        PlannerContext::default(),
    );

    assert!(matches!(
        first_exec_access(&node_to_edges),
        ExecAccessPlan::Edge(ExecEdgeAccessPlan::Empty)
    ));
    assert_no_exec_op_family(&node_to_edges, ExecOpFamily::Expand);
    assert!(matches!(
        first_exec_access(&edge_to_nodes),
        ExecAccessPlan::Node(ExecNodeAccessPlan::Empty)
    ));
    assert_no_exec_op_family(&edge_to_nodes, ExecOpFamily::Expand);
}

/// Every control-flow step over `source`, with and without a stream above it.
fn control_flow_over(source: AstNode) -> Vec<(AstNode, ExecOpFamily)> {
    let out = || SubTraversal {
        root: Box::new(AstNode::Out {
            input: Box::new(AstNode::Context),
            label: None,
        }),
    };
    let active = || Predicate::eq("active", true);
    let input = || Box::new(source.clone());
    [
        (
            AstNode::Union {
                input: input(),
                traversals: vec![out(), out()],
            },
            ExecOpFamily::Branch,
        ),
        (
            AstNode::Coalesce {
                input: input(),
                traversals: vec![out(), out()],
            },
            ExecOpFamily::Branch,
        ),
        (
            AstNode::Optional {
                input: input(),
                traversal: out(),
            },
            ExecOpFamily::Branch,
        ),
        (
            AstNode::Choose {
                input: input(),
                condition: active(),
                then_traversal: out(),
                else_traversal: None,
            },
            ExecOpFamily::Branch,
        ),
        (
            AstNode::Choose {
                input: input(),
                condition: active(),
                then_traversal: out(),
                else_traversal: Some(out()),
            },
            ExecOpFamily::Branch,
        ),
        (
            AstNode::Repeat {
                input: input(),
                config: RepeatConfig::new(out()).times(2),
            },
            ExecOpFamily::Repeat,
        ),
    ]
    .into()
}

#[test]
fn control_flow_over_an_empty_source_runs_over_no_rows() {
    let sources = [
        g().n(NodeRef::ids(Vec::<u64>::new())).into_ast(),
        g().n_where(Predicate::and(vec![
            Predicate::is_in(
                "$label",
                PropertyValue::StringArray(vec!["User".into(), "Team".into()]),
            ),
            Predicate::eq("tenant", "a"),
            Predicate::eq("tenant", "b"),
        ]))
        .into_ast(),
        g().n_with_label("User").limit(0_usize).into_ast(),
    ];
    for source in sources {
        for (root, family) in control_flow_over(source) {
            for wrapped in [
                root.clone(),
                AstNode::Id {
                    input: Box::new(root.clone()),
                },
                AstNode::Limit {
                    input: Box::new(root.clone()),
                    count: 3_usize.into(),
                },
                AstNode::Id {
                    input: Box::new(AstNode::Dedup {
                        input: Box::new(root.clone()),
                    }),
                },
                AstNode::Fold {
                    input: Box::new(root.clone()),
                },
                AstNode::GroupCount {
                    input: Box::new(root.clone()),
                    property: "tenant".into(),
                },
                AstNode::Count {
                    input: Box::new(root.clone()),
                },
                AstNode::Id {
                    input: Box::new(AstNode::Optional {
                        input: Box::new(root),
                        traversal: SubTraversal::new(),
                    }),
                },
            ] {
                let plan = executable_ast(wrapped, PlannerContext::default());
                assert!(
                    matches!(
                        first_exec_access(&plan),
                        ExecAccessPlan::Node(ExecNodeAccessPlan::Empty)
                    ),
                    "nothing is read: {:?}",
                    plan.steps()
                );
                assert!(
                    has_exec_op_family(&plan, family),
                    "the control flow runs: {:?}",
                    plan.steps()
                );
            }
        }
    }
}
