//! Repeat frontier selection: a repeat keeps only the first row of each
//! element when its consumer keeps only first rows (`dedup()`, possibly after
//! element-wise operators, or `exists()`) and its body is per-element.
//! Everything else keeps one row per walk.

use helix_ast::traversal::SubTraversal;

use crate::exec::{ExecRepeatFrontier, ExecRepeatPlan, ExecStep, RepeatBodyShape};
use crate::planning::tests::support::*;

#[test]
fn repeats_read_by_first_row_consumers_keep_the_first_row_per_element() {
    let emit_if = Predicate::eq("active", true);
    let until = Predicate::eq("inactive", true);
    let cases = [
        ("dedup", planned(users().repeat(follows_three()).dedup())),
        (
            "emit_all_dedup",
            planned(users().repeat(follows_three().emit_all()).dedup()),
        ),
        (
            "emit_after_dedup",
            planned(users().repeat(follows_three().emit_after()).dedup()),
        ),
        (
            "emit_before_dedup",
            planned(users().repeat(follows_three().emit_before()).dedup()),
        ),
        (
            "emit_if_dedup",
            planned(users().repeat(follows_three().emit_if(emit_if)).dedup()),
        ),
        (
            "until_dedup",
            planned(
                users()
                    .repeat(
                        RepeatConfig::new(follows())
                            .until(until.clone())
                            .max_depth(5),
                    )
                    .dedup(),
            ),
        ),
        (
            "times_until_dedup",
            planned(users().repeat(follows_three().until(until)).dedup()),
        ),
        (
            "dedup_count",
            planned(users().repeat(follows_three()).dedup().count()),
        ),
        (
            "dedup_limit",
            planned(users().repeat(follows_three()).dedup().limit(5usize)),
        ),
        (
            "dedup_values",
            planned(
                users()
                    .repeat(follows_three())
                    .dedup()
                    .values(vec!["username"]),
            ),
        ),
        ("exists", planned(users().repeat(follows_three()).exists())),
        (
            "filter_dedup",
            planned(users().repeat(follows_three()).has("active", true).dedup()),
        ),
        (
            "expand_dedup",
            planned(users().repeat(follows_three()).out(Some("LIKES")).dedup()),
        ),
        (
            "dedup_exists",
            planned(users().repeat(follows_three()).dedup().exists()),
        ),
        (
            "body_filter_dedup",
            planned(
                users()
                    .repeat(
                        RepeatConfig::new(sub().out(Some("FOLLOWS")).has("active", true)).times(3),
                    )
                    .dedup(),
            ),
        ),
        (
            "body_both_dedup",
            planned(
                users()
                    .repeat(RepeatConfig::new(sub().both(Some("FOLLOWS"))).times(3))
                    .dedup(),
            ),
        ),
        (
            "body_edge_then_node_dedup",
            planned(
                users()
                    .repeat(RepeatConfig::new(sub().out_e(Some("FOLLOWS")).in_n()).times(3))
                    .dedup(),
            ),
        ),
    ];

    for (name, plan) in &cases {
        let repeat = repeat(plan);
        assert_eq!(
            RepeatBodyShape::of(&repeat.body),
            RepeatBodyShape::PerElement,
            "{name}: {:?}",
            repeat.body.steps()
        );
        assert_eq!(
            repeat.frontier,
            ExecRepeatFrontier::FirstPerElement,
            "{name}: {:?}",
            plan.steps()
        );
    }
}

#[test]
fn repeats_read_by_row_consumers_keep_every_walk() {
    let cases = [
        ("bare", planned(users().repeat(follows_three()))),
        ("count", planned(users().repeat(follows_three()).count())),
        (
            "limit",
            planned(users().repeat(follows_three()).limit(5usize)),
        ),
        (
            "limit_dedup",
            planned(users().repeat(follows_three()).limit(5usize).dedup()),
        ),
        (
            "order_dedup",
            planned(
                users()
                    .repeat(follows_three())
                    .order_by("username", Order::Asc)
                    .dedup(),
            ),
        ),
        ("path", planned(users().repeat(follows_three()).path())),
        (
            "path_dedup",
            planned(users().repeat(follows_three()).path().dedup()),
        ),
        (
            "values",
            planned(users().repeat(follows_three()).values(vec!["username"])),
        ),
    ];

    for (name, plan) in &cases {
        let repeat = repeat(plan);
        // The body could drop rows; the consumer is what keeps every walk.
        assert_eq!(
            RepeatBodyShape::of(&repeat.body),
            RepeatBodyShape::PerElement,
            "{name}: {:?}",
            repeat.body.steps()
        );
        assert_eq!(
            repeat.frontier,
            ExecRepeatFrontier::Walks,
            "{name}: {:?}",
            plan.steps()
        );
    }
}

#[test]
fn repeats_with_frontier_bodies_keep_every_walk_under_dedup() {
    let walks = |body| users().repeat(RepeatConfig::new(body).times(3)).dedup();
    // The captures are read after the dedup: planning may drop a capture
    // nothing reads, and an observable capture is what makes the body a
    // frontier body.
    let cases = [
        (
            "limit",
            walks(sub().out(Some("FOLLOWS")).limit(2usize)),
            RepeatBodyShape::Frontier,
        ),
        (
            "dedup",
            walks(sub().out(Some("FOLLOWS")).dedup()),
            RepeatBodyShape::Frontier,
        ),
        // Row-wise, but a row's output depends on its path.
        (
            "simple_path",
            walks(sub().out(Some("FOLLOWS")).simple_path()),
            RepeatBodyShape::RowWise,
        ),
        (
            "order",
            walks(sub().out(Some("FOLLOWS")).order_by("username", Order::Asc)),
            RepeatBodyShape::Frontier,
        ),
        (
            "as",
            walks(sub().out(Some("FOLLOWS")).as_("seen")).select("seen"),
            RepeatBodyShape::Frontier,
        ),
        (
            "store",
            walks(sub().out(Some("FOLLOWS")).store("seen")).select("seen"),
            RepeatBodyShape::Frontier,
        ),
        // Row-wise, but a filter alone may read the input rows' virtual
        // properties.
        (
            "no_expansion",
            walks(sub().has("active", true)),
            RepeatBodyShape::RowWise,
        ),
    ];

    for (name, traversal, shape) in cases {
        let plan = planned(traversal);
        let repeat = repeat(&plan);
        assert_eq!(
            RepeatBodyShape::of(&repeat.body),
            shape,
            "{name}: {:?}",
            repeat.body.steps()
        );
        assert_eq!(
            repeat.frontier,
            ExecRepeatFrontier::Walks,
            "{name}: {:?}",
            plan.steps()
        );
    }
}

#[test]
fn repeats_with_counting_or_folding_bodies_keep_every_walk_under_dedup() {
    for (name, root) in [
        (
            "count",
            AstNode::Count {
                input: sub().out(Some("FOLLOWS")).root,
            },
        ),
        (
            "fold",
            AstNode::Fold {
                input: sub().out(Some("FOLLOWS")).root,
            },
        ),
    ] {
        let body = SubTraversal {
            root: Box::new(root),
        };
        let plan = planned(users().repeat(RepeatConfig::new(body).times(3)).dedup());
        let repeat = repeat(&plan);
        assert_eq!(
            RepeatBodyShape::of(&repeat.body),
            RepeatBodyShape::Frontier,
            "{name}: {:?}",
            repeat.body.steps()
        );
        assert_eq!(repeat.frontier, ExecRepeatFrontier::Walks, "{name}");
    }
}

#[test]
fn batch_vars_sharing_a_repeat_keep_their_own_frontiers() {
    let batch = read_batch()
        .var_as("distinct", users().repeat(follows_three()).dedup())
        .var_as("walks", users().repeat(follows_three()).count())
        .returning(["distinct", "walks"]);
    let plan = crate::planning::plan_read_batch(&batch, &ctx(builtin_label_indexes())).unwrap();

    let repeats = plan
        .steps()
        .iter()
        .filter(|step| matches!(step.op, ExecOp::Repeat { .. }))
        .collect::<Vec<_>>();
    assert_eq!(repeats.len(), 2, "{:?}", plan.steps());
    let distinct = plan
        .steps()
        .iter()
        .find(|step| matches!(step.op, ExecOp::Distinct))
        .unwrap_or_else(|| panic!("expected a distinct step: {:?}", plan.steps()));
    assert_eq!(distinct.dependencies.len(), 1, "{:?}", plan.steps());
    for step in repeats {
        let ExecOp::Repeat { plan: repeat } = &step.op else {
            unreachable!("filtered to repeats");
        };
        let expected = if distinct.dependencies[0] == step.id {
            ExecRepeatFrontier::FirstPerElement
        } else {
            ExecRepeatFrontier::Walks
        };
        assert_eq!(repeat.frontier, expected, "{:?}", plan.steps());
    }
}

#[test]
fn repeat_cost_grows_with_the_iterations_it_may_run() {
    let cost = |config: RepeatConfig| {
        let plan = planned(users().repeat(config));
        (
            repeat_step(&plan).cost.cpu_units,
            plan.metrics().selected_cost.cpu_units,
        )
    };
    let until = || Predicate::eq("inactive", true);

    let shallow = cost(RepeatConfig::new(follows()).times(2));
    let deep = cost(RepeatConfig::new(follows()).times(20));
    assert!(deep.0 > shallow.0, "{deep:?} vs {shallow:?}");
    assert!(deep.1 > shallow.1, "{deep:?} vs {shallow:?}");

    // Without a lower `times`, a repeat may run up to `max_depth` iterations.
    for config in [
        RepeatConfig::new(follows()).max_depth(20),
        RepeatConfig::new(follows()).until(until()).max_depth(20),
        RepeatConfig::new(follows()).times(30).max_depth(20),
        RepeatConfig::new(follows())
            .times(30)
            .until(until())
            .max_depth(20),
    ] {
        assert_eq!(cost(config.clone()), deep, "{config:?}");
    }
    let deeper = cost(RepeatConfig::new(follows()).until(until()).max_depth(40));
    assert!(deeper.0 > deep.0, "{deeper:?} vs {deep:?}");
    assert!(deeper.1 > deep.1, "{deeper:?} vs {deep:?}");
}

fn planned<S: TraversalState>(traversal: Traversal<S, ReadOnly>) -> ExecutablePlan {
    executable_traversal(traversal, ctx(builtin_label_indexes()))
}

fn users() -> Traversal<helix_ast::traversal::OnNodes, ReadOnly> {
    g().n_with_label("User")
}

fn follows() -> SubTraversal {
    sub().out(Some("FOLLOWS"))
}

fn follows_three() -> RepeatConfig {
    RepeatConfig::new(follows()).times(3)
}

fn repeat_step(plan: &ExecutablePlan) -> &ExecStep {
    plan.steps()
        .iter()
        .find(|step| matches!(step.op, ExecOp::Repeat { .. }))
        .unwrap_or_else(|| panic!("expected a repeat step: {:?}", plan.steps()))
}

fn repeat(plan: &ExecutablePlan) -> &ExecRepeatPlan {
    let ExecOp::Repeat { plan: repeat } = &repeat_step(plan).op else {
        unreachable!("repeat_step returns a repeat");
    };
    repeat
}
