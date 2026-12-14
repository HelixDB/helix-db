use super::super::super::{ElementRef, ExecutionRow};
use super::support::*;

#[tokio::test]
async fn repeat_emits_each_iteration_from_context_subplan() {
    let db = test_support::open_db("control-repeat").await;
    let alice = test_support::add_user(&db, "alice").await;
    let bob = test_support::add_user(&db, "bob").await;
    let carol = test_support::add_user(&db, "carol").await;
    test_support::add_edge(&db, alice, bob, "KNOWS").await;
    test_support::add_edge(&db, bob, carol, "KNOWS").await;
    let start = test_support::name("start");
    let access = exec::ExecStepId::new(1).expect("positive step id");
    let repeat = exec::ExecStepId::new(2).expect("positive step id");
    let plan = test_support::executable(
        ir::PlanKind::Read,
        vec![
            test_support::step(1, Vec::new(), access_param_op(start.clone())),
            test_support::step(
                2,
                vec![access],
                exec::ExecOp::Repeat {
                    plan: exec::ExecRepeatPlan {
                        body: Box::new(source_context_expand_nodes_subplan("KNOWS")),
                        stop: ir::RepeatStopPlan::MaxDepthOnly,
                        emit: ir::RepeatEmitPlan::After,
                        max_depth: NonZeroUsize::new(2).expect("positive depth"),
                        frontier: exec::ExecRepeatFrontier::Walks,
                    },
                },
            ),
            test_support::step(
                3,
                vec![repeat],
                exec::ExecOp::Project {
                    projection: ir::ProjectionPlan::Id,
                },
            ),
        ],
        3,
    );

    let result = db
        .execute(
            &plan,
            context::ParamBindings::default().with_value(start, PropertyValue::I64(alice as i64)),
        )
        .await
        .expect("repeat executes");

    assert_eq!(
        scalars(result),
        vec![ExecutionScalar::NodeId(bob), ExecutionScalar::NodeId(carol)]
    );
}

#[tokio::test]
async fn repeat_stop_variants_bound_iterations() {
    let db = test_support::open_db("control-repeat-stops").await;
    let alice = test_support::add_user(&db, "alice").await;
    let bob = test_support::add_user(&db, "bob").await;
    let carol = test_support::add_user(&db, "carol").await;
    test_support::add_edge(&db, alice, bob, "KNOWS").await;
    test_support::add_edge(&db, bob, carol, "KNOWS").await;
    let start = test_support::name("start");

    for (index, stop, expected) in [
        (
            0,
            ir::RepeatStopPlan::Times {
                count: NonZeroUsize::new(1).expect("positive count"),
            },
            vec![ExecutionScalar::NodeId(bob)],
        ),
        (
            1,
            ir::RepeatStopPlan::Until {
                predicate: name_eq("bob"),
            },
            vec![ExecutionScalar::NodeId(bob)],
        ),
        (
            2,
            ir::RepeatStopPlan::TimesOrUntil {
                count: NonZeroUsize::new(2).expect("positive count"),
                predicate: name_eq("carol"),
            },
            vec![ExecutionScalar::NodeId(bob), ExecutionScalar::NodeId(carol)],
        ),
    ] {
        let access = exec::ExecStepId::new(1).expect("positive step id");
        let repeat = exec::ExecStepId::new(2).expect("positive step id");
        let plan = test_support::executable(
            ir::PlanKind::Read,
            vec![
                test_support::step(1, Vec::new(), access_param_op(start.clone())),
                test_support::step(
                    2,
                    vec![access],
                    exec::ExecOp::Repeat {
                        plan: exec::ExecRepeatPlan {
                            body: Box::new(source_context_expand_nodes_subplan("KNOWS")),
                            stop,
                            emit: ir::RepeatEmitPlan::After,
                            max_depth: NonZeroUsize::new(3).expect("positive depth"),
                            frontier: exec::ExecRepeatFrontier::Walks,
                        },
                    },
                ),
                test_support::step(
                    3,
                    vec![repeat],
                    exec::ExecOp::Project {
                        projection: ir::ProjectionPlan::Id,
                    },
                ),
            ],
            3,
        );

        let result = db
            .execute(
                &plan,
                context::ParamBindings::default()
                    .with_value(start.clone(), PropertyValue::I64(alice as i64)),
            )
            .await
            .unwrap_or_else(|err| panic!("repeat stop case {index} executes: {err}"));

        assert_eq!(scalars(result), expected, "repeat stop case {index}");
    }
}

#[tokio::test]
async fn repeat_emit_variants_preserve_before_after_and_filtered_contracts() {
    let db = test_support::open_db("control-repeat-emits").await;
    let alice = test_support::add_user(&db, "alice").await;
    let bob = test_support::add_user(&db, "bob").await;
    test_support::add_edge(&db, alice, bob, "KNOWS").await;
    let start = test_support::name("start");

    for (index, emit, expected) in [
        (
            0,
            ir::RepeatEmitPlan::Before,
            vec![ExecutionScalar::NodeId(alice)],
        ),
        (
            1,
            ir::RepeatEmitPlan::All,
            vec![ExecutionScalar::NodeId(alice), ExecutionScalar::NodeId(bob)],
        ),
        (
            2,
            ir::RepeatEmitPlan::AfterIf {
                predicate: name_eq("bob"),
            },
            vec![ExecutionScalar::NodeId(bob)],
        ),
        (
            3,
            ir::RepeatEmitPlan::None,
            vec![ExecutionScalar::NodeId(bob)],
        ),
    ] {
        let access = exec::ExecStepId::new(1).expect("positive step id");
        let repeat = exec::ExecStepId::new(2).expect("positive step id");
        let plan = test_support::executable(
            ir::PlanKind::Read,
            vec![
                test_support::step(1, Vec::new(), access_param_op(start.clone())),
                test_support::step(
                    2,
                    vec![access],
                    exec::ExecOp::Repeat {
                        plan: exec::ExecRepeatPlan {
                            body: Box::new(source_context_expand_nodes_subplan("KNOWS")),
                            stop: ir::RepeatStopPlan::MaxDepthOnly,
                            emit,
                            max_depth: NonZeroUsize::new(1).expect("positive depth"),
                            frontier: exec::ExecRepeatFrontier::Walks,
                        },
                    },
                ),
                test_support::step(
                    3,
                    vec![repeat],
                    exec::ExecOp::Project {
                        projection: ir::ProjectionPlan::Id,
                    },
                ),
            ],
            3,
        );

        let result = db
            .execute(
                &plan,
                context::ParamBindings::default()
                    .with_value(start.clone(), PropertyValue::I64(alice as i64)),
            )
            .await
            .unwrap_or_else(|err| panic!("repeat emit case {index} executes: {err}"));

        assert_eq!(scalars(result), expected, "repeat emit case {index}");
    }
}

/// Runs `access(start) -> repeat(KNOWS) [-> dedup()]` with `frontier` and
/// returns its rows.
async fn repeat_rows(
    db: &crate::HelixDB,
    start: u64,
    stop: ir::RepeatStopPlan,
    emit: ir::RepeatEmitPlan,
    frontier: exec::ExecRepeatFrontier,
    dedup: bool,
) -> Vec<ExecutionRow> {
    let access = exec::ExecStepId::new(1).expect("positive step id");
    let repeat = exec::ExecStepId::new(2).expect("positive step id");
    let mut steps = vec![
        test_support::step(1, Vec::new(), access_param_op(test_support::name("start"))),
        test_support::step(
            2,
            vec![access],
            exec::ExecOp::Repeat {
                plan: exec::ExecRepeatPlan {
                    body: Box::new(source_context_expand_nodes_subplan("KNOWS")),
                    stop,
                    emit,
                    max_depth: NonZeroUsize::new(5).expect("positive depth"),
                    frontier,
                },
            },
        ),
    ];
    if dedup {
        steps.push(test_support::step(3, vec![repeat], exec::ExecOp::Distinct));
    }
    let root = steps.len();
    let result = db
        .execute(
            &test_support::executable(ir::PlanKind::Read, steps, root),
            context::ParamBindings::default().with_value(
                test_support::name("start"),
                PropertyValue::I64(start as i64),
            ),
        )
        .await
        .expect("repeat executes");
    let Some(ExecutionValue::Stream(rows)) = result.last else {
        panic!("repeat returns rows");
    };
    rows
}

/// The row reaching `nodes` in order from `nodes[0]`, with that path.
fn walk(nodes: &[u64]) -> ExecutionRow {
    let (first, rest) = nodes.split_first().expect("a walk has a start");
    rest.iter().fold(
        ExecutionRow::current(ElementRef::Node(*first)),
        |mut row, node| {
            row.set_current(ElementRef::Node(*node));
            row
        },
    )
}

/// With emit none the result is the last level, so a first-per-element
/// frontier keeps one row per element of each level: the first walk to it,
/// path included, which is the row dedup() keeps from all the walks.
#[tokio::test]
async fn first_per_element_repeat_keeps_the_first_walk_to_each_element_per_level() {
    let db = test_support::open_db("control-repeat-first-per-level").await;
    let a = test_support::add_user(&db, "a").await;
    let b = test_support::add_user(&db, "b").await;
    let c = test_support::add_user(&db, "c").await;
    let d = test_support::add_user(&db, "d").await;
    for (from, to) in [(a, b), (a, c), (b, d), (c, d)] {
        test_support::add_edge(&db, from, to, "KNOWS").await;
    }
    let times = ir::RepeatStopPlan::Times {
        count: NonZeroUsize::new(2).expect("positive count"),
    };
    let rows = |frontier, dedup| {
        repeat_rows(
            &db,
            a,
            times.clone(),
            ir::RepeatEmitPlan::None,
            frontier,
            dedup,
        )
    };

    assert_eq!(
        rows(exec::ExecRepeatFrontier::Walks, false).await,
        vec![walk(&[a, b, d]), walk(&[a, c, d])]
    );
    for (frontier, dedup) in [
        (exec::ExecRepeatFrontier::Walks, true),
        (exec::ExecRepeatFrontier::FirstPerElement, false),
        (exec::ExecRepeatFrontier::FirstPerElement, true),
    ] {
        assert_eq!(
            rows(frontier, dedup).await,
            vec![walk(&[a, b, d])],
            "{frontier:?}, dedup {dedup}"
        );
    }
}

/// With any other emit the result is every level, so a first-per-element
/// frontier keeps one row per element over all body outputs. The input is
/// not one of them: an input element reached again is still emitted, with
/// the path that reached it, and the levels then run out before max_depth.
#[tokio::test]
async fn first_per_element_repeat_visits_elements_once_but_reemits_its_input() {
    let db = test_support::open_db("control-repeat-first-visited").await;
    let a = test_support::add_user(&db, "a").await;
    let b = test_support::add_user(&db, "b").await;
    test_support::add_edge(&db, a, b, "KNOWS").await;
    test_support::add_edge(&db, b, a, "KNOWS").await;
    let rows = |frontier, dedup| {
        repeat_rows(
            &db,
            a,
            ir::RepeatStopPlan::MaxDepthOnly,
            ir::RepeatEmitPlan::After,
            frontier,
            dedup,
        )
    };

    assert_eq!(
        rows(exec::ExecRepeatFrontier::Walks, false).await,
        vec![
            walk(&[a, b]),
            walk(&[a, b, a]),
            walk(&[a, b, a, b]),
            walk(&[a, b, a, b, a]),
            walk(&[a, b, a, b, a, b]),
        ]
    );
    for (frontier, dedup) in [
        (exec::ExecRepeatFrontier::Walks, true),
        (exec::ExecRepeatFrontier::FirstPerElement, false),
        (exec::ExecRepeatFrontier::FirstPerElement, true),
    ] {
        assert_eq!(
            rows(frontier, dedup).await,
            vec![walk(&[a, b]), walk(&[a, b, a])],
            "{frontier:?}, dedup {dedup}"
        );
    }
}
