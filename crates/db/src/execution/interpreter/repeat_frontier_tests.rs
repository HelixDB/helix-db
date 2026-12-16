//! Oracle for repeat frontiers that keep the first row of each element.
//!
//! A repeat read only by dedup() or exists() may keep just the first body
//! row of each element ([`exec::ExecRepeatFrontier::FirstPerElement`]). On
//! graphs whose walks blow up, cycle, re-reach their source, dead-end or
//! start from repeated inputs, every emit and stop must give that consumer
//! exactly the rows of the one-row-per-walk repeat, paths included, eagerly
//! and pulled. The kept frontier expands each element at most once per level
//! with emit none, and once overall with any other emit.
use std::collections::BTreeSet;
use std::num::NonZeroUsize;

use super::*;

/// One `KNOWS` graph: a `User` per name, edges and the repeat input by node
/// index.
struct Graph {
    name: &'static str,
    names: Vec<&'static str>,
    edges: Vec<(usize, usize)>,
    input: Vec<usize>,
}

/// Opens a database holding `graph` and returns its node IDs by index.
async fn open(graph: &Graph) -> (HelixDB, Vec<u64>) {
    let db = test_support::open_db(&format!("repeat-frontier-{}", graph.name)).await;
    let mut nodes = Vec::with_capacity(graph.names.len());
    for name in &graph.names {
        nodes.push(test_support::add_user(&db, name).await);
    }
    for (from, to) in &graph.edges {
        test_support::add_edge(&db, nodes[*from], nodes[*to], "KNOWS").await;
    }
    (db, nodes)
}

/// Edges of `layers` layers of `width` nodes: node `j` of a layer links to
/// nodes `j..j + degree(j)` (mod `width`) of the next layer.
fn lattice(width: usize, layers: usize, degree: fn(usize) -> usize) -> Vec<(usize, usize)> {
    (0..layers - 1)
        .flat_map(|layer| {
            (0..width).flat_map(move |j| {
                (0..degree(j))
                    .map(move |step| (layer * width + j, (layer + 1) * width + (j + step) % width))
            })
        })
        .collect()
}

/// Six layers of six nodes, two or three edges each, read from two sources
/// whose walks overlap.
fn diamond_lattice() -> Graph {
    let names = (0..36)
        .map(|index| match index {
            15 | 24 => "match",
            7 | 23 => "blocked",
            _ => "other",
        })
        .collect();
    Graph {
        name: "diamond-lattice",
        names,
        edges: lattice(6, 6, |j| if j % 2 == 0 { 3 } else { 2 }),
        input: vec![0, 3],
    }
}

/// A cycle of seven nodes with chords `i -> i + 3`, except node 4, which
/// links to itself instead: every node has two out edges.
fn cycle() -> Graph {
    let n = 7;
    Graph {
        name: "cycle",
        names: (0..n)
            .map(|index| match index {
                5 => "match",
                2 => "blocked",
                _ => "other",
            })
            .collect(),
        edges: (0..n)
            .flat_map(|i| [(i, (i + 1) % n), (i, if i == 4 { 4 } else { (i + 3) % n })])
            .collect(),
        input: vec![0],
    }
}

/// The source is reached again at level 3 (`s -> a -> b -> s`), so emits
/// after the input must still emit it there.
fn reentry() -> Graph {
    Graph {
        name: "reentry",
        names: vec!["other", "other", "match", "blocked"],
        edges: vec![(0, 1), (0, 3), (1, 2), (2, 0)],
        input: vec![0],
    }
}

/// The source has no out edges; only an edge into it.
fn dead_end() -> Graph {
    Graph {
        name: "dead-end",
        names: vec!["other", "other"],
        edges: vec![(1, 0)],
        input: vec![0],
    }
}

/// A diamond back to its top, read from its top twice and a middle node.
fn repeated_input() -> Graph {
    Graph {
        name: "repeated-input",
        names: vec!["other", "blocked", "other", "match"],
        edges: vec![(0, 1), (0, 2), (1, 3), (2, 3), (3, 0)],
        input: vec![0, 0, 1],
    }
}

fn linear(ops: Vec<exec::ExecOp>) -> exec::ExecutablePlan {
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

fn child(ops: Vec<exec::ExecOp>) -> exec::ExecutableSubplan {
    let plan = linear(ops);
    test_support::subplan(plan.steps().to_vec(), plan.root().get())
}

fn source() -> exec::ExecOp {
    exec::ExecOp::Access {
        plan: Box::new(exec::ExecAccessPlan::Node(
            exec::ExecNodeAccessPlan::FromParam {
                param: test_support::name("ids"),
            },
        )),
    }
}

fn context_source() -> exec::ExecOp {
    exec::ExecOp::Variable {
        op: exec::ExecVariableOp::SourceInject {
            variable: test_support::name(exec::ExecRepeatPlan::CONTEXT_VARIABLE),
        },
    }
}

fn expand() -> exec::ExecOp {
    exec::ExecOp::Expand {
        plan: ir::ExpandPlan {
            direction: ir::ExpandDirection::Out,
            label: ir::ExpandLabelPlan::Label(test_support::name("KNOWS")),
            output: ir::ExpandOutput::Nodes,
        },
    }
}

fn not_blocked() -> exec::ExecOp {
    exec::ExecOp::Filter {
        predicate: ir::PredicatePlan::new(Predicate::neq("name", "blocked")).unwrap(),
    }
}

fn name_is(value: &str) -> ir::PredicatePlan {
    ir::PredicatePlan::new(Predicate::eq("name", value)).unwrap()
}

fn repeat(
    body: &exec::ExecutableSubplan,
    emit: &ir::RepeatEmitPlan,
    stop: &ir::RepeatStopPlan,
    max_depth: usize,
    frontier: exec::ExecRepeatFrontier,
) -> exec::ExecOp {
    exec::ExecOp::Repeat {
        plan: exec::ExecRepeatPlan {
            body: Box::new(body.clone()),
            stop: stop.clone(),
            emit: emit.clone(),
            max_depth: NonZeroUsize::new(max_depth).unwrap(),
            frontier,
        },
    }
}

/// Runs `plan` under `program` from `input` and returns its root value and
/// the parents its expansions expanded.
async fn run(
    db: &HelixDB,
    plan: &exec::ExecutablePlan,
    program: &exec::ExecProgram,
    input: &[u64],
) -> (ExecutionValue, usize) {
    try_run(
        db,
        plan,
        program,
        input,
        row_mode::RowModeMaxRowsSetting::Disabled,
    )
    .await
    .unwrap()
}

/// [`run`] under the row-mode cap `cap`, returning its error.
async fn try_run(
    db: &HelixDB,
    plan: &exec::ExecutablePlan,
    program: &exec::ExecProgram,
    input: &[u64],
    cap: row_mode::RowModeMaxRowsSetting,
) -> Result<(ExecutionValue, usize)> {
    let mut ctx = ExecutionContext::new(
        db,
        context::ParamBindings::default().with_value(
            test_support::name("ids"),
            helix_ast::value::PropertyValue::I64Array(input.iter().map(|id| *id as i64).collect()),
        ),
    );
    ctx.row_mode_max_rows = cap;
    ctx.execute_steps(plan.steps(), plan.execution_order(), plan.root(), program)
        .await?;
    let value = ctx
        .finish(plan.root(), &exec::ExecutableReturns::None)?
        .last
        .expect("root result");
    // Every repeat was dropped with its region, freeing the stream.
    assert!(!ctx
        .streaming_repeat
        .load(std::sync::atomic::Ordering::Relaxed));
    Ok((value, ctx.pull_work.snapshot().expansion_parents))
}

/// The elements of a row stream, as a set.
fn elements(value: ExecutionValue) -> BTreeSet<ElementRef> {
    let ExecutionValue::Stream(rows) = value else {
        panic!("expected a row stream");
    };
    rows.into_iter()
        .map(|row| row.current.expect("node row"))
        .collect()
}

/// For every body, emit, stop and dedup()/exists() consumer, the
/// first-per-element repeat gives the consumer the walks repeat's value,
/// eagerly and under the derived pull program.
async fn first_per_element_matches_walks(graph: Graph) {
    let (db, nodes) = open(&graph).await;
    let input = graph
        .input
        .iter()
        .map(|index| nodes[*index])
        .collect::<Vec<_>>();
    let bodies = [
        child(vec![context_source(), expand()]),
        child(vec![context_source(), expand(), not_blocked()]),
        child(vec![context_source(), expand(), not_blocked(), expand()]),
    ];
    for body in &bodies {
        assert_eq!(
            exec::RepeatBodyShape::of(body),
            exec::RepeatBodyShape::PerElement
        );
    }
    let emits = [
        ir::RepeatEmitPlan::None,
        ir::RepeatEmitPlan::Before,
        ir::RepeatEmitPlan::After,
        ir::RepeatEmitPlan::AfterIf {
            predicate: name_is("match"),
        },
        ir::RepeatEmitPlan::All,
    ];
    let times = |count| NonZeroUsize::new(count).unwrap();
    let stops = [
        (ir::RepeatStopPlan::Times { count: times(1) }, 4),
        (ir::RepeatStopPlan::Times { count: times(2) }, 4),
        (ir::RepeatStopPlan::Times { count: times(3) }, 4),
        (ir::RepeatStopPlan::Times { count: times(4) }, 4),
        (
            ir::RepeatStopPlan::Until {
                predicate: name_is("match"),
            },
            5,
        ),
        (
            ir::RepeatStopPlan::Until {
                predicate: name_is("absent"),
            },
            3,
        ),
        (
            ir::RepeatStopPlan::TimesOrUntil {
                count: times(3),
                predicate: name_is("match"),
            },
            4,
        ),
        (ir::RepeatStopPlan::MaxDepthOnly, 3),
    ];
    let exists = || exec::ExecOp::Project {
        projection: ir::ProjectionPlan::Exists,
    };
    let consumers = [
        vec![exec::ExecOp::Distinct],
        vec![
            exec::ExecOp::Distinct,
            exec::ExecOp::Limit {
                count: ir::StreamBoundPlan::Literal(2),
            },
        ],
        vec![exec::ExecOp::Distinct, exists()],
        vec![exists()],
        vec![not_blocked(), exec::ExecOp::Distinct],
        vec![expand(), exec::ExecOp::Distinct],
    ];
    let eager = exec::ExecProgram::default();
    for (index, body) in bodies.iter().enumerate() {
        for emit in &emits {
            for (stop, max_depth) in &stops {
                for consumer in &consumers {
                    let plan = |frontier| {
                        let mut ops =
                            vec![source(), repeat(body, emit, stop, *max_depth, frontier)];
                        ops.extend(consumer.iter().cloned());
                        linear(ops)
                    };
                    let walks = plan(exec::ExecRepeatFrontier::Walks);
                    let first = plan(exec::ExecRepeatFrontier::FirstPerElement);
                    let (expected, _) = run(&db, &walks, &eager, &input).await;
                    for (program, kind) in [(&eager, "eager"), (first.execution_program(), "pull")]
                    {
                        let (value, _) = run(&db, &first, program, &input).await;
                        assert_eq!(
                            value, expected,
                            "{} {kind}: body {index}, {emit:?}, {stop:?}, {consumer:?}",
                            graph.name
                        );
                    }
                }
            }
        }
    }
    db.close().await.unwrap();
}

#[tokio::test]
async fn first_per_element_matches_walks_on_a_diamond_lattice() {
    first_per_element_matches_walks(diamond_lattice()).await;
}

#[tokio::test]
async fn first_per_element_matches_walks_on_a_cycle_with_a_self_loop() {
    first_per_element_matches_walks(cycle()).await;
}

#[tokio::test]
async fn first_per_element_matches_walks_when_the_source_is_reached_again() {
    first_per_element_matches_walks(reentry()).await;
}

#[tokio::test]
async fn first_per_element_matches_walks_from_a_dead_end() {
    first_per_element_matches_walks(dead_end()).await;
}

#[tokio::test]
async fn first_per_element_matches_walks_from_repeated_inputs() {
    first_per_element_matches_walks(repeated_input()).await;
}

/// On a lattice where node `j` links to `j`, `j + 1` and `j + 2` of the
/// next layer, level `k` holds `3^k` walks but at most six nodes: keeping one
/// row per node and level expands 1 + 3 + 5 + 6 + ... parents, not
/// 1 + 3 + 9 + 27 + ....
/// `other_n()` from an edge leaves by the endpoint the row's path did not
/// arrive from, so two rows on one edge are interchangeable only when they
/// arrived from the same node. On a triangle `a-b`, `b-c`, `a-c`, the level
/// `both_e().repeat(other_n().both_e()).times(1)` holds `b-c` twice, once
/// arrived from `b` and once from `c`: keeping one by edge alone would lose
/// `b` from `other_n().dedup()`. Every emit and stop over that edge frontier
/// must give the walks repeat's value, eagerly and pulled. The typed query
/// builder repeats only over nodes, so such a frontier is built here as a
/// plan.
#[tokio::test]
async fn edge_frontiers_keep_one_row_per_arrival_node() {
    let graph = Graph {
        name: "edge-frontier-triangle",
        names: vec!["other", "match", "other"],
        edges: vec![(0, 1), (1, 2), (0, 2)],
        input: vec![0],
    };
    let (db, nodes) = open(&graph).await;
    let input = [nodes[0]];
    let both = |output| exec::ExecOp::Expand {
        plan: ir::ExpandPlan {
            direction: ir::ExpandDirection::Both,
            label: ir::ExpandLabelPlan::Label(test_support::name("KNOWS")),
            output,
        },
    };
    let other_n = exec::ExecOp::Expand {
        plan: ir::ExpandPlan {
            direction: ir::ExpandDirection::Both,
            label: ir::ExpandLabelPlan::Any,
            output: ir::ExpandOutput::Nodes,
        },
    };
    let body = child(vec![
        context_source(),
        other_n.clone(),
        both(ir::ExpandOutput::Edges),
    ]);
    assert_eq!(
        exec::RepeatBodyShape::of(&body),
        exec::RepeatBodyShape::PerElement
    );
    let emits = [
        ir::RepeatEmitPlan::None,
        ir::RepeatEmitPlan::Before,
        ir::RepeatEmitPlan::After,
        ir::RepeatEmitPlan::All,
    ];
    let times = |count| NonZeroUsize::new(count).unwrap();
    let stops = [
        (ir::RepeatStopPlan::Times { count: times(1) }, 4),
        (ir::RepeatStopPlan::Times { count: times(2) }, 4),
        (ir::RepeatStopPlan::Times { count: times(3) }, 4),
        (ir::RepeatStopPlan::MaxDepthOnly, 3),
    ];
    let consumers = [
        vec![other_n.clone(), exec::ExecOp::Distinct],
        vec![exec::ExecOp::Distinct],
        vec![
            other_n.clone(),
            exec::ExecOp::Project {
                projection: ir::ProjectionPlan::Exists,
            },
        ],
    ];
    let eager = exec::ExecProgram::default();
    for emit in &emits {
        for (stop, max_depth) in &stops {
            for consumer in &consumers {
                let plan = |frontier| {
                    let mut ops = vec![
                        source(),
                        both(ir::ExpandOutput::Edges),
                        repeat(&body, emit, stop, *max_depth, frontier),
                    ];
                    ops.extend(consumer.iter().cloned());
                    linear(ops)
                };
                let walks = plan(exec::ExecRepeatFrontier::Walks);
                let first = plan(exec::ExecRepeatFrontier::FirstPerElement);
                let (expected, _) = run(&db, &walks, &eager, &input).await;
                for (program, kind) in [(&eager, "eager"), (first.execution_program(), "pull")] {
                    let (value, _) = run(&db, &first, program, &input).await;
                    assert_eq!(value, expected, "{kind}: {emit:?}, {stop:?}, {consumer:?}");
                }
            }
        }
    }
    // The case above, spelled out: `b` comes back only through `b-c`
    // arrived from `c`.
    let plan = linear(vec![
        source(),
        both(ir::ExpandOutput::Edges),
        repeat(
            &body,
            &ir::RepeatEmitPlan::None,
            &ir::RepeatStopPlan::Times { count: times(1) },
            4,
            exec::ExecRepeatFrontier::FirstPerElement,
        ),
        other_n,
        exec::ExecOp::Distinct,
    ]);
    let (value, _) = run(&db, &plan, &eager, &input).await;
    assert_eq!(
        elements(value),
        nodes.iter().copied().map(ElementRef::Node).collect()
    );
    db.close().await.unwrap();
}

#[tokio::test]
async fn first_per_element_expands_each_lattice_node_once_per_level() {
    const WIDTH: usize = 6;
    const LAYERS: usize = 9;
    let graph = Graph {
        name: "lattice-work",
        names: vec!["other"; WIDTH * LAYERS],
        edges: lattice(WIDTH, LAYERS, |_| 3),
        input: vec![0],
    };
    let (db, nodes) = open(&graph).await;
    let input = [nodes[0]];
    let body = child(vec![context_source(), expand()]);
    let stop = ir::RepeatStopPlan::Times {
        count: NonZeroUsize::new(LAYERS - 1).unwrap(),
    };
    let plan = |frontier| {
        linear(vec![
            source(),
            repeat(
                &body,
                &ir::RepeatEmitPlan::None,
                &stop,
                LAYERS - 1,
                frontier,
            ),
            exec::ExecOp::Distinct,
        ])
    };
    let walks = plan(exec::ExecRepeatFrontier::Walks);
    let first = plan(exec::ExecRepeatFrontier::FirstPerElement);
    let eager = exec::ExecProgram::default();
    let (expected, walk_parents) = run(&db, &walks, &eager, &input).await;
    // Every node of the last layer ends some walk.
    assert_eq!(
        elements(expected.clone()),
        nodes[WIDTH * (LAYERS - 1)..]
            .iter()
            .map(|id| ElementRef::Node(*id))
            .collect::<BTreeSet<_>>()
    );
    // Levels 0 to 7 are expanded, one row per walk.
    assert_eq!(
        walk_parents,
        (0..LAYERS as u32 - 1)
            .map(|level| 3usize.pow(level))
            .sum::<usize>()
    );
    for program in [&eager, first.execution_program()] {
        let (value, parents) = run(&db, &first, program, &input).await;
        assert_eq!(value, expected);
        // Levels 0 to 7 hold 1, 3, 5 and then all 6 nodes of their layer.
        assert_eq!(parents, 1 + 3 + 5 + WIDTH * (LAYERS - 4));
        assert!(parents <= WIDTH * (LAYERS - 1));
        assert!(walk_parents > 10 * parents, "{walk_parents} vs {parents}");
    }
    db.close().await.unwrap();
}

/// On a cycle, a repeat that emits every level keeps each node in one body
/// output only, so its levels run out long before a depth of 50; one that
/// emits only the last level keeps each node once per level, which is the
/// set of nodes some walk of that length ends on.
#[tokio::test]
async fn first_per_element_bounds_cycle_expansions() {
    let graph = Graph {
        name: "cycle-work",
        ..cycle()
    };
    let (db, nodes) = open(&graph).await;
    let input = [nodes[0]];
    let body = child(vec![context_source(), expand()]);
    let eager = exec::ExecProgram::default();

    let visited = linear(vec![
        source(),
        repeat(
            &body,
            &ir::RepeatEmitPlan::All,
            &ir::RepeatStopPlan::Until {
                predicate: name_is("absent"),
            },
            50,
            exec::ExecRepeatFrontier::FirstPerElement,
        ),
        exec::ExecOp::Distinct,
    ]);
    for program in [&eager, visited.execution_program()] {
        let (value, parents) = run(&db, &visited, program, &input).await;
        assert_eq!(
            elements(value),
            nodes
                .iter()
                .map(|id| ElementRef::Node(*id))
                .collect::<BTreeSet<_>>()
        );
        // The input, then each node once when a level first reaches it (the
        // input node too, through 6 -> 0): every nonempty level expands at
        // least one parent, so at most eight levels ran.
        assert_eq!(parents, nodes.len() + 1);
    }

    let next_level = |level: &BTreeSet<usize>| {
        level
            .iter()
            .flat_map(|from| {
                graph
                    .edges
                    .iter()
                    .filter(move |(edge_from, _)| edge_from == from)
                    .map(|(_, to)| *to)
            })
            .collect::<BTreeSet<_>>()
    };
    for count in [10, 50] {
        let levels =
            std::iter::successors(Some(BTreeSet::from([0])), |level| Some(next_level(level)))
                .take(count + 1)
                .collect::<Vec<_>>();
        let plan = |frontier| {
            linear(vec![
                source(),
                repeat(
                    &body,
                    &ir::RepeatEmitPlan::None,
                    &ir::RepeatStopPlan::Times {
                        count: NonZeroUsize::new(count).unwrap(),
                    },
                    count,
                    frontier,
                ),
                exec::ExecOp::Distinct,
            ])
        };
        let first = plan(exec::ExecRepeatFrontier::FirstPerElement);
        for program in [&eager, first.execution_program()] {
            let (value, parents) = run(&db, &first, program, &input).await;
            assert_eq!(
                elements(value.clone()),
                levels[count]
                    .iter()
                    .map(|index| ElementRef::Node(nodes[*index]))
                    .collect::<BTreeSet<_>>()
            );
            assert_eq!(
                parents,
                levels[..count].iter().map(BTreeSet::len).sum::<usize>()
            );
            assert!(parents <= count * nodes.len());
            // 2^10 walks are still cheap enough to compare against.
            if count == 10 {
                let (expected, walk_parents) =
                    run(&db, &plan(exec::ExecRepeatFrontier::Walks), &eager, &input).await;
                assert_eq!(value, expected);
                assert_eq!(walk_parents, (1usize << count) - 1);
            }
        }
    }
    db.close().await.unwrap();
}

fn limit(count: usize) -> exec::ExecOp {
    exec::ExecOp::Limit {
        count: ir::StreamBoundPlan::Literal(count),
    }
}

fn reserved(op: ir::ReservedOp) -> exec::ExecOp {
    exec::ExecOp::Reserved { op }
}

/// A pulled repeat streams its levels, runs row-wise bodies over batches of
/// parents and chains the levels of an emit-none `times` repeat depth first.
/// For every body shape, emit, stop and consumer window it must still give
/// the consumer exactly the rows of the eager, level-by-level repeat.
async fn pulled_repeat_matches_eager(graph: Graph) {
    let (db, nodes) = open(&graph).await;
    let input = graph
        .input
        .iter()
        .map(|index| nodes[*index])
        .collect::<Vec<_>>();
    let bodies = [
        (
            child(vec![context_source(), expand()]),
            exec::RepeatBodyShape::PerElement,
        ),
        (
            child(vec![
                context_source(),
                expand(),
                reserved(ir::ReservedOp::SimplePath),
            ]),
            exec::RepeatBodyShape::RowWise,
        ),
        (
            child(vec![
                context_source(),
                not_blocked(),
                expand(),
                not_blocked(),
            ]),
            exec::RepeatBodyShape::PerElement,
        ),
        (
            child(vec![context_source(), expand(), limit(3)]),
            exec::RepeatBodyShape::Frontier,
        ),
        (
            child(vec![context_source(), expand(), exec::ExecOp::Distinct]),
            exec::RepeatBodyShape::Frontier,
        ),
    ];
    let emits = [
        ir::RepeatEmitPlan::None,
        ir::RepeatEmitPlan::Before,
        ir::RepeatEmitPlan::After,
        ir::RepeatEmitPlan::AfterIf {
            predicate: name_is("match"),
        },
        ir::RepeatEmitPlan::All,
    ];
    let times = |count| NonZeroUsize::new(count).unwrap();
    let stops = [
        (ir::RepeatStopPlan::Times { count: times(1) }, 4),
        (ir::RepeatStopPlan::Times { count: times(3) }, 4),
        (ir::RepeatStopPlan::Times { count: times(6) }, 4),
        (
            ir::RepeatStopPlan::Until {
                predicate: name_is("match"),
            },
            5,
        ),
        (
            ir::RepeatStopPlan::TimesOrUntil {
                count: times(3),
                predicate: name_is("absent"),
            },
            4,
        ),
        (ir::RepeatStopPlan::MaxDepthOnly, 3),
    ];
    let exists = || exec::ExecOp::Project {
        projection: ir::ProjectionPlan::Exists,
    };
    let mut consumers = [1, 2, 3, 5, 8, 1000]
        .into_iter()
        .map(|count| vec![limit(count)])
        .collect::<Vec<_>>();
    consumers.push(vec![exists()]);
    consumers.push(vec![exec::ExecOp::Distinct, limit(2)]);
    consumers.push(vec![not_blocked(), limit(4)]);
    let eager = exec::ExecProgram::default();
    for (index, (body, shape)) in bodies.iter().enumerate() {
        assert_eq!(exec::RepeatBodyShape::of(body), *shape, "body {index}");
        // The planner keeps the first row per element only for a
        // per-element body; both frontiers must then pull as they run.
        let frontiers: &[exec::ExecRepeatFrontier] = match shape {
            exec::RepeatBodyShape::PerElement => &[
                exec::ExecRepeatFrontier::Walks,
                exec::ExecRepeatFrontier::FirstPerElement,
            ],
            exec::RepeatBodyShape::RowWise | exec::RepeatBodyShape::Frontier => {
                &[exec::ExecRepeatFrontier::Walks]
            }
        };
        for frontier in frontiers {
            for emit in &emits {
                for (stop, max_depth) in &stops {
                    for consumer in &consumers {
                        let mut ops =
                            vec![source(), repeat(body, emit, stop, *max_depth, *frontier)];
                        ops.extend(consumer.iter().cloned());
                        let plan = linear(ops);
                        assert!(
                            plan.execution_program().regions().next().is_some(),
                            "{consumer:?} pulls the repeat"
                        );
                        let (expected, _) = run(&db, &plan, &eager, &input).await;
                        let (value, _) = run(&db, &plan, plan.execution_program(), &input).await;
                        assert_eq!(
                            value, expected,
                            "{}: body {index}, {frontier:?}, {emit:?}, {stop:?}, {consumer:?}",
                            graph.name
                        );
                    }
                }
            }
        }
    }
    db.close().await.unwrap();
}

#[tokio::test]
async fn pulled_repeat_matches_eager_on_a_diamond_lattice() {
    pulled_repeat_matches_eager(Graph {
        name: "pull-diamond-lattice",
        ..diamond_lattice()
    })
    .await;
}

#[tokio::test]
async fn pulled_repeat_matches_eager_on_a_cycle_with_a_self_loop() {
    pulled_repeat_matches_eager(Graph {
        name: "pull-cycle",
        ..cycle()
    })
    .await;
}

#[tokio::test]
async fn pulled_repeat_matches_eager_when_the_source_is_reached_again() {
    pulled_repeat_matches_eager(Graph {
        name: "pull-reentry",
        ..reentry()
    })
    .await;
}

#[tokio::test]
async fn pulled_repeat_matches_eager_from_a_dead_end() {
    pulled_repeat_matches_eager(Graph {
        name: "pull-dead-end",
        ..dead_end()
    })
    .await;
}

#[tokio::test]
async fn pulled_repeat_matches_eager_from_repeated_inputs() {
    pulled_repeat_matches_eager(Graph {
        name: "pull-repeated-input",
        ..repeated_input()
    })
    .await;
}

/// A `times(k)` repeat that emits only its last level, read by `limit(1)` or
/// `exists()`, chains its levels depth first, whether it keeps every walk or
/// the first row per element: each level expands one parent, so the work is
/// `k` parents instead of every walk, or every element, of the first `k - 1`
/// levels.
#[tokio::test]
async fn depth_first_repeat_stops_after_one_parent_per_level() {
    const WIDTH: usize = 6;
    const LAYERS: usize = 9;
    let graph = Graph {
        name: "depth-first-work",
        names: vec!["other"; WIDTH * LAYERS],
        edges: lattice(WIDTH, LAYERS, |_| 3),
        input: vec![0],
    };
    let (db, nodes) = open(&graph).await;
    let input = [nodes[0]];
    let hops = LAYERS - 1;
    let exists = exec::ExecOp::Project {
        projection: ir::ProjectionPlan::Exists,
    };
    let stops = [
        ir::RepeatStopPlan::Times {
            count: NonZeroUsize::new(hops).unwrap(),
        },
        ir::RepeatStopPlan::MaxDepthOnly,
    ];
    let eager = exec::ExecProgram::default();
    for stop in &stops {
        for (body, shape) in [
            (
                child(vec![context_source(), expand()]),
                exec::RepeatBodyShape::PerElement,
            ),
            (
                child(vec![
                    context_source(),
                    expand(),
                    reserved(ir::ReservedOp::SimplePath),
                ]),
                exec::RepeatBodyShape::RowWise,
            ),
        ] {
            assert_eq!(exec::RepeatBodyShape::of(&body), shape);
            // A dedup() or exists() reader keeps the first row per element
            // of a per-element body; it chains depth first too.
            let frontiers: &[exec::ExecRepeatFrontier] = match shape {
                exec::RepeatBodyShape::PerElement => &[
                    exec::ExecRepeatFrontier::Walks,
                    exec::ExecRepeatFrontier::FirstPerElement,
                ],
                exec::RepeatBodyShape::RowWise | exec::RepeatBodyShape::Frontier => {
                    &[exec::ExecRepeatFrontier::Walks]
                }
            };
            for frontier in frontiers {
                for consumer in [limit(1), exists.clone()] {
                    let plan = linear(vec![
                        source(),
                        repeat(&body, &ir::RepeatEmitPlan::None, stop, hops, *frontier),
                        consumer.clone(),
                    ]);
                    let (expected, all) = run(&db, &plan, &eager, &input).await;
                    let (value, parents) = run(&db, &plan, plan.execution_program(), &input).await;
                    assert_eq!(value, expected, "{stop:?} {frontier:?} {consumer:?}");
                    assert_eq!(parents, hops, "{stop:?} {frontier:?} {consumer:?}");
                    if *frontier == exec::ExecRepeatFrontier::Walks {
                        assert_eq!(
                            all,
                            (0..hops as u32)
                                .map(|level| 3usize.pow(level))
                                .sum::<usize>()
                        );
                    }
                }
            }
        }
    }
    db.close().await.unwrap();
}

/// A level-by-level repeat streams the rows it emits: `emit after` with a
/// row-wise body pulls its input and the first level in batches, so
/// `limit(2)` over many sources expands one parent; and the last level of a
/// `times` repeat with `until` streams too, so `limit(1)` expands one parent
/// of the last level once the levels before it are whole.
#[tokio::test]
async fn level_by_level_repeat_streams_its_emitted_rows() {
    const WIDTH: usize = 6;
    const LAYERS: usize = 5;
    let graph = Graph {
        name: "level-stream-work",
        names: vec!["other"; WIDTH * LAYERS],
        edges: lattice(WIDTH, LAYERS, |_| 3),
        input: vec![0],
    };
    let (db, nodes) = open(&graph).await;
    let body = child(vec![context_source(), expand()]);
    let eager = exec::ExecProgram::default();

    let sources = nodes[..WIDTH].repeat(50);
    let after = linear(vec![
        source(),
        repeat(
            &body,
            &ir::RepeatEmitPlan::After,
            &ir::RepeatStopPlan::Times {
                count: NonZeroUsize::new(3).unwrap(),
            },
            3,
            exec::ExecRepeatFrontier::Walks,
        ),
        limit(2),
    ]);
    let (expected, _) = run(&db, &after, &eager, &sources).await;
    let (value, parents) = run(&db, &after, after.execution_program(), &sources).await;
    assert_eq!(value, expected);
    assert_eq!(parents, 1);

    let until = linear(vec![
        source(),
        repeat(
            &body,
            &ir::RepeatEmitPlan::None,
            &ir::RepeatStopPlan::TimesOrUntil {
                count: NonZeroUsize::new(3).unwrap(),
                predicate: name_is("absent"),
            },
            3,
            exec::ExecRepeatFrontier::Walks,
        ),
        limit(1),
    ]);
    let input = [nodes[0]];
    let (expected, all) = run(&db, &until, &eager, &input).await;
    let (value, parents) = run(&db, &until, until.execution_program(), &input).await;
    assert_eq!(value, expected);
    // Levels 0 and 1 are whole (1 + 3 parents); the last level stops after
    // its first parent instead of expanding all 9.
    assert_eq!(all, 1 + 3 + 9);
    assert_eq!(parents, 1 + 3 + 1);
    db.close().await.unwrap();
}

/// A repeat chains its levels depth first only up to 64 levels: every level
/// of a chain keeps its batch, and a row at level `i` carries an `i`-element
/// path, so a deeper chain would hold rows and path elements growing with
/// the square of its depth. On two nodes that each link to both, a
/// first-per-element level holds both nodes, so `limit(1)` or `exists()`
/// expands one parent per level of a chain, and `2k - 2` parents over `k`
/// levels run one at a time: the first level reads the one input row, the
/// last stops after its first parent, and each level between runs whole.
#[tokio::test]
async fn repeat_chains_depth_first_up_to_64_levels() {
    let graph = Graph {
        name: "depth-first-bound",
        names: vec!["other"; 2],
        edges: vec![(0, 0), (0, 1), (1, 0), (1, 1)],
        input: vec![0],
    };
    let (db, nodes) = open(&graph).await;
    let input = [nodes[0]];
    let body = child(vec![context_source(), expand()]);
    let exists = exec::ExecOp::Project {
        projection: ir::ProjectionPlan::Exists,
    };
    let eager = exec::ExecProgram::default();
    for (levels, depth_first) in [(63, true), (64, true), (65, false), (1000, false)] {
        let stops = [
            ir::RepeatStopPlan::Times {
                count: NonZeroUsize::new(levels).unwrap(),
            },
            ir::RepeatStopPlan::MaxDepthOnly,
        ];
        for stop in &stops {
            for consumer in [limit(1), exists.clone()] {
                let plan = linear(vec![
                    source(),
                    repeat(
                        &body,
                        &ir::RepeatEmitPlan::None,
                        stop,
                        levels,
                        exec::ExecRepeatFrontier::FirstPerElement,
                    ),
                    consumer.clone(),
                ]);
                let (expected, all) = run(&db, &plan, &eager, &input).await;
                let (value, parents) = run(&db, &plan, plan.execution_program(), &input).await;
                assert_eq!(value, expected, "{levels} {stop:?} {consumer:?}");
                assert_eq!(all, 2 * levels - 1, "{levels} {stop:?} {consumer:?}");
                let expected_parents = if depth_first { levels } else { 2 * levels - 2 };
                assert_eq!(parents, expected_parents, "{levels} {stop:?} {consumer:?}");
            }
        }
    }
    db.close().await.unwrap();
}

/// Pulled repeats compose: a repeat that pulls its input in batches keeps
/// the repeats before it live, so one live repeat of a request at a time
/// streams its input, the last of a chain, as it is pulled first. On two
/// nodes that each link to both, with a first-per-element frontier, under
/// `limit(1)` or `exists()`: the last repeat, chained depth first over `k`
/// levels, expands `k` parents. Each repeat before it runs level by level
/// and drains its input, so the repeats before that one run whole: `2k - 1`
/// parents from the one input row, `2k` from a repeat's two rows. The one
/// just before the last streams its last level to it, so it stops after
/// that level's first parent: `2k - 2` from one row, `2k - 1` from two. A
/// last repeat of more than 64 levels runs level by level and streams its
/// input over its first level, which it reads whole: the repeat before it
/// runs whole, and the last stops after its last level's first parent.
#[tokio::test]
async fn one_repeat_at_a_time_streams_its_input() {
    let graph = Graph {
        name: "chained-depth-first",
        names: vec!["other"; 2],
        edges: vec![(0, 0), (0, 1), (1, 0), (1, 1)],
        input: vec![0],
    };
    let (db, nodes) = open(&graph).await;
    let input = [nodes[0]];
    let body = child(vec![context_source(), expand()]);
    let exists = exec::ExecOp::Project {
        projection: ir::ProjectionPlan::Exists,
    };
    let eager = exec::ExecProgram::default();
    let cases: [(&[usize], usize); 8] = [
        (&[32], 32),
        (&[32, 32], 62 + 32),
        (&[20, 20, 20], 39 + 39 + 20),
        (&[64, 2], 126 + 2),
        (&[2, 64], 2 + 64),
        (&[65, 2], 128 + 2),
        (&[2, 65], 3 + 129),
        // Twenty 64-level repeats: 127, 17 * 128, 127 then 64, where twenty
        // chains would hold 1280 live levels with paths up to 1280
        // elements long.
        (&[64; 20], 127 + 17 * 128 + 127 + 64),
    ];
    for (chain, expected_parents) in cases {
        for consumer in [limit(1), exists.clone()] {
            let plan = linear(
                std::iter::once(source())
                    .chain(chain.iter().map(|&levels| {
                        repeat(
                            &body,
                            &ir::RepeatEmitPlan::None,
                            &ir::RepeatStopPlan::Times {
                                count: NonZeroUsize::new(levels).unwrap(),
                            },
                            levels,
                            exec::ExecRepeatFrontier::FirstPerElement,
                        )
                    }))
                    .chain([consumer.clone()])
                    .collect(),
            );
            let (expected, _) = run(&db, &plan, &eager, &input).await;
            let (value, parents) = run(&db, &plan, plan.execution_program(), &input).await;
            assert_eq!(value, expected, "{chain:?} {consumer:?}");
            assert_eq!(parents, expected_parents, "{chain:?} {consumer:?}");
        }
    }
    db.close().await.unwrap();
}

/// Chained single-level repeats over a ring stream one at a time: each
/// `times(1)` is its own last level, so each would stream its input, and
/// all of them would stay live, each holding a batch whose rows carry the
/// paths of the repeats before it. A `limit` past the ring reads every node
/// once, one hop per repeat on; under `limit(1)` the last repeat
/// streams, the one before it streams its level to it, and every repeat
/// before those runs whole: `(N - 2) * R + 2` parents, where streaming all
/// would expand one parent per repeat.
#[tokio::test]
async fn chained_single_level_repeats_stream_one_at_a_time() {
    const RING: usize = 256;
    // Each draining repeat nests its drain on the stack: a debug test
    // thread's 2 MiB fit about 146 of these repeats when this was written,
    // so 24 leaves room for frames to grow with the toolchain.
    const REPEATS: usize = 24;
    let graph = Graph {
        name: "chained-single-levels",
        names: vec!["other"; RING],
        edges: (0..RING).map(|node| (node, (node + 1) % RING)).collect(),
        input: (0..RING).collect(),
    };
    let (db, nodes) = open(&graph).await;
    let body = child(vec![context_source(), expand()]);
    let eager = exec::ExecProgram::default();
    let chained = |consumer: exec::ExecOp| {
        linear(
            std::iter::once(source())
                .chain((0..REPEATS).map(|_| {
                    repeat(
                        &body,
                        &ir::RepeatEmitPlan::None,
                        &ir::RepeatStopPlan::Times {
                            count: NonZeroUsize::MIN,
                        },
                        1,
                        exec::ExecRepeatFrontier::Walks,
                    )
                }))
                .chain([consumer])
                .collect(),
        )
    };

    let first = chained(limit(1));
    let (expected, _) = run(&db, &first, &eager, &nodes).await;
    let (value, parents) = run(&db, &first, first.execution_program(), &nodes).await;
    assert_eq!(value, expected);
    let ExecutionValue::Stream(rows) = value else {
        panic!("expected a row stream");
    };
    assert_eq!(rows.len(), 1);
    // The first source, then one hop per repeat around the ring.
    assert_eq!(
        rows[0].path.elements(),
        (0..=REPEATS)
            .map(|hop| ElementRef::Node(nodes[hop % RING]))
            .collect::<Vec<_>>()
    );
    assert_eq!(parents, (REPEATS - 2) * RING + 2);

    let all = chained(limit(2 * RING));
    let (expected, eager_parents) = run(&db, &all, &eager, &nodes).await;
    let (value, parents) = run(&db, &all, all.execution_program(), &nodes).await;
    assert_eq!(value, expected);
    // Each node once, `REPEATS` hops on from where it started.
    assert_eq!(
        elements(value),
        (0..RING)
            .map(|node| ElementRef::Node(nodes[(node + REPEATS) % RING]))
            .collect()
    );
    assert_eq!(parents, REPEATS * RING);
    assert_eq!(eager_parents, REPEATS * RING);
    db.close().await.unwrap();
}

/// A repeat deeper than a chain runs level by level, holding one level at a
/// time: one node with a self-loop walked 20000 times, by `times` or only
/// `max_depth`, holds one row per level, where a depth-first chain would
/// hold every level's row and its path, about 2 * 10^8 path elements.
/// Eager execution is not run: like it, each level copies its rows' paths,
/// so a run takes quadratic time, and the chain bound test compares deep
/// levels against it.
#[tokio::test]
async fn deep_repeat_runs_level_by_level_over_a_self_loop() {
    const HOPS: usize = 20_000;
    let graph = Graph {
        name: "deep-self-loop",
        names: vec!["other"],
        edges: vec![(0, 0)],
        input: vec![0],
    };
    let (db, nodes) = open(&graph).await;
    let input = [nodes[0]];
    let body = child(vec![context_source(), expand()]);
    for stop in [
        ir::RepeatStopPlan::Times {
            count: NonZeroUsize::new(HOPS).unwrap(),
        },
        ir::RepeatStopPlan::MaxDepthOnly,
    ] {
        let plan = linear(vec![
            source(),
            repeat(
                &body,
                &ir::RepeatEmitPlan::None,
                &stop,
                HOPS,
                exec::ExecRepeatFrontier::Walks,
            ),
            limit(1),
        ]);
        let (value, parents) = run(&db, &plan, plan.execution_program(), &input).await;
        let ExecutionValue::Stream(rows) = value else {
            panic!("expected a row stream");
        };
        assert_eq!(rows.len(), 1, "{stop:?}");
        assert_eq!(
            rows[0].current,
            Some(ElementRef::Node(nodes[0])),
            "{stop:?}"
        );
        // The source, then one hop per level.
        assert_eq!(
            rows[0].path.elements(),
            vec![ElementRef::Node(nodes[0]); HOPS + 1],
            "{stop:?}"
        );
        assert_eq!(parents, HOPS, "{stop:?}");
    }
    db.close().await.unwrap();
}

/// A `max_depth` far past the graph's depth allocates nothing for the levels
/// no row reaches: the repeat ends as soon as a level runs dry, chained
/// depth first or level by level.
#[tokio::test]
async fn repeat_ends_at_the_first_empty_level() {
    const NODES: usize = 5;
    let graph = Graph {
        name: "depth-first-chain",
        names: vec!["other"; NODES],
        edges: (0..NODES - 1).map(|i| (i, i + 1)).collect(),
        input: vec![0],
    };
    let (db, nodes) = open(&graph).await;
    let input = [nodes[0]];
    let body = child(vec![context_source(), expand()]);
    // 64 levels chain depth first; more run level by level.
    for max_depth in [64, 100_000_000] {
        let plan = linear(vec![
            source(),
            repeat(
                &body,
                &ir::RepeatEmitPlan::None,
                &ir::RepeatStopPlan::MaxDepthOnly,
                max_depth,
                exec::ExecRepeatFrontier::Walks,
            ),
            limit(1),
        ]);
        let (value, parents) = run(&db, &plan, plan.execution_program(), &input).await;
        assert_eq!(elements(value), BTreeSet::new(), "{max_depth}");
        assert_eq!(parents, NODES, "{max_depth}");
        let (eager, _) = run(&db, &plan, &exec::ExecProgram::default(), &input).await;
        assert_eq!(elements(eager), BTreeSet::new(), "{max_depth}");
    }
    db.close().await.unwrap();
}

/// A body not rooted at the frontier reads the level as a whole, so eager
/// execution runs it once even over an empty input; pulled, it must too,
/// for every emit.
#[tokio::test]
async fn pulled_repeat_runs_a_whole_level_body_over_an_empty_input() {
    let graph = diamond_lattice();
    let (db, nodes) = open(&graph).await;
    let input = graph
        .input
        .iter()
        .map(|index| nodes[*index])
        .collect::<Vec<_>>();
    // The body reads the parameter, not the frontier.
    let body = child(vec![source(), expand()]);
    assert_eq!(
        exec::RepeatBodyShape::of(&body),
        exec::RepeatBodyShape::Frontier
    );
    let eager = exec::ExecProgram::default();
    for emit in [
        ir::RepeatEmitPlan::None,
        ir::RepeatEmitPlan::Before,
        ir::RepeatEmitPlan::After,
        ir::RepeatEmitPlan::All,
    ] {
        let plan = linear(vec![
            source(),
            exec::ExecOp::Filter {
                predicate: name_is("absent"),
            },
            repeat(
                &body,
                &emit,
                &ir::RepeatStopPlan::Times {
                    count: NonZeroUsize::new(1).unwrap(),
                },
                4,
                exec::ExecRepeatFrontier::Walks,
            ),
            limit(5),
        ]);
        let (expected, _) = run(&db, &plan, &eager, &input).await;
        let ExecutionValue::Stream(rows) = &expected else {
            panic!("expected a row stream");
        };
        if !matches!(emit, ir::RepeatEmitPlan::Before) {
            assert!(!rows.is_empty(), "{emit:?}: the body runs once");
        }
        let (value, _) = run(&db, &plan, plan.execution_program(), &input).await;
        assert_eq!(value, expected, "{emit:?}");
    }
    db.close().await.unwrap();
}

/// Every pulled level runs its body at least once, as eager execution does,
/// so a body that fails before reading a row fails over an empty level too.
#[tokio::test]
async fn pulled_repeat_runs_a_row_wise_body_over_an_empty_input() {
    let graph = diamond_lattice();
    let (db, nodes) = open(&graph).await;
    let input = graph
        .input
        .iter()
        .map(|index| nodes[*index])
        .collect::<Vec<_>>();
    // An unbalanced regex fails when the matcher is built, before any row.
    let body = child(vec![
        context_source(),
        expand(),
        exec::ExecOp::Grep {
            plan: Box::new(ir::GrepPlan {
                element: helix_planner::catalog::ElementKind::Node,
                label: test_support::name("User"),
                property: test_support::name("name"),
                pattern: ir::GrepPatternPlan {
                    kind: ir::GrepPatternKind::Regex,
                    text: ir::GrepPatternText::Text("(".to_string()),
                    case_insensitive: false,
                },
            }),
        },
    ]);
    assert!(exec::RepeatBodyShape::of(&body).row_wise());
    let eager = exec::ExecProgram::default();
    for emit in [
        ir::RepeatEmitPlan::None,
        ir::RepeatEmitPlan::Before,
        ir::RepeatEmitPlan::After,
        ir::RepeatEmitPlan::All,
    ] {
        let plan = linear(vec![
            source(),
            exec::ExecOp::Filter {
                predicate: name_is("absent"),
            },
            repeat(
                &body,
                &emit,
                &ir::RepeatStopPlan::Times {
                    count: NonZeroUsize::new(2).unwrap(),
                },
                4,
                exec::ExecRepeatFrontier::Walks,
            ),
            limit(5),
        ]);
        for program in [&eager, plan.execution_program()] {
            let result = try_run(
                &db,
                &plan,
                program,
                &input,
                row_mode::RowModeMaxRowsSetting::Disabled,
            )
            .await;
            assert!(
                matches!(result, Err(HelixDbError::InvalidGrepPattern(_))),
                "{emit:?}: {result:?}"
            );
        }
    }
    db.close().await.unwrap();
}

/// A pulled repeat checks `until` on its last level as eager execution does,
/// so a predicate that fails only there fails pulled too. On the re-entry
/// graph only level 2 holds the `match` node, the one row whose predicate
/// reads the missing parameter.
#[tokio::test]
async fn pulled_repeat_checks_until_on_its_last_level() {
    let graph = Graph {
        name: "pull-until-last-level",
        ..reentry()
    };
    let (db, nodes) = open(&graph).await;
    let input = [nodes[0]];
    let body = child(vec![context_source(), expand()]);
    let eager = exec::ExecProgram::default();
    let predicate = ir::PredicatePlan::new(Predicate::and(vec![
        Predicate::eq("name", "match"),
        Predicate::eq("name", helix_ast::value::PropertyInput::param("missing")),
    ]))
    .unwrap();
    for emit in [ir::RepeatEmitPlan::None, ir::RepeatEmitPlan::After] {
        for count in [1, 2] {
            let plan = linear(vec![
                source(),
                repeat(
                    &body,
                    &emit,
                    &ir::RepeatStopPlan::TimesOrUntil {
                        count: NonZeroUsize::new(count).unwrap(),
                        predicate: predicate.clone(),
                    },
                    4,
                    exec::ExecRepeatFrontier::Walks,
                ),
                limit(5),
            ]);
            for program in [&eager, plan.execution_program()] {
                let result = try_run(
                    &db,
                    &plan,
                    program,
                    &input,
                    row_mode::RowModeMaxRowsSetting::Disabled,
                )
                .await;
                // Level 1 never reads the parameter; level 2 does.
                assert_eq!(result.is_err(), count == 2, "{emit:?} {count}: {result:?}");
            }
        }
    }
    db.close().await.unwrap();
}

/// With `HELIX_ROW_MODE_MAX_ROWS` set, a pulled repeat fails where eager
/// execution does: the cap counts every body operator over a whole level.
/// 300 bound sources each reach three nodes of a second layer with no out
/// edges, so a level's expansion gives 900 rows, while row-wise batches of
/// 1, 8, 64 and 227 parents would each give at most 681. Two cases hide
/// those rows from the repeat's own output: a filter drops them, or, with
/// no emit mode, they feed a second level that gives none. A `limit(1)`
/// reads one row of the level, so the level must run whole before that row
/// leaves. `emit before` streams its input, as it does without the cap and
/// on main, so a pulled `limit(1)` there stops before any body runs and
/// succeeds where eager execution fails.
#[tokio::test]
async fn pulled_repeat_counts_the_row_mode_cap_over_whole_levels() {
    const WIDTH: usize = 6;
    let graph = Graph {
        name: "pull-row-mode-cap",
        names: vec!["other"; WIDTH * 2],
        edges: lattice(WIDTH, 2, |_| 3),
        input: vec![0],
    };
    let (db, nodes) = open(&graph).await;
    let input = nodes[..WIDTH].repeat(50);
    let times = |count| ir::RepeatStopPlan::Times {
        count: NonZeroUsize::new(count).unwrap(),
    };
    let cases = [
        (
            child(vec![
                context_source(),
                expand(),
                exec::ExecOp::Filter {
                    predicate: name_is("absent"),
                },
            ]),
            times(1),
            vec![ir::RepeatEmitPlan::None, ir::RepeatEmitPlan::Before],
        ),
        (
            child(vec![context_source(), expand()]),
            times(2),
            vec![ir::RepeatEmitPlan::None],
        ),
        (
            child(vec![context_source(), expand()]),
            times(1),
            vec![ir::RepeatEmitPlan::None],
        ),
    ];
    let eager = exec::ExecProgram::default();
    for (body, stop, emits) in &cases {
        assert!(exec::RepeatBodyShape::of(body).row_wise());
        for (emit, count) in emits
            .iter()
            .flat_map(|emit| [10_000, 1].map(|count| (emit, count)))
        {
            let plan = linear(vec![
                source(),
                exec::ExecOp::Variable {
                    op: exec::ExecVariableOp::Stream(ir::StreamVariableOp::Bind(
                        test_support::name("row"),
                    )),
                },
                repeat(body, emit, stop, 2, exec::ExecRepeatFrontier::Walks),
                limit(count),
            ]);
            let streams_input = matches!((emit, count), (ir::RepeatEmitPlan::Before, 1));
            for (cap, over) in [(700, true), (900, false)] {
                for (program, fails) in [
                    (&eager, over),
                    (plan.execution_program(), over && !streams_input),
                ] {
                    let result = try_run(
                        &db,
                        &plan,
                        program,
                        &input,
                        row_mode::RowModeMaxRowsSetting::Enabled(row_mode::RowModeMaxRows(
                            NonZeroUsize::new(cap).unwrap(),
                        )),
                    )
                    .await;
                    assert_eq!(
                        result.is_err(),
                        fails,
                        "{stop:?} {emit:?} limit {count} cap {cap}: {result:?}"
                    );
                }
            }
        }
    }
    db.close().await.unwrap();
}
