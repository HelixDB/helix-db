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
    let mut ctx = ExecutionContext::new(
        db,
        context::ParamBindings::default().with_value(
            test_support::name("ids"),
            helix_ast::value::PropertyValue::I64Array(input.iter().map(|id| *id as i64).collect()),
        ),
    );
    ctx.execute_steps(plan.steps(), plan.execution_order(), plan.root(), program)
        .await
        .unwrap();
    let value = ctx
        .finish(plan.root(), &exec::ExecutableReturns::None)
        .unwrap()
        .last
        .expect("root result");
    (value, ctx.pull_work.snapshot().expansion_parents)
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
