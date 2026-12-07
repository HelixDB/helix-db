//! Pull retain contracts: growing record batches, row order and per-row error
//! order, each checked against per-row predicate evaluation.
use super::*;
use helix_ast::expr::Predicate;
use helix_ast::value::PropertyValue;

/// Rows of the growing batches before the first full one: 1, 2, 4, ..., 128.
const GROWING_ROWS: usize = RECORD_BATCH_ROWS - 1;

struct Fixture {
    db: crate::HelixDB,
    /// `Resource` nodes; even positions have region `x`, odd ones `y`.
    resources: Vec<u64>,
    /// A `Resource` node without a region.
    unset: u64,
    /// `LINK` edges between the first two resources, regions `x` then `y`.
    links: [u64; 2],
}

async fn fixture(database: &str, resources: usize) -> Fixture {
    let db = test_support::open_db(database).await;
    let mut ids = Vec::with_capacity(resources);
    for index in 0..resources {
        let region = if index % 2 == 0 { "x" } else { "y" };
        ids.push(
            test_support::add_node_with_properties(
                &db,
                "Resource",
                vec![("region", PropertyValue::from(region))],
            )
            .await,
        );
    }
    let unset = test_support::add_node_with_properties(&db, "Resource", Vec::new()).await;
    let link = |region: &'static str| {
        test_support::add_edge_with_properties(
            &db,
            ids[0],
            ids[1],
            "LINK",
            vec![("region", PropertyValue::from(region))],
        )
    };
    let links = [link("x").await, link("y").await];
    Fixture {
        db,
        resources: ids,
        unset,
        links,
    }
}

fn predicate(predicate: Predicate) -> ir::PredicatePlan {
    ir::PredicatePlan::new(predicate).unwrap()
}

/// A request context with a read view, as a query runs.
async fn request(db: &crate::HelixDB, params: context::ParamBindings) -> ExecutionContext<'_> {
    let mut ctx = ExecutionContext::new(db, params);
    ctx.enable_request_read_view().await.unwrap();
    ctx
}

fn filter_over<'a>(input: Cursor<'a>, plan: &'a ir::PredicatePlan) -> Retain<'a> {
    Retain::new(Box::new(input), Rule::Filter(plan))
}

fn materialized(rows: Vec<ExecutionRow>) -> Cursor<'static> {
    Cursor::materialized(ExecutionValue::Stream(rows)).unwrap()
}

/// Pull up to `take` rows, stopping at the first error.
async fn pull(
    ctx: &mut ExecutionContext<'_>,
    retain: &mut Retain<'_>,
    take: usize,
) -> (Vec<ExecutionRow>, Option<HelixDbError>) {
    let mut rows = Vec::new();
    while rows.len() < take {
        match retain.next(ctx).await {
            Ok(Some(item)) => rows.extend(ctx.stream_rows(item, "test").unwrap()),
            Ok(None) => break,
            Err(error) => return (rows, Some(error)),
        }
    }
    (rows, None)
}

/// Per-row evaluation: the rows kept before the first failing row, and its
/// error.
async fn per_row(
    ctx: &ExecutionContext<'_>,
    rows: &[ExecutionRow],
    plan: &ir::PredicatePlan,
) -> (Vec<ExecutionRow>, Option<HelixDbError>) {
    let mut kept = Vec::new();
    for row in rows {
        match ctx.eval_predicate_plan(row, plan).await {
            Ok(true) => kept.push(row.clone()),
            Ok(false) => {}
            Err(error) => return (kept, Some(error)),
        }
    }
    (kept, None)
}

fn errors(error: Option<HelixDbError>) -> Option<String> {
    error.map(|error| error.to_string())
}

#[tokio::test]
async fn filtered_counts_read_records_in_growing_batches() {
    // The label bitmap holds `unset` too, so the rows end on a full batch.
    let rows = GROWING_ROWS + 2 * RECORD_BATCH_ROWS;
    let resources = rows - 1;
    let fixture = fixture("pull-retain-count-batches", resources).await;
    // The first row's record is a point get; seven growing and two full
    // batches each read theirs with one multi-get.
    let batches = 7 + 2;
    let label = || {
        Box::new(exec::ExecCountCursorPlan::NodeLabelBitmap(
            test_support::name("Resource"),
        ))
    };
    let equal = predicate(Predicate::eq("region", "x"));
    let membership = exec::ExecNodeIndexMembershipPlan::from(
        &ir::NodeIndexMembershipPlan::labels(
            predicate(Predicate::and(vec![
                Predicate::eq("$label", "Resource"),
                Predicate::eq("region", "x"),
            ])),
            Some(equal.clone()),
        )
        .unwrap(),
    );
    for plan in [
        exec::ExecCountCursorPlan::Filter {
            input: label(),
            predicate: equal.clone(),
        },
        exec::ExecCountCursorPlan::Filter {
            input: label(),
            predicate: predicate(Predicate::contains("region", "x")),
        },
        exec::ExecCountCursorPlan::IndexMembership {
            input: label(),
            plan: Box::new(membership.clone()),
        },
    ] {
        let mut ctx = request(&fixture.db, context::ParamBindings::default()).await;
        let count = ctx
            .pull_count_cardinality(&plan, &mut None, 0, None)
            .await
            .unwrap();
        assert_eq!(count, resources.div_ceil(2), "{plan:?}");
        let work = ctx.pull_work.snapshot();
        assert_eq!(
            (work.raw_gets, work.multi_gets, work.multi_get_keys),
            (1, batches, rows - 1),
            "{plan:?}"
        );
        assert_eq!(ctx.projection_read_snapshot().property_gets, rows);
        ctx.close_request_read_view().unwrap();
    }

    // Edge rows batch their records too.
    let mut ctx = request(&fixture.db, context::ParamBindings::default()).await;
    let edges = exec::ExecCountCursorPlan::Filter {
        input: Box::new(exec::ExecCountCursorPlan::EdgeLabelBitmap(
            test_support::name("LINK"),
        )),
        predicate: equal,
    };
    assert_eq!(
        ctx.pull_count_cardinality(&edges, &mut None, 0, None)
            .await
            .unwrap(),
        1
    );
    let work = ctx.pull_work.snapshot();
    // Two batches of one row each read their record with a point get.
    assert_eq!(
        (work.raw_gets, work.multi_gets, work.multi_get_keys),
        (2, 0, 0)
    );
    ctx.close_request_read_view().unwrap();
    fixture.db.close().await.unwrap();
}

#[tokio::test]
async fn short_pulls_read_only_their_first_batches() {
    let fixture = fixture("pull-retain-short", 100).await;
    let equal = predicate(Predicate::eq("region", "x"));
    let nodes = fixture
        .resources
        .iter()
        .map(|id| ExecutionRow::current(ElementRef::Node(*id)))
        .collect::<Vec<_>>();
    // Every other row matches: the first poll reads one record with a point
    // get, the next batches two, four and eight records, so a window never
    // pulls twice the rows it needs.
    for (take, gets, keys) in [(1, 0, 0), (2, 1, 2), (3, 2, 6), (4, 2, 6), (5, 3, 14)] {
        let mut ctx = request(&fixture.db, context::ParamBindings::default()).await;
        let mut retain = filter_over(materialized(nodes.clone()), &equal);
        let (rows, error) = pull(&mut ctx, &mut retain, take).await;
        assert!(error.is_none());
        assert_eq!(
            rows,
            nodes
                .iter()
                .step_by(2)
                .take(take)
                .cloned()
                .collect::<Vec<_>>()
        );
        let work = ctx.pull_work.snapshot();
        assert_eq!(
            (work.raw_gets, work.multi_gets, work.multi_get_keys),
            (1, gets, keys),
            "take {take}"
        );
        ctx.close_request_read_view().unwrap();
    }

    // Wired into a region, a limit and an existence check read one record,
    // with a point get.
    let ids = fixture.resources.clone();
    let params = || {
        context::ParamBindings::default().with_value(
            test_support::name("ids"),
            PropertyValue::I64Array(ids.iter().map(|id| *id as i64).collect()),
        )
    };
    for (terminal, expected) in [
        (
            exec::ExecOp::Limit {
                count: ir::StreamBoundPlan::Literal(1),
            },
            ExecutionValue::Stream(vec![nodes[0].clone()]),
        ),
        (
            exec::ExecOp::Project {
                projection: ir::ProjectionPlan::Exists,
            },
            ExecutionValue::Bool(true),
        ),
    ] {
        let plan = test_support::executable(
            ir::PlanKind::Read,
            vec![
                test_support::step(
                    1,
                    Vec::new(),
                    exec::ExecOp::Access {
                        plan: Box::new(exec::ExecAccessPlan::Node(
                            exec::ExecNodeAccessPlan::FromParam {
                                param: test_support::name("ids"),
                            },
                        )),
                    },
                ),
                test_support::step(
                    2,
                    vec![exec::ExecStepId::new(1).unwrap()],
                    exec::ExecOp::Filter {
                        predicate: equal.clone(),
                    },
                ),
                test_support::step(3, vec![exec::ExecStepId::new(2).unwrap()], terminal),
            ],
            3,
        );
        let mut ctx = request(&fixture.db, params()).await;
        ctx.execute_steps(
            plan.steps(),
            plan.execution_order(),
            plan.root(),
            plan.execution_program(),
        )
        .await
        .unwrap();
        assert_eq!(ctx.projection_read_snapshot().property_gets, 1);
        assert_eq!(ctx.pull_work.snapshot().raw_gets, 1);
        let value = ctx
            .finish(plan.root(), &exec::ExecutableReturns::None)
            .unwrap()
            .last;
        assert_eq!(value, Some(expected));
        ctx.close_request_read_view().unwrap();
    }
    fixture.db.close().await.unwrap();
}

#[tokio::test]
async fn batched_pulls_keep_exactly_the_rows_of_per_row_evaluation() {
    let fixture = fixture("pull-retain-rows", 12).await;
    let missing = fixture.unset + 1_000;
    let traversed = |id| {
        let mut row = ExecutionRow::current(ElementRef::Node(fixture.resources[0]));
        row.bindings.insert(
            test_support::name("start"),
            ElementRef::Node(fixture.resources[0]),
        );
        row.set_current(ElementRef::Node(id));
        row.set_sack(DbPropertyValue::I64(id as i64));
        row
    };
    let mut pattern = fixture
        .resources
        .iter()
        .map(|id| traversed(*id))
        .collect::<Vec<_>>();
    pattern.extend([
        // Never written, as if deleted.
        ExecutionRow::current(ElementRef::Node(missing)),
        ExecutionRow::current(ElementRef::Edge(missing)),
        ExecutionRow::current(ElementRef::Node(fixture.unset)),
        ExecutionRow::current(ElementRef::Edge(fixture.links[0])),
        ExecutionRow::current(ElementRef::Edge(fixture.links[1])),
        ExecutionRow::empty(),
        traversed(fixture.resources[0]),
    ]);
    // Spans the growing batches and several full ones, with duplicates.
    let input = pattern
        .iter()
        .cycle()
        .take(GROWING_ROWS + 2 * RECORD_BATCH_ROWS + 7)
        .cloned()
        .collect::<Vec<_>>();
    let id = i64::try_from(fixture.resources[2]).unwrap();
    for plan in [
        Predicate::eq("region", "x"),
        Predicate::neq("region", "x"),
        Predicate::is_null("region"),
        Predicate::contains("region", "y"),
        // The first operand reads no record, so rows read theirs lazily.
        Predicate::or(vec![Predicate::eq("$id", id), Predicate::eq("region", "y")]),
    ]
    .map(predicate)
    {
        let mut ctx = request(&fixture.db, context::ParamBindings::default()).await;
        let (expected, error) = per_row(&ctx, &input, &plan).await;
        assert!(error.is_none());
        assert!(!expected.is_empty() && expected.len() < input.len());
        for take in [1, 2, 9, 10, 73, expected.len(), usize::MAX] {
            let mut retain = filter_over(materialized(input.clone()), &plan);
            let (rows, error) = pull(&mut ctx, &mut retain, take).await;
            assert!(error.is_none(), "{error:?}");
            assert_eq!(
                rows,
                expected[..take.min(expected.len())],
                "{plan:?} take {take}"
            );
        }
        // Dispatch keeps the same rows.
        assert_eq!(
            ctx.filter(ExecutionValue::Stream(input.clone()), &plan)
                .await
                .unwrap(),
            ExecutionValue::Stream(expected)
        );
        ctx.close_request_read_view().unwrap();
    }
    fixture.db.close().await.unwrap();
}

#[tokio::test]
async fn errors_follow_the_rows_kept_before_them() {
    let fixture = fixture("pull-retain-errors", 4).await;
    let [x, y, ..] = fixture.resources[..] else {
        unreachable!("four resources");
    };
    let row = |id| ExecutionRow::current(ElementRef::Node(id));
    // `y` rows read an unbound parameter and fail.
    let failing = predicate(Predicate::or(vec![
        Predicate::eq("region", "x"),
        Predicate::eq_param("region", "unbound"),
    ]));
    // Three kept rows in the first two batches, then the failure first in
    // the third, then rows a per-row pull would never reach.
    let mut input = vec![row(x), row(x), row(x), row(y)];
    input.extend(std::iter::repeat_n(row(x), 2 * RECORD_BATCH_ROWS));
    let mut ctx = request(&fixture.db, context::ParamBindings::default()).await;
    let (expected, error) = per_row(&ctx, &input, &failing).await;
    assert_eq!(expected.len(), 3);
    let expected_error = errors(error);
    assert!(expected_error.is_some());

    // A failing row: a pull that stops before it succeeds, and a longer one
    // emits the kept rows and then the same error.
    for (take, rows, error) in [
        (3, 3, None),
        (4, 3, expected_error.clone()),
        (usize::MAX, 3, expected_error.clone()),
    ] {
        let mut retain = filter_over(materialized(input.clone()), &failing);
        let (actual, actual_error) = pull(&mut ctx, &mut retain, take).await;
        assert_eq!(actual, expected[..rows], "take {take}");
        assert_eq!(errors(actual_error), error, "take {take}");
    }

    // A failing input: the outer filter emits what it pulled before the
    // input failed, then the input's error.
    let all = predicate(Predicate::is_not_null("region"));
    for (take, rows, error) in [(3, 3, None), (4, 3, expected_error.clone())] {
        let mut inner = materialized(Vec::new());
        inner.node = Node::Retain(filter_over(materialized(input.clone()), &failing));
        let mut retain = filter_over(inner, &all);
        let (actual, actual_error) = pull(&mut ctx, &mut retain, take).await;
        assert_eq!(actual, expected[..rows], "take {take}");
        assert_eq!(errors(actual_error), error, "take {take}");
    }

    // Dispatch reads every row and fails with the same error.
    assert_eq!(
        errors(
            ctx.filter(ExecutionValue::Stream(input.clone()), &failing)
                .await
                .err()
        ),
        expected_error
    );
    ctx.close_request_read_view().unwrap();
    fixture.db.close().await.unwrap();
}

#[tokio::test]
async fn corrupt_records_fail_only_the_pulls_that_reach_them() {
    use crate::encoding::v2::keys;
    let fixture = fixture("pull-retain-corrupt", 8).await;
    let corrupt = fixture.resources[6];
    fixture
        .db
        .inner_db()
        .put(
            keys::DataKey::Data {
                scope: keys::scope::DataScope::LegacyUnscoped,
                kind: keys::DataKeyKind::NodeProperty(keys::NodePropertyKey::new(corrupt)),
            }
            .to_bytes(),
            bytes::Bytes::from_static(b"deliberately invalid property record"),
        )
        .await
        .unwrap();
    let equal = predicate(Predicate::eq("region", "x"));
    // The second batch holds the corrupt record after two kept rows.
    let input = fixture
        .resources
        .iter()
        .map(|id| ExecutionRow::current(ElementRef::Node(*id)))
        .collect::<Vec<_>>();
    let mut ctx = request(&fixture.db, context::ParamBindings::default()).await;
    let (expected, error) = per_row(&ctx, &input, &equal).await;
    assert_eq!(expected.len(), 3);
    let expected_error = errors(error);
    assert!(expected_error.is_some());
    for (take, error) in [(3, None), (4, expected_error.clone())] {
        let mut retain = filter_over(materialized(input.clone()), &equal);
        let (rows, actual_error) = pull(&mut ctx, &mut retain, take).await;
        assert_eq!(rows, expected, "take {take}");
        assert_eq!(errors(actual_error), error, "take {take}");
    }
    assert_eq!(
        errors(
            ctx.filter(ExecutionValue::Stream(input), &equal)
                .await
                .err()
        ),
        expected_error
    );
    ctx.close_request_read_view().unwrap();
    fixture.db.close().await.unwrap();
}

#[tokio::test]
async fn a_row_error_precedes_the_input_error_that_ended_its_batch() {
    let fixture = fixture("pull-retain-stacked-errors", 2).await;
    let [x, y] = fixture.resources[..] else {
        unreachable!("two resources");
    };
    let row = |id| ExecutionRow::current(ElementRef::Node(id));
    // The inner filter keeps `x` and region-less rows and fails on `y`; the
    // outer keeps `x` and fails on region-less rows.
    let inner = predicate(Predicate::or(vec![
        Predicate::eq("region", "x"),
        Predicate::is_null("region"),
        Predicate::eq_param("region", "inner_unbound"),
    ]));
    let outer = predicate(Predicate::or(vec![
        Predicate::eq("region", "x"),
        Predicate::eq_param("region", "outer_unbound"),
    ]));
    // The outer's second batch pulls the region-less row and then the
    // inner's error on `y`, which per-row evaluation never reaches.
    let mut input = vec![row(x), row(fixture.unset), row(y)];
    input.extend(std::iter::repeat_n(row(x), 8));
    let mut ctx = request(&fixture.db, context::ParamBindings::default()).await;
    let (inner_kept, inner_error) = per_row(&ctx, &input, &inner).await;
    assert_eq!(inner_kept, input[..2]);
    let (expected, outer_error) = per_row(&ctx, &inner_kept, &outer).await;
    assert_eq!(expected, input[..1]);
    let (inner_error, outer_error) = (errors(inner_error), errors(outer_error));
    assert!(inner_error.is_some() && outer_error.is_some());
    assert_ne!(inner_error, outer_error);

    let mut stacked = materialized(Vec::new());
    stacked.node = Node::Retain(filter_over(materialized(input), &inner));
    let mut retain = filter_over(stacked, &outer);
    let (rows, error) = pull(&mut ctx, &mut retain, usize::MAX).await;
    assert_eq!(rows, expected);
    assert_eq!(errors(error), outer_error);
    ctx.close_request_read_view().unwrap();
    fixture.db.close().await.unwrap();
}

#[tokio::test]
async fn row_memory_budgets_hold_as_per_row_evaluation_does() {
    const RECORDS: usize = 40;
    const BLOB: usize = 2048;
    let db = test_support::open_db("pull-retain-row-budget").await;
    let mut nodes = Vec::with_capacity(RECORDS);
    for _ in 0..RECORDS {
        let id = test_support::add_node_with_properties(
            &db,
            "Resource",
            vec![
                ("region", PropertyValue::from("x")),
                ("blob", PropertyValue::String("b".repeat(BLOB))),
            ],
        )
        .await;
        nodes.push(ExecutionRow::current(ElementRef::Node(id)));
    }
    let equal = predicate(Predicate::eq("region", "x"));
    let count = exec::ExecCountCursorPlan::Filter {
        input: Box::new(exec::ExecCountCursorPlan::NodeLabelBitmap(
            test_support::name("Resource"),
        )),
        predicate: equal.clone(),
    };
    // Six records fit, the whole batch does not.
    let tight = 6 * BLOB;
    for limit in [tight, 64 * 1024 * 1024] {
        // A pull filter reads one record at a time with point gets, so it
        // fits the budget per-row evaluation fits and peaks as it does.
        let mut ctx = request(&db, context::ParamBindings::default()).await;
        let budget = crate::query_resources::Budget::new(limit);
        ctx.row_memory = Some(budget.clone());
        assert_eq!(
            ctx.pull_count_cardinality(&count, &mut None, 0, None)
                .await
                .unwrap(),
            RECORDS
        );
        let work = ctx.pull_work.snapshot();
        assert_eq!(
            (work.raw_gets, work.multi_gets),
            (RECORDS, 0),
            "limit {limit}"
        );
        assert!(budget.peak() < 2 * BLOB, "limit {limit}: {}", budget.peak());
        ctx.close_request_read_view().unwrap();

        // Dispatch reads its batch with one multi-get, which fails the tight
        // budget instead of being read again row by row.
        let mut ctx = request(&db, context::ParamBindings::default()).await;
        ctx.row_memory = Some(crate::query_resources::Budget::new(limit));
        let filtered = ctx
            .filter(ExecutionValue::Stream(nodes.clone()), &equal)
            .await;
        let work = ctx.pull_work.snapshot();
        assert_eq!(
            (work.raw_gets, work.multi_gets, work.multi_get_keys),
            (0, 1, RECORDS),
            "limit {limit}"
        );
        match filtered {
            Err(HelixDbError::QueryMemoryLimitExceeded) => assert_eq!(limit, tight),
            Ok(kept) => {
                assert_ne!(limit, tight);
                assert_eq!(kept, ExecutionValue::Stream(nodes.clone()));
            }
            Err(error) => panic!("limit {limit}: {error}"),
        }
        ctx.close_request_read_view().unwrap();
    }
    db.close().await.unwrap();
}
