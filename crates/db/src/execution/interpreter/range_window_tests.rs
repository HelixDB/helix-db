//! Range windows, planned as production plans them.
//!
//! `p >= a AND p < b` must read the one `[a, b)` range, whatever follows the
//! source. Ranges on two indexed properties must scan the narrower one and
//! check the other on each scanned record, so a limit bounds every read.
//! Record reads stay at the result's size as the label grows, and every
//! bound kind, missing and mixed-type value returns exactly the rows a
//! per-row filter would.
use super::*;

use helix_ast::expr::Predicate;
use helix_ast::traversal::g;
use helix_ast::value::PropertyValue;
use std::sync::atomic::Ordering;

/// `Post` nodes with `createdAt` 0..`count`, then one post without
/// `createdAt` and one whose `createdAt` is a string. (A range-indexed
/// property rejects an explicit null write.) Returns the IDs of the
/// numbered posts, in order.
async fn posts(name: &str, count: i64) -> (HelixDB, Vec<u64>) {
    let db = test_support::open_db_with_config(
        test_support::in_memory_config(name).with_range_index("Post", "createdAt"),
    )
    .await;
    let mut ids = Vec::new();
    for created in 0..count {
        ids.push(
            test_support::add_node_with_properties(
                &db,
                "Post",
                vec![("createdAt", PropertyValue::I64(created))],
            )
            .await,
        );
    }
    for properties in [
        vec![("title", PropertyValue::from("untimed"))],
        vec![("createdAt", PropertyValue::from("5"))],
    ] {
        test_support::add_node_with_properties(&db, "Post", properties).await;
    }
    (db, ids)
}

/// Plan `traversal` against `db`'s runtime catalog and run it, returning
/// the root value and the authoritative record reads range scans made.
async fn run<S: helix_ast::traversal::TraversalState>(
    db: &HelixDB,
    traversal: helix_ast::traversal::Traversal<S, helix_ast::traversal::ReadOnly>,
) -> (ExecutionValue, usize) {
    let batch = helix_ast::batch::read_batch()
        .var_as("result", traversal)
        .returning(["result"]);
    let plan = helix_planner::planning::plan_read_batch(
        &batch,
        &db.planner_context(context::ParamBindings::default()),
    )
    .unwrap();
    let mut ctx = ExecutionContext::new(db, context::ParamBindings::default());
    // Requests read one consistent view, as the query service opens it.
    ctx.enable_request_read_view().await.unwrap();
    ctx.execute_steps(
        plan.steps(),
        plan.execution_order(),
        plan.root(),
        plan.execution_program(),
    )
    .await
    .unwrap();
    let value = ctx
        .finish(plan.root(), &exec::ExecutableReturns::None)
        .unwrap()
        .last
        .expect("root result");
    ctx.close_request_read_view().unwrap();
    (value, ctx.range_reads.reads.load(Ordering::Relaxed))
}

fn node_ids(value: ExecutionValue) -> Vec<u64> {
    let ExecutionValue::Scalars(scalars) = value else {
        panic!("expected id scalars, got {value:?}");
    };
    scalars
        .into_iter()
        .map(|scalar| {
            let ExecutionScalar::NodeId(id) = scalar else {
                panic!("expected a node id, got {scalar:?}");
            };
            id
        })
        .collect()
}

fn window(from: i64, to: i64) -> Predicate {
    Predicate::and(vec![
        Predicate::gte("createdAt", from),
        Predicate::lt("createdAt", to),
    ])
}

#[tokio::test]
async fn time_window_reads_stay_at_the_window_size_as_the_label_grows() {
    let mut reads_by_size = Vec::new();
    for count in [100_i64, 400] {
        let (db, ids) = posts(&format!("range-window-{count}"), count).await;
        let latest = window(count - 10, count);
        let expected = ids[ids.len() - 10..].to_vec();

        let (limited, limited_reads) = run(
            &db,
            g().n_with_label_where("Post", latest.clone())
                .limit(10)
                .id(),
        )
        .await;
        assert_eq!(node_ids(limited), expected);

        let (ordered, ordered_reads) = run(
            &db,
            g().n_with_label_where("Post", latest.clone())
                .order_by("createdAt", helix_ast::traversal::Order::Desc)
                .limit(10)
                .id(),
        )
        .await;
        assert_eq!(
            node_ids(ordered),
            expected.iter().rev().copied().collect::<Vec<_>>()
        );

        let (counted, counted_reads) =
            run(&db, g().n_with_label_where("Post", latest).count()).await;
        assert_eq!(counted, ExecutionValue::Count(10));

        reads_by_size.push((count, limited_reads, ordered_reads, counted_reads));
        db.close().await.unwrap();
    }
    // Each row plan reads the range index and verifies only the window's ten
    // records, at either size. (A plan that scanned the label would make no
    // range read at all.) The count reads index entries only.
    for (count, limited, ordered, counted) in &reads_by_size {
        assert!(
            (1..=10).contains(limited) && (1..=10).contains(ordered) && *counted <= 10,
            "{count} posts: {reads_by_size:?}"
        );
    }
}

#[tokio::test]
async fn windows_return_exactly_the_rows_a_per_row_filter_keeps() {
    let (db, ids) = posts("range-window-edges", 20).await;
    let at = |range: std::ops::Range<usize>| ids[range].to_vec();
    for (predicate, expected) in [
        (window(5, 8), at(5..8)),
        (
            Predicate::and(vec![
                Predicate::gt("createdAt", 5),
                Predicate::lte("createdAt", 8),
            ]),
            at(6..9),
        ),
        // Equal bounds: one point, or nothing when either side is exclusive.
        (
            Predicate::and(vec![
                Predicate::gte("createdAt", 5),
                Predicate::lte("createdAt", 5),
            ]),
            at(5..6),
        ),
        (window(5, 5), Vec::new()),
        // Contradictory windows.
        (
            Predicate::and(vec![
                Predicate::gt("createdAt", 5),
                Predicate::lt("createdAt", 3),
            ]),
            Vec::new(),
        ),
        // Mixed numeric bounds compare exactly.
        (
            Predicate::and(vec![
                Predicate::gte("createdAt", 4.5),
                Predicate::lt("createdAt", 7),
            ]),
            at(5..7),
        ),
        // Incomparable bounds never match: no value is both a number and a
        // string, including the string-valued post.
        (
            Predicate::and(vec![
                Predicate::gte("createdAt", 5),
                Predicate::lt("createdAt", "9"),
            ]),
            Vec::new(),
        ),
        // A redundant lower bound keeps the tighter one.
        (
            Predicate::and(vec![
                Predicate::gte("createdAt", 0),
                Predicate::gte("createdAt", 17),
            ]),
            at(17..20),
        ),
    ] {
        let (rows, _) = run(
            &db,
            g().n_with_label_where("Post", predicate.clone())
                .order_by("createdAt", helix_ast::traversal::Order::Asc)
                .limit(100)
                .id(),
        )
        .await;
        assert_eq!(node_ids(rows), expected, "{predicate:?}");
    }

    // A later `where` step merges into the source range too.
    let (rows, reads) = run(
        &db,
        g().n_with_label_where("Post", Predicate::gte("createdAt", 15))
            .where_(Predicate::lt("createdAt", 17))
            .limit(10)
            .id(),
    )
    .await;
    assert_eq!(node_ids(rows), at(15..17));
    assert!((1..=2).contains(&reads), "{reads} record reads");
    db.close().await.unwrap();
}

/// `Post` nodes with `createdAt` 0..`count` and `age` `createdAt % 10`, both
/// range indexed, then posts missing one property or holding a string `age`.
/// Returns the IDs of the numbered posts, in order.
async fn aged_posts(name: &str, count: i64) -> (HelixDB, Vec<u64>) {
    let db = test_support::open_db_with_config(
        test_support::in_memory_config(name)
            .with_range_index("Post", "createdAt")
            .with_range_index("Post", "age"),
    )
    .await;
    let mut ids = Vec::new();
    for created in 0..count {
        ids.push(
            test_support::add_node_with_properties(
                &db,
                "Post",
                vec![
                    ("createdAt", PropertyValue::I64(created)),
                    ("age", PropertyValue::I64(created % 10)),
                ],
            )
            .await,
        );
    }
    for properties in [
        vec![("age", PropertyValue::I64(3))],
        vec![("createdAt", PropertyValue::I64(3))],
        vec![
            ("createdAt", PropertyValue::I64(3)),
            ("age", PropertyValue::from("3")),
        ],
    ] {
        test_support::add_node_with_properties(&db, "Post", properties).await;
    }
    (db, ids)
}

fn age_three() -> Predicate {
    Predicate::and(vec![Predicate::gte("age", 3), Predicate::lte("age", 3)])
}

#[tokio::test]
async fn two_range_reads_follow_the_narrower_range_and_the_limit() {
    let mut reads_by_size = Vec::new();
    for count in [100_i64, 400] {
        let (db, ids) = aged_posts(&format!("two-ranges-{count}"), count).await;
        let expected = [3, 13, 23, 33, 43].map(|at| ids[at]).to_vec();
        // Written either way round, the one-value `age` range drives and,
        // under the limit, the broad `createdAt` range is checked on each
        // driver record.
        for predicate in [
            Predicate::and(vec![Predicate::gte("createdAt", 0), age_three()]),
            Predicate::and(vec![age_three(), Predicate::gte("createdAt", 0)]),
        ] {
            let (limited, limited_reads) = run(
                &db,
                g().n_with_label_where("Post", predicate.clone())
                    .limit(5)
                    .id(),
            )
            .await;
            assert_eq!(node_ids(limited), expected, "{predicate:?}");

            // A count has no limit, so it reads both ranges and counts the
            // rows both keep.
            let (counted, _) = run(&db, g().n_with_label_where("Post", predicate).count()).await;
            assert_eq!(counted, ExecutionValue::Count((count / 10) as usize));
            reads_by_size.push((count, limited_reads));
        }
        db.close().await.unwrap();
    }
    // The limit reads its five rows, never the whole label.
    for (count, limited) in &reads_by_size {
        assert!(
            (1..=5).contains(limited),
            "{count} posts: {reads_by_size:?}"
        );
    }
}

#[tokio::test]
async fn two_ranges_return_exactly_the_rows_a_per_row_filter_keeps() {
    let (db, ids) = aged_posts("two-ranges-rows", 40).await;
    let matching = |keep: &dyn Fn(i64) -> bool| {
        (0..40_i64)
            .filter(|created| keep(*created))
            .map(|created| ids[created as usize])
            .collect::<Vec<_>>()
    };
    let three_or_four = |created: i64| created % 10 == 3 || created % 10 == 4;
    for (predicate, expected) in [
        // A bounded `age` range drives a half-open `createdAt` check.
        (
            Predicate::and(vec![
                Predicate::gte("createdAt", 10),
                Predicate::between("age", 3, 4),
            ]),
            matching(&|created| created >= 10 && three_or_four(created)),
        ),
        // Exclusive bounds on both properties.
        (
            Predicate::and(vec![
                Predicate::gt("age", 2),
                Predicate::lt("age", 5),
                Predicate::lt("createdAt", 20),
                Predicate::gt("createdAt", 3),
            ]),
            matching(&|created| created > 3 && created < 20 && three_or_four(created)),
        ),
        // Two bounded ranges: the first drives, the second is checked, and
        // neither the post without `age` nor the string `age` passes.
        (
            Predicate::and(vec![
                Predicate::between("createdAt", 0, 39),
                Predicate::between("age", 3, 4),
            ]),
            matching(&three_or_four),
        ),
        // Mixed numeric bounds on the checked range compare exactly.
        (
            Predicate::and(vec![age_three(), Predicate::gte("createdAt", 12.5)]),
            matching(&|created| created >= 13 && created % 10 == 3),
        ),
        // A checked range of another type, or contradictory bounds on either
        // property, keep nothing.
        (
            Predicate::and(vec![age_three(), Predicate::gte("createdAt", "0")]),
            Vec::new(),
        ),
        (
            Predicate::and(vec![
                Predicate::gt("age", 5),
                Predicate::lt("age", 3),
                Predicate::gte("createdAt", 0),
            ]),
            Vec::new(),
        ),
        (
            Predicate::and(vec![
                age_three(),
                Predicate::gt("createdAt", 30),
                Predicate::lt("createdAt", 30),
            ]),
            Vec::new(),
        ),
    ] {
        let (rows, _) = run(
            &db,
            g().n_with_label_where("Post", predicate.clone())
                .limit(100)
                .id(),
        )
        .await;
        let mut rows = node_ids(rows);
        rows.sort_unstable();
        assert_eq!(rows, expected, "{predicate:?}");
        // An ordering may pick the broader range as the driver; the result
        // and its order stay exact.
        for (order, expected) in [
            (helix_ast::traversal::Order::Asc, expected.clone()),
            (
                helix_ast::traversal::Order::Desc,
                expected.iter().rev().copied().collect(),
            ),
        ] {
            let (rows, _) = run(
                &db,
                g().n_with_label_where("Post", predicate.clone())
                    .order_by("createdAt", order)
                    .limit(100)
                    .id(),
            )
            .await;
            assert_eq!(node_ids(rows), expected, "{predicate:?} {order:?}");
        }
    }
    db.close().await.unwrap();
}

#[tokio::test]
async fn two_edge_ranges_read_the_narrower_range() {
    let db = test_support::open_db_with_config(
        test_support::in_memory_config("two-edge-ranges")
            .with_edge_range_index("FOLLOWS", "since")
            .with_edge_range_index("FOLLOWS", "weight"),
    )
    .await;
    let from = test_support::add_node_with_properties(&db, "User", Vec::new()).await;
    let to = test_support::add_node_with_properties(&db, "User", Vec::new()).await;
    let mut edges = Vec::new();
    for since in 0..100_i64 {
        edges.push(
            test_support::add_edge_with_properties(
                &db,
                from,
                to,
                "FOLLOWS",
                vec![
                    ("since", PropertyValue::I64(since)),
                    ("weight", PropertyValue::I64(since % 10)),
                ],
            )
            .await,
        );
    }
    for predicate in [
        Predicate::and(vec![
            Predicate::gte("since", 0),
            Predicate::between("weight", 7, 7),
        ]),
        Predicate::and(vec![
            Predicate::between("weight", 7, 7),
            Predicate::gte("since", 0),
        ]),
    ] {
        let (rows, reads) = run(
            &db,
            g().e_with_label_where("FOLLOWS", predicate.clone())
                .limit(3)
                .id(),
        )
        .await;
        let ExecutionValue::Scalars(rows) = rows else {
            panic!("expected id scalars");
        };
        assert_eq!(
            rows,
            [7, 17, 27]
                .map(|at| ExecutionScalar::EdgeId(edges[at]))
                .to_vec(),
            "{predicate:?}"
        );
        assert!(
            (1..=3).contains(&reads),
            "{predicate:?}: {reads} record reads"
        );
    }
    db.close().await.unwrap();
}
