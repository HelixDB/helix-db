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
/// the root value, the authoritative record reads range scans made, and the
/// reverse tie groups they rescanned forward to replace rejected rows.
async fn run<S: helix_ast::traversal::TraversalState>(
    db: &HelixDB,
    traversal: helix_ast::traversal::Traversal<S, helix_ast::traversal::ReadOnly>,
) -> (ExecutionValue, usize, usize) {
    let (value, reads) = run_counted(db, traversal).await;
    (value, reads.records, reads.fallbacks)
}

/// What a run's range scans read.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
struct Reads {
    /// Authoritative record reads.
    records: usize,
    /// Index entries visited, raced filter indexes included.
    entries: usize,
    /// Reverse tie groups rescanned forward.
    fallbacks: usize,
}

/// [`run`], reporting every [`Reads`] counter.
async fn run_counted<S: helix_ast::traversal::TraversalState>(
    db: &HelixDB,
    traversal: helix_ast::traversal::Traversal<S, helix_ast::traversal::ReadOnly>,
) -> (ExecutionValue, Reads) {
    let (value, reads, _) = run_bound(
        db,
        &db.planner_context(context::ParamBindings::default()),
        context::ParamBindings::default(),
        traversal,
    )
    .await;
    (value, reads)
}

/// Plan `traversal` against `planned`, run it with `bindings`, and return the
/// root value, what its range scans read, and the records read to check an
/// equality no index holds.
async fn run_bound<S: helix_ast::traversal::TraversalState>(
    db: &HelixDB,
    planned: &context::PlannerContext,
    bindings: context::ParamBindings,
    traversal: helix_ast::traversal::Traversal<S, helix_ast::traversal::ReadOnly>,
) -> (ExecutionValue, Reads, usize) {
    let batch = helix_ast::batch::read_batch()
        .var_as("result", traversal)
        .returning(["result"]);
    run_batch(db, planned, bindings, &batch).await
}

/// [`run_bound`] for a whole `batch`.
async fn run_batch(
    db: &HelixDB,
    planned: &context::PlannerContext,
    bindings: context::ParamBindings,
    batch: &helix_ast::batch::ReadBatch,
) -> (ExecutionValue, Reads, usize) {
    let plan = helix_planner::planning::plan_read_batch(batch, planned).unwrap();
    let observer = crate::index_lifecycle::secondary::EqualityReadObserver::default();
    let mut ctx = ExecutionContext::new(db, bindings);
    let value = observer
        .clone()
        .scope(async {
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
            value
        })
        .await;
    (
        value,
        Reads {
            records: ctx.range_reads.reads.load(Ordering::Relaxed),
            entries: ctx.range_reads.entries.load(Ordering::Relaxed),
            fallbacks: ctx.range_reads.fallbacks.load(Ordering::Relaxed),
        },
        usize::try_from(observer.metrics().graph_reads).unwrap(),
    )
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

        let (limited, limited_reads, _) = run(
            &db,
            g().n_with_label_where("Post", latest.clone())
                .limit(10)
                .id(),
        )
        .await;
        assert_eq!(node_ids(limited), expected);

        let (ordered, ordered_reads, _) = run(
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

        let (counted, counted_reads, _) =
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
        let (rows, _, _) = run(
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
    let (rows, reads, _) = run(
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
            let (limited, limited_reads, _) = run(
                &db,
                g().n_with_label_where("Post", predicate.clone())
                    .limit(5)
                    .id(),
            )
            .await;
            assert_eq!(node_ids(limited), expected, "{predicate:?}");

            // A count has no limit, so it races the two ranges and counts
            // the rows both keep.
            let (counted, _, _) = run(&db, g().n_with_label_where("Post", predicate).count()).await;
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
        let (rows, _, _) = run(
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
            let (rows, _, _) = run(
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

/// Where the tied fixture lives: `Post` nodes or `FOLLOWS` edges, both
/// range-indexed on `age`, which drives, and `createdAt`, which is checked
/// on each driver row's record.
#[derive(Debug, Clone, Copy)]
enum Element {
    Node,
    Edge,
}

impl Element {
    /// Elements in two `age` tie groups, interleaved, plus one outside the
    /// driver range, returned in ID order. In each group some rows fail a
    /// checked `createdAt` range above 100: in `age` 9 the three lowest IDs
    /// (no `createdAt`, a string, a low number), then one exactly at 100
    /// that only an inclusive bound admits; in `age` 8 the second lowest,
    /// after one that passes.
    async fn tied(self, name: &str) -> (HelixDB, Vec<u64>) {
        let config = test_support::in_memory_config(name);
        let db = test_support::open_db_with_config(match self {
            Element::Node => config
                .with_range_index("Post", "createdAt")
                .with_range_index("Post", "age"),
            Element::Edge => config
                .with_edge_range_index("FOLLOWS", "createdAt")
                .with_edge_range_index("FOLLOWS", "age"),
        })
        .await;
        // Edge endpoints; node fixtures leave them unused.
        let from = test_support::add_node_with_properties(&db, "User", Vec::new()).await;
        let to = test_support::add_node_with_properties(&db, "User", Vec::new()).await;
        let mut ids = Vec::new();
        for (age, created) in [
            (9, None),
            (8, Some(PropertyValue::I64(600))),
            (9, Some(PropertyValue::from("500"))),
            (8, Some(PropertyValue::I64(7))),
            (9, Some(PropertyValue::I64(5))),
            (9, Some(PropertyValue::I64(100))),
            (8, Some(PropertyValue::I64(300))),
            (9, Some(PropertyValue::I64(200))),
            (8, Some(PropertyValue::I64(301))),
            (9, Some(PropertyValue::I64(201))),
            (2, Some(PropertyValue::I64(400))),
            (9, Some(PropertyValue::I64(202))),
            (8, Some(PropertyValue::I64(302))),
            (9, Some(PropertyValue::I64(203))),
        ] {
            let properties = std::iter::once(("age", PropertyValue::I64(age)))
                .chain(created.map(|created| ("createdAt", created)))
                .collect();
            ids.push(match self {
                Element::Node => {
                    test_support::add_node_with_properties(&db, "Post", properties).await
                }
                Element::Edge => {
                    test_support::add_edge_with_properties(&db, from, to, "FOLLOWS", properties)
                        .await
                }
            });
        }
        (db, ids)
    }

    /// The IDs of the elements `checked` and `age` 8 to 9 keep, ordered by
    /// `age` when `order` is given, up to `limit`.
    fn limited(
        self,
        checked: Predicate,
        order: Option<helix_ast::traversal::Order>,
        limit: usize,
    ) -> helix_ast::traversal::Traversal<
        helix_ast::traversal::Terminal,
        helix_ast::traversal::ReadOnly,
    > {
        let predicate = Predicate::and(vec![Predicate::between("age", 8, 9), checked]);
        match self {
            Element::Node => {
                let source = g().n_with_label_where("Post", predicate);
                match order {
                    Some(order) => source.order_by("age", order),
                    None => source,
                }
                .limit(limit)
                .id()
            }
            Element::Edge => {
                let source = g().e_with_label_where("FOLLOWS", predicate);
                match order {
                    Some(order) => source.order_by("age", order),
                    None => source,
                }
                .limit(limit)
                .id()
            }
        }
    }

    /// `ids` as the ID scalars a traversal over these elements returns.
    fn ids(self, ids: impl IntoIterator<Item = u64>) -> ExecutionValue {
        ExecutionValue::Scalars(
            ids.into_iter()
                .map(|id| match self {
                    Element::Node => ExecutionScalar::NodeId(id),
                    Element::Edge => ExecutionScalar::EdgeId(id),
                })
                .collect(),
        )
    }
}

/// The checked `createdAt` ranges, each with the fixture positions of the
/// `age` 9 rows it keeps: only the inclusive bound keeps the row at 100.
fn checked_ranges() -> [(Predicate, &'static [usize]); 2] {
    [
        (Predicate::gte("createdAt", 100), &[5, 7, 9, 11, 13]),
        (Predicate::gt("createdAt", 100), &[7, 9, 11, 13]),
    ]
}

/// The fixture positions of the `age` 8 rows either checked range keeps.
const AGE_EIGHT: [usize; 4] = [1, 6, 8, 12];

/// Limits below, at and across the tie-group boundary, and past the range.
const TIED_LIMITS: [usize; 8] = [1, 2, 4, 5, 6, 8, 9, 20];

/// The property driving each ordered intersection `traversal` plans to, in
/// plan order. Asserting it makes a planner change fail as a driver change
/// rather than as a result-order mismatch.
fn drivers<S: helix_ast::traversal::TraversalState>(
    db: &HelixDB,
    traversal: helix_ast::traversal::Traversal<S, helix_ast::traversal::ReadOnly>,
) -> Vec<String> {
    fn visit(value: &serde_json::Value, found: &mut Vec<String>) {
        found.extend(
            value
                .pointer("/driver/key/property")
                .and_then(serde_json::Value::as_str)
                .map(str::to_owned),
        );
        match value {
            serde_json::Value::Array(items) => items.iter().for_each(|item| visit(item, found)),
            serde_json::Value::Object(fields) => {
                fields.values().for_each(|field| visit(field, found))
            }
            serde_json::Value::Null
            | serde_json::Value::Bool(_)
            | serde_json::Value::Number(_)
            | serde_json::Value::String(_) => {}
        }
    }
    let batch = helix_ast::batch::read_batch()
        .var_as("result", traversal)
        .returning(["result"]);
    let plan = helix_planner::planning::plan_read_batch(
        &batch,
        &db.planner_context(context::ParamBindings::default()),
    )
    .unwrap();
    let mut found = Vec::new();
    visit(&serde_json::to_value(&plan).unwrap(), &mut found);
    found
}

#[tokio::test]
async fn reverse_limits_replace_tied_driver_rows_the_checked_range_rejects() {
    for element in [Element::Node, Element::Edge] {
        let (db, ids) = element
            .tied(&format!("tied-residual-reverse-{element:?}"))
            .await;
        // Every row but the `age` 2 one is in the driver range.
        let in_range = ids.len() - 1;
        for (checked, age_nine) in checked_ranges() {
            // `age` descending, ties by ascending ID. A reverse scan keeps
            // only the limit's lowest IDs of a tie group; when one of them
            // fails the checked range after others were dropped, the group
            // must be recovered without repeating an accepted row.
            let all = age_nine.iter().chain(&AGE_EIGHT).collect::<Vec<_>>();
            for limit in TIED_LIMITS {
                let traversal = || {
                    element.limited(
                        checked.clone(),
                        Some(helix_ast::traversal::Order::Desc),
                        limit,
                    )
                };
                let case = format!("{element:?} {checked:?} limit {limit}");
                assert_eq!(drivers(&db, traversal()), ["age"], "{case}");
                let (rows, _, rescans) = run(&db, traversal()).await;
                assert_eq!(
                    rows,
                    element.ids(all.iter().take(limit).map(|&&at| ids[at])),
                    "{case}"
                );
                // How a group is recovered is the scan's choice, so the exact
                // rescan count is not pinned here (`ordered_tests` pins the
                // mechanism). The contract: at most one rescan per tie group
                // the result reaches, and none when the limit covers the
                // whole driver range, since then no row is dropped.
                let reached = 1 + usize::from(limit > age_nine.len());
                let bound = if limit >= in_range { 0 } else { reached };
                assert!(rescans <= bound, "{case}: {rescans} rescans");
            }
        }
        db.close().await.unwrap();
    }
}

#[tokio::test]
async fn forward_limits_skip_tied_driver_rows_the_checked_range_rejects() {
    for element in [Element::Node, Element::Edge] {
        let (db, ids) = element
            .tied(&format!("tied-residual-forward-{element:?}"))
            .await;
        for (checked, age_nine) in checked_ranges() {
            // `age` ascending, ties by ascending ID: forward scans check each
            // row in order, so they never rescan.
            let all = AGE_EIGHT.iter().chain(age_nine).collect::<Vec<_>>();
            for limit in TIED_LIMITS {
                let expected = element.ids(all.iter().take(limit).map(|&&at| ids[at]));
                // Unordered, the bounded `age` range still drives forward.
                for order in [Some(helix_ast::traversal::Order::Asc), None] {
                    let traversal = || element.limited(checked.clone(), order, limit);
                    let case = format!("{element:?} {checked:?} {order:?} limit {limit}");
                    assert_eq!(drivers(&db, traversal()), ["age"], "{case}");
                    let (rows, _, rescans) = run(&db, traversal()).await;
                    assert_eq!(rows, expected, "{case}");
                    assert_eq!(rescans, 0, "{case}");
                }
            }
        }
        db.close().await.unwrap();
    }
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
        let (rows, reads, _) = run(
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

/// One unlimited two-range case: a predicate, written either way round, the
/// IDs it returns, and what it may read.
struct Unlimited {
    ranges: [Predicate; 2],
    expected: Vec<u64>,
    reads: Reads,
}

impl Unlimited {
    fn new(ranges: [Predicate; 2], expected: Vec<u64>, records: usize, entries: usize) -> Self {
        Self {
            ranges,
            expected,
            reads: Reads {
                records,
                entries,
                fallbacks: 0,
            },
        }
    }

    /// The case's predicate in both written orders.
    fn predicates(&self) -> [Predicate; 2] {
        let [first, second] = self.ranges.clone();
        [
            Predicate::and(vec![first.clone(), second.clone()]),
            Predicate::and(vec![second, first]),
        ]
    }
}

/// Without a limit, two ranges read the records of the smaller one, whichever
/// the query wrote first and whichever the planner made the driver.
///
/// The fixture has 200 numbered posts (`createdAt` 0..200, `age` its last
/// digit) plus three partial ones, so `age = 3` has 21 entries (20 numbered
/// and one without `createdAt`) and `createdAt >= 0` has 202. Before the
/// race, the one-value `age` range drove and the broad `createdAt` filter was
/// read in full first: 202 record reads plus one per row, in either written
/// order. Without the reordering, the first written range drove, so `age`
/// written second read its 21 entries' records plus one per matching row.
/// Raced, every case reads at most the smaller range's records.
#[tokio::test]
async fn unlimited_two_ranges_read_the_smaller_range_in_either_written_order() {
    let (db, ids) = aged_posts("unlimited-two-ranges", 200).await;
    let digits = |keep: &[i64]| {
        // Driver order: `age` ascending, ties by ascending ID.
        keep.iter()
            .flat_map(|digit| (*digit..200).step_by(10))
            .map(|created| ids[created as usize])
            .collect::<Vec<_>>()
    };
    for case in [
        // The one-value range is the smaller and drives: its 21 entries and
        // records, and as many entries of the raced `createdAt` index.
        Unlimited::new(
            [Predicate::gte("createdAt", 0), Predicate::eq("age", 3)],
            digits(&[3]),
            21,
            42,
        ),
        Unlimited::new(
            [
                Predicate::gte("createdAt", 0),
                Predicate::between("age", 3, 4),
            ],
            digits(&[3, 4]),
            41,
            82,
        ),
        // The width ranking misjudges: the half-open `createdAt` range holds
        // 10 entries, fewer than the driving point. Its index ends first, so
        // the driver reads its 21 entries and verifies only the one in both.
        Unlimited::new(
            [Predicate::gte("createdAt", 190), Predicate::eq("age", 3)],
            vec![ids[193]],
            1,
            31,
        ),
        // An empty raced range ends the race at once.
        Unlimited::new(
            [Predicate::gte("createdAt", 1000), Predicate::eq("age", 3)],
            Vec::new(),
            0,
            1,
        ),
    ] {
        for predicate in case.predicates() {
            let traversal = || g().n_with_label_where("Post", predicate.clone()).id();
            assert_eq!(drivers(&db, traversal()), ["age"], "{predicate:?}");
            let (rows, reads) = run_counted(&db, traversal()).await;
            assert_eq!(node_ids(rows), case.expected, "{predicate:?}");
            assert_eq!(reads, case.reads, "{predicate:?}");

            let (counted, count_reads) = run_counted(
                &db,
                g().n_with_label_where("Post", predicate.clone()).count(),
            )
            .await;
            assert_eq!(
                counted,
                ExecutionValue::Count(case.expected.len()),
                "{predicate:?}"
            );
            assert_eq!(count_reads, case.reads, "count {predicate:?}");
        }
    }
    db.close().await.unwrap();
}

/// An ordering picks the broad `createdAt` range as the driver; unlimited,
/// the smaller `age` range is raced and ends first, so only the driver
/// entries it holds are verified: 20 records, never the 202 the driver
/// holds. The entries are the driver's 202 and the raced 21.
#[tokio::test]
async fn unlimited_ordered_two_ranges_verify_only_the_smaller_range() {
    let (db, ids) = aged_posts("unlimited-ordered-two-ranges", 200).await;
    let ascending = (3..200)
        .step_by(10)
        .map(|created| ids[created as usize])
        .collect::<Vec<_>>();
    for predicate in Unlimited::new(
        [Predicate::gte("createdAt", 0), Predicate::eq("age", 3)],
        Vec::new(),
        0,
        0,
    )
    .predicates()
    {
        for (order, expected) in [
            (helix_ast::traversal::Order::Asc, ascending.clone()),
            (
                helix_ast::traversal::Order::Desc,
                ascending.iter().rev().copied().collect(),
            ),
        ] {
            let traversal = || {
                g().n_with_label_where("Post", predicate.clone())
                    .order_by("createdAt", order)
                    .id()
            };
            let case = format!("{predicate:?} {order:?}");
            assert_eq!(drivers(&db, traversal()), ["createdAt"], "{case}");
            let (rows, reads) = run_counted(&db, traversal()).await;
            assert_eq!(node_ids(rows), expected, "{case}");
            assert_eq!(
                reads,
                Reads {
                    records: 20,
                    entries: 223,
                    fallbacks: 0
                },
                "{case}"
            );
        }
    }
    db.close().await.unwrap();
}

/// A union of two-range intersections resolves each intersection to IDs
/// eagerly; each one races its ranges too.
#[tokio::test]
async fn unlimited_two_ranges_in_a_union_read_the_smaller_ranges() {
    let (db, ids) = aged_posts("unlimited-two-ranges-union", 200).await;
    let predicate = Predicate::or(vec![
        Predicate::and(vec![
            Predicate::gte("createdAt", 0),
            Predicate::eq("age", 3),
        ]),
        Predicate::and(vec![
            Predicate::eq("age", 4),
            Predicate::lt("createdAt", 50),
        ]),
    ]);
    let (rows, reads) =
        run_counted(&db, g().n_with_label_where("Post", predicate.clone()).id()).await;
    let mut rows = node_ids(rows);
    rows.sort_unstable();
    let mut expected = (3..200)
        .step_by(10)
        .chain((4..50).step_by(10))
        .map(|created| ids[created as usize])
        .collect::<Vec<_>>();
    expected.sort_unstable();
    assert_eq!(rows, expected, "{predicate:?}");
    // `age = 3` as before (21 records, 42 entries); `age = 4` has 20 entries
    // and `createdAt < 50` 52, so `age` ends first: 20 records, 40 entries.
    assert_eq!(
        reads,
        Reads {
            records: 41,
            entries: 82,
            fallbacks: 0
        }
    );
    db.close().await.unwrap();
}

/// Edges race their ranges as nodes do: `weight = 7` has 10 entries and
/// `since >= 0` 100, written either way round.
#[tokio::test]
async fn unlimited_two_edge_ranges_read_the_smaller_range_in_either_written_order() {
    let db = test_support::open_db_with_config(
        test_support::in_memory_config("unlimited-two-edge-ranges")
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
    let sevens = (7..100).step_by(10).map(|at| edges[at]).collect::<Vec<_>>();
    for case in [
        Unlimited::new(
            [Predicate::gte("since", 0), Predicate::eq("weight", 7)],
            sevens.clone(),
            10,
            20,
        ),
        // The half-open range is the smaller: 5 entries, then the driver's 10.
        Unlimited::new(
            [Predicate::gte("since", 95), Predicate::eq("weight", 7)],
            vec![edges[97]],
            1,
            15,
        ),
    ] {
        for predicate in case.predicates() {
            let traversal = || g().e_with_label_where("FOLLOWS", predicate.clone()).id();
            assert_eq!(drivers(&db, traversal()), ["weight"], "{predicate:?}");
            let (rows, reads) = run_counted(&db, traversal()).await;
            let ExecutionValue::Scalars(rows) = rows else {
                panic!("expected id scalars");
            };
            assert_eq!(
                rows,
                case.expected
                    .iter()
                    .map(|&id| ExecutionScalar::EdgeId(id))
                    .collect::<Vec<_>>(),
                "{predicate:?}"
            );
            assert_eq!(reads, case.reads, "{predicate:?}");

            let (counted, count_reads) = run_counted(
                &db,
                g().e_with_label_where("FOLLOWS", predicate.clone()).count(),
            )
            .await;
            assert_eq!(
                counted,
                ExecutionValue::Count(case.expected.len()),
                "{predicate:?}"
            );
            assert_eq!(count_reads, case.reads, "count {predicate:?}");
        }
    }
    db.close().await.unwrap();
}

/// Two broad ranges whose driver entries outgrow the race's buffer still
/// return every row once, reading only the driver entries past the buffer
/// again: `body` holds 60 values of 40 KB, of which 1 MB, 26 entries, is
/// buffered.
#[tokio::test]
async fn unlimited_two_ranges_buffer_a_bounded_part_of_the_driver() {
    let db = test_support::open_db_with_config(
        test_support::in_memory_config("unlimited-large-ranges")
            .with_range_index("Post", "createdAt")
            .with_range_index("Post", "body"),
    )
    .await;
    let mut ids = Vec::new();
    for created in 0..60_i64 {
        ids.push(
            test_support::add_node_with_properties(
                &db,
                "Post",
                vec![
                    ("createdAt", PropertyValue::I64(created)),
                    (
                        "body",
                        // Ties of ten, in descending creation order.
                        PropertyValue::from(format!(
                            "{:03}{}",
                            6 - created / 10,
                            "x".repeat(40 * 1024)
                        )),
                    ),
                ],
            )
            .await,
        );
    }
    let predicate = Predicate::and(vec![
        Predicate::gte("body", "0"),
        Predicate::gte("createdAt", 0),
    ]);
    let ascending = (0..6)
        .rev()
        .flat_map(|tie| ids[tie * 10..][..10].to_vec())
        .collect::<Vec<_>>();
    for (order, expected) in [
        (helix_ast::traversal::Order::Asc, ascending),
        (helix_ast::traversal::Order::Desc, ids.clone()),
    ] {
        let traversal = || {
            g().n_with_label_where("Post", predicate.clone())
                .order_by("body", order)
                .id()
        };
        assert_eq!(drivers(&db, traversal()), ["body"], "{order:?}");
        let (rows, reads) = run_counted(&db, traversal()).await;
        assert_eq!(node_ids(rows), expected, "{order:?}");
        assert_eq!(
            reads,
            Reads {
                records: 60,
                entries: 60 + 60 + 34,
                fallbacks: 0
            },
            "{order:?}"
        );
    }
    let (counted, _) = run_counted(&db, g().n_with_label_where("Post", predicate).count()).await;
    assert_eq!(counted, ExecutionValue::Count(60));
    db.close().await.unwrap();
}

/// Every raced range joins the race, and the first index to end, wherever it
/// sits among the filters, is the set the driver checks.
///
/// `age = 3` drives (20 entries), `createdAt >= 0` (200) and `score >= 19`
/// (10) are raced in that order: after 10 rounds the driver and `createdAt`
/// read an 11th entry and `score` ends, so the driver reads its other 9
/// entries and verifies only the one `score` holds.
#[tokio::test]
async fn unlimited_three_ranges_check_the_first_raced_index_to_end() {
    let db = test_support::open_db_with_config(
        test_support::in_memory_config("unlimited-three-ranges")
            .with_range_index("Post", "createdAt")
            .with_range_index("Post", "age")
            .with_range_index("Post", "score"),
    )
    .await;
    let mut ids = Vec::new();
    for created in 0..200_i64 {
        ids.push(
            test_support::add_node_with_properties(
                &db,
                "Post",
                vec![
                    ("createdAt", PropertyValue::I64(created)),
                    ("age", PropertyValue::I64(created % 10)),
                    ("score", PropertyValue::I64(created / 10)),
                ],
            )
            .await,
        );
    }
    let predicate = Predicate::and(vec![
        Predicate::gte("createdAt", 0),
        Predicate::eq("age", 3),
        Predicate::gte("score", 19),
    ]);
    let traversal = || g().n_with_label_where("Post", predicate.clone()).id();
    assert_eq!(drivers(&db, traversal()), ["age"]);
    let (rows, reads) = run_counted(&db, traversal()).await;
    assert_eq!(node_ids(rows), [ids[193]]);
    assert_eq!(
        reads,
        Reads {
            records: 1,
            entries: 41,
            fallbacks: 0
        }
    );
    db.close().await.unwrap();
}

/// `User` nodes with `age` and `score` 0..`count`, each tenth without a
/// `tenant`, those one past a multiple of 50 in tenant `b` and the rest in
/// tenant `a`, with an equality index on `tenant` and range indexes on `age`
/// and `score`. Returns the IDs of the users, in order.
async fn tenant_users(name: &str, count: i64) -> (HelixDB, Vec<u64>) {
    let db = test_support::open_db_with_config(
        test_support::in_memory_config(name)
            .with_equality_index("User", "tenant")
            .with_range_index("User", "age")
            .with_range_index("User", "score"),
    )
    .await;
    let mut ids = Vec::new();
    for age in 0..count {
        let tenant = (age % 10 != 0).then(|| {
            (
                "tenant",
                PropertyValue::from(["a", "b"][usize::from(age % 50 == 1)]),
            )
        });
        ids.push(
            test_support::add_node_with_properties(
                &db,
                "User",
                [
                    ("age", PropertyValue::I64(age)),
                    ("score", PropertyValue::I64(age)),
                ]
                .into_iter()
                .chain(tenant)
                .collect(),
            )
            .await,
        );
    }
    (db, ids)
}

/// A runtime equality whose value no index holds, beside a range, is checked
/// on the records the range scan reads: a null or an unindexable value,
/// planned before the value is known or in a `for_each` body. A count and its
/// query's rows read no row of the label outside the range, so their reads
/// stay the same as the label grows, and a limit stops them early. A second,
/// wider range is raced, so its records are not read. A value the index
/// cannot encode reads nothing. Each count and its rows are those the query
/// returns.
#[tokio::test]
async fn equalities_no_index_holds_beside_a_range_read_only_the_range() {
    let param = ir::NonEmptyString::new("t").unwrap();
    let mixed = PropertyValue::Array(vec!["a".into(), 1_i64.into()]);
    for count in [40_i64, 80] {
        let (db, ids) = tenant_users(&format!("unindexed-equality-range-{count}"), count).await;
        // The range keeps the last 20 users; two of them have no tenant.
        let from = count - 20;
        let missing = (from..count)
            .filter(|age| age % 10 == 0)
            .map(|age| ids[age as usize])
            .collect::<Vec<_>>();
        let unbound = db.planner_context(context::ParamBindings::default());
        let runtime = || Predicate::eq_param("tenant", "t");
        let narrow = || Predicate::gte("age", from);
        // The records each query reads: the first null (the range's first
        // row), then two rows with a tenant, read together. Those pay for the
        // whole of the two-value tenant index, which rules out every other row
        // with a tenant, and the second null is read last. Under a limit of
        // two, rows are read one at a time, so one row with a tenant is read.
        // The index rejects a mixed array on write, so no row holds one and
        // nothing is read.
        for (name, predicates, value, expected, [counted, first_counted, rows, first_rows]) in [
            (
                "null",
                vec![runtime(), narrow()],
                PropertyValue::Null,
                &missing,
                [4, 1, 4, 3],
            ),
            (
                "null beside a wide range",
                vec![runtime(), narrow(), Predicate::gte("score", 0_i64)],
                PropertyValue::Null,
                &missing,
                [4, 1, 4, 3],
            ),
            (
                "mixed",
                vec![runtime(), narrow()],
                mixed.clone(),
                &Vec::new(),
                [0; 4],
            ),
        ] {
            let predicate = Predicate::and(predicates);
            let bindings = context::ParamBindings::default().with_value(param.clone(), value);
            // A `for_each` body plans its supplied value as a runtime one.
            let mut late_bound = db.planner_context(bindings.clone());
            late_bound.late_bound_params.insert(param.clone());
            let users = || g().n_with_label_where("User", predicate.clone());
            for planned in [&unbound, &late_bound] {
                let case = format!("{name} {:?} at {count}", planned.late_bound_params);
                for (query, traversal, kept, records) in [
                    ("count", users().count(), expected.len(), counted),
                    ("limit(1).count", users().limit(1).count(), 1, first_counted),
                ] {
                    let (value, reads, label_rows) =
                        run_bound(&db, planned, bindings.clone(), traversal).await;
                    assert_eq!(
                        value,
                        ExecutionValue::Count(expected.len().min(kept)),
                        "{case} {query}"
                    );
                    assert_eq!(
                        (label_rows, reads.records),
                        (0, records),
                        "{case} {query}: label rows and range records read"
                    );
                }
                for (query, traversal, kept, records) in [
                    ("id", users().id(), expected.len(), rows),
                    ("limit(2).id", users().limit(2).id(), 2, first_rows),
                ] {
                    let (value, reads, label_rows) =
                        run_bound(&db, planned, bindings.clone(), traversal).await;
                    assert_eq!(
                        node_ids(value),
                        expected.iter().copied().take(kept).collect::<Vec<_>>(),
                        "{case} {query}"
                    );
                    assert_eq!(
                        (label_rows, reads.records),
                        (0, records),
                        "{case} {query}: label rows and range records read"
                    );
                }
            }
        }
        db.close().await.unwrap();
    }
}

/// Beside a null, a range over every user reads the records of the users
/// without a tenant and of as many others as it takes to read the tenant
/// index at sixteen of its rows per record, however wide the range is. A limit
/// with too few matching rows costs no more, in either direction, and one its
/// first row meets reads nothing else.
#[tokio::test]
async fn a_null_beside_a_wide_range_reads_a_bounded_number_of_other_rows() {
    let param = ir::NonEmptyString::new("t").unwrap();
    let bindings = context::ParamBindings::default().with_value(param, PropertyValue::Null);
    for (count, tenants) in [(200_i64, 3_i64), (400, 3), (400, 150)] {
        let db = test_support::open_db_with_config(
            test_support::in_memory_config(&format!("unindexed-wide-range-{count}-{tenants}"))
                .with_equality_index("User", "tenant")
                .with_range_index("User", "age"),
        )
        .await;
        let mut ids = Vec::new();
        for age in 0..count {
            let tenant = (age % 100 != 0)
                .then(|| ("tenant", PropertyValue::from(format!("t{}", age % tenants))));
            ids.push(
                test_support::add_node_with_properties(
                    &db,
                    "User",
                    std::iter::once(("age", PropertyValue::I64(age)))
                        .chain(tenant)
                        .collect(),
                )
                .await,
            );
        }
        let missing = ids.iter().copied().step_by(100).collect::<Vec<_>>();
        let latest = missing.iter().rev().copied().collect::<Vec<_>>();
        let unbound = db.planner_context(context::ParamBindings::default());
        let users = || {
            g().n_with_label_where(
                "User",
                Predicate::and(vec![
                    Predicate::eq_param("tenant", "t"),
                    Predicate::gte("age", 0_i64),
                ]),
            )
        };
        // Sixteen rows of the index are read for each rejected record, and the
        // last payment finds its end. Up to fifteen more records are read
        // together with the one that pays last.
        let one_at_a_time = usize::try_from(tenants).unwrap() / 16 + 1;
        let expected = missing.len() + one_at_a_time;
        let (counted, reads, label_rows) =
            run_bound(&db, &unbound, bindings.clone(), users().count()).await;
        assert_eq!(counted, ExecutionValue::Count(missing.len()));
        assert_eq!(label_rows, 0);
        assert!(
            (expected..expected + 16).contains(&reads.records),
            "{count} users, {tenants} tenants: {reads:?}"
        );
        assert!(
            reads.entries <= usize::try_from(count + tenants).unwrap(),
            "{reads:?}"
        );
        let descending = || users().order_by("age", helix_ast::traversal::Order::Desc);
        for (traversal, rows) in [
            (users().id(), &missing),
            (users().limit(100).id(), &missing),
            (descending().id(), &latest),
            (descending().limit(100).id(), &latest),
        ] {
            let (found, reads, _) = run_bound(&db, &unbound, bindings.clone(), traversal).await;
            assert_eq!(&node_ids(found), rows);
            assert!(
                (expected..expected + 16).contains(&reads.records),
                "{count} users, {tenants} tenants: {reads:?}"
            );
        }
        // The first user matches, so a limit of one never opens the index.
        let (first, reads, _) =
            run_bound(&db, &unbound, bindings.clone(), users().limit(1).id()).await;
        assert_eq!(node_ids(first), missing[..1]);
        assert_eq!((reads.records, reads.entries), (1, 1));
        db.close().await.unwrap();
    }
}

/// A query that needs one row stops soon after it, though it may read a few
/// rows ahead: with the first null early and the others at the far end of the
/// range, `exists` and a filter with a limit read neither the entries nor the
/// records between them.
#[tokio::test]
async fn a_query_for_one_row_beside_a_null_does_not_read_the_whole_range() {
    let bindings = context::ParamBindings::default()
        .with_value(ir::NonEmptyString::new("t").unwrap(), PropertyValue::Null);
    let db = test_support::open_db_with_config(
        test_support::in_memory_config("unindexed-one-row")
            .with_equality_index("User", "tenant")
            .with_range_index("User", "age"),
    )
    .await;
    let mut first = None;
    for age in 0..600_i64 {
        let tenant = (age != 20 && age < 597).then(|| ("tenant", PropertyValue::from("a")));
        let id = test_support::add_node_with_properties(
            &db,
            "User",
            [
                ("age", PropertyValue::I64(age)),
                ("name", PropertyValue::from(format!("user {age}"))),
            ]
            .into_iter()
            .chain(tenant)
            .collect(),
        )
        .await;
        first = first.or((age == 20).then_some(id));
    }
    let first = first.expect("a user aged 20");
    let unbound = db.planner_context(context::ParamBindings::default());
    let users = || {
        g().n_with_label_where(
            "User",
            Predicate::and(vec![
                Predicate::eq_param("tenant", "t"),
                Predicate::gte("age", 0_i64),
            ]),
        )
    };
    let named = || Predicate::eq("name", "user 20");
    let ordered = || users().order_by("age", helix_ast::traversal::Order::Asc);
    let mut runs = vec![run_bound(&db, &unbound, bindings.clone(), users().exists()).await];
    assert_eq!(runs[0].0, ExecutionValue::Bool(true));
    for traversal in [
        users().where_(named()).limit(1).id(),
        ordered().where_(named()).limit(1).id(),
        users().limit(1).id(),
    ] {
        let run = run_bound(&db, &unbound, bindings.clone(), traversal).await;
        assert_eq!(node_ids(run.0.clone()), [first]);
        runs.push(run);
    }
    for (at, (_, reads, label_rows)) in runs.into_iter().enumerate() {
        // The first user's record pays for the one-value tenant index. Then
        // 20 entries are skipped, and at most as many read ahead as before.
        assert_eq!((reads.records, label_rows), (2, 0), "query {at}");
        assert!(reads.entries <= 43, "query {at}: {reads:?}");
    }
    db.close().await.unwrap();
}

/// Elements of one kind and the properties each holds, kept beside the
/// database to filter row by row.
struct Rows {
    nodes: bool,
    rows: Vec<(u64, std::collections::BTreeMap<&'static str, PropertyValue>)>,
}

impl Rows {
    /// The query for `predicates` over the label of these rows.
    fn count_and_ids(
        &self,
        predicates: &[Predicate],
        order: helix_ast::traversal::Order,
        limit: Option<usize>,
    ) -> [helix_ast::batch::ReadBatch; 2] {
        let batch = helix_ast::batch::read_batch;
        let predicate = Predicate::and(predicates.to_vec());
        if self.nodes {
            let rows = || g().n_with_label_where("Row", predicate.clone());
            let ordered = rows().order_by("age", order);
            return match limit {
                Some(limit) => [
                    batch().var_as("result", rows().limit(limit).count()),
                    batch().var_as("result", ordered.limit(limit).id()),
                ],
                None => [
                    batch().var_as("result", rows().count()),
                    batch().var_as("result", ordered.id()),
                ],
            }
            .map(|batch| batch.returning(["result"]));
        }
        let rows = || g().e_with_label_where("Row", predicate.clone());
        let ordered = rows().order_by("age", order);
        match limit {
            Some(limit) => [
                batch().var_as("result", rows().limit(limit).count()),
                batch().var_as("result", ordered.limit(limit).id()),
            ],
            None => [
                batch().var_as("result", rows().count()),
                batch().var_as("result", ordered.id()),
            ],
        }
        .map(|batch| batch.returning(["result"]))
    }

    /// The IDs of the rows `keep` admits, by `age` and then ascending ID.
    fn filtered(
        &self,
        keep: impl Fn(&std::collections::BTreeMap<&'static str, PropertyValue>) -> bool,
        order: helix_ast::traversal::Order,
    ) -> Vec<u64> {
        let mut kept = self
            .rows
            .iter()
            .filter(|(_, properties)| keep(properties))
            .map(|(id, properties)| (integer(properties, "age"), *id))
            .collect::<Vec<_>>();
        kept.sort_unstable_by_key(|(age, id)| match order {
            helix_ast::traversal::Order::Asc => (*age, *id),
            helix_ast::traversal::Order::Desc => (-age, *id),
        });
        kept.into_iter().map(|(_, id)| id).collect()
    }
}

fn integer(
    properties: &std::collections::BTreeMap<&'static str, PropertyValue>,
    name: &str,
) -> i64 {
    let Some(PropertyValue::I64(value)) = properties.get(name) else {
        panic!("every row has an integer {name}");
    };
    *value
}

fn element_ids(value: ExecutionValue) -> Vec<u64> {
    let ExecutionValue::Scalars(scalars) = value else {
        panic!("expected id scalars, got {value:?}");
    };
    scalars
        .into_iter()
        .map(|scalar| match scalar {
            ExecutionScalar::NodeId(id) | ExecutionScalar::EdgeId(id) => id,
            other @ (ExecutionScalar::String(_)
            | ExecutionScalar::Value(_)
            | ExecutionScalar::Object(_)) => panic!("expected an id, got {other:?}"),
        })
        .collect()
}

/// SplitMix64, so a failing case is reproduced by its seed.
struct Random(u64);

impl Random {
    fn below(&mut self, bound: i64) -> i64 {
        self.0 = self.0.wrapping_add(0x9E37_79B9_7F4A_7C15);
        let mut value = self.0;
        value = (value ^ (value >> 30)).wrapping_mul(0xBF58_476D_1CE4_E5B9);
        value = (value ^ (value >> 27)).wrapping_mul(0x94D0_49BB_1331_11EB);
        i64::try_from((value ^ (value >> 31)) % u64::try_from(bound).unwrap()).unwrap()
    }
}

/// 640 rows of one kind, more than a wide range beside an equality reads one
/// block at a time: `age` and `score` 0..30 with ties, and each of `tenant` (a
/// few values), `team` (many) and `code` (unique) on some rows only, all
/// indexed.
async fn random_rows(name: &str, nodes: bool, random: &mut Random) -> (HelixDB, Rows) {
    let config = test_support::in_memory_config(name);
    let db = test_support::open_db_with_config(if nodes {
        config
            .with_equality_index("Row", "tenant")
            .with_equality_index("Row", "team")
            .with_unique_equality_index("Row", "code")
            .with_range_index("Row", "age")
            .with_range_index("Row", "score")
    } else {
        config
            .with_edge_equality_index("Row", "tenant")
            .with_edge_equality_index("Row", "team")
            .with_edge_unique_equality_index("Row", "code")
            .with_edge_range_index("Row", "age")
            .with_edge_range_index("Row", "score")
    })
    .await;
    let mut rows = Vec::new();
    for at in 0..640_i64 {
        let mut properties = std::collections::BTreeMap::from([
            ("age", PropertyValue::I64(random.below(30))),
            ("score", PropertyValue::I64(random.below(30))),
        ]);
        if random.below(8) != 0 {
            properties.insert("tenant", format!("t{}", random.below(4)).into());
        }
        if random.below(4) != 0 {
            properties.insert("team", format!("m{}", random.below(60)).into());
        }
        if random.below(2) != 0 {
            properties.insert("code", format!("c{at}").into());
        }
        rows.push(properties);
    }
    // Written together, the rows share WAL flushes. Edges that share an end
    // would conflict.
    let ids = futures::future::join_all(rows.iter().map(|properties| {
        let (db, stored) = (&db, properties.clone().into_iter().collect());
        async move {
            if nodes {
                return test_support::add_node_with_properties(db, "Row", stored).await;
            }
            let from = test_support::add_node_with_properties(db, "End", Vec::new()).await;
            let to = test_support::add_node_with_properties(db, "End", Vec::new()).await;
            test_support::add_edge_with_properties(db, from, to, "Row", stored).await
        }
    }))
    .await;
    let rows = ids.into_iter().zip(rows).collect();
    (db, Rows { nodes, rows })
}

/// Random conjunctions of null equalities, over a few-valued, a many-valued
/// and a unique index, with one or two ranges return the rows a filter over
/// every row keeps: nodes and edges, counted and by `age` in both directions
/// with ties, with and without a limit. Wide ranges read far fewer records
/// than they keep.
#[tokio::test]
async fn random_nulls_beside_ranges_return_the_rows_a_per_row_filter_keeps() {
    let param = ir::NonEmptyString::new("t").unwrap();
    let bindings = context::ParamBindings::default().with_value(param, PropertyValue::Null);
    for nodes in [true, false] {
        let mut random = Random(u64::from(nodes) + 1);
        let (db, rows) = random_rows(&format!("random-nulls-{nodes}"), nodes, &mut random).await;
        let unbound = db.planner_context(context::ParamBindings::default());
        let mut read = 0;
        let mut in_range = 0;
        for case in 0..60 {
            let from = random.below(20);
            let to = from + 1 + random.below(30);
            let score = (random.below(3) == 0).then(|| random.below(30));
            let nulls = [
                &["tenant"][..],
                &["team"],
                &["code"],
                &["tenant", "team"],
                &["code", "tenant"],
                &["tenant", "team", "code"],
            ][usize::try_from(random.below(6)).unwrap()];
            let order = [
                helix_ast::traversal::Order::Asc,
                helix_ast::traversal::Order::Desc,
            ][usize::try_from(random.below(2)).unwrap()];
            let limit =
                (random.below(2) == 0).then(|| usize::try_from(random.below(20)).unwrap() + 1);
            let predicates = nulls
                .iter()
                .map(|name| Predicate::eq_param(*name, "t"))
                .chain([Predicate::gte("age", from), Predicate::lt("age", to)])
                .chain(score.map(|score| Predicate::gte("score", score)))
                .collect::<Vec<_>>();
            let case = format!("case {case}: {predicates:?} {order:?} {limit:?}");
            let ranges = |properties: &std::collections::BTreeMap<&'static str, _>| {
                (from..to).contains(&integer(properties, "age"))
                    && score.is_none_or(|score| integer(properties, "score") >= score)
            };
            let mut expected = rows.filtered(
                |properties| {
                    ranges(properties) && nulls.iter().all(|name| !properties.contains_key(name))
                },
                order,
            );
            expected.truncate(limit.unwrap_or(usize::MAX));
            let [count, ids] = rows.count_and_ids(&predicates, order, limit);
            let (counted, _, counted_label_rows) =
                run_batch(&db, &unbound, bindings.clone(), &count).await;
            assert_eq!(counted, ExecutionValue::Count(expected.len()), "{case}");
            let (found, reads, label_rows) = run_batch(&db, &unbound, bindings.clone(), &ids).await;
            assert_eq!(element_ids(found), expected, "{case}");
            // A plan looks a unique value up and checks the range on its rows,
            // so a null looked up there does read the label.
            if nulls.contains(&"code") {
                continue;
            }
            assert_eq!((counted_label_rows, label_rows), (0, 0), "{case}");
            if limit.is_none() {
                read += reads.records;
                in_range += rows.filtered(ranges, order).len();
            }
        }
        assert!(2 * read < in_range, "{read} records for {in_range} rows");
        db.close().await.unwrap();
    }
}

/// A write request's own count sees the properties it set and removed before
/// it, for nodes and edges: rows it gave a tenant are ruled out by the index
/// or their record, and rows it took one from are counted.
#[tokio::test]
async fn nulls_beside_a_range_see_the_writes_of_their_own_request() {
    let param = ir::NonEmptyString::new("t").unwrap();
    let bindings = context::ParamBindings::default().with_value(param, PropertyValue::Null);
    for nodes in [true, false] {
        let (db, rows) = random_rows(&format!("own-writes-{nodes}"), nodes, &mut Random(7)).await;
        let unbound = db.planner_context(context::ParamBindings::default());
        // Rows aged 3 lose their tenant, rows aged 5 gain one, and rows aged 4
        // move past every other, into the part of the range opened again.
        let batch = helix_ast::batch::write_batch();
        let predicate = Predicate::and(vec![
            Predicate::eq_param("tenant", "t"),
            Predicate::gte("age", 0_i64),
        ]);
        let batch = if nodes {
            let aged = |age: i64| g().n_with_label_where("Row", Predicate::eq("age", age));
            batch
                .var_as("removed", aged(3).remove_property("tenant"))
                .var_as("set", aged(5).set_property("tenant", "new"))
                .var_as("moved", aged(4).set_property("age", 100_i64))
                .var_as("result", g().n_with_label_where("Row", predicate).id())
        } else {
            let aged = |age: i64| g().e_with_label_where("Row", Predicate::eq("age", age));
            batch
                .var_as("removed", aged(3).remove_property("tenant"))
                .var_as("set", aged(5).set_property("tenant", "new"))
                .var_as("moved", aged(4).set_property("age", 100_i64))
                .var_as("result", g().e_with_label_where("Row", predicate).id())
        }
        .returning(["result"]);
        let plan = helix_planner::planning::plan_write_batch(&batch, &unbound).unwrap();
        let mut found = element_ids(
            db.execute(&plan, bindings.clone())
                .await
                .unwrap()
                .last
                .expect("root result"),
        );
        found.sort_unstable();
        let mut expected = rows
            .rows
            .iter()
            .filter(|(_, properties)| match integer(properties, "age") {
                3 => true,
                5 => false,
                _ => !properties.contains_key("tenant"),
            })
            .map(|(id, _)| *id)
            .collect::<Vec<_>>();
        expected.sort_unstable();
        assert_eq!(found, expected, "nodes: {nodes}");
        assert_ne!(
            expected,
            rows.filtered(
                |properties| !properties.contains_key("tenant"),
                helix_ast::traversal::Order::Asc
            ),
            "the writes change the rows"
        );
        db.close().await.unwrap();
    }
}

/// A plan made where both equality indexes are Active runs where one of them
/// is dropped. The rows that one would rule out are checked on their records,
/// and those records still pay for reading the other index, so the rows it
/// holds are not read.
#[tokio::test]
async fn a_dropped_index_does_not_keep_another_from_ruling_rows_out() {
    let config = |name| {
        test_support::in_memory_config(name)
            .with_equality_index("User", "team")
            .with_range_index("User", "age")
    };
    let planned = test_support::open_db_with_config(
        config("dropped-equality-planned").with_equality_index("User", "tenant"),
    )
    .await;
    let db = test_support::open_db_with_config(config("dropped-equality-run")).await;
    // Every user has a tenant, and all but the last ten a team.
    for age in 0..100_i64 {
        test_support::add_node_with_properties(
            &db,
            "User",
            [
                ("age", PropertyValue::I64(age)),
                ("tenant", PropertyValue::from("a")),
            ]
            .into_iter()
            .chain((age < 90).then(|| ("team", PropertyValue::from("m"))))
            .collect(),
        )
        .await;
    }
    let bindings = context::ParamBindings::default()
        .with_value(ir::NonEmptyString::new("t").unwrap(), PropertyValue::Null);
    let users = |properties: &[&str]| {
        g().n_with_label_where(
            "User",
            Predicate::and(
                properties
                    .iter()
                    .map(|name| Predicate::eq_param(*name, "t"))
                    .chain([Predicate::gte("age", 0_i64)])
                    .collect(),
            ),
        )
    };
    let unbound = planned.planner_context(context::ParamBindings::default());
    for (properties, records) in [
        // No index: every user's record is read.
        (&["tenant"][..], 100),
        // The first user pays for the team index, which leaves the last ten.
        (&["tenant", "team"], 11),
        (&["team", "tenant"], 11),
    ] {
        let (counted, reads, label_rows) =
            run_bound(&db, &unbound, bindings.clone(), users(properties).count()).await;
        assert_eq!(counted, ExecutionValue::Count(0), "{properties:?}");
        assert_eq!((reads.records, label_rows), (records, 0), "{properties:?}");
    }
    planned.close().await.unwrap();
    db.close().await.unwrap();
}

/// A count whose equality value an index holds keeps reading the range in
/// order beside it, testing the value before it reads a record: beside a
/// range over every user it reads the records of only the users it counts,
/// and a limit stops it at the limit.
#[tokio::test]
async fn indexed_equalities_beside_a_wide_range_read_only_the_rows_they_count() {
    let (db, ids) = tenant_users("indexed-equality-wide-range", 100).await;
    let param = ir::NonEmptyString::new("t").unwrap();
    let bindings = context::ParamBindings::default().with_value(param.clone(), "b");
    let mut late_bound = db.planner_context(bindings.clone());
    late_bound.late_bound_params.insert(param.clone());
    let unbound = db.planner_context(context::ParamBindings::default());
    let users = || {
        g().n_with_label_where(
            "User",
            Predicate::and(vec![
                Predicate::eq_param("tenant", "t"),
                Predicate::gte("age", 0_i64),
            ]),
        )
    };
    for planned in [&unbound, &late_bound] {
        let case = &planned.late_bound_params;
        let (rows, ..) = run_bound(&db, planned, bindings.clone(), users().id()).await;
        assert_eq!(node_ids(rows), [ids[1], ids[51]], "{case:?}");
        for (traversal, expected) in [(users().count(), 2), (users().limit(1).count(), 1)] {
            let (counted, reads, label_rows) =
                run_bound(&db, planned, bindings.clone(), traversal).await;
            assert_eq!(counted, ExecutionValue::Count(expected), "{case:?}");
            assert_eq!(
                (reads.records, label_rows),
                (expected, 0),
                "{case:?}: {reads:?}"
            );
        }
    }
    db.close().await.unwrap();
}

/// A reverse scan beside a null runtime equality returns the rows a per-row
/// filter keeps, `age` descending and ties by ascending ID, at limits below,
/// at and across tie groups. Checked on records, the equality rejects tied
/// rows, so a whole tie group is held rather than the last few a limit needs,
/// and none is scanned again.
#[tokio::test]
async fn reverse_limits_beside_an_unindexed_equality_keep_tied_rows_in_id_order() {
    let db = test_support::open_db_with_config(
        test_support::in_memory_config("unindexed-equality-reverse-ties")
            .with_equality_index("User", "tenant")
            .with_range_index("User", "age"),
    )
    .await;
    // Four users to each `age` 0..6; each third has no tenant.
    let mut ids = Vec::new();
    for at in 0..24_i64 {
        ids.push(
            test_support::add_node_with_properties(
                &db,
                "User",
                std::iter::once(("age", PropertyValue::I64(at / 4)))
                    .chain((at % 3 != 0).then(|| ("tenant", PropertyValue::from("a"))))
                    .collect(),
            )
            .await,
        );
    }
    let expected = [21, 18, 12, 15, 9, 6, 0, 3].map(|at| ids[at]);
    let param = ir::NonEmptyString::new("t").unwrap();
    let bindings = context::ParamBindings::default().with_value(param.clone(), PropertyValue::Null);
    let mut late_bound = db.planner_context(bindings.clone());
    late_bound.late_bound_params.insert(param.clone());
    let unbound = db.planner_context(context::ParamBindings::default());
    let users = || {
        g().n_with_label_where(
            "User",
            Predicate::and(vec![
                Predicate::eq_param("tenant", "t"),
                Predicate::gte("age", 0_i64),
            ]),
        )
        .order_by("age", helix_ast::traversal::Order::Desc)
    };
    for limit in [1, 2, 3, 4, 5, 8, 20] {
        assert_eq!(
            drivers(&db, users().limit(limit).id()),
            ["age"],
            "limit {limit}"
        );
        for planned in [&unbound, &late_bound] {
            let case = format!("limit {limit} {:?}", planned.late_bound_params);
            let (rows, reads, _) =
                run_bound(&db, planned, bindings.clone(), users().limit(limit).id()).await;
            assert_eq!(
                node_ids(rows),
                expected.iter().copied().take(limit).collect::<Vec<_>>(),
                "{case}"
            );
            assert_eq!(reads.fallbacks, 0, "{case}");
            let (counted, ..) =
                run_bound(&db, planned, bindings.clone(), users().limit(limit).count()).await;
            assert_eq!(
                counted,
                ExecutionValue::Count(expected.len().min(limit)),
                "{case}"
            );
        }
    }
    db.close().await.unwrap();
}

/// The edge counterpart of
/// [`equalities_no_index_holds_beside_a_range_read_only_the_range`]: a null
/// edge equality beside an edge range is checked on the records of the two edges
/// without a kind and of the two whose rejection pays for reading the edge
/// index, and reads no other edge of the label. A value the edge index cannot
/// encode reads nothing.
#[tokio::test]
async fn edge_equalities_no_index_holds_beside_a_range_read_only_the_range() {
    let param = ir::NonEmptyString::new("k").unwrap();
    for count in [40_i64, 80] {
        let db = test_support::open_db_with_config(
            test_support::in_memory_config(&format!("unindexed-edge-equality-range-{count}"))
                .with_edge_equality_index("FOLLOWS", "kind")
                .with_edge_range_index("FOLLOWS", "since"),
        )
        .await;
        let from = test_support::add_node_with_properties(&db, "User", Vec::new()).await;
        let to = test_support::add_node_with_properties(&db, "User", Vec::new()).await;
        let mut edges = Vec::new();
        for since in 0..count {
            let kind = (since % 10 != 0).then(|| ("kind", PropertyValue::from("friend")));
            edges.push(
                test_support::add_edge_with_properties(
                    &db,
                    from,
                    to,
                    "FOLLOWS",
                    std::iter::once(("since", PropertyValue::I64(since)))
                        .chain(kind)
                        .collect(),
                )
                .await,
            );
        }
        // The range keeps the last 20 edges; two of them have no kind.
        let after = count - 20;
        let missing = (after..count)
            .filter(|since| since % 10 == 0)
            .map(|since| ExecutionScalar::EdgeId(edges[since as usize]))
            .collect::<Vec<_>>();
        let unbound = db.planner_context(context::ParamBindings::default());
        let follows = || {
            g().e_with_label_where(
                "FOLLOWS",
                Predicate::and(vec![
                    Predicate::eq_param("kind", "k"),
                    Predicate::gte("since", after),
                ]),
            )
        };
        for (value, expected, records) in [
            (PropertyValue::Null, &missing, 4),
            (
                PropertyValue::Array(vec!["a".into(), 1_i64.into()]),
                &Vec::new(),
                0,
            ),
        ] {
            let bindings = context::ParamBindings::default().with_value(param.clone(), value);
            let mut late_bound = db.planner_context(bindings.clone());
            late_bound.late_bound_params.insert(param.clone());
            for planned in [&unbound, &late_bound] {
                let case = format!("{bindings:?} {:?} at {count}", planned.late_bound_params);
                let (counted, reads, label_rows) =
                    run_bound(&db, planned, bindings.clone(), follows().count()).await;
                assert_eq!(counted, ExecutionValue::Count(expected.len()), "{case}");
                assert_eq!((label_rows, reads.records), (0, records), "{case} count");
                let (rows, reads, label_rows) =
                    run_bound(&db, planned, bindings.clone(), follows().id()).await;
                assert_eq!(rows, ExecutionValue::Scalars(expected.clone()), "{case}");
                assert_eq!((label_rows, reads.records), (0, records), "{case} rows");
            }
        }
        db.close().await.unwrap();
    }
}

/// A plan made where the equality index is Active may run where it is not,
/// such as once the index is dropped, and rows there may hold a value the
/// index cannot encode. That value is then checked on the records the range
/// scan reads rather than emptying the intersection, for nodes and edges, in
/// a read request and in a write request, which also counts its own write.
#[tokio::test]
async fn values_an_index_cannot_encode_are_checked_where_it_is_not_active() {
    let param = ir::NonEmptyString::new("t").unwrap();
    let mixed = PropertyValue::Array(vec!["a".into(), 1_i64.into()]);
    let bindings = context::ParamBindings::default().with_value(param.clone(), mixed.clone());
    let indexed = test_support::open_db_with_config(
        test_support::in_memory_config("unencodable-equality-planned")
            .with_equality_index("User", "tenant")
            .with_range_index("User", "age")
            .with_edge_equality_index("FOLLOWS", "tenant")
            .with_edge_range_index("FOLLOWS", "age"),
    )
    .await;
    let db = test_support::open_db_with_config(
        test_support::in_memory_config("unencodable-equality-run")
            .with_range_index("User", "age")
            .with_edge_range_index("FOLLOWS", "age"),
    )
    .await;
    // Ten users, each followed by the first with the same properties: even
    // ages hold the mixed tenant and odd ones tenant `a`.
    let properties = |age: i64| {
        vec![
            ("age", PropertyValue::I64(age)),
            (
                "tenant",
                [mixed.clone(), PropertyValue::from("a")][usize::from(age % 2 == 1)].clone(),
            ),
        ]
    };
    let mut users = Vec::new();
    for age in 0..10_i64 {
        users.push(test_support::add_node_with_properties(&db, "User", properties(age)).await);
    }
    let mut follows = Vec::new();
    for (age, user) in (0..10_i64).zip(&users) {
        follows.push(
            test_support::add_edge_with_properties(
                &db,
                users[0],
                *user,
                "FOLLOWS",
                properties(age),
            )
            .await,
        );
    }
    let even = |ids: &[u64]| ids.iter().copied().step_by(2).collect::<Vec<_>>();
    let predicate = Predicate::and(vec![
        Predicate::eq_param("tenant", "t"),
        Predicate::gte("age", 0_i64),
    ]);
    let user_rows = || g().n_with_label_where("User", predicate.clone());
    let follow_rows = || g().e_with_label_where("FOLLOWS", predicate.clone());
    let mut late_bound = indexed.planner_context(bindings.clone());
    late_bound.late_bound_params.insert(param.clone());
    let unbound = indexed.planner_context(context::ParamBindings::default());
    for planned in [&unbound, &late_bound] {
        let case = &planned.late_bound_params;
        // Every record of the range is read to check the tenant.
        for (traversal, expected) in [
            (user_rows().count(), ExecutionValue::Count(5)),
            (
                user_rows().id(),
                ExecutionValue::Scalars(
                    even(&users)
                        .into_iter()
                        .map(ExecutionScalar::NodeId)
                        .collect(),
                ),
            ),
        ] {
            let (value, reads, label_rows) =
                run_bound(&db, planned, bindings.clone(), traversal).await;
            assert_eq!(value, expected, "{case:?}");
            assert_eq!((label_rows, reads.records), (0, 10), "{case:?}");
        }
        for (traversal, expected) in [
            (follow_rows().count(), ExecutionValue::Count(5)),
            (
                follow_rows().id(),
                ExecutionValue::Scalars(
                    even(&follows)
                        .into_iter()
                        .map(ExecutionScalar::EdgeId)
                        .collect(),
                ),
            ),
        ] {
            let (value, reads, label_rows) =
                run_bound(&db, planned, bindings.clone(), traversal).await;
            assert_eq!(value, expected, "{case:?}");
            assert_eq!((label_rows, reads.records), (0, 10), "{case:?}");
        }
    }
    // Each write request adds a user holding the mixed tenant, which its own
    // count sees, as does every later one.
    for (added, planned) in [&unbound, &late_bound].into_iter().enumerate() {
        let write = helix_ast::batch::write_batch()
            .var_as(
                "added",
                g().add_n(
                    "User",
                    properties(10)
                        .into_iter()
                        .map(|(name, value)| (name, helix_ast::value::PropertyInput::from(value)))
                        .collect::<Vec<_>>(),
                ),
            )
            .var_as("result", user_rows().count())
            .returning(["result"]);
        let plan = helix_planner::planning::plan_write_batch(&write, planned).unwrap();
        let counted = db.execute(&plan, bindings.clone()).await.unwrap();
        assert_eq!(
            counted.last,
            Some(ExecutionValue::Count(5 + added + 1)),
            "{:?}",
            planned.late_bound_params
        );
    }
    indexed.close().await.unwrap();
    db.close().await.unwrap();
}
