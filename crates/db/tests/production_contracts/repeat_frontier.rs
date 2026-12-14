//! Repeat frontier contracts reached through public requests.
//!
//! A repeat keeps one row per walk. When its rows reach `dedup()` (possibly
//! through element-wise filters and expansions) or `exists()`, and its body
//! is a chain of expansions and element filters, the planner lets the
//! executor keep only the first row of each element in its frontier. These
//! tests pin both halves of that contract on a graph with converging walks
//! and a cycle: every consumer sees exactly the rows, order and paths it
//! sees over the full walks, and only the first-per-element consumers are
//! planned with the reduced frontier, so a bare `count()`, `limit(n)` or
//! `path()` still observes one row per walk.

use db::{HelixDB, HelixDbSource};
use helix_ast::batch;
use helix_ast::expr::Predicate;
use helix_ast::graph::NodeRef;
use helix_ast::query::QueryRequest;
use helix_ast::traversal::{self, RepeatConfig};
use helix_ast::value::PropertyInput;
use helix_planner::{context, exec, planning};

/// Seeds a diamond chain with a back edge and an isolated sink. Node IDs
/// follow creation order, and every `NEXT` edge from one node is created in
/// target-ID order, so expansion order is the same by edge or by target.
///
/// ```text
/// root(0) -> a(1), b(2);  a, b -> c(3);  c -> d(4), e(5);  d, e -> f(6);
/// f -> root;  sink(7) has no edges.
/// ```
///
/// Every node has `kind = "x"` except `d` and `sink` (`"y"`). The walks
/// from `root`, level by level (each row's path in parentheses):
///
/// | level | walks                                              |
/// |-------|----------------------------------------------------|
/// | 0     | 0                                                  |
/// | 1     | 1 (0,1), 2 (0,2)                                   |
/// | 2     | 3 (0,1,3), 3 (0,2,3)                               |
/// | 3     | 4 (0,1,3,4), 5 (0,1,3,5), 4 (0,2,3,4), 5 (0,2,3,5) |
/// | 4     | 6, 6, 6, 6                                         |
/// | 5     | 0, 0, 0, 0                                         |
/// | 6     | 1, 2, 1, 2, 1, 2, 1, 2                             |
async fn seed_diamond(db: &HelixDB) {
    let step = |name: &str, kind: &str| {
        traversal::g().add_n(
            "Step",
            vec![
                ("name", PropertyInput::from(name)),
                ("kind", PropertyInput::from(kind)),
            ],
        )
    };
    let next = |from: &str, to: &str| {
        traversal::g().n(NodeRef::var(from)).add_e(
            "NEXT",
            NodeRef::var(to),
            Vec::<(&str, PropertyInput)>::new(),
        )
    };
    db.query(QueryRequest::write(
        batch::write_batch()
            .var_as("root", step("root", "x"))
            .var_as("a", step("a", "x"))
            .var_as("b", step("b", "x"))
            .var_as("c", step("c", "x"))
            .var_as("d", step("d", "y"))
            .var_as("e", step("e", "x"))
            .var_as("f", step("f", "x"))
            .var_as("sink", step("sink", "y"))
            .var_as("root_a", next("root", "a"))
            .var_as("root_b", next("root", "b"))
            .var_as("a_c", next("a", "c"))
            .var_as("b_c", next("b", "c"))
            .var_as("c_d", next("c", "d"))
            .var_as("c_e", next("c", "e"))
            .var_as("d_f", next("d", "f"))
            .var_as("e_f", next("e", "f"))
            .var_as("f_root", next("f", "root"))
            .returning(Vec::<String>::new()),
    ))
    .await
    .expect("diamond fixture is committed");
}

/// Each case plans one read, checks which frontier its repeat runs with,
/// and checks the exact public result against the walk table on
/// [`seed_diamond`].
#[tokio::test]
async fn repeat_frontiers_keep_walk_results_for_every_consumer() {
    let db = HelixDB::open(HelixDbSource::InMemory {
        database: "repeat-frontier-diamond".to_owned(),
    })
    .await
    .expect("diamond fixture opens");
    seed_diamond(&db).await;
    let next = || traversal::sub().out(Some("NEXT"));
    let root = || traversal::g().n(NodeRef::id(0));
    let path = |nodes: &[u64]| {
        serde_json::json!({
            "current": { "node": nodes.last() },
            "bindings": {},
            "path": nodes
                .iter()
                .map(|node| serde_json::json!({ "node": node }))
                .collect::<Vec<_>>(),
        })
    };
    let first = exec::ExecRepeatFrontier::FirstPerElement;
    let walks = exec::ExecRepeatFrontier::Walks;
    let cases = [
        // Level 3 is 4, 5, 4, 5: its first occurrences are 4, 5.
        (
            "times_dedup",
            batch::read_batch().var_as(
                "r",
                root()
                    .repeat(RepeatConfig::new(next()).times(3))
                    .dedup()
                    .id(),
            ),
            first,
            serde_json::json!([4, 5]),
        ),
        // Emit all yields levels 0, 1, 1, 2, 2, 3 in that order:
        // 0 | 1 2 | 1 2 | 3 3 | 3 3 | 4 5 4 5, first occurrences 0..=5.
        (
            "emit_all_dedup",
            batch::read_batch().var_as(
                "r",
                root()
                    .repeat(RepeatConfig::new(next()).times(3).emit_all())
                    .dedup()
                    .id(),
            ),
            first,
            serde_json::json!([0, 1, 2, 3, 4, 5]),
        ),
        // The same dedup through a pull window keeps the first four.
        (
            "emit_all_dedup_window",
            batch::read_batch().var_as(
                "r",
                root()
                    .repeat(RepeatConfig::new(next()).times(3).emit_all())
                    .dedup()
                    .limit(4_usize)
                    .id(),
            ),
            first,
            serde_json::json!([0, 1, 2, 3]),
        ),
        // Level 4 (6, 6, 6, 6) is the first level holding `f`.
        (
            "until_dedup",
            batch::read_batch().var_as(
                "r",
                root()
                    .repeat(RepeatConfig::new(next()).until(Predicate::eq("name", "f")))
                    .dedup()
                    .id(),
            ),
            first,
            serde_json::json!([6]),
        ),
        // Without dedup the same until still returns every walk of level 4.
        (
            "until_walk_count",
            batch::read_batch().var_as(
                "r",
                root()
                    .repeat(RepeatConfig::new(next()).until(Predicate::eq("name", "f")))
                    .count(),
            ),
            walks,
            serde_json::json!(4),
        ),
        // Level 6 comes back around the cycle: 1, 2 four times. A per-level
        // frontier must keep elements an earlier level already reached.
        (
            "cycle_times_dedup",
            batch::read_batch().var_as(
                "r",
                root()
                    .repeat(RepeatConfig::new(next()).times(6))
                    .dedup()
                    .id(),
            ),
            first,
            serde_json::json!([1, 2]),
        ),
        // An unreachable `until` over the cycle runs to `max_depth`; every
        // node reachable from root (all but the sink) appears once, in
        // first-occurrence order.
        (
            "closure_dedup",
            batch::read_batch().var_as(
                "r",
                root()
                    .repeat(
                        RepeatConfig::new(next())
                            .until(Predicate::eq("name", "nowhere"))
                            .max_depth(12)
                            .emit_all(),
                    )
                    .dedup()
                    .id(),
            ),
            first,
            serde_json::json!([0, 1, 2, 3, 4, 5, 6]),
        ),
        (
            "closure_dedup_count",
            batch::read_batch().var_as(
                "r",
                root()
                    .repeat(
                        RepeatConfig::new(next())
                            .until(Predicate::eq("name", "nowhere"))
                            .max_depth(12)
                            .emit_all(),
                    )
                    .dedup()
                    .count(),
            ),
            first,
            serde_json::json!(7),
        ),
        // Two distinct elements in level 3.
        (
            "times_dedup_count",
            batch::read_batch().var_as(
                "r",
                root()
                    .repeat(RepeatConfig::new(next()).times(3))
                    .dedup()
                    .count(),
            ),
            first,
            serde_json::json!(2),
        ),
        // A bare count is a walk count: level 3 has four walks.
        (
            "times_walk_count",
            batch::read_batch().var_as(
                "r",
                root().repeat(RepeatConfig::new(next()).times(3)).count(),
            ),
            walks,
            serde_json::json!(4),
        ),
        // Emit all counts 1 + 2 + 2 + 2 + 2 + 4 emitted walks.
        (
            "emit_all_walk_count",
            batch::read_batch().var_as(
                "r",
                root()
                    .repeat(RepeatConfig::new(next()).times(3).emit_all())
                    .count(),
            ),
            walks,
            serde_json::json!(13),
        ),
        // A window over the walks keeps duplicates: the first three walks
        // of level 3.
        (
            "times_walk_window",
            batch::read_batch().var_as(
                "r",
                root()
                    .repeat(RepeatConfig::new(next()).times(3))
                    .limit(3_usize)
                    .id(),
            ),
            walks,
            serde_json::json!([4, 5, 4]),
        ),
        // A window before dedup reads walks: 0, 1, 2, 1, then dedup.
        (
            "window_then_dedup",
            batch::read_batch().var_as(
                "r",
                root()
                    .repeat(RepeatConfig::new(next()).times(3).emit_all())
                    .limit(4_usize)
                    .dedup()
                    .id(),
            ),
            walks,
            serde_json::json!([0, 1, 2]),
        ),
        // Level 3 is non-empty.
        (
            "times_exists",
            batch::read_batch().var_as(
                "r",
                root().repeat(RepeatConfig::new(next()).times(3)).exists(),
            ),
            first,
            serde_json::json!(true),
        ),
        // The sink has no level 1, so nothing reaches the last level.
        (
            "sink_exists",
            batch::read_batch().var_as(
                "r",
                traversal::g()
                    .n(NodeRef::id(7))
                    .repeat(RepeatConfig::new(next()).times(3))
                    .exists(),
            ),
            first,
            serde_json::json!(false),
        ),
        // Emit all yields the sink itself before the first iteration.
        (
            "sink_emit_all_exists",
            batch::read_batch().var_as(
                "r",
                traversal::g()
                    .n(NodeRef::id(7))
                    .repeat(RepeatConfig::new(next()).times(3).emit_all())
                    .exists(),
            ),
            first,
            serde_json::json!(true),
        ),
        // Dedup keeps the first walk to `c` with its whole path.
        (
            "times_dedup_path",
            batch::read_batch().var_as(
                "r",
                root()
                    .repeat(RepeatConfig::new(next()).times(2))
                    .dedup()
                    .path(),
            ),
            first,
            serde_json::json!([path(&[0, 1, 3])]),
        ),
        // Every element keeps the path of its first walk.
        (
            "emit_all_dedup_path",
            batch::read_batch().var_as(
                "r",
                root()
                    .repeat(RepeatConfig::new(next()).times(3).emit_all())
                    .dedup()
                    .path(),
            ),
            first,
            serde_json::json!([
                path(&[0]),
                path(&[0, 1]),
                path(&[0, 2]),
                path(&[0, 1, 3]),
                path(&[0, 1, 3, 4]),
                path(&[0, 1, 3, 5]),
            ]),
        ),
        // A bare path reads every walk of level 2.
        (
            "times_walk_paths",
            batch::read_batch().var_as(
                "r",
                root().repeat(RepeatConfig::new(next()).times(2)).path(),
            ),
            walks,
            serde_json::json!([path(&[0, 1, 3]), path(&[0, 2, 3])]),
        ),
        // The body drops `d` (kind y): levels 1 2 | 3 3 | 5 5.
        (
            "filtered_body_dedup",
            batch::read_batch().var_as(
                "r",
                root()
                    .repeat(RepeatConfig::new(next().has("kind", "x")).times(3))
                    .dedup()
                    .id(),
            ),
            first,
            serde_json::json!([5]),
        ),
        (
            "filtered_body_emit_all_dedup",
            batch::read_batch().var_as(
                "r",
                root()
                    .repeat(
                        RepeatConfig::new(next().has("kind", "x"))
                            .times(3)
                            .emit_all(),
                    )
                    .dedup()
                    .id(),
            ),
            first,
            serde_json::json!([0, 1, 2, 3, 5]),
        ),
        (
            "filtered_body_walk_count",
            batch::read_batch().var_as(
                "r",
                root()
                    .repeat(RepeatConfig::new(next().has("kind", "x")).times(3))
                    .count(),
            ),
            walks,
            serde_json::json!(2),
        ),
        // An expansion between repeat and dedup: level 2 (3, 3) expands to
        // 4, 5, 4, 5.
        (
            "expanded_dedup",
            batch::read_batch().var_as(
                "r",
                root()
                    .repeat(RepeatConfig::new(next()).times(2))
                    .out(Some("NEXT"))
                    .dedup()
                    .id(),
            ),
            first,
            serde_json::json!([4, 5]),
        ),
        // A filter between repeat and dedup: level 3 without `d` is 5, 5.
        (
            "filtered_dedup",
            batch::read_batch().var_as(
                "r",
                root()
                    .repeat(RepeatConfig::new(next()).times(3))
                    .has("kind", "x")
                    .dedup()
                    .id(),
            ),
            first,
            serde_json::json!([5]),
        ),
    ];
    let planner = db.planner_context(context::ParamBindings::default());
    for (name, read, frontier, expected) in cases {
        let read = read.returning(["r"]);
        let plan = planning::plan_read_batch(&read, &planner)
            .unwrap_or_else(|error| panic!("{name} plans: {error}"));
        let frontiers = plan
            .steps()
            .iter()
            .filter_map(|step| {
                let exec::ExecOp::Repeat { plan } = &step.op else {
                    return None;
                };
                Some(plan.frontier)
            })
            .collect::<Vec<_>>();
        assert_eq!(frontiers, vec![frontier], "{name} frontier");
        let response = db
            .query(QueryRequest::read(read))
            .await
            .unwrap_or_else(|error| panic!("{name} read fails: {error}"));
        assert_eq!(response, serde_json::json!({ "r": expected }), "{name}");
    }
    db.close().await.expect("diamond fixture closes");
}
