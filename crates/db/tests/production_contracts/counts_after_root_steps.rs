//! Counts of a traversal whose steps follow a branch, a repeat or a write.
//!
//! The rows those steps produce feed the count, so each step runs once and the
//! count equals the number of rows the same traversal returns.

use db::{HelixDB, HelixDbSource};
use helix_ast::batch;
use helix_ast::expr::Predicate;
use helix_ast::graph::NodeRef;
use helix_ast::grep::GrepPattern;
use helix_ast::query::QueryRequest;
use helix_ast::traversal::{self, MutationMode, OnNodes, Order, RepeatConfig, Terminal, Traversal};
use helix_ast::value::PropertyInput;

/// A named count and the traversal returning the rows it must count.
type Case<M> = (&'static str, Traversal<Terminal, M>, Traversal<Terminal, M>);

/// Steps that keep node rows.
type NodeSteps<M> = fn(Traversal<OnNodes, M>) -> Traversal<OnNodes, M>;

/// Builds a traversal whose last step is a branch or a repeat.
type Source = Box<dyn Fn() -> Traversal>;

/// Each step sequence under test after `start`.
fn suffixes<M: MutationMode>(start: impl Fn() -> Traversal<OnNodes, M>) -> Vec<Case<M>> {
    let follows = || Some("FOLLOWS");
    let nodes: [(&'static str, NodeSteps<M>); 12] = [
        ("none", |rows| rows),
        ("skip", |rows| rows.skip(1_usize)),
        ("limit", |rows| rows.limit(3_usize)),
        ("skip_limit", |rows| rows.skip(2_usize).limit(3_usize)),
        ("out", |rows| rows.out(Some("FOLLOWS"))),
        ("skip_out", |rows| rows.skip(1_usize).out(Some("FOLLOWS"))),
        ("limit_out", |rows| rows.limit(3_usize).out(Some("FOLLOWS"))),
        ("dedup", |rows| rows.dedup()),
        ("dedup_skip", |rows| rows.dedup().skip(1_usize)),
        ("filter", |rows| rows.where_(Predicate::gt("age", 30_i64))),
        ("order_limit", |rows| {
            rows.order_by("age", Order::Desc).limit(2_usize)
        }),
        ("edges_other", |rows| rows.both_e(Some("FOLLOWS")).other_n()),
    ];
    nodes
        .into_iter()
        .map(|(name, suffix)| (name, suffix(start()).count(), suffix(start()).id()))
        .chain([
            (
                "edges",
                start().both_e(follows()).count(),
                start().both_e(follows()).id(),
            ),
            (
                "edges_skip",
                start().both_e(follows()).skip(1_usize).count(),
                start().both_e(follows()).skip(1_usize).id(),
            ),
            (
                "edges_limit_filter",
                start()
                    .out_e(follows())
                    .limit(4_usize)
                    .where_(Predicate::gt("weight", 2_i64))
                    .count(),
                start()
                    .out_e(follows())
                    .limit(4_usize)
                    .where_(Predicate::gt("weight", 2_i64))
                    .id(),
            ),
            (
                "grep_edges",
                start()
                    .grep("User", "name", GrepPattern::literal("user"))
                    .out_e(follows())
                    .count(),
                start()
                    .grep("User", "name", GrepPattern::literal("user"))
                    .out_e(follows())
                    .id(),
            ),
        ])
        .collect()
}

#[tokio::test]
async fn counts_after_a_branch_repeat_or_write_count_the_rows_their_traversal_returns() {
    let db = HelixDB::open(HelixDbSource::InMemory {
        database: "production-counts-after-root-steps".to_owned(),
    })
    .await
    .expect("count fixture opens");
    // Eight users, each following the next one and the one three ahead.
    let users = 8_usize;
    let seed = (0..users).fold(batch::write_batch(), |write, index| {
        write.var_as(
            &format!("n{index}"),
            traversal::g().add_n(
                "User",
                vec![
                    ("age", PropertyInput::from(10 * index as i64)),
                    ("name", PropertyInput::from(format!("user{index}"))),
                ],
            ),
        )
    });
    let seed = (0..users)
        .flat_map(|index| [(index, index + 1), (index, index + 3)])
        .filter(|(_, to)| *to < users)
        .fold(seed, |write, (from, to)| {
            write.var_as(
                &format!("e{from}_{to}"),
                traversal::g().n(NodeRef::var(format!("n{from}"))).add_e(
                    "FOLLOWS",
                    NodeRef::var(format!("n{to}")),
                    vec![("weight", (from + to) as i64 % 5)],
                ),
            )
        });
    db.query(QueryRequest::write(seed.returning(Vec::<String>::new())))
        .await
        .expect("count fixture commits");

    let follows = || Some("FOLLOWS");
    let users = || traversal::g().n_with_label("User");
    let sources: [(&str, Source); 7] = [
        (
            "union",
            Box::new(move || {
                users().where_(Predicate::gt("age", 20_i64)).union(vec![
                    traversal::sub().out(follows()),
                    traversal::sub().in_(follows()),
                ])
            }),
        ),
        (
            "union_of_windows",
            Box::new(move || {
                users().where_(Predicate::eq("age", 30_i64)).union(vec![
                    traversal::sub().out(follows()).limit(1_usize),
                    traversal::sub()
                        .in_(follows())
                        .order_by("age", Order::Asc)
                        .limit(2_usize),
                ])
            }),
        ),
        (
            "coalesce",
            Box::new(move || {
                users().coalesce(vec![
                    traversal::sub()
                        .out(follows())
                        .where_(Predicate::gt("age", 50_i64)),
                    traversal::sub().in_(follows()),
                ])
            }),
        ),
        (
            "optional",
            Box::new(move || users().optional(traversal::sub().out(follows()).limit(1_usize))),
        ),
        (
            "choose",
            Box::new(move || {
                users().choose(
                    Predicate::gt("age", 30_i64),
                    traversal::sub().out(follows()),
                    Some(traversal::sub().in_(follows())),
                )
            }),
        ),
        (
            "repeat_times",
            Box::new(move || {
                users()
                    .where_(Predicate::lt("age", 20_i64))
                    .repeat(RepeatConfig::new(traversal::sub().out(follows())).times(2))
            }),
        ),
        (
            "repeat_emit",
            Box::new(move || {
                users().where_(Predicate::eq("age", 0_i64)).repeat(
                    RepeatConfig::new(traversal::sub().out(follows()))
                        .times(3)
                        .emit_all(),
                )
            }),
        ),
    ];
    let mut mismatches = Vec::new();
    for (source, start) in &sources {
        for (suffix, count, rows) in suffixes(start) {
            let read = batch::read_batch()
                .var_as("count", count)
                .var_as("rows", rows)
                .returning(["count", "rows"]);
            let result = db
                .query(QueryRequest::read(read))
                .await
                .unwrap_or_else(|error| panic!("{source}.{suffix} runs: {error}"));
            let rows = result["rows"]
                .as_array()
                .unwrap_or_else(|| panic!("{source}.{suffix} returns rows: {result}"))
                .len();
            if result["count"].as_u64() != Some(rows as u64) {
                mismatches.push(format!(
                    "{source}.{suffix}: count {} rows {rows}",
                    result["count"]
                ));
            }
        }
    }
    // A write step feeds the count its rows too. Setting the same value again
    // changes nothing, so every pair reads the same graph.
    for (suffix, count, rows) in suffixes(|| users().set_property("seen", true)) {
        let write = batch::write_batch()
            .var_as("count", count)
            .var_as("rows", rows)
            .returning(["count", "rows"]);
        let result = db
            .query(QueryRequest::write(write))
            .await
            .unwrap_or_else(|error| panic!("write.{suffix} runs: {error}"));
        let rows = result["rows"]
            .as_array()
            .unwrap_or_else(|| panic!("write.{suffix} returns rows: {result}"))
            .len();
        if result["count"].as_u64() != Some(rows as u64) {
            mismatches.push(format!(
                "write.{suffix}: count {} rows {rows}",
                result["count"]
            ));
        }
    }
    assert!(mismatches.is_empty(), "{mismatches:#?}");
    db.close().await.expect("count fixture closes");
}
