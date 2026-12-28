//! Queries whose reads are all cached, or that read nothing, still share
//! their worker thread; see [`crate::cooperate`].

use super::*;
use helix_planner::context;
use std::sync::{
    atomic::{AtomicUsize, Ordering},
    Arc,
};

const NODES: usize = 12_000;
/// Rows a query may work through between two turns: twice what one budget of
/// batched rows holds.
const ROWS_PER_TURN: usize = 4_096;

/// The query's rows, and the turns another task of this one-thread runtime
/// got while a run with everything cached was under way.
async fn run(
    db: &crate::HelixDB,
    query: &str,
    batch_rows: usize,
) -> (Vec<Vec<serde_json::Value>>, usize) {
    let plan = r::plan(
        helix_cypher::compile(query).unwrap(),
        &db.planner_context(context::ParamBindings::default()),
    )
    .unwrap();
    let execute = async || {
        Interpreter::new(db, context::ParamBindings::default())
            .execute_rows(
                &plan,
                &BTreeMap::new(),
                Limits {
                    batch_rows,
                    ..Limits::default()
                },
            )
            .await
            .unwrap()
    };
    // The first run may wait on storage; the measured one reads its cache.
    execute().await;
    let turns = Arc::new(AtomicUsize::new(0));
    let other = tokio::spawn({
        let turns = Arc::clone(&turns);
        async move {
            loop {
                turns.fetch_add(1, Ordering::Relaxed);
                tokio::task::yield_now().await;
            }
        }
    });
    // Start the measured run on a fresh budget.
    tokio::task::yield_now().await;
    let before = turns.load(Ordering::Relaxed);
    let response = execute().await;
    let turns = turns.load(Ordering::Relaxed) - before;
    other.abort();
    (response.rows, turns)
}

/// Every pass a query makes over its rows gives another task a turn at least
/// once for every [`ROWS_PER_TURN`] of them, so no pass can run uninterrupted
/// behind one that yields.
#[tokio::test(flavor = "current_thread")]
async fn queries_that_never_wait_give_other_tasks_a_turn() {
    let db = crate::execution::interpreter::test_support::open_db("cypher-yielding").await;
    db.cypher(crate::cypher::Request::new("CREATE (:Hub)"))
        .await
        .unwrap();
    // One statement for every node would exceed a query's memory.
    for first in (1..=NODES).step_by(NODES / 4) {
        let last = first + NODES / 4 - 1;
        db.cypher(crate::cypher::Request::new(format!(
            "UNWIND range({first},{last}) AS i CREATE (:From {{i:i}})-[:LINK {{i:i}}]->(:To {{i:i, text:'t' + toString(i)}})"
        )))
        .await
        .unwrap();
    }
    for (query, expected, passes) in [
        (
            "MATCH ()-[e:LINK]->() WHERE e.i > 0 RETURN count(e)",
            NODES,
            1,
        ),
        (
            "MATCH (n:To) WHERE n.text CONTAINS 't' RETURN count(n)",
            NODES,
            1,
        ),
        ("MATCH (a:From)-[:LINK]->(b:To) RETURN count(b.i)", NODES, 2),
        ("MATCH (n) RETURN count(n.i)", 2 * NODES, 2),
        // Projection, sort keys, then the aggregation.
        (
            "MATCH (n:To) WITH n ORDER BY n.text RETURN count(n)",
            NODES,
            3,
        ),
        (
            "UNWIND range(1,12000) AS a WITH a WHERE a > 0 RETURN count(a)",
            NODES,
            2,
        ),
        ("UNWIND range(1,12000) AS a RETURN count(a)", NODES, 2),
        // As above, after the rows are unwound.
        (
            "UNWIND range(1,12000) AS a WITH a ORDER BY a RETURN count(a)",
            NODES,
            4,
        ),
        (
            "MATCH (n:To) WITH n.i AS i, count(*) AS c RETURN count(i)",
            NODES,
            2,
        ),
        ("MATCH (a:Hub), (b:To) RETURN count(b)", NODES, 1),
    ] {
        let (rows, turns) = run(&db, query, 64).await;
        assert_eq!(rows, vec![vec![serde_json::json!(expected)]], "{query}");
        assert!(
            turns >= passes * NODES / ROWS_PER_TURN,
            "{query}: another task ran {turns} times"
        );
    }
    db.close().await.unwrap();
}

/// A query charges for the rows it handles, never for the width it could
/// have handled them at.
#[tokio::test(flavor = "current_thread")]
async fn small_queries_keep_their_thread_at_any_batch_width() {
    let db = crate::execution::interpreter::test_support::open_db("cypher-yielding-small").await;
    db.cypher(crate::cypher::Request::new(
        "CREATE (:A {i:1})-[:L]->(:B {i:2})-[:L]->(:C {i:3})",
    ))
    .await
    .unwrap();
    for (query, expected) in [
        ("UNWIND [1] AS a RETURN a", 1),
        ("MATCH (a:A)-[:L]->(b:B)-[:L]->(c:C) RETURN c.i", 3),
        (
            "MATCH (a:A) OPTIONAL MATCH (a)-[:L]->(b:B) RETURN count(b)",
            1,
        ),
    ] {
        for batch_rows in [1, Limits::default().batch_rows] {
            let (rows, turns) = run(&db, query, batch_rows).await;
            assert_eq!(rows, vec![vec![serde_json::json!(expected)]], "{query}");
            assert_eq!(turns, 0, "{query} in batches of {batch_rows}");
        }
    }
    // A width that asks for no splitting is no more work.
    let (rows, turns) = run(&db, "UNWIND [1] AS a RETURN a", usize::MAX).await;
    assert_eq!((rows, turns), (vec![vec![serde_json::json!(1)]], 0));
    db.close().await.unwrap();
}
