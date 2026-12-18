//! A lowered count's native program runs under the request's deadline, like the
//! row-mode MATCH it replaces, but outside its row memory budget, like the same
//! count on the native frontend. Its reads count toward the request's.
use super::super::*;
use crate::execution::interpreter::test_support;
use helix_planner::context;
use serde_json::json;

/// Every deadline check the native program makes stops the count with
/// `QueryDeadlineExceeded`, and so does every check of the whole request.
#[tokio::test]
async fn every_deadline_check_of_a_lowered_count_stops_it() {
    let db = test_support::open_db("native-count-deadline").await;
    db.cypher(crate::cypher::Request::new(
        "UNWIND range(1, 5) AS i CREATE (:User)-[:FOLLOWS]->(:Other)",
    ))
    .await
    .unwrap();
    for text in [
        "MATCH (n:User) RETURN count(*)",
        "MATCH ()-[r:FOLLOWS]->() RETURN count(r)",
        "MATCH (a:User)-[:FOLLOWS]->(b:Other) RETURN count(*)",
    ] {
        let plan = r::plan(
            helix_cypher::compile(text).unwrap(),
            &db.planner_context(context::ParamBindings::default()),
        )
        .unwrap();
        let counts = plan.native_counts().expect(text);
        let width = plan.program().query().width();
        // The native program alone, set up as the request boundary does.
        let mut native_checks = 0;
        let rows = loop {
            let mut ctx = ExecutionContext::new(&db, context::ParamBindings::default());
            ctx.row_memory = Some(memory::Budget::new(Limits::default().memory_bytes));
            ctx.enable_request_read_view().await.unwrap();
            ctx.fail_deadline_after(native_checks);
            match ctx.native_count_row(counts, plan.program(), width).await {
                Ok(rows) => break rows,
                Err(Error::Storage(crate::HelixDbError::QueryDeadlineExceeded)) => {
                    native_checks += 1;
                }
                Err(error) => panic!("{text}; {native_checks} checks: {error:?}"),
            }
        };
        assert!(
            native_checks > 0,
            "{text}: the native program checks its deadline"
        );
        assert!(
            matches!(rows.as_slice(), [row] if row.contains(&r::Value::Integer(5))),
            "{text}: {:?}",
            rows.as_slice()
        );
        let mut request_checks = 0;
        let response = loop {
            let interpreter = Interpreter::new(&db, context::ParamBindings::default());
            interpreter.ctx.fail_deadline_after(request_checks);
            match interpreter
                .execute_rows(&plan, &BTreeMap::new(), Limits::default())
                .await
            {
                Ok(response) => break response,
                Err(Error::Storage(crate::HelixDbError::QueryDeadlineExceeded)) => {
                    request_checks += 1;
                }
                Err(error) => panic!("{text}; {request_checks} checks: {error:?}"),
            }
        };
        assert!(request_checks > native_checks, "{text}");
        assert_eq!(response.rows, vec![vec![json!(5)]], "{text}");
    }
    db.close().await.unwrap();
}

/// The native program runs outside the request's row memory budget, as the
/// same count does on the native frontend: `memory_bytes` does not bound it,
/// and `peak_memory_bytes` reports only the count row. Its reads are reported:
/// a label count reads its label's bitmap, so a label of 2000 nodes and a
/// missing label report the same usage.
#[tokio::test]
async fn lowered_counts_run_outside_the_row_budget() {
    let db = test_support::open_db("native-count-memory").await;
    db.cypher(crate::cypher::Request::new(
        "UNWIND range(0, 1999) AS i CREATE (:User {i: i * 7})",
    ))
    .await
    .unwrap();
    let run = |text: &'static str, memory_bytes| {
        let plan = r::plan(
            helix_cypher::compile(text).unwrap(),
            &db.planner_context(context::ParamBindings::default()),
        )
        .unwrap();
        assert!(plan.native_counts().is_some(), "{text}");
        let db = &db;
        async move {
            Interpreter::new(db, context::ParamBindings::default())
                .execute_rows(
                    &plan,
                    &BTreeMap::new(),
                    Limits {
                        memory_bytes,
                        ..Limits::default()
                    },
                )
                .await
                .unwrap_or_else(|error| panic!("{text}; {memory_bytes} bytes: {error:?}"))
        }
    };
    let default = Limits::default().memory_bytes;
    let empty = run("MATCH (n:Missing) RETURN count(*)", default).await;
    let full = run("MATCH (n:User) RETURN count(*)", default).await;
    assert_eq!(empty.rows, vec![vec![json!(0)]]);
    assert_eq!(full.rows, vec![vec![json!(2000)]]);
    assert_eq!(
        full.resources.peak_memory_bytes,
        empty.resources.peak_memory_bytes
    );
    assert_eq!(full.resources.reads, empty.resources.reads);
    assert_ne!(
        full.resources.reads,
        crate::cypher::StorageReadUsage::default()
    );
    // The program's bitmap is not charged against the limit.
    let limited = run(
        "MATCH (n:User) RETURN count(*)",
        empty.resources.peak_memory_bytes,
    )
    .await;
    assert_eq!(limited.rows, vec![vec![json!(2000)]]);
    db.close().await.unwrap();
}

/// The reads-only budget that reports a native program's reads bounds none of
/// its batches: an expansion count reads its anchors' edges together, as it
/// does on the native frontend. Read one anchor at a time, 2000 anchors take
/// 2000 multi-gets and twice as many point gets.
#[tokio::test]
async fn lowered_expansion_counts_read_their_anchors_together() {
    let db = test_support::open_db("native-count-batches").await;
    db.cypher(crate::cypher::Request::new(
        "UNWIND range(1, 2000) AS i CREATE (:User)-[:FOLLOWS]->(:Other)",
    ))
    .await
    .unwrap();
    let text = "MATCH (a:User)-[:FOLLOWS]->(b:Other) RETURN count(*)";
    let plan = r::plan(
        helix_cypher::compile(text).unwrap(),
        &db.planner_context(context::ParamBindings::default()),
    )
    .unwrap();
    assert!(plan.native_counts().is_some(), "{text}");
    let response = Interpreter::new(&db, context::ParamBindings::default())
        .execute_rows(&plan, &BTreeMap::new(), Limits::default())
        .await
        .unwrap();
    assert_eq!(response.rows, vec![vec![json!(2000)]]);
    let reads = response.resources.reads;
    assert!(
        reads.point_gets < 16 && reads.multi_get_batches < 16 && reads.scans > 0,
        "{reads:?}"
    );
    db.close().await.unwrap();
}
