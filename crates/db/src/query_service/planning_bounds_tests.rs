//! Planning a request stays bounded by the request.
//!
//! Large write batches pool per-root planner limits, so a batch must not plan
//! past the request-wide ceilings, must stop planning once its request
//! stops, and must plan large batches off the async workers. A refused or
//! stopped batch writes nothing.

use std::sync::atomic::{AtomicUsize, Ordering};
use std::time::Duration;

use helix_ast::batch::{BatchEntry, BatchQuery, NamedQuery, WriteBatch};
use helix_ast::error_code::QueryErrorCode;
use helix_ast::query::QueryRequest;
use helix_ast::traversal::g;
use helix_ast::value::PropertyInput;

use super::*;
use crate::HelixDbSource;

async fn open(name: &str) -> HelixDB {
    HelixDB::open(HelixDbSource::InMemory {
        database: name.into(),
    })
    .await
    .unwrap()
}

/// `entries` writes, each a distinct root: no two share a memo group.
fn distinct_writes(entries: usize) -> WriteBatch {
    WriteBatch {
        entries: (0..entries)
            .map(|entry| {
                BatchEntry::Query(Box::new(NamedQuery {
                    name: None,
                    root: g()
                        .add_n("Step", vec![("entry", PropertyInput::from(entry as i64))])
                        .into_ast(),
                    condition: None,
                }))
            })
            .collect(),
        returns: Vec::new(),
    }
}

async fn steps(db: &HelixDB) -> serde_json::Value {
    db.query(QueryRequest::read(
        helix_ast::batch::read_batch()
            .var_as("steps", g().n_with_label("Step").count())
            .returning(["steps"]),
    ))
    .await
    .unwrap()["steps"]
        .clone()
}

/// Planning asks its check between bounded units of work and stops at the
/// first failure, long before it would finish, with the check's own error.
#[tokio::test]
async fn planning_stops_mid_batch_with_the_reason_its_check_gives() {
    let db = open("planning-stops-mid-batch").await;
    let prepared = db
        .planner_context_scoped_prepared(ParamBindings::default(), DataScope::LegacyUnscoped)
        .await
        .unwrap();
    let batch = BatchQuery::Write(distinct_writes(1_000));

    let checks = AtomicUsize::new(0);
    let Err(error) = plan_controlled(&batch, &prepared, || {
        match checks.fetch_add(1, Ordering::Relaxed) < 10 {
            true => Ok(()),
            false => Err(HelixDbError::QueryCancelledByReaderRetirement),
        }
    }) else {
        panic!("the check stops planning");
    };

    assert!(
        matches!(
            error,
            QueryServiceError::Db(HelixDbError::QueryCancelledByReaderRetirement)
        ),
        "{error}"
    );
    // Ten passing checks, the failing one, and the one that names the reason:
    // planning never reached the other 990 entries.
    assert_eq!(checks.load(Ordering::Relaxed), 12);

    // Unstopped, the same batch plans every entry.
    let planned = plan_controlled(&batch, &prepared, || Ok(())).unwrap();
    assert_eq!(planned.plan().metrics().memo_groups, 1_000);
}

/// A batch whose distinct roots pass the request's memo-group ceiling fails
/// with the error that tells a client to split it, before it writes anything.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_batch_past_the_planning_ceiling_fails_with_the_split_error() {
    let db = open("planning-ceiling").await;
    let ceiling = helix_planner::context::OptimizerLimits::default()
        .request_memo_groups
        .get();

    let Err(error) = execute_query_on_scoped_observed::<Vec<u8>>(
        &db,
        QueryRequest::write(distinct_writes(ceiling + 1)),
        QueryMode::Execute,
        DataScope::LegacyUnscoped,
        Default::default(),
        None,
        ExecutionControl::unlimited(),
    )
    .await
    else {
        panic!("the batch passes the ceiling");
    };

    assert_eq!(error.error_code(), QueryErrorCode::QueryMemoryLimitExceeded);
    assert!(
        matches!(
            &error,
            QueryServiceError::Planner(
                helix_planner::error::PlannerError::PlanningLimitExceeded {
                    limit: helix_planner::context::HardLimit::MemoGroups,
                    ceiling: reached,
                }
            ) if *reached == ceiling
        ),
        "{error}"
    );
    assert!(error.to_string().contains("split the batch"), "{error}");
    assert_eq!(steps(&db).await, serde_json::json!(0));
    db.close().await.unwrap();
}

/// A deadline that passes while a large batch plans on the blocking pool
/// fails the request with the deadline, and nothing is written.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_deadline_stops_a_large_batch_that_is_planning() {
    let db = open("planning-deadline").await;
    // Well under the ceiling, and far more than a few milliseconds of
    // planning.
    let request = QueryRequest::write(distinct_writes(20_000));

    let Err(error) = execute_query_on_scoped_observed::<JsonValue>(
        &db,
        request,
        QueryMode::Execute,
        DataScope::LegacyUnscoped,
        Default::default(),
        None,
        ExecutionControl::from_timeout(Duration::from_millis(5)),
    )
    .await
    else {
        panic!("the deadline passes");
    };

    assert!(
        matches!(
            error,
            QueryServiceError::Db(HelixDbError::QueryDeadlineExceeded)
        ),
        "{error}"
    );
    assert_eq!(steps(&db).await, serde_json::json!(0));
    db.close().await.unwrap();
}
