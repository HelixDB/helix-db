//! A transaction reads each endpoint row at most once between its own writes
//! to that row.
//!
//! Every edge insert proves its endpoints exist, and so does the `n(id)` step
//! that names its source. The first check of a node records the answer for the
//! rest of the transaction; a write to the node's row forgets it. These tests
//! pin which reads the recorded answers save, and that no answer they give
//! differs from a fresh read: deletes and creates earlier in the same
//! transaction, concurrent deletes, tenant scopes and `for_each` requests.
use super::support::*;
use crate::execution::interpreter::{mutation::DeletionTargets, test_support};
use crate::query_resources::Budget;
use helix_ast::prelude::{
    g, write_batch, BatchEntry, NamedQuery, NodeRef, ObjectFields, PropertyInput, QueryParamType,
    QueryRequest, QueryValue, WriteBatch,
};
use helix_planner::{context, relational as r};
use serde_json::json;

/// A budgeted request, as every Cypher and query-service write is.
fn request(db: &HelixDB) -> ExecutionContext<'_> {
    let mut ctx = ExecutionContext::new(db, context::ParamBindings::default());
    ctx.row_memory = Some(Budget::new(16 * 1024 * 1024));
    ctx
}

/// `g().n(id)` as a KV point read.
fn node(id: u64) -> exec::KvReadPlan {
    exec::KvReadPlan::Get {
        key: exec::ElementKeyspace::NodeProperty.point_key(id),
    }
}

fn bound(id: u64) -> ExecutionValue {
    ExecutionValue::Stream(vec![ExecutionRow::current(ElementRef::Node(id))])
}

/// Adds one `R` edge from each input row to `to`.
async fn add_edge(ctx: &mut ExecutionContext<'_>, input: ExecutionValue, to: u64) -> Result<usize> {
    let ExecutionValue::Stream(rows) = ctx
        .execute_mutation(
            input,
            &exec::ExecMutationPlan::AddEdge {
                label: name("R"),
                to: ir::NodeTargetPlan::PointIds {
                    ids: test_support::ids(vec![to]),
                },
                properties: ir::PropertyAssignments::default(),
            },
        )
        .await?
    else {
        panic!("an edge insert returns a stream");
    };
    Ok(rows.len())
}

/// Node row keys this request has read so far.
fn keys_read(ctx: &ExecutionContext<'_>) -> usize {
    ctx.row_budget().reads().multi_get_keys
}

async fn count(db: &HelixDB, query: &str) -> serde_json::Value {
    db.cypher(crate::cypher::Request::new(query))
        .await
        .unwrap()
        .rows[0][0]
        .clone()
}

fn is_conflict(error: &HelixDbError) -> bool {
    matches!(error, HelixDbError::Storage(error) if error.kind() == slatedb::ErrorKind::Transaction)
}

/// Deletes `victim` in `ctx`'s open transaction.
async fn delete_in(ctx: &mut ExecutionContext<'_>, victim: u64) {
    let budget = ctx.row_budget().clone();
    let mut targets = DeletionTargets::new(&budget).unwrap();
    targets.insert(r::Entity::Node(victim)).unwrap();
    ctx.row_delete_entities(targets, true).await.unwrap();
}

/// `n(from)` reads its row, the insert then reads only `to`, and every later
/// check of either node in the transaction reads nothing.
#[tokio::test]
async fn each_endpoint_row_is_read_once_per_transaction() {
    let db = test_support::open_db("endpoint-existence-read-once").await;
    let from = test_support::add_user(&db, "from").await;
    let to = test_support::add_user(&db, "to").await;
    let mut ctx = request(&db);
    ctx.enable_request_write_scope().await.unwrap();

    let source = ctx.execute_kv_read(&node(from)).await.unwrap();
    assert_eq!(keys_read(&ctx), 1);
    assert_eq!(add_edge(&mut ctx, source, to).await.unwrap(), 1);
    assert_eq!(keys_read(&ctx), 2, "the source row is not read again");

    assert_eq!(add_edge(&mut ctx, bound(from), to).await.unwrap(), 1);
    assert_eq!(add_edge(&mut ctx, bound(to), from).await.unwrap(), 1);
    let again = ctx.execute_kv_read(&node(to)).await.unwrap();
    assert_eq!(again, bound(to));
    assert_eq!(keys_read(&ctx), 2, "recorded answers need no read");

    ctx.commit_request_write_scope().await.unwrap();
    drop(ctx);
    assert_eq!(
        count(&db, "MATCH ()-[r]->() RETURN count(r)").await,
        json!(3)
    );
    db.close().await.unwrap();
}

/// A recorded absence answers a later insert, which still fails.
#[tokio::test]
async fn a_recorded_absence_rejects_the_insert_without_a_read() {
    let db = test_support::open_db("endpoint-existence-missing").await;
    let from = test_support::add_user(&db, "from").await;
    let missing = from + 1_000;
    let mut ctx = request(&db);
    ctx.enable_request_write_scope().await.unwrap();
    assert_eq!(
        ctx.execute_kv_read(&node(missing)).await.unwrap(),
        ExecutionValue::Stream(Vec::new())
    );
    assert_eq!(keys_read(&ctx), 1);
    let error = add_edge(&mut ctx, bound(from), missing).await.unwrap_err();
    assert!(
        matches!(error, HelixDbError::NodeNotFound(id) if id == missing),
        "{error:?}"
    );
    assert_eq!(keys_read(&ctx), 2, "only the source is read");
    ctx.abort_request_write_scope();
    drop(ctx);
    db.close().await.unwrap();
}

/// A node this transaction deleted after checking it is absent to every later
/// check, as source or target.
#[tokio::test]
async fn a_node_deleted_earlier_in_the_transaction_is_not_an_endpoint() {
    for victim_is_source in [false, true] {
        let db = test_support::open_db("endpoint-existence-deleted").await;
        let from = test_support::add_user(&db, "from").await;
        let to = test_support::add_user(&db, "to").await;
        let mut ctx = request(&db);
        ctx.enable_request_write_scope().await.unwrap();
        let source = ctx.execute_kv_read(&node(from)).await.unwrap();
        assert_eq!(add_edge(&mut ctx, source, to).await.unwrap(), 1);
        let victim = if victim_is_source { from } else { to };
        delete_in(&mut ctx, victim).await;

        assert_eq!(
            ctx.execute_kv_read(&node(victim)).await.unwrap(),
            ExecutionValue::Stream(Vec::new()),
            "the delete is visible to the source step"
        );
        let error = add_edge(&mut ctx, bound(from), to).await.unwrap_err();
        assert!(
            matches!(error, HelixDbError::NodeNotFound(id) if id == victim),
            "{error:?}"
        );
        ctx.abort_request_write_scope();
        drop(ctx);
        db.close().await.unwrap();
    }
}

/// A node this transaction created after seeing its ID absent is an endpoint.
#[tokio::test]
async fn a_node_created_after_its_absence_was_read_is_an_endpoint() {
    let db = test_support::open_db("endpoint-existence-created").await;
    let from = test_support::add_user(&db, "from").await;
    // IDs are allocated in order, so the next node created takes this one.
    let next = from + 1;
    let mut ctx = request(&db);
    ctx.enable_request_write_scope().await.unwrap();
    assert_eq!(
        ctx.execute_kv_read(&node(next)).await.unwrap(),
        ExecutionValue::Stream(Vec::new())
    );

    let created = ctx.row_create_node("User", vec![]).await.unwrap();
    assert_eq!(created, next);
    assert_eq!(add_edge(&mut ctx, bound(from), created).await.unwrap(), 1);
    assert_eq!(add_edge(&mut ctx, bound(created), from).await.unwrap(), 1);
    ctx.commit_request_write_scope().await.unwrap();
    drop(ctx);
    assert_eq!(
        count(&db, "MATCH ()-[r]->() RETURN count(r)").await,
        json!(2)
    );
    db.close().await.unwrap();
}

/// A property write forgets the node's answer; the next check reads the
/// transaction's own row and still finds the node.
#[tokio::test]
async fn a_property_write_in_the_transaction_keeps_the_node_an_endpoint() {
    let db = test_support::open_db("endpoint-existence-property").await;
    let from = test_support::add_user(&db, "from").await;
    let to = test_support::add_user(&db, "to").await;
    let mut ctx = request(&db);
    ctx.enable_request_write_scope().await.unwrap();
    assert_eq!(add_edge(&mut ctx, bound(from), to).await.unwrap(), 1);
    ctx.execute_mutation(
        bound(to),
        &exec::ExecMutationPlan::SetProperty {
            name: name("touched"),
            value: ir::PropertyInputPlan::Value(PropertyValue::I64(1)),
        },
    )
    .await
    .unwrap();
    let before = keys_read(&ctx);
    assert_eq!(add_edge(&mut ctx, bound(from), to).await.unwrap(), 1);
    assert_eq!(
        keys_read(&ctx),
        before + 1,
        "only the written node is read again"
    );
    ctx.commit_request_write_scope().await.unwrap();
    drop(ctx);
    assert_eq!(
        count(&db, "MATCH ()-[r]->() RETURN count(r)").await,
        json!(2)
    );
    db.close().await.unwrap();
}

/// Checks answered from earlier reads keep both race outcomes: a concurrent
/// delete of either endpoint aborts the insert, and a concurrent property
/// write leaves it alone.
#[tokio::test]
async fn recorded_answers_keep_the_concurrent_race_outcomes() {
    for (victim_is_source, delete) in [(false, true), (true, true), (false, false), (true, false)] {
        let db = test_support::open_db("endpoint-existence-races").await;
        let from = test_support::add_user(&db, "from").await;
        let to = test_support::add_user(&db, "to").await;
        let mut insert = request(&db);
        insert.enable_request_write_scope().await.unwrap();
        // Record both answers with no adjacency write, then insert from them.
        insert.node_rows(vec![from, to]).await.unwrap();
        let before = keys_read(&insert);
        assert_eq!(add_edge(&mut insert, bound(from), to).await.unwrap(), 1);
        assert_eq!(keys_read(&insert), before, "the insert reads no endpoint");

        let victim = if victim_is_source { from } else { to };
        let mut other = request(&db);
        other.enable_request_write_scope().await.unwrap();
        if delete {
            delete_in(&mut other, victim).await;
        } else {
            other
                .execute_mutation(
                    bound(victim),
                    &exec::ExecMutationPlan::SetProperty {
                        name: name("touched"),
                        value: ir::PropertyInputPlan::Value(PropertyValue::I64(1)),
                    },
                )
                .await
                .unwrap();
        }
        other.commit_request_write_scope().await.unwrap();

        let committed = insert.commit_request_write_scope().await;
        match (delete, committed) {
            (true, Err(error)) => assert!(is_conflict(&error), "{error:?}"),
            (false, Ok(())) => {}
            (delete, outcome) => panic!("delete={delete} committed {outcome:?}"),
        }
        drop((insert, other));
        let expected = if delete { json!(0) } else { json!(1) };
        assert_eq!(
            count(&db, "MATCH ()-[r]->() RETURN count(r)").await,
            expected
        );
        db.close().await.unwrap();
    }
}

/// A write to a node forgets its recorded answer and the commit dependency
/// that answer would have taken, but the write itself keeps the race: a
/// concurrent delete or relabel of the node aborts the transaction.
#[tokio::test]
async fn a_forgotten_answer_still_conflicts_through_the_write() {
    for relabel in [false, true] {
        let db = test_support::open_db("endpoint-existence-forgotten").await;
        let target = test_support::add_user(&db, "target").await;
        let set = |property: &str, value: &str| exec::ExecMutationPlan::SetProperty {
            name: name(property),
            value: ir::PropertyInputPlan::Value(PropertyValue::from(value)),
        };
        let mut writer = request(&db);
        writer.enable_request_write_scope().await.unwrap();
        // An answer no adjacency merge covers, then a write that forgets it.
        writer.node_rows(vec![target]).await.unwrap();
        writer
            .execute_mutation(bound(target), &set("touched", "yes"))
            .await
            .unwrap();

        let mut other = request(&db);
        other.enable_request_write_scope().await.unwrap();
        if relabel {
            other
                .execute_mutation(bound(target), &set("$label", "Note"))
                .await
                .unwrap();
        } else {
            delete_in(&mut other, target).await;
        }
        other.commit_request_write_scope().await.unwrap();

        let error = writer.commit_request_write_scope().await.unwrap_err();
        assert!(is_conflict(&error), "relabel={relabel}: {error:?}");
        drop((writer, other));
        db.close().await.unwrap();
    }
}

/// Answers belong to one transaction, which belongs to one tenant scope: the
/// same ID read in another scope is read again and judged there.
#[tokio::test]
async fn endpoint_answers_stay_inside_their_tenant_scope() {
    use crate::encoding::v2::keys::scope::{DataScope, TenantId};
    let db = test_support::open_db("endpoint-existence-tenants").await;
    let tenant = DataScope::Tenant(TenantId::from_ulid_str("00000000000000000000000001").unwrap());
    let scoped = || {
        let mut ctx = ExecutionContext::new_scoped(&db, context::ParamBindings::default(), tenant);
        ctx.row_memory = Some(Budget::new(16 * 1024 * 1024));
        ctx
    };
    let mut seed = scoped();
    let from = seed.row_create_node("N", vec![]).await.unwrap();
    let to = seed.row_create_node("N", vec![]).await.unwrap();
    drop(seed);

    let mut ctx = scoped();
    ctx.enable_request_write_scope().await.unwrap();
    assert_eq!(add_edge(&mut ctx, bound(from), to).await.unwrap(), 1);
    assert_eq!(add_edge(&mut ctx, bound(to), from).await.unwrap(), 1);
    assert_eq!(keys_read(&ctx), 2);
    ctx.commit_request_write_scope().await.unwrap();
    drop(ctx);

    let mut unscoped = request(&db);
    unscoped.enable_request_write_scope().await.unwrap();
    assert_eq!(
        unscoped.execute_kv_read(&node(from)).await.unwrap(),
        ExecutionValue::Stream(Vec::new())
    );
    let error = add_edge(&mut unscoped, bound(from), to).await.unwrap_err();
    assert!(matches!(error, HelixDbError::NodeNotFound(id) if id == from));
    unscoped.abort_request_write_scope();
    drop(unscoped);
    db.close().await.unwrap();
}

/// `for_each_param` edge groups, the shape bulk loaders send, insert every
/// row whose endpoints exist, reject the whole request on any missing one,
/// and see a node an earlier entry of the request deleted as missing.
#[tokio::test]
async fn for_each_edge_groups_check_every_endpoint() {
    let db = test_support::open_db("endpoint-existence-for-each").await;
    let nodes = [
        test_support::add_user(&db, "a").await,
        test_support::add_user(&db, "b").await,
        test_support::add_user(&db, "c").await,
    ];
    let group = |pairs: &[(u64, u64)]| {
        let rows = pairs
            .iter()
            .map(|(from, to)| {
                QueryValue::Object(
                    [
                        (
                            "f".to_string(),
                            QueryValue::I64(i64::try_from(*from).unwrap()),
                        ),
                        (
                            "t".to_string(),
                            QueryValue::I64(i64::try_from(*to).unwrap()),
                        ),
                    ]
                    .into_iter()
                    .collect(),
                )
            })
            .collect();
        let body = WriteBatch {
            entries: vec![BatchEntry::Query(Box::new(NamedQuery {
                name: None,
                condition: None,
                root: g()
                    .n(NodeRef::param("f"))
                    .add_e(
                        "R",
                        NodeRef::param("t"),
                        Vec::<(String, PropertyInput)>::new(),
                    )
                    .into_ast(),
            }))],
            returns: Vec::new(),
        };
        let row_type = ObjectFields::new([
            ("f".to_string(), QueryParamType::I64),
            ("t".to_string(), QueryParamType::I64),
        ])
        .unwrap();
        (body, row_type, QueryValue::Array(rows))
    };
    let send = |delete_first: Option<u64>, pairs: &[(u64, u64)]| {
        let (body, row_type, rows) = group(pairs);
        let batch = delete_first.map_or_else(write_batch, |victim| {
            write_batch().var_as("gone", g().n(NodeRef::id(victim)).drop())
        });
        QueryRequest::write(batch.for_each_param("rows", body))
            .with_typed_parameter(
                "rows",
                QueryParamType::Array(Box::new(QueryParamType::Record(row_type))),
                rows,
            )
            .unwrap()
    };
    let [a, b, c] = nodes;

    // Repeated endpoints across rows, a self-loop and both directions.
    db.query(send(None, &[(a, b), (a, c), (b, a), (a, b), (c, c)]))
        .await
        .unwrap();
    assert_eq!(
        count(&db, "MATCH ()-[r]->() RETURN count(r)").await,
        json!(5)
    );

    // A missing target fails the request; a missing source selects no row.
    let missing = c + 1_000;
    let error = db
        .query(send(None, &[(a, b), (b, missing)]))
        .await
        .unwrap_err();
    assert!(
        matches!(error, HelixDbError::NodeNotFound(id) if id == missing),
        "{error:?}"
    );
    db.query(send(None, &[(missing, a)])).await.unwrap();
    let error = db
        .query(send(Some(c), &[(a, b), (b, c)]))
        .await
        .unwrap_err();
    assert!(
        matches!(error, HelixDbError::NodeNotFound(id) if id == c),
        "{error:?}"
    );
    assert_eq!(
        count(&db, "MATCH ()-[r]->() RETURN count(r)").await,
        json!(5)
    );
    assert_eq!(count(&db, "MATCH (n) RETURN count(n)").await, json!(3));
    db.close().await.unwrap();
}
