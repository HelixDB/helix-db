//! Grep record reads and row contracts.
//!
//! Dispatch reads every input record in batches; a pull cursor under a small
//! window reads only its first batch. Both keep rows, their order and their
//! annotations exactly as the whole-input run does.

use super::super::super::{ExecutionContext, RowVirtualProperties};
use super::support::*;

const USERS: usize = 40;

async fn users(database: &str) -> (crate::HelixDB, Vec<u64>) {
    let db = test_support::open_db(database).await;
    let mut ids = Vec::new();
    for index in 0..USERS {
        ids.push(
            test_support::add_node_with_properties(
                &db,
                "User",
                vec![("name", PropertyValue::from(format!("match {index}")))],
            )
            .await,
        );
    }
    (db, ids)
}

fn grep_op(pattern: helix_ast::grep::GrepPattern) -> exec::ExecOp {
    exec::ExecOp::Grep {
        plan: Box::new(
            ir::GrepPlan::new(catalog::ElementKind::Node, "User", "name", &pattern)
                .expect("valid grep plan"),
        ),
    }
}

/// `source(ids) -> ops...` with each step consuming the previous one.
fn linear(ops: Vec<exec::ExecOp>) -> exec::ExecutablePlan {
    let ops = std::iter::once(exec::ExecOp::Access {
        plan: Box::new(exec::ExecAccessPlan::Node(
            exec::ExecNodeAccessPlan::FromParam { param: name("ids") },
        )),
    })
    .chain(ops)
    .collect::<Vec<_>>();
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

async fn run(
    db: &crate::HelixDB,
    ids: &[u64],
    plan: &exec::ExecutablePlan,
    pattern: Option<&str>,
) -> (crate::Result<ExecutionValue>, usize) {
    let mut params = context::ParamBindings::default().with_value(name("ids"), ids_value(ids));
    if let Some(pattern) = pattern {
        params = params
            .with_value(name("pattern"), PropertyValue::from(pattern))
            .with_query_value(
                name("pattern"),
                helix_ast::query::QueryValue::String(pattern.to_owned()),
            );
    }
    let mut ctx = ExecutionContext::new(db, params);
    let result = async {
        ctx.execute_steps(
            plan.steps(),
            plan.execution_order(),
            plan.root(),
            plan.execution_program(),
        )
        .await?;
        Ok(ctx
            .finish(plan.root(), &exec::ExecutableReturns::None)?
            .last
            .expect("root result"))
    }
    .await;
    (result, ctx.projection_read_snapshot().property_gets)
}

#[tokio::test]
async fn pull_grep_reads_growing_batches_and_dispatch_reads_every_record() {
    let (db, ids) = users("grep-record-reads").await;
    let pattern = || helix_ast::grep::GrepPattern::literal("match");
    let limit = |count| exec::ExecOp::Limit {
        count: ir::StreamBoundPlan::Literal(count),
    };
    for (ops, rows, reads) in [
        // Dispatch: one record per row.
        (vec![grep_op(pattern())], USERS, USERS),
        // Pull: the first batch holds 16 rows, the next up to 32.
        (vec![grep_op(pattern()), limit(1)], 1, 16),
        (vec![grep_op(pattern()), limit(16)], 16, 16),
        (vec![grep_op(pattern()), limit(17)], 17, USERS),
    ] {
        let (result, actual_reads) = run(&db, &ids, &linear(ops), None).await;
        let ExecutionValue::Stream(kept) = result.unwrap() else {
            panic!("grep returns rows");
        };
        assert_eq!(row_ids(kept), ids[..rows].to_vec());
        assert_eq!(actual_reads, reads, "{rows} rows");
    }
    db.close().await.unwrap();
}

#[tokio::test]
async fn invalid_parameter_patterns_fail_in_dispatch_and_pull_without_rows() {
    let (db, _) = users("grep-invalid-parameter").await;
    let op = || grep_op(helix_ast::grep::GrepPattern::regex_param("pattern"));
    for ops in [
        vec![op()],
        vec![
            op(),
            exec::ExecOp::Limit {
                count: ir::StreamBoundPlan::Literal(1),
            },
        ],
    ] {
        let (result, reads) = run(&db, &[], &linear(ops), Some("(")).await;
        let error = result.expect_err("an invalid pattern fails");
        assert!(
            matches!(error, crate::error::HelixDbError::InvalidGrepPattern(_)),
            "{error}"
        );
        assert_eq!(reads, 0);
    }
    db.close().await.unwrap();
}

#[tokio::test]
async fn grep_keeps_order_duplicates_and_annotations() {
    let db = test_support::open_db("grep-row-contract").await;
    let ada = test_support::add_node_with_properties(
        &db,
        "User",
        vec![("name", PropertyValue::from("ada"))],
    )
    .await;
    let bob = test_support::add_node_with_properties(
        &db,
        "User",
        vec![("name", PropertyValue::from("bob"))],
    )
    .await;
    let robot = test_support::add_node_with_properties(
        &db,
        "Robot",
        vec![("name", PropertyValue::from("ada"))],
    )
    .await;
    let numeric =
        test_support::add_node_with_properties(&db, "User", vec![("name", PropertyValue::I64(7))])
            .await;
    let scored = |id| {
        let mut row = row(id);
        row.virtual_properties =
            RowVirtualProperties::from_one(name("$score"), DbPropertyValue::F64(0.5));
        row
    };
    let input = vec![
        scored(bob),
        scored(ada),
        scored(robot),
        scored(numeric),
        scored(ada),
    ];
    let mut ctx = ExecutionContext::new(&db, context::ParamBindings::default());
    let kept = ctx
        .execute_op(
            &grep_op(helix_ast::grep::GrepPattern::regex("a.a")),
            ExecutionValue::Stream(input),
        )
        .await
        .unwrap();
    let ExecutionValue::Stream(kept) = kept else {
        panic!("grep returns rows");
    };
    assert_eq!(kept.len(), 2);
    for row in &kept {
        assert_eq!(row.current, Some(ElementRef::Node(ada)));
        assert_eq!(
            row.virtual_properties.get(&name("$score")),
            Some(DbPropertyValue::F64(0.5))
        );
        assert_eq!(
            row.virtual_properties.get(&name("$match_count")),
            Some(DbPropertyValue::I64(1))
        );
        assert_eq!(
            row.virtual_properties.get(&name("$matches")),
            Some(DbPropertyValue::Array(vec![DbPropertyValue::Object(
                BTreeMap::from([
                    ("start".to_string(), DbPropertyValue::I64(0)),
                    ("end".to_string(), DbPropertyValue::I64(3)),
                    (
                        "text".to_string(),
                        DbPropertyValue::String("ada".to_string())
                    ),
                ])
            )]))
        );
    }
    // Running the step again, as a branch does per parent row, reuses the
    // request's compiled matcher.
    ctx.execute_op(
        &grep_op(helix_ast::grep::GrepPattern::regex("a.a")),
        ExecutionValue::Stream(vec![row(ada)]),
    )
    .await
    .unwrap();
    assert_eq!(ctx.grep_matchers.len(), 1);
    db.close().await.unwrap();
}
