use super::support::*;

#[tokio::test]
async fn dynamic_range_uses_runtime_parameter_bounds() {
    let db = test_support::open_db("stream-dynamic-range").await;
    let ids = [
        test_support::add_user(&db, "ada").await,
        test_support::add_user(&db, "grace").await,
        test_support::add_user(&db, "katherine").await,
        test_support::add_user(&db, "margaret").await,
    ];
    let ids_param = name("ids");
    let start_param = name("start");
    let end_param = name("end");
    let range = ir::StreamRangePlan::new(
        StreamBound::expr(Expr::param(start_param.as_ref())),
        StreamBound::expr(Expr::param(end_param.as_ref())),
    )
    .expect("valid dynamic range");
    let access_id = exec::ExecStepId::new(1).expect("positive step id");
    let range_id = exec::ExecStepId::new(2).expect("positive step id");
    let plan = test_support::executable(
        ir::PlanKind::Read,
        vec![
            node_access_step(1, ids_param.clone()),
            test_support::step(2, vec![access_id], exec::ExecOp::Range { range }),
            test_support::step(
                3,
                vec![range_id],
                exec::ExecOp::Project {
                    projection: ir::ProjectionPlan::Id,
                },
            ),
        ],
        3,
    );

    let result = db
        .execute(
            &plan,
            context::ParamBindings::default()
                .with_value(ids_param, ids_value(&ids))
                .with_value(start_param, PropertyValue::I64(1))
                .with_value(end_param, PropertyValue::I64(3)),
        )
        .await
        .expect("dynamic range executes")
        .last
        .expect("project step returns a value");

    assert_eq!(
        result,
        ExecutionValue::Scalars(vec![
            ExecutionScalar::NodeId(ids[1]),
            ExecutionScalar::NodeId(ids[2]),
        ])
    );
}
