use super::*;

#[tokio::test]
async fn recursive_count_adapters_reject_non_rows_before_polling() {
    use exec::ExecCountCursorPlan as C;
    let db = test_support::open_db("recursive-count-row-types").await;
    let saved = test_support::name("saved");
    let select = C::Variable {
        input: Box::new(C::EmptyRows),
        op: helix_planner::logical::PureStreamVariableOp::Select(saved.clone()),
    };
    let zero = exec::ExecCountWindowPlan {
        skip: exec::ExecUsizeExpr::Literal(0),
        take: exec::ExecCountTake::AtMost(exec::ExecUsizeExpr::Literal(0)),
    };
    let mut plans = [
        select.clone(),
        C::Window {
            input: Box::new(select.clone()),
            window: zero.clone(),
        },
        C::Distinct {
            input: Box::new(select.clone()),
            plan: exec::ExecCountDistinctPlan::OrderedRows,
        },
        C::Union {
            driver: Box::new(C::EmptyRows),
            rest: ir::AtLeast::from_one(select.clone()),
        },
        C::Intersect {
            driver: Box::new(C::EmptyRows),
            rest: ir::AtLeast::from_one(select),
        },
        C::RuntimeInput(exec::ExecRuntimeInputPlan::Variable(saved.clone())),
        C::NodeRuntimeInput(exec::ExecRuntimeInputPlan::Variable(saved.clone())),
        C::EdgeRuntimeInput(exec::ExecRuntimeInputPlan::Variable(saved.clone())),
    ]
    .into_iter()
    .map(|plan| (plan, false))
    .collect::<Vec<_>>();
    for op in [
        helix_planner::logical::PureStreamVariableOp::Inject(saved.clone()),
        helix_planner::logical::PureStreamVariableOp::Within(saved.clone()),
        helix_planner::logical::PureStreamVariableOp::Without(saved.clone()),
    ] {
        let accepts_folded = matches!(
            op,
            helix_planner::logical::PureStreamVariableOp::Within(_)
                | helix_planner::logical::PureStreamVariableOp::Without(_)
        );
        for input in [C::EmptyRows, C::InputRows] {
            let variable = C::Variable {
                input: Box::new(input),
                op: op.clone(),
            };
            plans.push((variable.clone(), accepts_folded));
            plans.push((
                C::Window {
                    input: Box::new(variable),
                    window: zero.clone(),
                },
                accepts_folded,
            ));
        }
    }
    for value in [
        ExecutionValue::Scalars(Vec::new()),
        ExecutionValue::Scalars(vec![ExecutionScalar::Value(DbPropertyValue::I64(1))]),
        ExecutionValue::Count(0),
        ExecutionValue::Bool(false),
        ExecutionValue::FoldedStream(FoldedStream::new(Vec::new())),
        ExecutionValue::FoldedStream(FoldedStream::new(vec![ExecutionRow::current(
            access::kv::element_ref(exec::ElementKeyspace::NodeProperty, 1),
        )])),
        ExecutionValue::Stream(Vec::new()),
        ExecutionValue::Stream(vec![ExecutionRow::current(access::kv::element_ref(
            exec::ElementKeyspace::NodeProperty,
            1,
        ))]),
        ExecutionValue::Stream(vec![ExecutionRow::current(access::kv::element_ref(
            exec::ElementKeyspace::EdgeEndpoints,
            1,
        ))]),
    ]
    .into_iter()
    .map(Some)
    .chain(std::iter::once(None))
    {
        let rows_valid = matches!(value, Some(ExecutionValue::Stream(_)));
        let folded = matches!(value, Some(ExecutionValue::FoldedStream(_)));
        for op in [
            ir::StreamVariableOp::Inject(saved.clone()),
            ir::StreamVariableOp::Within(saved.clone()),
            ir::StreamVariableOp::Without(saved.clone()),
        ] {
            let mut ctx = ExecutionContext::new(&db, context::ParamBindings::default());
            value.iter().for_each(|value| {
                ctx.variables.insert(saved.clone(), value.clone());
            });
            let valid = rows_valid
                || (folded
                    && matches!(
                        op,
                        ir::StreamVariableOp::Within(_) | ir::StreamVariableOp::Without(_)
                    ));
            let op = exec::ExecOp::Variable {
                op: exec::ExecVariableOp::Stream(op),
            };
            for rows in [
                Vec::new(),
                vec![ExecutionRow::current(access::kv::element_ref(
                    exec::ElementKeyspace::NodeProperty,
                    1,
                ))],
            ] {
                assert_eq!(
                    Cursor::materialized(ExecutionValue::Stream(rows))
                        .unwrap()
                        .wrap(&ctx, &op)
                        .is_ok(),
                    valid
                );
                assert_eq!(ctx.pull_work.snapshot().source_visits, 0);
            }
        }
        for (plan, accepts_folded) in &plans {
            let valid = rows_valid || (folded && *accepts_folded);
            let mut ctx = ExecutionContext::new(&db, context::ParamBindings::default());
            value.iter().for_each(|value| {
                ctx.variables.insert(saved.clone(), value.clone());
            });
            let dependency = || {
                Some(ExecutionValue::Stream(vec![ExecutionRow::current(
                    access::kv::element_ref(exec::ElementKeyspace::NodeProperty, 1),
                )]))
            };
            assert_eq!(
                ctx.pull_count_rows(plan, &mut dependency()).await.is_ok(),
                valid
            );
            for take in [Some(0), Some(1), None] {
                assert_eq!(
                    ctx.pull_count_cardinality(plan, &mut dependency(), 0, take)
                        .await
                        .is_ok(),
                    valid
                );
            }
            for window in [zero.clone(), exec::ExecCountWindowPlan::identity()] {
                let plan = exec::ExecCountStreamPlan {
                    cursor: plan.clone(),
                    window,
                };
                assert_eq!(
                    stream(
                        &mut ctx,
                        &plan,
                        Cursor::materialized(ExecutionValue::Stream(Vec::new())).unwrap()
                    )
                    .await
                    .is_ok(),
                    valid
                );
                let op = exec::ExecOp::Count {
                    plan: Box::new(exec::ExecCountPlan::Stream(plan)),
                };
                // This is the constructor used even when an outer LIMIT 0
                // suppresses the entire count node's polling.
                assert_eq!(
                    Cursor::materialized(ExecutionValue::Stream(Vec::new()))
                        .unwrap()
                        .wrap(&ctx, &op)
                        .is_ok(),
                    valid
                );
            }
        }
    }
    db.close().await.unwrap();
}
#[tokio::test]
async fn folded_membership_matches_eager_rows_and_counts() {
    let db = test_support::open_db("folded-membership-contract").await;
    let saved = test_support::name("saved");
    let node = ExecutionRow::current(access::kv::element_ref(
        exec::ElementKeyspace::NodeProperty,
        1,
    ));
    let edge = ExecutionRow::current(access::kv::element_ref(
        exec::ElementKeyspace::EdgeEndpoints,
        1,
    ));
    let other = ExecutionRow::current(access::kv::element_ref(
        exec::ElementKeyspace::NodeProperty,
        2,
    ));
    for operand_rows in [
        vec![],
        vec![node.clone()],
        vec![edge.clone(), edge.clone(), ExecutionRow::empty()],
    ] {
        for folded in [false, true] {
            let value = if folded {
                ExecutionValue::FoldedStream(FoldedStream::new(operand_rows.clone()))
            } else {
                ExecutionValue::Stream(operand_rows.clone())
            };
            for rows in [
                vec![],
                vec![
                    node.clone(),
                    edge.clone(),
                    other.clone(),
                    node.clone(),
                    ExecutionRow::empty(),
                ],
            ] {
                for op in [
                    helix_planner::logical::PureStreamVariableOp::Within(saved.clone()),
                    helix_planner::logical::PureStreamVariableOp::Without(saved.clone()),
                ] {
                    let mut ctx = ExecutionContext::new(&db, context::ParamBindings::default());
                    ctx.variables.insert(saved.clone(), value.clone());
                    let input = ExecutionValue::Stream(rows.clone());
                    let variable = exec::ExecOp::Variable {
                        op: exec::ExecVariableOp::Stream(op.to_stream_op()),
                    };
                    let expected_value = ctx
                        .variable(
                            input.clone(),
                            &exec::ExecVariableOp::Stream(op.to_stream_op()),
                        )
                        .unwrap();
                    let expected = ctx.stream_rows(expected_value, "test").unwrap();
                    let plan = exec::ExecCountCursorPlan::Variable {
                        input: Box::new(exec::ExecCountCursorPlan::InputRows),
                        op,
                    };
                    assert_eq!(
                        ctx.pull_count_rows(&plan, &mut Some(input.clone()))
                            .await
                            .unwrap(),
                        expected
                    );
                    for take in [Some(0), Some(1), None] {
                        let cursor = Cursor::materialized(input.clone())
                            .unwrap()
                            .wrap(&ctx, &variable)
                            .unwrap();
                        let limit = exec::ExecOp::Limit {
                            count: ir::StreamBoundPlan::Literal(take.unwrap_or(usize::MAX)),
                        };
                        let actual = cursor
                            .wrap(&ctx, &limit)
                            .unwrap()
                            .drain(&mut ctx)
                            .await
                            .unwrap();
                        let limit = take.unwrap_or(usize::MAX);
                        assert_eq!(
                            ctx.stream_rows(actual, "test").unwrap(),
                            expected.iter().take(limit).cloned().collect::<Vec<_>>()
                        );
                        for skip in [0, 1] {
                            let expected_count = expected.iter().skip(skip).take(limit).count();
                            assert_eq!(
                                ctx.pull_count_cardinality(
                                    &plan,
                                    &mut Some(input.clone()),
                                    skip,
                                    take
                                )
                                .await
                                .unwrap(),
                                expected_count
                            );
                            let window = exec::ExecCountWindowPlan {
                                skip: exec::ExecUsizeExpr::Literal(skip),
                                take: take.map_or(exec::ExecCountTake::All, |take| {
                                    exec::ExecCountTake::AtMost(exec::ExecUsizeExpr::Literal(take))
                                }),
                            };
                            let stream_plan = exec::ExecCountStreamPlan {
                                cursor: plan.clone(),
                                window,
                            };
                            let result = stream(
                                &mut ctx,
                                &stream_plan,
                                Cursor::materialized(input.clone()).unwrap(),
                            )
                            .await
                            .unwrap();
                            assert!(
                                matches!(result, ExecutionValue::Count(count) if count == expected_count)
                            );
                        }
                    }
                    assert_eq!(ctx.pull_work.snapshot().source_visits, 0);
                }
            }
        }
    }
    db.close().await.unwrap();
}

/// A structural count over a node label reads the label bitmap when its
/// leaf is first polled, and a corrupt bitmap fails the count.
#[tokio::test]
async fn label_leaf_propagates_a_corrupt_label_bitmap() {
    use crate::encoding::{indexes, keys};
    let db = test_support::open_db("pull-count-corrupt-label").await;
    test_support::add_user(&db, "alice").await;
    test_support::add_user(&db, "bob").await;
    let plan = exec::ExecCountPlan::Stream(exec::ExecCountStreamPlan {
        cursor: exec::ExecCountCursorPlan::Filter {
            input: Box::new(exec::ExecCountCursorPlan::NodeLabelBitmap(
                test_support::name("User"),
            )),
            predicate: ir::PredicatePlan::new(Predicate::eq("name", "alice")).unwrap(),
        },
        window: exec::ExecCountWindowPlan::identity(),
    });
    let mut ctx = ExecutionContext::new(&db, context::ParamBindings::default());
    assert_eq!(
        ctx.execute_count(ExecutionValue::Stream(Vec::new()), &plan)
            .await
            .unwrap(),
        ExecutionValue::Count(1)
    );

    db.inner_db()
        .put(
            keys::DataKey::Data {
                scope: keys::scope::DataScope::LegacyUnscoped,
                kind: keys::DataKeyKind::PropertyIndex(indexes::PropertyIndexKey::NodeLabel(
                    crate::encoding::indexes::label::NodeLabelKey::new(
                        crate::encoding::indexes::label::LabelIdentity::new("User").unwrap(),
                    ),
                )),
            }
            .to_bytes(),
            bytes::Bytes::from_static(b"corrupt label bitmap"),
        )
        .await
        .unwrap();
    assert!(matches!(
        ctx.execute_count(ExecutionValue::Stream(Vec::new()), &plan)
            .await,
        Err(HelixDbError::Encoding(_))
    ));
    db.close().await.unwrap();
}
