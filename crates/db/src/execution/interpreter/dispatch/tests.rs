use helix_planner::context;

use super::test_support;
use super::*;

fn step_id(id: usize) -> exec::ExecStepId {
    exec::ExecStepId::new(id).expect("positive test step id")
}

fn row(id: u64) -> ExecutionRow {
    ExecutionRow::current(ElementRef::Node(id))
}

#[tokio::test]
async fn execute_step_skips_conditioned_steps_without_reading_missing_variables() {
    let db = test_support::open_db("dispatch-skip-condition").await;
    let mut ctx = ExecutionContext::new(&db, context::ParamBindings::default());
    let empty = test_support::name("empty");
    ctx.variables
        .insert(empty.clone(), ExecutionValue::Stream(Vec::new()));
    let step = exec::ExecStep {
        condition: exec::ExecCondition::Variable(ir::BatchVariableConditionPlan::VarNotEmpty(
            empty,
        )),
        op: exec::ExecOp::Variable {
            op: exec::ExecVariableOp::SourceInject {
                variable: test_support::name("would_error_if_executed"),
            },
        },
        ..test_support::step(1, Vec::new(), exec::ExecOp::Noop)
    };

    assert_eq!(
        ctx.execute_step(&step, None).await.unwrap(),
        ExecutionValue::Stream(Vec::new())
    );
}

#[tokio::test]
async fn execute_step_merges_dependency_values_with_dependency_provenance() {
    let db = test_support::open_db("dispatch-merge-provenance").await;
    let mut ctx = ExecutionContext::new(&db, context::ParamBindings::default());
    ctx.step_outputs
        .insert(step_id(1), ExecutionValue::Stream(vec![row(1), row(2)]));
    ctx.step_outputs
        .insert(step_id(2), ExecutionValue::Stream(vec![row(2), row(3)]));
    let step = test_support::step(
        3,
        vec![step_id(1), step_id(2)],
        exec::ExecOp::Merge {
            mode: exec::ExecMergeMode::Union,
        },
    );

    assert_eq!(
        ctx.execute_step(&step, None).await.unwrap(),
        ExecutionValue::Stream(vec![row(1), row(2), row(3)])
    );
}

#[tokio::test]
async fn execute_op_preserves_input_for_noop_and_barrier() {
    let db = test_support::open_db("dispatch-pass-through").await;
    let mut ctx = ExecutionContext::new(&db, context::ParamBindings::default());
    let input = ExecutionValue::Stream(vec![row(7)]);

    assert_eq!(
        ctx.execute_op(&exec::ExecOp::Noop, input.clone())
            .await
            .unwrap(),
        input
    );
    assert_eq!(
        ctx.execute_op(
            &exec::ExecOp::Barrier {
                name: test_support::name("optimization")
            },
            ExecutionValue::Count(3)
        )
        .await
        .unwrap(),
        ExecutionValue::Count(3)
    );
}

#[tokio::test]
async fn execute_op_routes_simple_stream_contracts() {
    let db = test_support::open_db("dispatch-simple-stream").await;
    let alice = test_support::add_user(&db, "alice").await;
    let bob = test_support::add_user(&db, "bob").await;
    let mut ctx = ExecutionContext::new(&db, context::ParamBindings::default());
    let input = ExecutionValue::Stream(vec![row(1), row(2), row(3), row(2)]);

    assert_eq!(
        ctx.execute_op(
            &exec::ExecOp::Filter {
                predicate: ir::PredicatePlan::new(Predicate::eq("name", "alice"))
                    .expect("valid predicate"),
            },
            ExecutionValue::Stream(vec![row(alice), row(bob)]),
        )
        .await
        .unwrap(),
        ExecutionValue::Stream(vec![row(alice)])
    );

    assert_eq!(
        ctx.execute_op(
            &exec::ExecOp::Limit {
                count: ir::StreamBoundPlan::Literal(2)
            },
            input.clone()
        )
        .await
        .unwrap(),
        ExecutionValue::Stream(vec![row(1), row(2)])
    );
    assert_eq!(
        ctx.execute_op(
            &exec::ExecOp::Skip {
                count: ir::StreamBoundPlan::Literal(1)
            },
            input.clone()
        )
        .await
        .unwrap(),
        ExecutionValue::Stream(vec![row(2), row(3), row(2)])
    );
    assert_eq!(
        ctx.execute_op(
            &exec::ExecOp::Range {
                range: ir::StreamRangePlan::Literal(ir::StreamLiteralRange::new(1, 3).unwrap())
            },
            input.clone()
        )
        .await
        .unwrap(),
        ExecutionValue::Stream(vec![row(2), row(3)])
    );
    assert_eq!(
        ctx.execute_op(&exec::ExecOp::Distinct, input)
            .await
            .unwrap(),
        ExecutionValue::Stream(vec![row(1), row(2), row(3)])
    );
}

#[tokio::test]
async fn execute_op_routes_variable_dispatch() {
    let db = test_support::open_db("dispatch-variable").await;
    let mut ctx = ExecutionContext::new(&db, context::ParamBindings::default());
    let input = ExecutionValue::Stream(vec![row(4)]);
    let variable = test_support::name("saved");

    assert_eq!(
        ctx.execute_op(
            &exec::ExecOp::Variable {
                op: exec::ExecVariableOp::Stream(ir::StreamVariableOp::Store(variable.clone()))
            },
            input.clone()
        )
        .await
        .unwrap(),
        input
    );
    assert_eq!(
        ctx.execute_op(
            &exec::ExecOp::Variable {
                op: exec::ExecVariableOp::SourceInject { variable }
            },
            ExecutionValue::Stream(Vec::new())
        )
        .await
        .unwrap(),
        ExecutionValue::Stream(vec![row(4)])
    );
}

#[tokio::test]
async fn execute_op_rejects_direct_merge_without_dependency_provenance() {
    let db = test_support::open_db("dispatch-direct-merge").await;
    let mut ctx = ExecutionContext::new(&db, context::ParamBindings::default());

    let err = ctx
        .execute_op(
            &exec::ExecOp::Merge {
                mode: exec::ExecMergeMode::Concat,
            },
            ExecutionValue::Stream(Vec::new()),
        )
        .await
        .unwrap_err();

    assert!(
        matches!(err, HelixDbError::InvariantViolation(message) if message.contains("dependency provenance"))
    );
}

#[tokio::test]
async fn every_fully_ready_index_family_enqueues_create_and_drop() {
    let db = test_support::open_db("dispatch-index-ddl-v2-ready").await;
    let mut context = ExecutionContext::new(&db, context::ParamBindings::default());
    let key = || helix_planner::catalog::ScopedPropertyKey::try_new("User", "indexed").unwrap();
    let plans = [
        ir::IndexDdlPlan::Create {
            spec: ir::IndexDdlCreateSpec::NodeEquality {
                key: key(),
                uniqueness: helix_planner::catalog::IndexUniqueness::NonUnique,
            },
            mode: ir::IndexCreateMode::ErrorIfExists,
        },
        ir::IndexDdlPlan::Drop {
            spec: ir::IndexDdlDropSpec::NodeEquality {
                key: key(),
                uniqueness: helix_planner::catalog::IndexUniqueness::NonUnique,
            },
        },
        ir::IndexDdlPlan::Create {
            spec: ir::IndexDdlCreateSpec::NodeVector {
                key: key(),
                dimension: ir::VectorIndexDimension::new(3).unwrap(),
                metric: ir::VectorIndexMetric::Cosine,
                scope: helix_planner::catalog::SearchIndexScope::Unscoped,
            },
            mode: ir::IndexCreateMode::ErrorIfExists,
        },
        ir::IndexDdlPlan::Drop {
            spec: ir::IndexDdlDropSpec::NodeVector { key: key() },
        },
        ir::IndexDdlPlan::Create {
            spec: ir::IndexDdlCreateSpec::NodeText {
                key: key(),
                scope: helix_planner::catalog::SearchIndexScope::Unscoped,
            },
            mode: ir::IndexCreateMode::ErrorIfExists,
        },
        ir::IndexDdlPlan::Drop {
            spec: ir::IndexDdlDropSpec::NodeText { key: key() },
        },
    ];

    for plan in plans {
        let value = context
            .execute_op(
                &exec::ExecOp::IndexDdl { plan },
                ExecutionValue::Stream(Vec::new()),
            )
            .await
            .expect("fully ready family DDL returns a durable receipt");
        assert!(matches!(value, ExecutionValue::IndexDdlReceipt(_)));
    }
    db.close().await.expect("writer closes");
}

#[tokio::test]
async fn object_store_index_ddl_needs_no_external_runtime_authority() {
    let db = test_support::open_db_with_object_store(
        "dispatch-index-ddl-shared-unavailable",
        std::sync::Arc::new(slatedb::object_store::memory::InMemory::new()),
    )
    .await;
    let mut context = ExecutionContext::new(&db, context::ParamBindings::default());
    let key = || helix_planner::catalog::ScopedPropertyKey::try_new("User", "indexed").unwrap();
    for plan in [
        ir::IndexDdlPlan::Create {
            spec: ir::IndexDdlCreateSpec::NodeEquality {
                key: key(),
                uniqueness: helix_planner::catalog::IndexUniqueness::NonUnique,
            },
            mode: ir::IndexCreateMode::ErrorIfExists,
        },
        ir::IndexDdlPlan::Create {
            spec: ir::IndexDdlCreateSpec::NodeVector {
                key: key(),
                dimension: ir::VectorIndexDimension::new(3).unwrap(),
                metric: ir::VectorIndexMetric::Cosine,
                scope: helix_planner::catalog::SearchIndexScope::Unscoped,
            },
            mode: ir::IndexCreateMode::ErrorIfExists,
        },
    ] {
        let value = context
            .execute_op(
                &exec::ExecOp::IndexDdl { plan },
                ExecutionValue::Stream(Vec::new()),
            )
            .await
            .expect("equality and vector DDL need no external runtime");
        assert!(matches!(value, ExecutionValue::IndexDdlReceipt(_)));
    }

    let value = context
        .execute_op(
            &exec::ExecOp::IndexDdl {
                plan: ir::IndexDdlPlan::Create {
                    spec: ir::IndexDdlCreateSpec::NodeText {
                        key: key(),
                        scope: helix_planner::catalog::SearchIndexScope::Unscoped,
                    },
                    mode: ir::IndexCreateMode::ErrorIfExists,
                },
            },
            ExecutionValue::Stream(Vec::new()),
        )
        .await
        .expect("text DDL uses the opened object store directly");
    assert!(matches!(value, ExecutionValue::IndexDdlReceipt(_)));
    db.close().await.expect("writer closes");
}

/// Unique maintenance is deferred until a step observes it, so two
/// conflicting writes in one request fail the observing step with the
/// violation before that step runs.
#[tokio::test]
async fn step_flush_surfaces_a_pending_unique_conflict() {
    let db = test_support::open_db_with_config(
        test_support::in_memory_config("dispatch-flush-unique-conflict")
            .with_unique_equality_index("User", "email"),
    )
    .await;
    let mut context = ExecutionContext::new(&db, context::ParamBindings::default());
    context.enable_request_write_scope().await.unwrap();
    let add = exec::ExecOp::Mutation {
        plan: exec::ExecMutationPlan::AddNodeSource {
            label: test_support::name("User"),
            properties: test_support::assignments(vec![(
                "email",
                helix_ast::value::PropertyValue::from("taken@example.com"),
            )]),
        },
    };
    for _ in 0..2 {
        context
            .execute_op(&add, ExecutionValue::Stream(Vec::new()))
            .await
            .expect("conflicting writes stage without flushing");
    }

    assert!(matches!(
        context
            .execute_step(
                &test_support::step(
                    1,
                    Vec::new(),
                    exec::ExecOp::Barrier {
                        name: test_support::name("unique visibility"),
                    },
                ),
                None
            )
            .await,
        Err(HelixDbError::UniqueConstraintViolation { .. })
    ));
    context.abort_request_write_scope();
    db.close().await.expect("writer closes");
}

/// Isolated DDL commits the open write before changing the catalog, then
/// reopens it. A deadline that expires before the reopen fails the
/// request without a write scope, while the DDL stays durably accepted.
#[tokio::test]
async fn expired_deadline_after_isolated_ddl_does_not_reopen_the_write() {
    let db = test_support::open_db("dispatch-ddl-reopen-deadline").await;
    let create = exec::ExecOp::IndexDdl {
        plan: ir::IndexDdlPlan::Create {
            spec: ir::IndexDdlCreateSpec::NodeEquality {
                key: helix_planner::catalog::ScopedPropertyKey::try_new("User", "email").unwrap(),
                uniqueness: helix_planner::catalog::IndexUniqueness::NonUnique,
            },
            mode: ir::IndexCreateMode::ErrorIfExists,
        },
    };
    let mut context = ExecutionContext::new(&db, context::ParamBindings::default());
    context.enable_request_write_scope().await.unwrap();
    // Only the check before the DDL commits passes.
    context.fail_deadline_after(1);

    assert!(matches!(
        context
            .execute_op(&create, ExecutionValue::Stream(Vec::new()))
            .await,
        Err(HelixDbError::QueryDeadlineExceeded)
    ));
    assert!(!context.has_active_write_tx());
    assert!(matches!(
        ExecutionContext::new(&db, context::ParamBindings::default())
            .execute_op(&create, ExecutionValue::Stream(Vec::new()))
            .await,
        Err(HelixDbError::IndexAlreadyExists(_))
    ));
    db.close().await.expect("writer closes");
}
