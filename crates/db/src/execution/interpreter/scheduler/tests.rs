mod fused_vector_search;
mod pull_regions;

use helix_planner::{context, exec, ir, properties, trace};

use super::super::runtime_context;
use super::super::test_support;
use super::*;

fn id(value: usize) -> exec::ExecStepId {
    exec::ExecStepId::new(value).expect("positive step ID")
}

fn by_id(steps: &[exec::ExecStep]) -> BTreeMap<exec::ExecStepId, &exec::ExecStep> {
    steps.iter().map(|step| (step.id, step)).collect()
}

fn named(value: &str) -> ir::NonEmptyString {
    ir::NonEmptyString::new(value).expect("valid name")
}

#[test]
fn output_use_plan_counts_repeated_dependencies_and_conditions() {
    let dependency = id(1);
    let step = exec::ExecStep {
        dependencies: vec![dependency, dependency],
        condition: exec::ExecCondition::PreviousStepNotEmpty { dependency },
        ..test_support::step(2, Vec::new(), exec::ExecOp::Noop)
    };

    let uses = step_output_references(&step).expect("output use plan is valid");

    assert_eq!(uses.iter().count(), 1);
    assert_eq!(uses.get(&dependency).map(|count| count.get()), Some(3));
}

#[tokio::test]
async fn parallel_context_releases_every_repeated_reference_when_condition_skips() {
    let db = test_support::open_db("parallel-context-repeated-references").await;
    let dependency = id(1);
    let step = exec::ExecStep {
        dependencies: vec![dependency, dependency],
        condition: exec::ExecCondition::PreviousStepNotEmpty { dependency },
        ..test_support::step(2, Vec::new(), exec::ExecOp::Noop)
    };
    let mut context = ExecutionContext::new(&db, context::ParamBindings::default());
    context
        .step_outputs
        .insert(dependency, ExecutionValue::Stream(Vec::new()));
    context.step_output_uses.insert(
        dependency,
        NonZeroUsize::new(4).expect("three task references and one later reference"),
    );

    let mut parallel = context
        .parallel_step_context(&step)
        .expect("parallel context transfer is valid");

    assert_eq!(
        context
            .step_output_uses
            .get(&dependency)
            .map(|count| count.get()),
        Some(1)
    );
    assert!(context.step_outputs.contains_key(&dependency));
    assert_eq!(
        parallel
            .step_output_uses
            .get(&dependency)
            .map(|count| count.get()),
        Some(3)
    );
    assert_eq!(
        parallel.execute_step(&step, None).await.unwrap(),
        ExecutionValue::Stream(Vec::new())
    );
    assert!(!parallel.step_output_uses.contains_key(&dependency));
    assert!(!parallel.step_outputs.contains_key(&dependency));
}

#[test]
fn stage_mode_parallelizes_only_context_isolated_steps() {
    let isolated = vec![
        test_support::step(1, Vec::new(), exec::ExecOp::Noop),
        test_support::step(2, Vec::new(), exec::ExecOp::Noop),
    ];
    let policy =
        exec::ExecParallelStagePolicy::new(properties::PositiveUsize::new(1).unwrap(), false);
    let stage = exec::ExecExecutionStage::Parallel(exec::ExecParallelStage::new(
        ir::AtLeast::<_, 2>::from_pair(id(1), id(2)),
        policy,
    ));
    assert_eq!(
        StageExecutionMode::for_stage(&stage, &by_id(&isolated)).unwrap(),
        StageExecutionMode::ParallelIsolated(policy)
    );

    let stateful = vec![
        test_support::step(1, Vec::new(), exec::ExecOp::Noop),
        test_support::step(
            2,
            Vec::new(),
            exec::ExecOp::Variable {
                op: exec::ExecVariableOp::Stream(ir::StreamVariableOp::Store(named("x"))),
            },
        ),
    ];
    assert_eq!(
        StageExecutionMode::for_stage(&stage, &by_id(&stateful)).unwrap(),
        StageExecutionMode::Serial
    );

    let barrier = vec![
        test_support::step(1, Vec::new(), exec::ExecOp::Noop),
        exec::ExecStep {
            schedule: exec::ExecSchedule::Barrier,
            ..test_support::step(2, Vec::new(), exec::ExecOp::Noop)
        },
    ];
    assert_eq!(
        StageExecutionMode::for_stage(&stage, &by_id(&barrier)).unwrap(),
        StageExecutionMode::Serial
    );
}

#[tokio::test]
async fn parallel_stage_records_outputs_in_stable_stage_order() {
    let config = test_support::in_memory_config("parallel-stage-output-order");
    let writer = test_support::open_db_with_config(config.clone()).await;
    test_support::add_user(&writer, "alice").await;
    drop(writer);
    let db = test_support::open_reader_with_config(config).await;
    let output = named("seen");
    let first = exec::ExecStep {
        output: ir::BatchOutputPlan::Bind(output.clone()),
        op: exec::ExecOp::Access {
            plan: Box::new(exec::ExecAccessPlan::Node(exec::ExecNodeAccessPlan::Empty)),
        },
        ..test_support::step(1, Vec::new(), exec::ExecOp::Noop)
    };
    let second = exec::ExecStep {
        output: ir::BatchOutputPlan::Bind(output.clone()),
        op: exec::ExecOp::Access {
            plan: Box::new(exec::ExecAccessPlan::Node(
                exec::ExecNodeAccessPlan::AllScan,
            )),
        },
        ..test_support::step(2, Vec::new(), exec::ExecOp::Noop)
    };
    let root = exec::ExecStep {
        dependencies: vec![id(1), id(2)],
        op: exec::ExecOp::Variable {
            op: exec::ExecVariableOp::SourceInject {
                variable: output.clone(),
            },
        },
        ..test_support::step(3, Vec::new(), exec::ExecOp::Noop)
    };
    let plan = exec::ExecutablePlan::new(
        ir::PlanKind::Read,
        ir::ReturnPlan::None,
        ir::AtLeast::<_, 1>::from_one_and_rest(first, vec![second, root]),
        id(3),
        trace::PlanningTrace::default(),
        exec::PlannerMetrics::default(),
    )
    .expect("parallel read plan is valid");

    let order = plan.execution_order();
    let exec::ExecExecutionStage::Parallel(stage) = &order.stages()[0] else {
        panic!("first stage should be parallel");
    };
    assert_eq!(stage.policy().max_concurrency().get(), 2);

    let result = db
        .execute(&plan, context::ParamBindings::default())
        .await
        .expect("parallel stage executes");
    let Some(ExecutionValue::Stream(rows)) = result.last else {
        panic!("root should expose the stage-order-winning variable stream");
    };
    assert_eq!(rows.len(), 1);
}

#[tokio::test]
async fn active_write_transaction_forces_parallel_stage_to_execute_serially() {
    let db = test_support::open_db("parallel-stage-active-write-transaction").await;
    let first = test_support::step(1, Vec::new(), exec::ExecOp::Noop);
    let second = test_support::step(2, Vec::new(), exec::ExecOp::Noop);
    let root = test_support::step(3, vec![id(1), id(2)], exec::ExecOp::Noop);
    let plan = exec::ExecutablePlan::new(
        ir::PlanKind::Read,
        ir::ReturnPlan::None,
        ir::AtLeast::<_, 1>::from_one_and_rest(first, vec![second, root]),
        id(3),
        trace::PlanningTrace::default(),
        exec::PlannerMetrics::default(),
    )
    .expect("parallel read plan is valid");
    assert!(matches!(
        &plan.execution_order().stages()[0],
        exec::ExecExecutionStage::Parallel(_)
    ));

    let txn = crate::transaction::Owned::begin(
        &db.inner_db(),
        None,
        Some(crate::index_lifecycle::repository::LabelRowWrites::Exact),
    )
    .await
    .expect("request transaction begins");
    let mut context = ExecutionContext::new(&db, context::ParamBindings::default());
    context.request_write_scope =
        runtime_context::RequestWriteScopeState::Active(Box::new(runtime_context::ActiveWriteTx {
            txn,
            index_context: mutation::MutationIndexContext::for_configured_index_test(),
            membership_marks: Default::default(),
        }));

    context
        .execute_steps(
            plan.steps(),
            plan.execution_order(),
            plan.root(),
            plan.execution_program(),
        )
        .await
        .expect("active transaction executes the parallel stage serially");

    assert_eq!(context.step_outputs.len(), 1);
}

#[tokio::test]
async fn writer_read_transaction_forces_parallel_stage_to_execute_serially() {
    let db = test_support::open_db("parallel-stage-writer-read-transaction").await;
    let first = test_support::step(1, Vec::new(), exec::ExecOp::Noop);
    let second = test_support::step(2, Vec::new(), exec::ExecOp::Noop);
    let root = test_support::step(3, vec![id(1), id(2)], exec::ExecOp::Noop);
    let plan = exec::ExecutablePlan::new(
        ir::PlanKind::Read,
        ir::ReturnPlan::None,
        ir::AtLeast::<_, 1>::from_one_and_rest(first, vec![second, root]),
        id(3),
        trace::PlanningTrace::default(),
        exec::PlannerMetrics::default(),
    )
    .expect("parallel read plan is valid");
    assert!(matches!(
        &plan.execution_order().stages()[0],
        exec::ExecExecutionStage::Parallel(_)
    ));

    let mut context = ExecutionContext::new(&db, context::ParamBindings::default());
    context
        .enable_request_read_view()
        .await
        .expect("writer read view opens");
    assert!(context.request_read_view_requires_serial_stages());

    context
        .execute_steps(
            plan.steps(),
            plan.execution_order(),
            plan.root(),
            plan.execution_program(),
        )
        .await
        .expect("writer snapshot executes the parallel stage serially");

    assert_eq!(context.step_outputs.len(), 1);
    context
        .close_request_read_view()
        .expect("writer read view closes");
}

#[tokio::test]
async fn parallel_task_context_is_a_snapshot() {
    let db = test_support::open_db("parallel-context-snapshot").await;
    let variable = named("x");
    let mut context = ExecutionContext::new(&db, context::ParamBindings::default());
    context
        .variables
        .insert(variable.clone(), ExecutionValue::Stream(Vec::new()));

    let step = test_support::step(1, Vec::new(), exec::ExecOp::Noop);
    let mut fork = context
        .parallel_step_context(&step)
        .expect("parallel snapshot is valid");
    fork.variables
        .insert(variable.clone(), ExecutionValue::Bool(true));

    assert_eq!(
        context.variables.get(&variable),
        Some(&ExecutionValue::Stream(Vec::new()))
    );
    // Every step context of one read request shares its pending sets.
    assert!(Arc::ptr_eq(&context.pending_sets, &fork.pending_sets));
}

#[test]
fn isolated_step_contract_rejects_stateful_and_barrier_operations() {
    let mutation = exec::ExecStep {
        op: exec::ExecOp::Mutation {
            plan: exec::ExecMutationPlan::Drop,
        },
        ..test_support::step(1, Vec::new(), exec::ExecOp::Noop)
    };
    assert!(!is_parallel_isolated_step(&mutation));

    let read = test_support::step(
        1,
        Vec::new(),
        exec::ExecOp::KvRead(exec::KvReadPlan::RangeScan {
            keyspace: exec::ElementKeyspace::NodeProperty,
            start: exec::KvKeyBound::Unbounded,
            end: exec::KvKeyBound::Unbounded,
            limit: properties::PositiveUsize::new(1),
        }),
    );
    assert!(is_parallel_isolated_step(&read));

    let barrier = exec::ExecStep {
        schedule: exec::ExecSchedule::Barrier,
        ..read
    };
    assert!(!is_parallel_isolated_step(&barrier));
}

/// Parallel step contexts start with an empty membership cache, which is
/// free only while no step that resolves a membership runs in one.
#[test]
fn membership_resolving_steps_never_run_in_parallel_contexts() {
    let body = || {
        Box::new(test_support::subplan(
            vec![test_support::step(1, Vec::new(), exec::ExecOp::Noop)],
            1,
        ))
    };
    let membership = exec::ExecNodeIndexMembershipPlan::from(
        &ir::NodeIndexMembershipPlan::labels(
            ir::PredicatePlan::new(helix_ast::expr::Predicate::eq("$label", "Item")).unwrap(),
            None,
        )
        .unwrap(),
    );
    for op in [
        exec::ExecOp::IndexMembership {
            plan: Box::new(membership.clone()),
        },
        exec::ExecOp::Count {
            plan: Box::new(exec::ExecCountPlan::Stream(exec::ExecCountStreamPlan {
                cursor: exec::ExecCountCursorPlan::IndexMembership {
                    input: Box::new(exec::ExecCountCursorPlan::NodeRuntimeInput(
                        exec::ExecRuntimeInputPlan::Param(named("ids")),
                    )),
                    plan: Box::new(membership),
                },
                window: exec::ExecCountWindowPlan::identity(),
            })),
        },
        exec::ExecOp::Branch {
            plan: exec::ExecBranchPlan::Optional(body()),
        },
        exec::ExecOp::Repeat {
            plan: exec::ExecRepeatPlan {
                body: body(),
                stop: ir::RepeatStopPlan::MaxDepthOnly,
                emit: ir::RepeatEmitPlan::None,
                max_depth: std::num::NonZeroUsize::new(2).unwrap(),
            },
        },
        exec::ExecOp::ForEach {
            param: named("items"),
            body: body(),
        },
        exec::ExecOp::Mutation {
            plan: exec::ExecMutationPlan::Drop,
        },
    ] {
        assert!(
            !is_parallel_isolated_step(&test_support::step(1, Vec::new(), op.clone())),
            "{op:?}"
        );
    }
}

/// A stage naming a step the plan lacks is an invariant violation, and
/// stage dispatch reports it before running any of the stage's steps.
#[tokio::test]
async fn missing_stage_step_is_reported_as_invariant_violation() {
    let stage = exec::ExecExecutionStage::Parallel(exec::ExecParallelStage::new(
        ir::AtLeast::<_, 2>::from_pair(id(1), id(2)),
        exec::ExecParallelStagePolicy::for_ready_width(2),
    ));
    let steps = vec![test_support::step(1, Vec::new(), exec::ExecOp::Noop)];

    assert!(matches!(
        StageExecutionMode::for_stage(&stage, &by_id(&steps)),
        Err(HelixDbError::InvariantViolation(message))
            if message.contains("missing step 2")
    ));

    let db = test_support::open_db("scheduler-missing-stage-step").await;
    let mut ctx = ExecutionContext::new(&db, context::ParamBindings::default());
    assert!(matches!(
        ctx.execute_stage(
            &stage,
            &by_id(&steps),
            &exec::ExecProgram::default(),
            &BTreeMap::new()
        )
        .await,
        Err(HelixDbError::InvariantViolation(message))
            if message.contains("missing step 2")
    ));
    assert!(ctx.step_outputs.is_empty());
}
