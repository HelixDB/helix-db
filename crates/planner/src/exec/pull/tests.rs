use super::*;
use crate::exec::{
    tests::{id, name, step},
    ExecExecutionStage, ExecSchedule,
};

#[test]
fn regions_follow_execution_rank_when_ids_run_against_dependency_order() {
    let mut limit = step(1, vec![id(2)], ExecSchedule::Pipeline);
    limit.op = ExecOp::Limit {
        count: ir::StreamBoundPlan::Literal(1),
    };
    let steps = vec![
        limit,
        step(2, vec![id(3)], ExecSchedule::Pipeline),
        step(3, vec![], ExecSchedule::Pipeline),
    ];
    let order = ExecExecutionOrder::new(
        ir::AtLeast::try_from_vec(
            [3, 2, 1]
                .into_iter()
                .map(|n| ExecExecutionStage::Single(id(n)))
                .collect(),
        )
        .unwrap(),
    );
    let program = ExecProgram::derive(&steps, &order, id(1));
    assert_eq!(program.regions().count(), 1);
    assert_eq!(
        program.region(id(1)).unwrap().steps(),
        &[id(3), id(2), id(1)]
    );
    assert!(program.is_absorbed(id(3)));
    assert!(program.is_absorbed(id(2)));
    assert!(!program.is_absorbed(id(1)));
}

#[test]
fn derivation_visits_each_unbounded_step_and_edge_once() {
    for size in [512, 1024, 2048, 4096] {
        let steps: Vec<_> = (1..=size)
            .map(|n| {
                step(
                    n,
                    if n == 1 { vec![] } else { vec![id(n - 1)] },
                    ExecSchedule::Pipeline,
                )
            })
            .collect();
        let order = ExecExecutionOrder::new(
            ir::AtLeast::try_from_vec(
                (1..=size)
                    .map(|n| ExecExecutionStage::Single(id(n)))
                    .collect(),
            )
            .unwrap(),
        );
        let program = ExecProgram::derive(&steps, &order, id(size));
        assert_eq!(program.regions().count(), 0);
        assert_eq!(DERIVATION_VISITS.get(), (size, size - 1));
    }
}

#[test]
fn independent_bounded_regions_do_not_rescan_the_execution_order() {
    for size in [512, 1024, 2048] {
        let mut steps = Vec::new();
        for n in 0..size {
            steps.push(step(
                n * 2 + 1,
                if n == 0 { vec![] } else { vec![id(n * 2)] },
                ExecSchedule::Pipeline,
            ));
            let mut limit = step(n * 2 + 2, vec![id(n * 2 + 1)], ExecSchedule::Pipeline);
            limit.op = ExecOp::Limit {
                count: ir::StreamBoundPlan::Literal(1),
            };
            limit.output = ir::BatchOutputPlan::Bind(name(&format!("result{n}")));
            steps.push(limit);
        }
        let order = ExecExecutionOrder::new(
            ir::AtLeast::try_from_vec(
                (1..=size * 2)
                    .map(|n| ExecExecutionStage::Single(id(n)))
                    .collect(),
            )
            .unwrap(),
        );
        let program = ExecProgram::derive(&steps, &order, id(size * 2));
        assert_eq!(program.regions().count(), size);
        assert_eq!(DERIVATION_VISITS.get(), (size * 2, size * 2 - 1));
        for (n, (_, region)) in program.regions().enumerate() {
            assert_eq!(region.steps(), &[id(n * 2 + 1), id(n * 2 + 2)]);
        }
    }
}
