//! Executable-plan fixtures shared by the production integration targets.
//!
//! Each builder seals its steps behind the same validated
//! [`exec::ExecutablePlan`] boundary the planner uses, so the targets drive
//! [`db::HelixDB::execute`] with current planner IR and no `cfg(test)`
//! constructors.

use db::execution::interpreter::{ElementRef, ExecutionResult, ExecutionRow, ExecutionValue};
use helix_ast::value::PropertyValue;
use helix_planner::{cost, exec, ir, properties, trace};

/// Constructs a non-empty planner identifier used by the executable fixtures.
pub fn name(value: &str) -> ir::NonEmptyString {
    ir::NonEmptyString::new(value).expect("fixture identifiers are non-empty")
}

/// Constructs one executable step with the planner's neutral scheduling data.
pub fn step(id: usize, dependencies: Vec<exec::ExecStepId>, op: exec::ExecOp) -> exec::ExecStep {
    exec::ExecStep {
        id: exec::ExecStepId::new(id).expect("fixture step ids are positive"),
        dependencies,
        output: ir::BatchOutputPlan::Discard,
        semantic_return_shape: None,
        condition: exec::ExecCondition::Always,
        op,
        schedule: exec::ExecSchedule::Pipeline,
        delivered: properties::DeliveredProperties::default(),
        cost: cost::CostVector::ZERO,
    }
}

/// Seals a linear fixture DAG behind the same validated plan boundary used by production.
pub fn executable(
    kind: ir::PlanKind,
    steps: Vec<exec::ExecStep>,
    root: usize,
) -> exec::ExecutablePlan {
    exec::ExecutablePlan::new(
        kind,
        ir::ReturnPlan::None,
        ir::AtLeast::<_, 1>::try_from_vec(steps).expect("fixture plans are non-empty"),
        exec::ExecStepId::new(root).expect("fixture root ids are positive"),
        trace::PlanningTrace::default(),
        exec::PlannerMetrics::default(),
    )
    .expect("fixture dependencies form a valid executable plan")
}

/// Converts literal graph properties into the planner's duplicate-free assignment type.
pub fn assignments(items: Vec<(&str, PropertyValue)>) -> ir::PropertyAssignments {
    ir::PropertyAssignments::try_from_vec(
        items
            .into_iter()
            .map(|(property, value)| (name(property), ir::PropertyInputPlan::Value(value)))
            .collect(),
    )
    .expect("fixture property names are unique")
}

/// Builds a source-node mutation and returns the created row as the plan root.
pub fn add_node_plan(label: &str, properties: Vec<(&str, PropertyValue)>) -> exec::ExecutablePlan {
    executable(
        ir::PlanKind::Write,
        vec![step(
            1,
            Vec::new(),
            exec::ExecOp::Mutation {
                plan: exec::ExecMutationPlan::AddNodeSource {
                    label: name(label),
                    properties: assignments(properties),
                },
            },
        )],
        1,
    )
}

/// Builds an edge mutation whose source is selected through a bound node ID.
pub fn add_edge_plan(
    from_param: ir::NonEmptyString,
    to: u64,
    label: &str,
    properties: Vec<(&str, PropertyValue)>,
) -> exec::ExecutablePlan {
    let access_id = exec::ExecStepId::new(1).expect("fixture access id is positive");
    executable(
        ir::PlanKind::Write,
        vec![
            step(
                1,
                Vec::new(),
                exec::ExecOp::Access {
                    plan: Box::new(exec::ExecAccessPlan::Node(
                        exec::ExecNodeAccessPlan::FromParam { param: from_param },
                    )),
                },
            ),
            step(
                2,
                vec![access_id],
                exec::ExecOp::Mutation {
                    plan: exec::ExecMutationPlan::AddEdge {
                        label: name(label),
                        to: ir::NodeTargetPlan::PointIds {
                            ids: ir::ElementIds::new(ir::AtLeast::<_, 1>::from_one(to))
                                .expect("fixture edge target is non-empty"),
                        },
                        properties: assignments(properties),
                    },
                },
            ),
        ],
        2,
    )
}

/// Extracts the single node produced by an add-node fixture.
pub fn created_node_id(result: ExecutionResult) -> u64 {
    let Some(ExecutionValue::Stream(rows)) = result.last else {
        panic!("add-node fixture should return a stream");
    };
    let Some(ExecutionRow {
        current: Some(ElementRef::Node(id)),
        ..
    }) = rows.first()
    else {
        panic!("add-node fixture should return one node row");
    };
    *id
}

/// Extracts the single edge produced by an add-edge fixture.
pub fn created_edge_id(result: ExecutionResult) -> u64 {
    let Some(ExecutionValue::Stream(rows)) = result.last else {
        panic!("add-edge fixture should return a stream");
    };
    let Some(ExecutionRow {
        current: Some(ElementRef::Edge(id)),
        ..
    }) = rows.first()
    else {
        panic!("add-edge fixture should return one edge row");
    };
    *id
}
