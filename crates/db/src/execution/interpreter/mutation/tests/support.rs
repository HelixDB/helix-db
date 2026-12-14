//! Shared fixtures for interpreter mutation contract tests.

pub(super) use helix_ast::value::PropertyValue;
pub(super) use helix_planner::{exec, ir};

pub(super) use super::super::*;
pub(super) use crate::execution::interpreter::test_support::{
    add_edge, add_user, assignments, executable, ids, name, step,
};
pub(super) use crate::{HelixDB, HelixDbSource};

pub(super) fn access_label_count_plan(label: &str) -> exec::ExecutablePlan {
    let access_id = exec::ExecStepId::new(1).expect("positive step id");
    executable(
        ir::PlanKind::Read,
        vec![
            step(
                1,
                Vec::new(),
                exec::ExecOp::Access {
                    plan: Box::new(exec::ExecAccessPlan::Node(
                        exec::ExecNodeAccessPlan::LabelScan { label: name(label) },
                    )),
                },
            ),
            step(
                2,
                vec![access_id],
                exec::ExecOp::Count {
                    plan: Box::new(exec::ExecCountPlan::InputRows {
                        window: exec::ExecCountWindowPlan::identity(),
                    }),
                },
            ),
        ],
        2,
    )
}

pub(super) fn access_edge_param_id_plan(param: ir::NonEmptyString) -> exec::ExecutablePlan {
    let access_id = exec::ExecStepId::new(1).expect("positive step id");
    executable(
        ir::PlanKind::Read,
        vec![
            step(
                1,
                Vec::new(),
                exec::ExecOp::Access {
                    plan: Box::new(exec::ExecAccessPlan::Edge(
                        exec::ExecEdgeAccessPlan::FromParam {
                            param: param.clone(),
                        },
                    )),
                },
            ),
            step(
                2,
                vec![access_id],
                exec::ExecOp::Project {
                    projection: ir::ProjectionPlan::Id,
                },
            ),
        ],
        2,
    )
}

pub(super) fn expand_node_ids_plan(
    from_param: ir::NonEmptyString,
    direction: ir::ExpandDirection,
    label: &str,
) -> exec::ExecutablePlan {
    let access_id = exec::ExecStepId::new(1).expect("positive step id");
    let expand_id = exec::ExecStepId::new(2).expect("positive step id");
    executable(
        ir::PlanKind::Read,
        vec![
            step(
                1,
                Vec::new(),
                exec::ExecOp::Access {
                    plan: Box::new(exec::ExecAccessPlan::Node(
                        exec::ExecNodeAccessPlan::FromParam {
                            param: from_param.clone(),
                        },
                    )),
                },
            ),
            step(
                2,
                vec![access_id],
                exec::ExecOp::Expand {
                    plan: ir::ExpandPlan {
                        direction,
                        label: ir::ExpandLabelPlan::Label(name(label)),
                        output: ir::ExpandOutput::Nodes,
                    },
                },
            ),
            step(
                3,
                vec![expand_id],
                exec::ExecOp::Project {
                    projection: ir::ProjectionPlan::Id,
                },
            ),
        ],
        3,
    )
}

pub(super) fn access_param_value_plan(
    param: ir::NonEmptyString,
    property: &str,
) -> exec::ExecutablePlan {
    let access_id = exec::ExecStepId::new(1).expect("positive step id");
    executable(
        ir::PlanKind::Read,
        vec![
            step(
                1,
                Vec::new(),
                exec::ExecOp::Access {
                    plan: Box::new(exec::ExecAccessPlan::Node(
                        exec::ExecNodeAccessPlan::FromParam {
                            param: param.clone(),
                        },
                    )),
                },
            ),
            step(
                2,
                vec![access_id],
                exec::ExecOp::Project {
                    projection: ir::ProjectionPlan::Values(
                        ir::PropertyNames::new(ir::AtLeast::<_, 1>::from_one(name(property)))
                            .expect("valid property projection"),
                    ),
                },
            ),
        ],
        2,
    )
}

/// One prepared edit applied as a one-entity batch.
impl crate::execution::interpreter::ExecutionContext<'_> {
    pub(super) async fn row_edit_map(
        &mut self,
        entity: helix_planner::relational::Entity,
        edit: crate::index_lifecycle::graph_mutation::map::Edit,
    ) -> crate::cypher::Result<()> {
        use crate::execution::interpreter::mutation::EntityEdits;
        let budget = self
            .row_memory
            .clone()
            .unwrap_or_else(|| crate::query_resources::Budget::new(1 << 40));
        let mut edits = EntityEdits::prepared(&budget, entity, edit, false)?;
        self.row_apply_edits(&mut edits).await
    }

    /// `None` removes `key`, skipping a missing row.
    pub(super) async fn row_edit_property(
        &mut self,
        entity: helix_planner::relational::Entity,
        key: &str,
        value: Option<crate::encoding::v2::values::property::property_value::PropertyValue>,
    ) -> crate::cypher::Result<()> {
        use crate::execution::interpreter::mutation::EntityEdits;
        use crate::index_lifecycle::graph_mutation::map;
        let budget = self
            .row_memory
            .clone()
            .unwrap_or_else(|| crate::query_resources::Budget::new(1 << 40));
        let skips_missing_row = value.is_none();
        let mut edit = map::Edit::new(map::Mode::Extend);
        edit.insert(key.to_owned(), value)
            .expect("test keys are valid");
        let mut edits = EntityEdits::prepared(&budget, entity, edit, skips_missing_row)?;
        self.row_apply_edits(&mut edits).await
    }
}
