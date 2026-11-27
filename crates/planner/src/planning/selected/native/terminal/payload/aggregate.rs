//! Native aggregate-terminal payload parsing.

use helix_ast::projection::BindingTarget;
use helix_ast::traversal::{AstNode, GroupKey, Measure};

use super::{NativeTerminalOp, NativeTerminalPayload, NativeTerminalRoot};
use crate::{error, ir};

pub(super) fn aggregate_payload_from_ast(
    root: &AstNode,
) -> Result<NativeTerminalRoot<'_>, error::PlannerError> {
    Ok(match root {
        AstNode::Group { input, property } => NativeTerminalRoot::Terminal(NativeTerminalOp::new(
            input.as_ref(),
            NativeTerminalPayload::Aggregate(ir::AggregatePlan::Group(
                super::super::super::names::non_empty(property.as_str(), ir::NameField::Property)?,
            )),
        )),
        AstNode::GroupCount { input, property } => {
            NativeTerminalRoot::Terminal(NativeTerminalOp::new(
                input.as_ref(),
                NativeTerminalPayload::Aggregate(ir::AggregatePlan::GroupCount(
                    super::super::super::names::non_empty(
                        property.as_str(),
                        ir::NameField::Property,
                    )?,
                )),
            ))
        }
        AstNode::AggregateBy {
            input,
            function,
            property,
        } => NativeTerminalRoot::Terminal(NativeTerminalOp::new(
            input.as_ref(),
            NativeTerminalPayload::Aggregate(ir::AggregatePlan::AggregateBy {
                function: *function,
                property: super::super::super::names::non_empty(
                    property.as_str(),
                    ir::NameField::Property,
                )?,
            }),
        )),
        AstNode::AggregateFold {
            input,
            group,
            measure,
            functions,
            distinct_on,
            top,
            limits,
        } => {
            let name = |text: &str, field| super::super::super::names::non_empty(text, field);
            let group = group
                .as_ref()
                .map(|group| -> Result<_, error::PlannerError> {
                    Ok(match group {
                        GroupKey::ElementProp(prop) => {
                            ir::FoldGroupKey::ElementProp(name(prop, ir::NameField::Property)?)
                        }
                        GroupKey::BindingProp { binding, prop } => ir::FoldGroupKey::BindingProp {
                            binding: name(binding, ir::NameField::Binding)?,
                            prop: name(prop, ir::NameField::Property)?,
                        },
                        GroupKey::ElementId => ir::FoldGroupKey::ElementId,
                        GroupKey::Expr(expr) => {
                            ir::FoldGroupKey::Expr(ir::ExprPlan::new(expr.clone())?)
                        }
                    })
                })
                .transpose()?;
            let measure = match measure {
                Measure::Prop(prop) => ir::FoldMeasure::Prop(name(prop, ir::NameField::Property)?),
                Measure::BindingProp { binding, prop } => ir::FoldMeasure::BindingProp {
                    binding: name(binding, ir::NameField::Binding)?,
                    prop: name(prop, ir::NameField::Property)?,
                },
                Measure::Expr(expr) => ir::FoldMeasure::Expr(ir::ExprPlan::new(expr.clone())?),
                Measure::Distinct { at } => ir::FoldMeasure::Distinct {
                    at: match at {
                        BindingTarget::Current => ir::BindingTargetPlan::Current,
                        BindingTarget::Binding(binding) => {
                            ir::BindingTargetPlan::Binding(name(binding, ir::NameField::Binding)?)
                        }
                    },
                },
            };
            let functions = ir::AtLeast::<_, 1>::try_from_vec(functions.clone()).ok_or(
                error::PlannerError::InvalidProjectionArity {
                    op: error::ProjectionOp::AggregateFold,
                    min: 1,
                    actual: 0,
                },
            )?;
            let distinct_on = distinct_on
                .iter()
                .map(|binding| name(binding, ir::NameField::Binding))
                .collect::<Result<Vec<_>, _>>()?;
            let fold = ir::FoldPlan::new(group, measure, functions, distinct_on, *top, *limits)
                .map_err(|error| error::PlannerError::InvalidAggregateFold { error })?;
            NativeTerminalRoot::Terminal(NativeTerminalOp::new(
                input.as_ref(),
                NativeTerminalPayload::Aggregate(ir::AggregatePlan::Fold(fold)),
            ))
        }
        _ => NativeTerminalRoot::NotTerminal,
    })
}
