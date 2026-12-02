//! Grep pipeline-op recognition.

use helix_ast::traversal::AstNode;

use super::contract::{NativePipelineOp, NativePipelineOpMatch};
use crate::planning::selected::native::parameter_specialization;
use crate::{catalog, context, error, ir, logical};

/// Lower a grep step. A bound pattern parameter is specialized to literal text
/// first, so `GrepPlan::new` rejects an invalid one at plan time even when no
/// row would reach the step (an empty scope or `limit(0)`).
pub(super) fn pipeline_op_from_ast<'a>(
    ctx: &context::PlannerContext,
    root: &'a AstNode,
) -> Result<NativePipelineOpMatch<'a>, error::PlannerError> {
    let (input, element, label, property, pattern) = match root {
        AstNode::GrepNodesWithin {
            input,
            label,
            property,
            pattern,
        } => (input, catalog::ElementKind::Node, label, property, pattern),
        AstNode::GrepEdgesWithin {
            input,
            label,
            property,
            pattern,
        } => (input, catalog::ElementKind::Edge, label, property, pattern),
        _ => return Ok(NativePipelineOpMatch::NotThisFamily),
    };
    let pattern = parameter_specialization::grep_pattern(ctx, pattern)?;
    let plan =
        ir::GrepPlan::new(element, label, property, &pattern).map_err(|error| match error {
            ir::GrepPlanError::EmptyName(field) => error::PlannerError::InvalidEmptyName { field },
            ir::GrepPlanError::InvalidPattern(message) => {
                error::PlannerError::InvalidGrepPattern { message }
            }
            ir::GrepPlanError::Expression(error) => error.into(),
        })?;
    Ok(NativePipelineOpMatch::Op(NativePipelineOp::new(
        input,
        logical::StreamPipelineOp::Grep {
            plan: Box::new(plan),
        },
    )))
}
