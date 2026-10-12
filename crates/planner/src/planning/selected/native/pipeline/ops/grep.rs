//! Grep pipeline-op recognition.

use helix_ast::traversal::AstNode;

use super::contract::{NativePipelineOp, NativePipelineOpMatch};
use crate::{catalog, error, ir, logical};

pub(super) fn pipeline_op_from_ast(
    root: &AstNode,
) -> Result<NativePipelineOpMatch<'_>, error::PlannerError> {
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
    let plan =
        ir::GrepPlan::new(element, label, property, pattern).map_err(|error| match error {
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
