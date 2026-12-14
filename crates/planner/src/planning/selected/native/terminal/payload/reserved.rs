//! Native reserved-terminal payload parsing.

use helix_ast::traversal::AstNode;

use super::{NativeTerminalOp, NativeTerminalPayload, NativeTerminalRoot};
use crate::{error, ir};

pub(super) fn reserved_payload_from_ast(
    root: &AstNode,
) -> Result<NativeTerminalRoot<'_>, error::PlannerError> {
    Ok(match root {
        AstNode::Fold { input } => NativeTerminalRoot::Terminal(NativeTerminalOp::new(
            input.as_ref(),
            NativeTerminalPayload::Reserved(ir::ReservedOp::Fold),
        )),
        AstNode::Unfold { input } => NativeTerminalRoot::Terminal(NativeTerminalOp::new(
            input.as_ref(),
            NativeTerminalPayload::Reserved(ir::ReservedOp::Unfold),
        )),
        AstNode::Path { input } => NativeTerminalRoot::Terminal(NativeTerminalOp::new(
            input.as_ref(),
            NativeTerminalPayload::Reserved(ir::ReservedOp::Path),
        )),
        AstNode::SimplePath { input } => NativeTerminalRoot::Terminal(NativeTerminalOp::new(
            input.as_ref(),
            NativeTerminalPayload::Reserved(ir::ReservedOp::SimplePath),
        )),
        AstNode::WithSack { input, initial } => {
            NativeTerminalRoot::Terminal(NativeTerminalOp::new(
                input.as_ref(),
                NativeTerminalPayload::Reserved(ir::ReservedOp::WithSack(initial.clone())),
            ))
        }
        AstNode::SackSet { input, property } => {
            NativeTerminalRoot::Terminal(NativeTerminalOp::new(
                input.as_ref(),
                NativeTerminalPayload::Reserved(ir::ReservedOp::SackSet(
                    super::super::super::names::non_empty(
                        property.as_str(),
                        ir::NameField::Property,
                    )?,
                )),
            ))
        }
        AstNode::SackAdd { input, property } => {
            NativeTerminalRoot::Terminal(NativeTerminalOp::new(
                input.as_ref(),
                NativeTerminalPayload::Reserved(ir::ReservedOp::SackAdd(
                    super::super::super::names::non_empty(
                        property.as_str(),
                        ir::NameField::Property,
                    )?,
                )),
            ))
        }
        AstNode::SackGet { input } => NativeTerminalRoot::Terminal(NativeTerminalOp::new(
            input.as_ref(),
            NativeTerminalPayload::Reserved(ir::ReservedOp::SackGet),
        )),
        _ => NativeTerminalRoot::NotTerminal,
    })
}
