//! Native AST terminal-root lowering facade.
//!
//! Terminal roots are split into a parser contract and expression builder so
//! scoped and unscoped lowering consume the same validated terminal payload.

mod expr;
mod payload;
#[cfg(test)]
mod tests;

pub(in crate::planning::selected::native) use expr::terminal_expr_from_payload;
pub(super) use expr::{native_terminal_expr_from_ast, NativeTerminalExprRoot};
pub(in crate::planning::selected::native) use payload::{
    terminal_payload_from_ast, NativeTerminalRoot,
};
#[cfg(test)]
pub(in crate::planning::selected::native) use payload::{NativeTerminalOp, NativeTerminalPayload};
