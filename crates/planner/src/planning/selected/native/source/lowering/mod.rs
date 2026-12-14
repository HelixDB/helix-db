//! Native source-to-stream lowering facade.

mod stream;
#[cfg(test)]
mod tests;

use super::ast::NativeSourceAst;
use crate::planning::selected::native::stream as native_stream;
use crate::{context, error};

/// Lower an already-recognized source AST shape into a native access stream.
pub(in crate::planning::selected::native) fn source_stream_from_source(
    ctx: &context::PlannerContext,
    source: NativeSourceAst<'_>,
) -> Result<native_stream::NativeAccessStream, error::PlannerError> {
    source.into_stream(ctx)
}
