//! Three-way native access-stream shape classification.

use helix_ast::traversal::AstNode;

use super::{wrapper, NativeAccessStreamShape};
use crate::planning::selected::native::source;

pub(in crate::planning::selected::native::shape) fn access_stream_shape_from_ast(
    root: &AstNode,
) -> NativeAccessStreamShape<'_> {
    match source::NativeSourceAst::from_ast(root) {
        source::NativeSourceAstMatch::Source(source) => NativeAccessStreamShape::Source(source),
        source::NativeSourceAstMatch::NotSource => match wrapper::wrapper_from_ast(root) {
            wrapper::NativeAccessStreamWrapperMatch::Wrapper(wrapper) => {
                NativeAccessStreamShape::Wrapper(wrapper)
            }
            wrapper::NativeAccessStreamWrapperMatch::NotWrapper => {
                NativeAccessStreamShape::NotAccessStream
            }
        },
    }
}
