use helix_ast::traversal::AstNode;

pub(super) fn node_ast() -> AstNode {
    AstNode::Nodes {
        reference: helix_ast::graph::NodeRef::All,
    }
}

pub(super) fn node_box() -> Box<AstNode> {
    Box::new(node_ast())
}
