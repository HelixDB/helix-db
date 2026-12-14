use super::*;
use crate::{context, error, ir, logical};
use helix_ast::expr::Predicate;
use helix_ast::traversal::AstNode;
use std::num::NonZeroUsize;

fn source_add_node() -> AstNode {
    AstNode::AddN {
        input: None,
        label: "User".to_owned(),
        properties: Vec::new(),
    }
}

fn name(value: &str) -> ir::NonEmptyString {
    ir::NonEmptyString::new(value).unwrap()
}

fn access_path() -> logical::AccessPath {
    logical::AccessPath::Node(logical::NodeAccessPath::new(
        ir::NodeAccessSourcePlan::new(ir::NodeAccessPlan::AllScan).unwrap(),
    ))
}

fn access_expr() -> logical::LogicalExpr {
    logical::LogicalExpr::AccessPath(access_path())
}

fn variable_stream() -> logical::RootStream {
    logical::RootStream::VariableSource(logical::VariableSource::new(name("seed")))
}

fn root_pipeline() -> logical::RootPipeline {
    logical::RootPipeline::new(
        variable_stream(),
        ir::AtLeast::<_, 1>::from_one(logical::StreamPipelineOp::Limit {
            count: ir::StreamBoundPlan::Literal(1),
        }),
    )
    .unwrap()
}

#[test]
fn root_stream_admits_source_mutation_roots() {
    let stream = root_stream_from_ast(&context::PlannerContext::default(), &source_add_node())
        .unwrap()
        .expect_stream("source mutation is a root stream");

    assert!(matches!(
        stream,
        logical::RootStream::Mutation(mutation)
            if matches!(
                mutation.plan(),
                ir::MutationPlan::AddNode {
                    input: ir::MutationInput::Source,
                    ..
                }
        )
    ));
}

#[test]
fn root_stream_admits_control_flow_roots() {
    let optional = root_stream_from_ast(
        &context::PlannerContext::default(),
        &AstNode::Optional {
            input: Box::new(AstNode::Nodes {
                reference: helix_ast::graph::NodeRef::All,
            }),
            traversal: helix_ast::traversal::sub().out(Some("FOLLOWS")),
        },
    )
    .unwrap()
    .expect_stream("optional branch is a root stream");
    assert!(matches!(optional, logical::RootStream::Branch(_)));

    let repeat = root_stream_from_ast(
        &context::PlannerContext::default(),
        &AstNode::Repeat {
            input: Box::new(AstNode::Nodes {
                reference: helix_ast::graph::NodeRef::All,
            }),
            config: helix_ast::traversal::RepeatConfig::new(
                helix_ast::traversal::sub().out(Some("FOLLOWS")),
            )
            .times(2),
        },
    )
    .unwrap()
    .expect_stream("repeat is a root stream");
    assert!(matches!(repeat, logical::RootStream::Repeat(_)));
}

#[test]
fn root_stream_keeps_source_mutation_pipelines_in_cascades_contracts() {
    let stream = root_stream_from_ast(
        &context::PlannerContext::default(),
        &AstNode::Store {
            input: Box::new(source_add_node()),
            name: "created".to_owned(),
        },
    )
    .unwrap()
    .expect_stream("source mutation pipeline is a root stream");

    assert!(matches!(
        stream,
        logical::RootStream::Pipeline(pipeline)
            if matches!(pipeline.input(), logical::RootStream::Mutation(_))
                && matches!(
                    pipeline.ops(),
                    [logical::StreamPipelineOp::VariableWrite { op }]
                        if matches!(
                            op,
                            logical::StreamVariableWriteOp::Store(name)
                                if name.as_ref() == "created"
                        )
                )
    ));
}

#[test]
fn root_stream_reports_non_stream_roots_explicitly() {
    assert!(matches!(
        root_stream_from_ast(&context::PlannerContext::default(), &AstNode::Context).unwrap(),
        NativeRootStream::NotRootStream
    ));
}

#[test]
fn root_stream_from_expr_maps_supported_stream_roots() {
    let predicate = ir::PredicatePlan::new(Predicate::eq("active", true)).unwrap();
    assert!(matches!(
        root_stream_from_expr(logical::LogicalExpr::AccessPath(access_path())).unwrap(),
        logical::RootStream::Access(logical::AccessStream::Path(_))
    ));
    assert!(matches!(
        root_stream_from_expr(logical::LogicalExpr::AccessFilter(
            logical::AccessFilter::new(access_path(), predicate),
        ))
        .unwrap(),
        logical::RootStream::Access(logical::AccessStream::Filter(_))
    ));
    assert!(matches!(
        root_stream_from_expr(logical::LogicalExpr::AccessWindow(
            logical::AccessWindow::new(
                access_path(),
                logical::AccessWindowRange::new(0, Some(1)).unwrap(),
            ),
        ))
        .unwrap(),
        logical::RootStream::Access(logical::AccessStream::Window(_))
    ));
    assert!(matches!(
        root_stream_from_expr(logical::LogicalExpr::AccessOrder(
            logical::AccessOrder::new(
                access_path(),
                ir::OrderKeys::from(ir::OrderKey {
                    property: name("age"),
                    order: helix_ast::traversal::Order::Asc,
                }),
            )
        ))
        .unwrap(),
        logical::RootStream::Access(logical::AccessStream::Order(_))
    ));
    assert!(matches!(
        root_stream_from_expr(logical::LogicalExpr::AccessDistinct(
            logical::AccessDistinct::new(access_path()),
        ))
        .unwrap(),
        logical::RootStream::Access(logical::AccessStream::Distinct(_))
    ));
    assert!(matches!(
        root_stream_from_expr(logical::LogicalExpr::AccessPipeline(
            logical::AccessPipeline::new(
                access_path(),
                ir::AtLeast::<_, 1>::from_one(logical::StreamPipelineOp::Limit {
                    count: ir::StreamBoundPlan::Literal(1),
                }),
            )
            .unwrap(),
        ))
        .unwrap(),
        logical::RootStream::Access(logical::AccessStream::Pipeline(_))
    ));
    assert!(matches!(
        root_stream_from_expr(logical::LogicalExpr::VariableSource(
            logical::VariableSource::new(name("seed")),
        ))
        .unwrap(),
        logical::RootStream::VariableSource(_)
    ));
    assert!(matches!(
        root_stream_from_expr(logical::LogicalExpr::RootMutation(
            logical::RootMutation::new(ir::MutationPlan::AddNode {
                input: ir::MutationInput::Source,
                label: name("User"),
                properties: ir::PropertyAssignments::default(),
            }),
        ))
        .unwrap(),
        logical::RootStream::Mutation(_)
    ));
    assert!(matches!(
        root_stream_from_expr(logical::LogicalExpr::RootBranch(logical::RootBranch::new(
            access_expr(),
            ir::BranchPlan::Optional(Box::new(access_expr())),
        )))
        .unwrap(),
        logical::RootStream::Branch(_)
    ));
    assert!(matches!(
        root_stream_from_expr(logical::LogicalExpr::RootRepeat(logical::RootRepeat::new(
            access_expr(),
            ir::RepeatPlan {
                body: Box::new(access_expr()),
                stop: ir::RepeatStopPlan::MaxDepthOnly,
                emit: ir::RepeatEmitPlan::None,
                max_depth: NonZeroUsize::new(1).unwrap(),
            },
        )))
        .unwrap(),
        logical::RootStream::Repeat(_)
    ));
    assert!(matches!(
        root_stream_from_expr(logical::LogicalExpr::RootPipeline(root_pipeline())).unwrap(),
        logical::RootStream::Pipeline(_)
    ));
    assert!(matches!(
        root_stream_from_expr(logical::LogicalExpr::StreamReserved(
            logical::StreamReserved::new(variable_stream(), ir::ReservedOp::Fold),
        ))
        .unwrap(),
        logical::RootStream::Reserved(_)
    ));
    assert!(matches!(
        root_stream_from_expr(logical::LogicalExpr::StreamProject(
            logical::StreamProject::new(variable_stream(), ir::ProjectionPlan::Exists),
        ))
        .unwrap(),
        logical::RootStream::Project(_)
    ));
    assert!(matches!(
        root_stream_from_expr(logical::LogicalExpr::StreamAggregate(
            logical::StreamAggregate::new(
                variable_stream(),
                ir::AggregatePlan::Group(name("kind"))
            ),
        ))
        .unwrap(),
        logical::RootStream::Aggregate(_)
    ));
    assert!(matches!(
        root_stream_from_expr(logical::LogicalExpr::StreamVariableWrite(
            logical::StreamVariableWrite::new(
                variable_stream(),
                logical::StreamVariableWriteOp::Store(name("saved")),
            ),
        ))
        .unwrap(),
        logical::RootStream::VariableWrite(_)
    ));
    assert!(matches!(
        root_stream_from_expr(logical::LogicalExpr::Pure(logical::PureLogicalOp::NoOp)),
        Err(error::PlannerError::UnsupportedCascadesPlan { .. })
    ));
}
