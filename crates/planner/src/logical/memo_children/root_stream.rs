//! Memo-child extraction for supported root-stream wrappers.
//!
//! Access and variable-source inputs are lowered as parent-local prefixes, so
//! they remain embedded in the parent expression, except a counted hybrid
//! search access (see [`cardinality_children`]). Recursive stream-producing
//! roots are selected independently and therefore become memo children.

use super::*;

pub(super) fn pipeline_children(pipeline: &RootPipeline) -> Vec<LogicalExpr> {
    root_stream_child(pipeline.input())
}

pub(super) fn reserved_children(reserved: &StreamReserved) -> Vec<LogicalExpr> {
    root_stream_child(reserved.input())
}

pub(super) fn project_children(project: &StreamProject) -> Vec<LogicalExpr> {
    root_stream_child(project.input())
}

/// A count over a hybrid search reads its fused rows, so that access becomes
/// a separately selected child root; every other access stays parent-local.
pub(super) fn cardinality_children(cardinality: &StreamCardinality) -> Vec<LogicalExpr> {
    match cardinality.input() {
        RootStream::Access(access) if access.access().reads_hybrid_search() => {
            vec![match access.clone() {
                AccessStream::Path(path) => LogicalExpr::AccessPath(path),
                AccessStream::Filter(filter) => LogicalExpr::AccessFilter(filter),
                AccessStream::Window(window) => LogicalExpr::AccessWindow(window),
                AccessStream::Order(order) => LogicalExpr::AccessOrder(order),
                AccessStream::Distinct(distinct) => LogicalExpr::AccessDistinct(distinct),
                AccessStream::Pipeline(pipeline) => LogicalExpr::AccessPipeline(pipeline),
            }]
        }
        input => root_stream_child(input),
    }
}

pub(super) fn aggregate_children(aggregate: &StreamAggregate) -> Vec<LogicalExpr> {
    root_stream_child(aggregate.input())
}

pub(super) fn variable_write_children(write: &StreamVariableWrite) -> Vec<LogicalExpr> {
    root_stream_child(write.input())
}

fn root_stream_child(input: &RootStream) -> Vec<LogicalExpr> {
    match input {
        RootStream::Access(_) | RootStream::VariableSource(_) => Vec::new(),
        RootStream::Mutation(mutation) => {
            vec![LogicalExpr::RootMutation(mutation.as_ref().clone())]
        }
        RootStream::Branch(branch) => vec![LogicalExpr::RootBranch(branch.as_ref().clone())],
        RootStream::Repeat(repeat) => vec![LogicalExpr::RootRepeat(repeat.as_ref().clone())],
        RootStream::Pipeline(pipeline) => {
            vec![LogicalExpr::RootPipeline(pipeline.as_ref().clone())]
        }
        RootStream::Reserved(reserved) => {
            vec![LogicalExpr::StreamReserved(reserved.as_ref().clone())]
        }
        RootStream::Project(project) => {
            vec![LogicalExpr::StreamProject(project.as_ref().clone())]
        }
        RootStream::Cardinality(cardinality) => {
            vec![LogicalExpr::StreamCardinality(cardinality.as_ref().clone())]
        }
        RootStream::Aggregate(aggregate) => {
            vec![LogicalExpr::StreamAggregate(aggregate.as_ref().clone())]
        }
        RootStream::VariableWrite(write) => {
            vec![LogicalExpr::StreamVariableWrite(write.as_ref().clone())]
        }
    }
}
