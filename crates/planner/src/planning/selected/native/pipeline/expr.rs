//! Composition of recognized stream operators into logical pipeline ADTs.

use super::super::rejection::{self, NativeUnsupportedReason};
use crate::{error, ir, logical};

pub(in crate::planning::selected::native) fn pipeline_expr(
    input: logical::RootStream,
    op: logical::StreamPipelineOp,
) -> Result<logical::LogicalExpr, error::PlannerError> {
    match input {
        logical::RootStream::Access(access) => access_pipeline(access, op),
        input => root_pipeline(input, op),
    }
}

fn access_pipeline(
    input: logical::AccessStream,
    op: logical::StreamPipelineOp,
) -> Result<logical::LogicalExpr, error::PlannerError> {
    let (access, ops) = access_stream_parts(input);
    let ops = append_pipeline_op(ops, op);
    logical::AccessPipeline::new(access, ops)
        .map(logical::LogicalExpr::AccessPipeline)
        .ok_or_else(|| rejection::unsupported(NativeUnsupportedReason::AccessPipelineNonCanonical))
}

/// The stream's access path and operators, moved out of it: composing an
/// N-step chain one operator at a time must not copy the steps before it.
fn access_stream_parts(
    input: logical::AccessStream,
) -> (logical::AccessPath, Vec<logical::StreamPipelineOp>) {
    match input {
        logical::AccessStream::Path(access) => (access, Vec::new()),
        logical::AccessStream::Filter(filter) => {
            let (access, predicate) = filter.into_parts();
            (
                access,
                vec![logical::StreamPipelineOp::Filter { predicate }],
            )
        }
        logical::AccessStream::Window(window) => {
            let (access, window) = window.into_parts();
            (access, vec![logical::StreamPipelineOp::Window { window }])
        }
        logical::AccessStream::Order(order) => {
            let (access, ordering) = order.into_parts();
            (access, vec![logical::StreamPipelineOp::Order { ordering }])
        }
        logical::AccessStream::Distinct(distinct) => (
            distinct.into_access(),
            vec![logical::StreamPipelineOp::Distinct],
        ),
        logical::AccessStream::Pipeline(pipeline) => {
            let (access, ops) = pipeline.into_parts();
            (access, ops.into_iter().collect())
        }
    }
}

/// Tell a repeat whose rows reach a first-per-element consumer through
/// element-wise operators alone that its consumer keeps only the first row
/// of each element.
///
/// `dedup()` keeps the first row of each element and `exists()` asks only
/// whether a row exists. A filter, membership test, grep or expansion
/// between the repeat and that consumer maps each row by its element alone
/// and keeps row order, and a `dedup()` keeps first occurrences, so the
/// first row the consumer keeps for an element comes from the first row of
/// the repeat on some element: rows past the first on an element never
/// reach it.
pub(in crate::planning::selected::native) fn first_per_element_consumer(
    input: logical::RootStream,
) -> logical::RootStream {
    match input {
        logical::RootStream::Repeat(repeat) => logical::RootStream::Repeat(Box::new(
            repeat.with_consumer(ir::RepeatConsumerPlan::FirstPerElement),
        )),
        logical::RootStream::Pipeline(pipeline)
            if matches!(pipeline.input(), logical::RootStream::Repeat(_))
                && pipeline.ops().iter().all(|op| {
                    matches!(
                        op,
                        logical::StreamPipelineOp::Filter { .. }
                            | logical::StreamPipelineOp::IndexMembership { .. }
                            | logical::StreamPipelineOp::Expand { .. }
                            | logical::StreamPipelineOp::Grep { .. }
                            | logical::StreamPipelineOp::Distinct
                    )
                }) =>
        {
            let (input, ops) = pipeline.into_parts();
            logical::RootStream::Pipeline(Box::new(
                logical::RootPipeline::new(first_per_element_consumer(input), ops)
                    .expect("the same operators over a repeat stay canonical"),
            ))
        }
        input => input,
    }
}

fn root_pipeline(
    input: logical::RootStream,
    op: logical::StreamPipelineOp,
) -> Result<logical::LogicalExpr, error::PlannerError> {
    let input = if matches!(op, logical::StreamPipelineOp::Distinct) {
        first_per_element_consumer(input)
    } else {
        input
    };
    let (input, ops) = match input {
        logical::RootStream::Pipeline(pipeline) => {
            let (input, ops) = pipeline.into_parts();
            (input, ops.into_iter().collect())
        }
        input => (input, Vec::new()),
    };
    let ops = append_pipeline_op(ops, op);
    logical::RootPipeline::new(input, ops)
        .map(logical::LogicalExpr::RootPipeline)
        .ok_or_else(|| rejection::unsupported(NativeUnsupportedReason::RootPipelineNonCanonical))
}

fn append_pipeline_op(
    mut ops: Vec<logical::StreamPipelineOp>,
    op: logical::StreamPipelineOp,
) -> ir::AtLeast<logical::StreamPipelineOp, 1> {
    ops.push(op);
    ir::AtLeast::try_from_vec(ops).expect("an appended operator makes the pipeline non-empty")
}
