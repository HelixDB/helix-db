//! Terminal contracts over supported root streams.
//!
//! Terminals carry their executable payloads directly, so selected lowering
//! never has to infer semantics from generic physical stream operators.

use serde::{Deserialize, Serialize};
use std::collections::BTreeSet;

use super::{RootPipeline, RootStream};
use crate::logical::{AccessPipeline, AccessStream, StreamPipelineOp, StreamVariableWriteOp};
use crate::properties;
use crate::{context, ir};

/// Cardinality terminal over a supported root stream.
///
/// This is distinct from projection because cardinality has its own logical,
/// physical, and executable optimization families.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub struct StreamCardinality {
    input: RootStream,
    /// The request's bindings, which every expression of one planning
    /// session shares. They are not part of the expression's identity: memo
    /// and selected-root digests serialize every explored expression, so
    /// serializing megabytes of parameters per expression dominated planning
    /// for parameter-heavy requests. A deserialized expression carries no
    /// bindings and plans with none.
    #[serde(skip)]
    params: context::SharedParamBindings,
    late_bound_params: BTreeSet<ir::NonEmptyString>,
}

impl StreamCardinality {
    /// Build a cardinality terminal.
    ///
    /// A counted access pipeline that keeps rows by their order before a
    /// later operator reads them counts the IDs its query's own plan returns.
    /// A `skip`, `limit` or `range` followed by any step but another window
    /// or an `orderBy` keeps the first rows the plan reads. A `dedup`, and a
    /// text, vector or hybrid search over the stream, keep the first row of
    /// each element, whose path a later `other_n()` reads. The query's plan
    /// reads a set of indexes in an order its costs choose, such as labels one
    /// after another, while a count over the indexes reads them in ID order.
    /// The projection leaves out an `orderBy` among the operators that end the
    /// pipeline, which would sort rows whose count it does not change.
    ///
    /// Any other counted access pipeline that saves its stream (`.as()`,
    /// `.store()`) splits at the first variable write: the operators before
    /// it stay with the access, so its filters are still index-served, and
    /// the write and everything after it run over that stream.
    pub fn new(input: RootStream) -> Self {
        let input = match input {
            RootStream::Access(AccessStream::Pipeline(pipeline)) => {
                let ops = pipeline.ops();
                // The windows and orderings that end the pipeline only cut
                // its row count, so the order they see does not matter.
                let last_step = ops.iter().rposition(|op| !op.ends_as_count_window());
                let reads_order = ops.iter().enumerate().any(|(position, op)| match op {
                    StreamPipelineOp::Window { .. }
                    | StreamPipelineOp::Limit { .. }
                    | StreamPipelineOp::Skip { .. }
                    | StreamPipelineOp::Range { .. } => {
                        last_step.is_some_and(|last_step| position < last_step)
                    }
                    StreamPipelineOp::Distinct
                    | StreamPipelineOp::VectorSearch { .. }
                    | StreamPipelineOp::TextSearch { .. }
                    | StreamPipelineOp::HybridSearch { .. } => {
                        ops[position + 1..].iter().any(|later| {
                            matches!(
                                later,
                                StreamPipelineOp::Expand { plan }
                                    if plan.direction == ir::ExpandDirection::Both
                                        && plan.output == ir::ExpandOutput::Nodes
                            )
                        })
                    }
                    StreamPipelineOp::Filter { .. }
                    | StreamPipelineOp::IndexMembership { .. }
                    | StreamPipelineOp::Grep { .. }
                    | StreamPipelineOp::Order { .. }
                    | StreamPipelineOp::Expand { .. }
                    | StreamPipelineOp::Variable { .. }
                    | StreamPipelineOp::VariableWrite { .. } => false,
                });
                if reads_order {
                    let counted = ops
                        .iter()
                        .enumerate()
                        .filter(|(position, op)| {
                            !matches!(op, StreamPipelineOp::Order { .. })
                                || last_step.is_some_and(|last_step| *position < last_step)
                        })
                        .map(|(_, op)| op.clone())
                        .collect::<Vec<_>>();
                    let counted = ir::AtLeast::try_from_vec(counted)
                        .and_then(|ops| AccessPipeline::new(pipeline.access().clone(), ops))
                        .expect("an order-reading pipeline keeps the step that reads the order");
                    RootStream::Project(Box::new(StreamProject::new(
                        RootStream::Access(AccessStream::Pipeline(counted)),
                        ir::ProjectionPlan::Id,
                    )))
                } else if pipeline.effect() == properties::EffectKind::Barrier {
                    let barrier = ops
                        .iter()
                        .position(|op| op.effect() == properties::EffectKind::Barrier)
                        .expect("a barrier pipeline holds a barrier operator");
                    let (prefix, rest) = ops.split_at(barrier);
                    let prefix = ir::AtLeast::<_, 1>::try_from_vec(prefix.to_vec())
                        .and_then(|prefix| AccessPipeline::new(pipeline.access().clone(), prefix));
                    let (input, ops) = match prefix {
                        Some(prefix) => (
                            RootStream::Access(AccessStream::Pipeline(prefix)),
                            ir::AtLeast::try_from_vec(rest.to_vec())
                                .expect("the barrier operator starts the rest"),
                        ),
                        None => (
                            RootStream::Access(AccessStream::Path(pipeline.access().clone())),
                            pipeline.ops_at_least().clone(),
                        ),
                    };
                    RootStream::Pipeline(Box::new(
                        RootPipeline::new(input, ops)
                            .expect("a validated access pipeline is a valid root pipeline"),
                    ))
                } else {
                    RootStream::Access(AccessStream::Pipeline(pipeline))
                }
            }
            input => input,
        };
        Self {
            input,
            params: context::SharedParamBindings::default(),
            late_bound_params: BTreeSet::new(),
        }
    }

    /// Record runtime scopes whose object fields can replace immutable request
    /// bindings while this cardinality terminal executes.
    pub fn with_planning_bindings(
        mut self,
        params: impl Into<context::SharedParamBindings>,
        late_bound_params: BTreeSet<ir::NonEmptyString>,
    ) -> Self {
        self.params = params.into();
        self.late_bound_params = late_bound_params;
        self
    }

    /// Root stream consumed by the terminal.
    pub const fn input(&self) -> &RootStream {
        &self.input
    }

    /// Immutable request bindings available for planning-time specialization.
    pub fn params(&self) -> &context::ParamBindings {
        &self.params
    }

    /// The same bindings as [`Self::params`], for rewrites that carry them
    /// to a new expression without copying them.
    pub const fn shared_params(&self) -> &context::SharedParamBindings {
        &self.params
    }

    /// Active runtime parameter scopes visible at this terminal.
    pub const fn late_bound_params(&self) -> &BTreeSet<ir::NonEmptyString> {
        &self.late_bound_params
    }

    /// Effect inherited from the input.
    pub fn effect(&self) -> properties::EffectKind {
        self.input.effect()
    }
}

/// Reserved terminal over a supported root stream.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub struct StreamReserved {
    input: RootStream,
    op: ir::ReservedOp,
}

impl StreamReserved {
    /// Build a reserved terminal over a supported root stream.
    pub fn new(input: RootStream, op: ir::ReservedOp) -> Self {
        Self { input, op }
    }

    /// Root stream consumed by the terminal.
    pub const fn input(&self) -> &RootStream {
        &self.input
    }

    /// Reserved operation payload.
    pub const fn op(&self) -> &ir::ReservedOp {
        &self.op
    }

    /// Effect introduced by the reserved stream.
    pub fn effect(&self) -> properties::EffectKind {
        self.input.effect()
    }
}

/// Projection terminal over a supported root stream.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub struct StreamProject {
    input: RootStream,
    projection: ir::ProjectionPlan,
}

impl StreamProject {
    /// Build a projection terminal over a supported root stream.
    pub fn new(input: RootStream, projection: ir::ProjectionPlan) -> Self {
        Self { input, projection }
    }

    /// Root stream consumed by the terminal.
    pub const fn input(&self) -> &RootStream {
        &self.input
    }

    /// Projection payload.
    pub const fn projection(&self) -> &ir::ProjectionPlan {
        &self.projection
    }

    /// Effect introduced by the projected stream.
    pub fn effect(&self) -> properties::EffectKind {
        self.input.effect()
    }
}

/// Aggregation terminal over a supported root stream.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub struct StreamAggregate {
    input: RootStream,
    aggregate: ir::AggregatePlan,
}

impl StreamAggregate {
    /// Build an aggregation terminal over a supported root stream.
    pub fn new(input: RootStream, aggregate: ir::AggregatePlan) -> Self {
        Self { input, aggregate }
    }

    /// Root stream consumed by the terminal.
    pub const fn input(&self) -> &RootStream {
        &self.input
    }

    /// Aggregation payload.
    pub const fn aggregate(&self) -> &ir::AggregatePlan {
        &self.aggregate
    }

    /// Effect introduced by the aggregated stream.
    pub fn effect(&self) -> properties::EffectKind {
        self.input.effect()
    }
}

/// State-writing variable terminal over a supported root stream.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub struct StreamVariableWrite {
    input: RootStream,
    op: StreamVariableWriteOp,
}

impl StreamVariableWrite {
    /// Build a variable-write terminal over a supported root stream.
    pub fn new(input: RootStream, op: StreamVariableWriteOp) -> Self {
        Self { input, op }
    }

    /// Root stream consumed by the terminal.
    pub const fn input(&self) -> &RootStream {
        &self.input
    }

    /// State-writing variable operation.
    pub const fn op(&self) -> &StreamVariableWriteOp {
        &self.op
    }
}

#[cfg(test)]
mod tests {
    use helix_ast::expr::Predicate;
    use helix_ast::traversal::Order;

    use super::*;
    use crate::logical;

    fn count_input(ops: &[StreamPipelineOp]) -> RootStream {
        let pipeline = AccessPipeline::new(
            logical::AccessPath::Node(logical::NodeAccessPath::new(
                ir::NodeAccessSourcePlan::new(ir::NodeAccessPlan::AllScan).unwrap(),
            )),
            ir::AtLeast::try_from_vec(ops.to_vec()).unwrap(),
        )
        .unwrap();
        StreamCardinality::new(RootStream::Access(AccessStream::Pipeline(pipeline)))
            .input()
            .clone()
    }

    fn expand(direction: ir::ExpandDirection, output: ir::ExpandOutput) -> StreamPipelineOp {
        StreamPipelineOp::Expand {
            plan: ir::ExpandPlan {
                direction,
                output,
                label: ir::ExpandLabelPlan::Any,
            },
        }
    }

    /// A count counts the IDs of its query's plan where a step reads the
    /// rows a window or a dedup kept by their order, leaving out a sort that
    /// ends the pipeline. Windows and sorts that end it, and a dedup no
    /// `other_n()` follows, leave the count to read its own source, and a
    /// stream saved before any window still splits at the write.
    #[test]
    fn counts_project_ids_only_where_a_later_step_reads_the_rows_order_kept() {
        let limit = StreamPipelineOp::Limit {
            count: ir::StreamBoundPlan::Literal(2),
        };
        let late = StreamPipelineOp::Filter {
            predicate: ir::PredicatePlan::new(Predicate::eq("late", true)).unwrap(),
        };
        let order = StreamPipelineOp::Order {
            ordering: ir::OrderKeys::from(ir::OrderKey {
                property: ir::NonEmptyString::new("age").unwrap(),
                order: Order::Asc,
            }),
        };
        let other_n = expand(ir::ExpandDirection::Both, ir::ExpandOutput::Nodes);
        let both_e = expand(ir::ExpandDirection::Both, ir::ExpandOutput::Edges);
        let bound = || ir::SearchLimitPlan::Literal(std::num::NonZeroUsize::MIN);
        let hybrid = StreamPipelineOp::HybridSearch {
            plan: Box::new(ir::RestrictedHybridSearchPlan::Edges(
                ir::HybridSearchPlan::doc_for_tests(bound(), bound(), bound()),
            )),
        };
        for (ops, projected) in [
            (
                vec![limit.clone(), late.clone()],
                &[limit.clone(), late.clone()][..],
            ),
            (
                vec![limit.clone(), late.clone(), order.clone()],
                &[limit.clone(), late.clone()],
            ),
            (
                vec![order.clone(), limit.clone(), late.clone()],
                &[order.clone(), limit.clone(), late.clone()],
            ),
            (
                vec![both_e.clone(), StreamPipelineOp::Distinct, other_n.clone()],
                &[both_e.clone(), StreamPipelineOp::Distinct, other_n.clone()],
            ),
            (
                vec![both_e.clone(), hybrid.clone(), other_n.clone()],
                &[both_e.clone(), hybrid.clone(), other_n.clone()],
            ),
        ] {
            let RootStream::Project(project) = count_input(&ops) else {
                panic!("{ops:?} counts its query's IDs");
            };
            assert_eq!(project.projection(), &ir::ProjectionPlan::Id);
            assert!(
                matches!(
                    project.input(),
                    RootStream::Access(AccessStream::Pipeline(pipeline))
                        if pipeline.ops() == projected
                ),
                "{ops:?}: {:?}",
                project.input()
            );
        }
        for ops in [
            vec![late.clone(), limit.clone()],
            vec![late.clone(), order.clone(), limit.clone()],
            vec![both_e.clone(), StreamPipelineOp::Distinct],
            vec![both_e.clone(), hybrid.clone()],
            vec![StreamPipelineOp::Distinct, both_e.clone()],
        ] {
            assert!(
                matches!(
                    count_input(&ops),
                    RootStream::Access(AccessStream::Pipeline(pipeline)) if pipeline.ops() == ops
                ),
                "{ops:?}"
            );
        }
        let write = StreamPipelineOp::VariableWrite {
            op: StreamVariableWriteOp::As(ir::NonEmptyString::new("all").unwrap()),
        };
        assert!(matches!(
            count_input(&[write.clone(), limit.clone()]),
            RootStream::Pipeline(pipeline) if pipeline.ops() == [write, limit]
        ));
    }
}
