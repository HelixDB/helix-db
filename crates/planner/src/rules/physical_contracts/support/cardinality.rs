use crate::{context, cost, ir, logical, properties};

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(in crate::rules) enum StreamRowUpperBound {
    Known(u64),
    Unknown,
}

impl StreamRowUpperBound {
    pub(in crate::rules) const fn known(rows: u64) -> Self {
        Self::Known(rows)
    }

    pub(in crate::rules) const fn from_usize(rows: usize) -> Self {
        Self::Known(rows as u64)
    }

    pub(in crate::rules) fn to_cardinality_upper(self) -> Option<usize> {
        match self {
            Self::Known(rows) => usize::try_from(rows).ok(),
            Self::Unknown => None,
        }
    }

    pub(in crate::rules) fn clamp_rows(self, rows: cost::EstimatedRows) -> cost::EstimatedRows {
        match self {
            Self::Known(upper) => cost::EstimatedRows::rows(rows.as_rows().min(upper)),
            Self::Unknown => rows,
        }
    }
}

pub(in crate::rules) fn estimated_pipeline_rows(
    delivered: &properties::DeliveredProperties,
    fallback: cost::EstimatedRows,
) -> cost::EstimatedRows {
    delivered
        .cardinality
        .upper()
        .map(|upper| cost::EstimatedRows::rows(upper as u64))
        .unwrap_or(fallback)
}

/// Row estimate after one stream-pipeline operator.
///
/// An index membership keeps at most as many rows as its set is estimated to
/// hold. Every other operator, including an expansion, keeps its input
/// estimate unless it proves a tighter bound. An expansion's fan-out is
/// unknown without statistics, so no operator is priced on a guessed fan-out.
pub(in crate::rules) fn estimated_rows_after_op(
    op: &logical::StreamPipelineOp,
    delivered: &properties::DeliveredProperties,
    rows: cost::EstimatedRows,
    storage: &cost::StorageCostProfile,
    stats: &context::StatsSnapshot,
) -> cost::EstimatedRows {
    let fallback = match op {
        logical::StreamPipelineOp::IndexMembership { plan } => {
            let (_, _, matches) = super::pipeline::membership_set_cost(plan, storage, stats);
            rows.min(matches)
        }
        logical::StreamPipelineOp::HybridSearch { plan } => rows.min(cost::EstimatedRows::rows(
            plan.plan().estimated_rows() as u64,
        )),
        logical::StreamPipelineOp::Expand { .. }
        | logical::StreamPipelineOp::Filter { .. }
        | logical::StreamPipelineOp::Grep { .. }
        | logical::StreamPipelineOp::Window { .. }
        | logical::StreamPipelineOp::Limit { .. }
        | logical::StreamPipelineOp::Skip { .. }
        | logical::StreamPipelineOp::Range { .. }
        | logical::StreamPipelineOp::Order { .. }
        | logical::StreamPipelineOp::VectorSearch { .. }
        | logical::StreamPipelineOp::TextSearch { .. }
        | logical::StreamPipelineOp::Variable { .. }
        | logical::StreamPipelineOp::VariableWrite { .. }
        | logical::StreamPipelineOp::Distinct => rows,
    };
    estimated_pipeline_rows(delivered, fallback)
}

pub(in crate::rules) fn with_cardinality(
    delivered: properties::DeliveredProperties,
    upper: Option<usize>,
) -> properties::DeliveredProperties {
    properties::DeliveredProperties {
        cardinality: properties::CardinalityBounds::zero_to(upper),
        ..delivered
    }
}

pub(in crate::rules) fn stream_bound_upper(count: &ir::StreamBoundPlan) -> StreamRowUpperBound {
    match count {
        ir::StreamBoundPlan::Literal(count) => StreamRowUpperBound::from_usize(*count),
        ir::StreamBoundPlan::Expr(_) => StreamRowUpperBound::Unknown,
    }
}

pub(in crate::rules) fn estimated_rows_bounded_by(
    rows: cost::EstimatedRows,
    upper: StreamRowUpperBound,
) -> cost::EstimatedRows {
    upper.clamp_rows(rows)
}

pub(in crate::rules) fn stream_range_upper(range: &ir::StreamRangePlan) -> StreamRowUpperBound {
    match range {
        ir::StreamRangePlan::Literal(range) => {
            StreamRowUpperBound::from_usize(range.end().saturating_sub(range.start()))
        }
        ir::StreamRangePlan::Dynamic(_) => StreamRowUpperBound::Unknown,
    }
}
