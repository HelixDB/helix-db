//! Selected edge access-source matching.

use crate::{exec, ir, physical};

use super::{SelectedAccessShapeMatch, SelectedAccessShapeMismatch};

pub(in crate::exec::selected::lowering) fn selected_edge_access_matches(
    plan: &ir::EdgeAccessPlan,
    access: &physical::PhysicalAccess,
) -> bool {
    selected_edge_access_match(plan, access).is_matched()
}

pub(super) fn selected_edge_access_match(
    plan: &ir::EdgeAccessPlan,
    access: &physical::PhysicalAccess,
) -> SelectedAccessShapeMatch {
    match (plan, access) {
        (
            ir::EdgeAccessPlan::EqualityIndex { index, key, value },
            physical::PhysicalAccess::EdgeExact(exact),
        ) if exact.as_ref()
            == &exec::ExecEdgeAccessPlan::exact_equality(
                index.clone(),
                key.clone(),
                value.clone(),
            ) =>
        {
            SelectedAccessShapeMatch::Matched
        }
        (
            ir::EdgeAccessPlan::Union(_) | ir::EdgeAccessPlan::Intersect(_),
            physical::PhysicalAccess::EdgeExact(exact),
        ) if exec::edge_secondary_set(plan).is_some_and(|set| {
            exact.as_ref() == &exec::ExecEdgeAccessPlan::SecondarySet { set }
        }) =>
        {
            SelectedAccessShapeMatch::Matched
        }
        (ir::EdgeAccessPlan::Empty, physical::PhysicalAccess::Empty)
        | (
            ir::EdgeAccessPlan::FromParam { .. } | ir::EdgeAccessPlan::FromVar { .. },
            physical::PhysicalAccess::RuntimeInput,
        )
        | (ir::EdgeAccessPlan::LabelScan { .. }, physical::PhysicalAccess::LabelScan)
        | (ir::EdgeAccessPlan::RangeIndex { .. }, physical::PhysicalAccess::RangeIndex)
        | (ir::EdgeAccessPlan::OrderedRange { .. }, physical::PhysicalAccess::OrderedRange)
        | (ir::EdgeAccessPlan::VectorSearch { .. }, physical::PhysicalAccess::VectorSearch)
        | (ir::EdgeAccessPlan::TextSearch { .. }, physical::PhysicalAccess::TextSearch)
        | (ir::EdgeAccessPlan::HybridSearch { .. }, physical::PhysicalAccess::HybridSearch) => {
            SelectedAccessShapeMatch::Matched
        }
        (ir::EdgeAccessPlan::Intersect(_), physical::PhysicalAccess::SetIntersection)
            if exec::edge_secondary_set(plan).is_none() =>
        {
            SelectedAccessShapeMatch::Matched
        }
        (ir::EdgeAccessPlan::Union(_), physical::PhysicalAccess::SetUnion)
            if exec::edge_secondary_set(plan).is_none() =>
        {
            SelectedAccessShapeMatch::Matched
        }
        (
            ir::EdgeAccessPlan::PointIds { .. },
            physical::PhysicalAccess::PointReads { .. } | physical::PhysicalAccess::Kv(_),
        )
        | (ir::EdgeAccessPlan::AllScan, physical::PhysicalAccess::Kv(_)) => {
            SelectedAccessShapeMatch::Matched
        }
        (
            ir::EdgeAccessPlan::BranchResidualUnion(_),
            physical::PhysicalAccess::BranchResidualUnion,
        )
        | (ir::EdgeAccessPlan::SubstringFilter(_), physical::PhysicalAccess::SubstringFilter) => {
            SelectedAccessShapeMatch::Matched
        }
        (ir::EdgeAccessPlan::ScanThenFilter { .. }, _) => SelectedAccessShapeMatch::NotMatched(
            SelectedAccessShapeMismatch::ResidualFilterRequiresPipeline,
        ),
        (
            ir::EdgeAccessPlan::Empty
            | ir::EdgeAccessPlan::FromParam { .. }
            | ir::EdgeAccessPlan::FromVar { .. }
            | ir::EdgeAccessPlan::AllScan
            | ir::EdgeAccessPlan::PointIds { .. }
            | ir::EdgeAccessPlan::LabelScan { .. }
            | ir::EdgeAccessPlan::EqualityIndex { .. }
            | ir::EdgeAccessPlan::RangeIndex { .. }
            | ir::EdgeAccessPlan::OrderedRange { .. }
            | ir::EdgeAccessPlan::VectorSearch { .. }
            | ir::EdgeAccessPlan::TextSearch { .. }
            | ir::EdgeAccessPlan::HybridSearch { .. }
            | ir::EdgeAccessPlan::Intersect(_)
            | ir::EdgeAccessPlan::Union(_)
            | ir::EdgeAccessPlan::BranchResidualUnion(_)
            | ir::EdgeAccessPlan::SubstringFilter(_),
            _,
        ) => SelectedAccessShapeMatch::NotMatched(
            SelectedAccessShapeMismatch::PhysicalAccessFamilyMismatch,
        ),
    }
}
