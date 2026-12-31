//! Derived properties and set-shape predicates for edge access sources.

use crate::{catalog, ir};

use super::{EdgeAccessPlan, EdgeAccessSourcePlan};

pub(super) fn hard_cardinality_upper_bound(source: &EdgeAccessPlan) -> Option<usize> {
    match source {
        EdgeAccessPlan::Empty => Some(0),
        EdgeAccessPlan::PointIds { ids } => Some(ids.as_ref().len()),
        EdgeAccessPlan::EqualityIndex {
            index:
                catalog::EdgeEqualityIndexMeta {
                    uniqueness: catalog::IndexUniqueness::Unique,
                    ..
                },
            value,
            ..
        } => value.unique_hard_upper_bound(),
        EdgeAccessPlan::VectorSearch { k, .. } | EdgeAccessPlan::TextSearch { k, .. } => {
            super::super::search_limit_hard_cardinality_upper_bound(k)
        }
        EdgeAccessPlan::HybridSearch { plan } => plan.hard_upper_bound(),
        EdgeAccessPlan::Intersect(plans) => plans
            .iter()
            .filter_map(EdgeAccessSourcePlan::hard_cardinality_upper_bound)
            .min(),
        EdgeAccessPlan::Union(plans) => plans.iter().try_fold(0usize, |sum, plan| {
            plan.hard_cardinality_upper_bound()
                .map(|upper| sum.saturating_add(upper))
        }),
        EdgeAccessPlan::BranchResidualUnion(branches) => {
            branches.as_ref().iter().try_fold(0usize, |sum, branch| {
                branch
                    .source()
                    .hard_cardinality_upper_bound()
                    .map(|upper| sum.saturating_add(upper))
            })
        }
        EdgeAccessPlan::OrderedRange { scope, .. } => scope.hard_cardinality_upper_bound(),
        EdgeAccessPlan::FromParam { .. }
        | EdgeAccessPlan::FromVar { .. }
        | EdgeAccessPlan::AllScan
        | EdgeAccessPlan::LabelScan { .. }
        | EdgeAccessPlan::EqualityIndex { .. }
        | EdgeAccessPlan::RangeIndex { .. }
        | EdgeAccessPlan::ScanThenFilter { .. }
        | EdgeAccessPlan::SubstringFilter(_) => None,
    }
}

pub(super) fn common_label(source: &EdgeAccessPlan) -> Option<&ir::NonEmptyString> {
    match source {
        EdgeAccessPlan::Intersect(plans) | EdgeAccessPlan::Union(plans) => {
            super::super::common_source_label(plans.iter().map(EdgeAccessSourcePlan::common_label))
        }
        EdgeAccessPlan::BranchResidualUnion(branches) => super::super::common_source_label(
            branches
                .as_ref()
                .iter()
                .map(|branch| branch.source().common_label()),
        ),
        EdgeAccessPlan::SubstringFilter(filter) => filter.scope().common_label(),
        plan => plan.direct_label(),
    }
}

pub(super) fn secondary_set_eligible(source: &EdgeAccessPlan) -> bool {
    match source {
        EdgeAccessPlan::Empty
        | EdgeAccessPlan::EqualityIndex { .. }
        | EdgeAccessPlan::RangeIndex { .. } => true,
        EdgeAccessPlan::Intersect(children) | EdgeAccessPlan::Union(children) => children
            .iter()
            .all(|child| secondary_set_eligible(child.as_ref())),
        EdgeAccessPlan::PointIds { .. }
        | EdgeAccessPlan::FromParam { .. }
        | EdgeAccessPlan::FromVar { .. }
        | EdgeAccessPlan::AllScan
        | EdgeAccessPlan::LabelScan { .. }
        | EdgeAccessPlan::VectorSearch { .. }
        | EdgeAccessPlan::TextSearch { .. }
        | EdgeAccessPlan::HybridSearch { .. }
        | EdgeAccessPlan::ScanThenFilter { .. }
        | EdgeAccessPlan::SubstringFilter(_)
        | EdgeAccessPlan::BranchResidualUnion(_)
        | EdgeAccessPlan::OrderedRange { .. } => false,
    }
}

pub(super) fn set_canonicalization_candidate(source: &EdgeAccessPlan) -> bool {
    match source {
        EdgeAccessPlan::Union(sources) => {
            sources.iter().any(|source| {
                matches!(
                    source.as_ref(),
                    EdgeAccessPlan::Empty | EdgeAccessPlan::Union(_)
                )
            }) || super::super::access_sources_have_duplicate(sources, "edge_access_source:v1")
        }
        EdgeAccessPlan::Intersect(sources) => {
            sources.iter().any(|source| {
                matches!(
                    source.as_ref(),
                    EdgeAccessPlan::Empty | EdgeAccessPlan::Intersect(_)
                )
            }) || super::super::access_sources_have_duplicate(sources, "edge_access_source:v1")
        }
        EdgeAccessPlan::Empty
        | EdgeAccessPlan::PointIds { .. }
        | EdgeAccessPlan::FromParam { .. }
        | EdgeAccessPlan::FromVar { .. }
        | EdgeAccessPlan::AllScan
        | EdgeAccessPlan::LabelScan { .. }
        | EdgeAccessPlan::EqualityIndex { .. }
        | EdgeAccessPlan::RangeIndex { .. }
        | EdgeAccessPlan::VectorSearch { .. }
        | EdgeAccessPlan::TextSearch { .. }
        | EdgeAccessPlan::HybridSearch { .. }
        | EdgeAccessPlan::ScanThenFilter { .. }
        | EdgeAccessPlan::SubstringFilter(_)
        | EdgeAccessPlan::BranchResidualUnion(_)
        | EdgeAccessPlan::OrderedRange { .. } => false,
    }
}

pub(super) fn set_subsumption_candidate(source: &EdgeAccessPlan) -> bool {
    match source {
        EdgeAccessPlan::Union(sources) => super::super::union_has_subsumption_candidate(
            sources,
            |superset: &EdgeAccessSourcePlan, subset: &EdgeAccessSourcePlan| {
                structurally_subsumes(superset.as_ref(), subset.as_ref())
            },
        ),
        EdgeAccessPlan::Intersect(sources) => super::super::intersection_has_subsumption_candidate(
            sources,
            |superset: &EdgeAccessSourcePlan, subset: &EdgeAccessSourcePlan| {
                structurally_subsumes(superset.as_ref(), subset.as_ref())
            },
        ),
        EdgeAccessPlan::Empty
        | EdgeAccessPlan::PointIds { .. }
        | EdgeAccessPlan::FromParam { .. }
        | EdgeAccessPlan::FromVar { .. }
        | EdgeAccessPlan::AllScan
        | EdgeAccessPlan::LabelScan { .. }
        | EdgeAccessPlan::EqualityIndex { .. }
        | EdgeAccessPlan::RangeIndex { .. }
        | EdgeAccessPlan::VectorSearch { .. }
        | EdgeAccessPlan::TextSearch { .. }
        | EdgeAccessPlan::HybridSearch { .. }
        | EdgeAccessPlan::ScanThenFilter { .. }
        | EdgeAccessPlan::SubstringFilter(_)
        | EdgeAccessPlan::BranchResidualUnion(_)
        | EdgeAccessPlan::OrderedRange { .. } => false,
    }
}

pub(super) fn subsumes(superset: &EdgeAccessPlan, subset: &EdgeAccessPlan) -> bool {
    superset == subset || structurally_subsumes(superset, subset)
}

/// [`subsumes`] apart from equality, which callers comparing many pairs can
/// test more cheaply themselves.
fn structurally_subsumes(superset: &EdgeAccessPlan, subset: &EdgeAccessPlan) -> bool {
    match (superset, subset) {
        (_, EdgeAccessPlan::Empty) => true,
        (EdgeAccessPlan::AllScan, _) => true,
        (superset, EdgeAccessPlan::Union(children)) => children
            .iter()
            .all(|child| subsumes(superset, child.as_ref())),
        (superset, EdgeAccessPlan::Intersect(children)) => children
            .iter()
            .any(|child| subsumes(superset, child.as_ref())),
        (EdgeAccessPlan::Union(children), subset) => children
            .iter()
            .any(|child| subsumes(child.as_ref(), subset)),
        (EdgeAccessPlan::Intersect(children), subset) => children
            .iter()
            .all(|child| subsumes(child.as_ref(), subset)),
        (EdgeAccessPlan::LabelScan { label }, subset) => subset
            .direct_label()
            .is_some_and(|subset_label| subset_label == label),
        (
            EdgeAccessPlan::RangeIndex {
                key: range_key,
                range,
                ..
            },
            EdgeAccessPlan::EqualityIndex {
                key: equality_key,
                value: ir::IndexValue::Literal(value),
                ..
            },
        ) => {
            range_key.label == equality_key.label
                && range_key.property == equality_key.property
                && range.contains_secondary_literal(value)
        }
        (
            EdgeAccessPlan::RangeIndex {
                key: superset_key,
                range: superset_range,
                ..
            },
            EdgeAccessPlan::RangeIndex {
                key: subset_key,
                range: subset_range,
                ..
            },
        ) => {
            superset_key.label == subset_key.label
                && superset_key.property == subset_key.property
                && superset_range.contains_range(subset_range)
        }
        _ => false,
    }
}

pub(super) fn direct_label(plan: &EdgeAccessPlan) -> Option<&ir::NonEmptyString> {
    match plan {
        EdgeAccessPlan::LabelScan { label }
        | EdgeAccessPlan::EqualityIndex {
            key: catalog::ScopedPropertyKey { label, .. },
            ..
        }
        | EdgeAccessPlan::RangeIndex {
            key: catalog::ScopedPropertyDirectionKey { label, .. },
            ..
        }
        | EdgeAccessPlan::OrderedRange {
            key: catalog::ScopedPropertyDirectionKey { label, .. },
            ..
        }
        | EdgeAccessPlan::VectorSearch {
            key: catalog::EdgeSearchIndexKey { label, .. },
            ..
        }
        | EdgeAccessPlan::TextSearch {
            key: catalog::EdgeSearchIndexKey { label, .. },
            ..
        } => Some(label),
        EdgeAccessPlan::HybridSearch { plan } => Some(plan.label()),
        _ => None,
    }
}
