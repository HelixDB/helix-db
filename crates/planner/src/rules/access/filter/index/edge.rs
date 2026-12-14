//! Edge access-filter index derivation.

use super::contracts::AccessFilterIndexApplication;
use super::shared;
use crate::{analysis, catalog, context, ir, logical};

pub(super) fn index_filter(
    path: &logical::EdgeAccessPath,
    predicate: &helix_ast::expr::Predicate,
    predicate_label: &analysis::FeasibleLabelScope,
    indexes: &catalog::IndexCatalogSnapshot,
    planner_limits: &context::PlannerLimits,
) -> AccessFilterIndexApplication<logical::EdgeAccessPath> {
    shared::index_filter::<EdgeIndexFamily>(
        path,
        predicate,
        predicate_label,
        indexes,
        planner_limits,
    )
}

pub(super) struct EdgeIndexFamily;

impl shared::AccessFilterIndexFamily for EdgeIndexFamily {
    type Path = logical::EdgeAccessPath;
    type Source = ir::EdgeAccessSourcePlan;
    type EqualityIndex = catalog::EdgeEqualityIndexMeta;
    type RangeIndex = catalog::EdgeRangeIndexMeta;

    fn path_source(path: &Self::Path) -> &Self::Source {
        path.source()
    }

    fn source_common_label(source: &Self::Source) -> Option<&ir::NonEmptyString> {
        source.common_label()
    }

    fn path_from_source(source: Self::Source) -> Self::Path {
        logical::EdgeAccessPath::new(source)
    }

    fn equality_index(
        indexes: &catalog::IndexCatalogSnapshot,
        label: &str,
        property: &str,
    ) -> Option<Self::EqualityIndex> {
        indexes
            .edge_eq
            .get(&(label, property) as &dyn catalog::ScopedPropertyKeyView)
            .cloned()
    }

    fn range_index(
        indexes: &catalog::IndexCatalogSnapshot,
        label: &str,
        property: &str,
        direction: helix_ast::index::RangeIndexDirection,
    ) -> Option<Self::RangeIndex> {
        indexes
            .edge_range
            .get(&(label, property, direction) as &dyn catalog::ScopedPropertyDirectionKeyView)
            .cloned()
    }

    fn equality_source(
        index: Self::EqualityIndex,
        key: catalog::ScopedPropertyKey,
        value: ir::IndexValue,
    ) -> Self::Source {
        ir::EdgeAccessSourcePlan::from_unfiltered(ir::EdgeAccessPlan::EqualityIndex {
            index,
            key,
            value,
        })
    }

    fn range_source(
        index: Self::RangeIndex,
        key: catalog::ScopedPropertyDirectionKey,
        range: ir::IndexRange,
    ) -> Self::Source {
        ir::EdgeAccessSourcePlan::from_unfiltered(ir::EdgeAccessPlan::RangeIndex {
            iteration: crate::ir::RangeScanIteration::Forward,
            index,
            key,
            range,
        })
    }

    fn union_source(sources: Vec<Self::Source>) -> Self::Source {
        ir::EdgeAccessSourcePlan::from_unfiltered(
            super::super::super::sources::edge_union_from_sources(sources),
        )
    }

    fn intersection_source(sources: Vec<Self::Source>) -> Self::Source {
        ir::EdgeAccessSourcePlan::from_unfiltered(
            super::super::super::sources::edge_intersection_from_sources(sources),
        )
    }

    fn is_broad_source(source: &Self::Source) -> bool {
        matches!(
            source.as_ref(),
            ir::EdgeAccessPlan::AllScan | ir::EdgeAccessPlan::LabelScan { .. }
        )
    }

    fn unique_key(source: &Self::Source) -> Option<shared::UniqueKey> {
        match source.as_ref() {
            ir::EdgeAccessPlan::EqualityIndex { index, value, .. }
                if index.uniqueness == catalog::IndexUniqueness::Unique
                    && value.semantics() != ir::EqualityIndexValueSemantics::AuthoritativeNull =>
            {
                Some(match value {
                    ir::IndexValue::Literal(_) | ir::IndexValue::Param(_) => shared::UniqueKey::One,
                    ir::IndexValue::LiteralSet(_) | ir::IndexValue::ParamSet(_) => {
                        shared::UniqueKey::Many
                    }
                })
            }
            ir::EdgeAccessPlan::Union(sources) => sources
                .iter()
                .all(|source| Self::unique_key(source).is_some())
                .then_some(shared::UniqueKey::Many),
            _ => None,
        }
    }

    fn branch_residual_union(
        branches: Vec<(Self::Source, Option<ir::PredicatePlan>)>,
    ) -> Option<Self::Source> {
        ir::EdgeAccessPlan::branch_residual_union(
            branches
                .into_iter()
                .map(|(source, residual)| ir::EdgeResidualBranch::new(source, residual))
                .collect(),
        )
        .map(ir::EdgeAccessSourcePlan::from_unfiltered)
    }

    fn intersect_pair(left: Self::Source, right: Self::Source) -> Self::Source {
        ir::EdgeAccessSourcePlan::from_unfiltered(ir::EdgeAccessPlan::Intersect(
            ir::AtLeast::<_, 2>::from_pair(left, right),
        ))
    }
}

#[cfg(test)]
mod tests;
