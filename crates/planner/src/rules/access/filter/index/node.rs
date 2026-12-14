//! Node access-filter index derivation.

use super::contracts::AccessFilterIndexApplication;
use super::shared;
use crate::{analysis, catalog, context, ir, logical};

pub(super) fn index_filter(
    path: &logical::NodeAccessPath,
    predicate: &helix_ast::expr::Predicate,
    predicate_label: &analysis::FeasibleLabelScope,
    indexes: &catalog::IndexCatalogSnapshot,
    planner_limits: &context::PlannerLimits,
) -> AccessFilterIndexApplication<logical::NodeAccessPath> {
    shared::index_filter::<NodeIndexFamily>(
        path,
        predicate,
        predicate_label,
        indexes,
        planner_limits,
    )
}

pub(super) struct NodeIndexFamily;

impl shared::AccessFilterIndexFamily for NodeIndexFamily {
    type Path = logical::NodeAccessPath;
    type Source = ir::NodeAccessSourcePlan;
    type EqualityIndex = catalog::NodeEqualityIndexMeta;
    type RangeIndex = catalog::NodeRangeIndexMeta;

    fn path_source(path: &Self::Path) -> &Self::Source {
        path.source()
    }

    fn source_common_label(source: &Self::Source) -> Option<&ir::NonEmptyString> {
        source.common_label()
    }

    fn path_from_source(source: Self::Source) -> Self::Path {
        logical::NodeAccessPath::new(source)
    }

    fn equality_index(
        indexes: &catalog::IndexCatalogSnapshot,
        label: &str,
        property: &str,
    ) -> Option<Self::EqualityIndex> {
        indexes
            .node_eq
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
            .node_range
            .get(&(label, property, direction) as &dyn catalog::ScopedPropertyDirectionKeyView)
            .cloned()
    }

    fn equality_source(
        index: Self::EqualityIndex,
        key: catalog::ScopedPropertyKey,
        value: ir::IndexValue,
    ) -> Self::Source {
        ir::NodeAccessSourcePlan::from_unfiltered(ir::NodeAccessPlan::EqualityIndex {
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
        ir::NodeAccessSourcePlan::from_unfiltered(ir::NodeAccessPlan::RangeIndex {
            iteration: crate::ir::RangeScanIteration::Forward,
            index,
            key,
            range,
        })
    }

    fn union_source(sources: Vec<Self::Source>) -> Self::Source {
        ir::NodeAccessSourcePlan::from_unfiltered(
            super::super::super::sources::node_union_from_sources(sources),
        )
    }

    fn intersection_source(sources: Vec<Self::Source>) -> Self::Source {
        ir::NodeAccessSourcePlan::from_unfiltered(
            super::super::super::sources::node_intersection_from_sources(sources),
        )
    }

    fn is_broad_source(source: &Self::Source) -> bool {
        matches!(
            source.as_ref(),
            ir::NodeAccessPlan::AllScan | ir::NodeAccessPlan::LabelScan { .. }
        )
    }

    fn unique_key(source: &Self::Source) -> Option<shared::UniqueKey> {
        match source.as_ref() {
            ir::NodeAccessPlan::EqualityIndex { index, value, .. }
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
            ir::NodeAccessPlan::Union(sources) => sources
                .iter()
                .all(|source| Self::unique_key(source).is_some())
                .then_some(shared::UniqueKey::Many),
            _ => None,
        }
    }

    fn branch_residual_union(
        branches: Vec<(Self::Source, Option<ir::PredicatePlan>)>,
    ) -> Option<Self::Source> {
        ir::NodeAccessPlan::branch_residual_union(
            branches
                .into_iter()
                .map(|(source, residual)| ir::NodeResidualBranch::new(source, residual))
                .collect(),
        )
        .map(ir::NodeAccessSourcePlan::from_unfiltered)
    }

    fn intersect_pair(left: Self::Source, right: Self::Source) -> Self::Source {
        ir::NodeAccessSourcePlan::from_unfiltered(ir::NodeAccessPlan::Intersect(
            ir::AtLeast::<_, 2>::from_pair(left, right),
        ))
    }
}

#[cfg(test)]
mod tests;
