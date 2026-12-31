//! Edge source access physical-contract adapter.

use crate::{catalog, context, cost, exec, ir, properties};

use super::super::contract::AccessPhysicalContract;
use super::shared;

pub(in crate::rules) fn edge_access_contract(
    plan: &ir::EdgeAccessPlan,
    storage: &cost::StorageCostProfile,
    stats: &context::StatsSnapshot,
) -> AccessPhysicalContract {
    let mut contract = shared::access_contract::<EdgeAccessFamily>(plan, storage, stats);
    contract.delivered.ordering = exec::edge_range_ordering(plan);
    let exact = match plan {
        ir::EdgeAccessPlan::Union(_) | ir::EdgeAccessPlan::Intersect(_) => {
            exec::edge_secondary_set(plan).map(|set| exec::ExecEdgeAccessPlan::SecondarySet { set })
        }
        ir::EdgeAccessPlan::Empty
        | ir::EdgeAccessPlan::PointIds { .. }
        | ir::EdgeAccessPlan::FromParam { .. }
        | ir::EdgeAccessPlan::FromVar { .. }
        | ir::EdgeAccessPlan::AllScan
        | ir::EdgeAccessPlan::LabelScan { .. }
        | ir::EdgeAccessPlan::EqualityIndex { .. }
        | ir::EdgeAccessPlan::RangeIndex { .. }
        | ir::EdgeAccessPlan::OrderedRange { .. }
        | ir::EdgeAccessPlan::VectorSearch { .. }
        | ir::EdgeAccessPlan::TextSearch { .. }
        | ir::EdgeAccessPlan::HybridSearch { .. }
        | ir::EdgeAccessPlan::ScanThenFilter { .. }
        | ir::EdgeAccessPlan::SubstringFilter(_)
        | ir::EdgeAccessPlan::BranchResidualUnion(_) => None,
    };
    match exact {
        Some(exact) => {
            contract.with_access(crate::physical::PhysicalAccess::EdgeExact(Box::new(exact)))
        }
        None => contract,
    }
}

struct EdgeAccessFamily;

impl shared::AccessSourceFamily for EdgeAccessFamily {
    type Plan = ir::EdgeAccessPlan;

    fn element() -> properties::ElementKind {
        properties::ElementKind::Edge
    }

    fn point_keyspace() -> exec::ElementKeyspace {
        exec::ElementKeyspace::EdgeEndpoints
    }

    fn all_scan_keyspace() -> exec::ElementKeyspace {
        exec::ElementKeyspace::EdgeEndpoints
    }

    fn source_parts(plan: &Self::Plan) -> shared::AccessSourceParts<'_, Self::Plan> {
        match plan {
            ir::EdgeAccessPlan::Empty => shared::AccessSourceParts::Empty,
            ir::EdgeAccessPlan::PointIds { ids } => shared::AccessSourceParts::PointIds(ids),
            ir::EdgeAccessPlan::FromParam { .. } | ir::EdgeAccessPlan::FromVar { .. } => {
                shared::AccessSourceParts::RuntimeInput
            }
            ir::EdgeAccessPlan::AllScan => shared::AccessSourceParts::AllScan,
            ir::EdgeAccessPlan::LabelScan { label } => {
                shared::AccessSourceParts::LabelScan { label }
            }
            ir::EdgeAccessPlan::EqualityIndex { index, key, value } => {
                shared::AccessSourceParts::EqualityIndex {
                    access: crate::physical::PhysicalAccess::EdgeExact(Box::new(
                        exec::ExecEdgeAccessPlan::exact_equality(
                            index.clone(),
                            key.clone(),
                            value.clone(),
                        ),
                    )),
                    index_id: &index.index_id,
                    key,
                    kind: match index.uniqueness {
                        catalog::IndexUniqueness::Unique => shared::EqualityIndexKind::Unique,
                        catalog::IndexUniqueness::NonUnique => shared::EqualityIndexKind::NonUnique,
                    },
                    semantics: value.semantics(),
                    indexed_values: match value {
                        ir::IndexValue::LiteralSet(values) => values
                            .iter()
                            .filter(|value| {
                                value.semantics() == ir::LiteralEqualityIndexValueSemantics::Indexed
                            })
                            .count(),
                        ir::IndexValue::Literal(_)
                        | ir::IndexValue::Param(_)
                        | ir::IndexValue::ParamSet(_) => 1,
                    },
                }
            }
            ir::EdgeAccessPlan::RangeIndex { key, iteration, .. } => {
                shared::AccessSourceParts::RangeIndex {
                    key,
                    iteration: *iteration,
                }
            }
            ir::EdgeAccessPlan::OrderedRange {
                key,
                iteration,
                scope,
                ..
            } => shared::AccessSourceParts::OrderedRange {
                key,
                iteration: *iteration,
                scope: scope.as_ref(),
            },
            ir::EdgeAccessPlan::VectorSearch { k, .. } => {
                shared::AccessSourceParts::VectorSearch { k }
            }
            ir::EdgeAccessPlan::TextSearch { k, .. } => shared::AccessSourceParts::TextSearch { k },
            ir::EdgeAccessPlan::HybridSearch { plan } => {
                shared::AccessSourceParts::HybridSearch { plan }
            }
            ir::EdgeAccessPlan::Intersect(plans) => shared::AccessSourceParts::Intersect(
                plans.iter().map(|plan| plan.as_ref()).collect(),
            ),
            ir::EdgeAccessPlan::Union(plans) => {
                shared::AccessSourceParts::Union(plans.iter().map(|plan| plan.as_ref()).collect())
            }
            ir::EdgeAccessPlan::ScanThenFilter { source, residual } => {
                shared::AccessSourceParts::ScanThenFilter {
                    source: source.as_ref(),
                    residual,
                }
            }
            ir::EdgeAccessPlan::SubstringFilter(filter) => {
                shared::AccessSourceParts::SubstringFilter {
                    scope: filter.scope().as_ref(),
                    residual: filter.residual(),
                }
            }
            ir::EdgeAccessPlan::BranchResidualUnion(branches) => {
                shared::AccessSourceParts::BranchResidualUnion(
                    branches
                        .as_ref()
                        .iter()
                        .map(|branch| (branch.source().as_ref(), branch.residual()))
                        .collect(),
                )
            }
        }
    }

    fn label_cardinality(
        stats: &context::StatsSnapshot,
        label: &ir::NonEmptyString,
    ) -> Option<u64> {
        stats.edge_label_cardinality.get(label).copied()
    }

    fn equality_cardinality(
        stats: &context::StatsSnapshot,
        key: &catalog::ScopedPropertyKey,
    ) -> Option<u64> {
        stats.edge_eq_cardinality.get(key).copied()
    }

    fn range_cardinality(
        stats: &context::StatsSnapshot,
        key: &catalog::ScopedPropertyDirectionKey,
    ) -> Option<u64> {
        stats.edge_range_cardinality.get(key).copied()
    }
}
