use super::super::sources::{
    edge_source_hard_cardinality_upper_bound, node_source_hard_cardinality_upper_bound,
};
use crate::{ir, logical};

pub(in crate::rules) fn access_distinct_is_noop(distinct: &logical::AccessDistinct) -> bool {
    match distinct.access() {
        logical::AccessPath::Node(path) => node_access_distinct_is_noop(path.source()),
        logical::AccessPath::Edge(path) => edge_access_distinct_is_noop(path.source()),
    }
}

fn node_access_distinct_is_noop(source: &ir::NodeAccessSourcePlan) -> bool {
    node_source_hard_cardinality_upper_bound(source).is_some_and(|upper| upper <= 1)
        || node_source_is_duplicate_free(source.as_ref())
}

/// Whether `source` yields each node at most once even when it may yield many.
///
/// Scans walk a set of IDs: an all-node scan reads each record once and a
/// label scan reads the label's bitmap. An equality lookup, unique or not,
/// resolves its literals, parameter or authoritative null scan to a node ID
/// bitmap. A range index holds at most one entry per node, because it rejects
/// array values, so a range scan meets each node at most once. A hybrid
/// search fuses its arms by ID, so it yields each node once. Access
/// intersections combine ID sets, so one duplicate-free input bounds every
/// node to one row. Parameter and variable sources may repeat IDs and keep
/// their distinct, like any other source whose hard bound exceeds one row.
fn node_source_is_duplicate_free(source: &ir::NodeAccessPlan) -> bool {
    match source {
        ir::NodeAccessPlan::Empty
        | ir::NodeAccessPlan::PointIds { .. }
        | ir::NodeAccessPlan::AllScan
        | ir::NodeAccessPlan::LabelScan { .. }
        | ir::NodeAccessPlan::EqualityIndex { .. }
        | ir::NodeAccessPlan::RangeIndex { .. }
        | ir::NodeAccessPlan::HybridSearch { .. } => true,
        ir::NodeAccessPlan::Intersect(plans) => plans
            .iter()
            .any(|plan| node_source_is_duplicate_free(plan.as_ref())),
        ir::NodeAccessPlan::OrderedRange { scope, .. } => {
            node_source_is_duplicate_free(scope.as_ref())
        }
        ir::NodeAccessPlan::FromParam { .. }
        | ir::NodeAccessPlan::FromVar { .. }
        | ir::NodeAccessPlan::VectorSearch { .. }
        | ir::NodeAccessPlan::TextSearch { .. }
        | ir::NodeAccessPlan::Union(_)
        | ir::NodeAccessPlan::ScanThenFilter { .. }
        | ir::NodeAccessPlan::SubstringFilter(_)
        | ir::NodeAccessPlan::BranchResidualUnion(_) => false,
    }
}

fn edge_access_distinct_is_noop(source: &ir::EdgeAccessSourcePlan) -> bool {
    edge_source_hard_cardinality_upper_bound(source).is_some_and(|upper| upper <= 1)
        || edge_source_is_duplicate_free(source.as_ref())
}

/// The edge counterpart of [`node_source_is_duplicate_free`]: point IDs,
/// scans, equality and range lookups, hybrid searches, and any intersection
/// with one yield each edge at most once.
fn edge_source_is_duplicate_free(source: &ir::EdgeAccessPlan) -> bool {
    match source {
        ir::EdgeAccessPlan::Empty
        | ir::EdgeAccessPlan::PointIds { .. }
        | ir::EdgeAccessPlan::AllScan
        | ir::EdgeAccessPlan::LabelScan { .. }
        | ir::EdgeAccessPlan::EqualityIndex { .. }
        | ir::EdgeAccessPlan::RangeIndex { .. }
        | ir::EdgeAccessPlan::HybridSearch { .. } => true,
        ir::EdgeAccessPlan::Intersect(plans) => plans
            .iter()
            .any(|plan| edge_source_is_duplicate_free(plan.as_ref())),
        ir::EdgeAccessPlan::OrderedRange { scope, .. } => {
            edge_source_is_duplicate_free(scope.as_ref())
        }
        ir::EdgeAccessPlan::FromParam { .. }
        | ir::EdgeAccessPlan::FromVar { .. }
        | ir::EdgeAccessPlan::VectorSearch { .. }
        | ir::EdgeAccessPlan::TextSearch { .. }
        | ir::EdgeAccessPlan::Union(_)
        | ir::EdgeAccessPlan::ScanThenFilter { .. }
        | ir::EdgeAccessPlan::SubstringFilter(_)
        | ir::EdgeAccessPlan::BranchResidualUnion(_) => false,
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::catalog;

    fn edge_distinct(plan: ir::EdgeAccessPlan) -> logical::AccessDistinct {
        logical::AccessDistinct::new(logical::AccessPath::Edge(logical::EdgeAccessPath::new(
            ir::EdgeAccessSourcePlan::from_unfiltered(plan),
        )))
    }

    fn edge_source(plan: ir::EdgeAccessPlan) -> ir::EdgeAccessSourcePlan {
        ir::EdgeAccessSourcePlan::from_unfiltered(plan)
    }

    #[test]
    fn edge_scans_lookups_and_their_intersections_are_duplicate_free() {
        let label = || ir::EdgeAccessPlan::LabelScan {
            label: ir::NonEmptyString::new("LIKES").unwrap(),
        };
        let equality = ir::EdgeAccessPlan::EqualityIndex {
            index: catalog::EdgeEqualityIndexMeta::try_new("likes_weight").unwrap(),
            key: catalog::ScopedPropertyKey::try_new("LIKES", "weight").unwrap(),
            value: ir::IndexValue::Literal(
                ir::SecondaryIndexLiteral::new(helix_ast::value::PropertyValue::from(1)).unwrap(),
            ),
        };
        let range = ir::EdgeAccessPlan::RangeIndex {
            iteration: ir::RangeScanIteration::Reverse,
            index: catalog::EdgeRangeIndexMeta::try_new("likes_created").unwrap(),
            key: catalog::ScopedPropertyDirectionKey::try_new(
                "LIKES",
                "created",
                helix_ast::index::RangeIndexDirection::Asc,
            )
            .unwrap(),
            range: ir::IndexRange::All,
        };
        let param = || ir::EdgeAccessPlan::FromParam {
            param: ir::NonEmptyString::new("edges").unwrap(),
        };

        for plan in [
            ir::EdgeAccessPlan::Empty,
            ir::EdgeAccessPlan::AllScan,
            label(),
            equality,
            range,
            ir::EdgeAccessPlan::Intersect(ir::AtLeast::from_pair(
                edge_source(param()),
                edge_source(label()),
            )),
        ] {
            assert!(
                access_distinct_is_noop(&edge_distinct(plan.clone())),
                "{plan:?}"
            );
        }
        for plan in [
            param(),
            ir::EdgeAccessPlan::FromVar {
                variable: ir::NonEmptyString::new("saved").unwrap(),
            },
            ir::EdgeAccessPlan::Union(ir::AtLeast::from_pair(
                edge_source(label()),
                edge_source(ir::EdgeAccessPlan::AllScan),
            )),
            ir::EdgeAccessPlan::Intersect(ir::AtLeast::from_pair(
                edge_source(param()),
                edge_source(ir::EdgeAccessPlan::FromVar {
                    variable: ir::NonEmptyString::new("saved").unwrap(),
                }),
            )),
        ] {
            assert!(
                !access_distinct_is_noop(&edge_distinct(plan.clone())),
                "{plan:?}"
            );
        }
    }

    /// Fusion keys rows by ID, so a hybrid search source needs no distinct
    /// even when it may return many rows.
    #[test]
    fn hybrid_search_sources_are_duplicate_free() {
        let count =
            |value| ir::SearchLimitPlan::Literal(std::num::NonZeroUsize::new(value).unwrap());
        let plan = || {
            Box::new(ir::HybridSearchPlan::doc_for_tests(
                count(5),
                count(5),
                count(10),
            ))
        };
        let node = logical::AccessDistinct::new(logical::AccessPath::Node(
            logical::NodeAccessPath::new(ir::NodeAccessSourcePlan::from_unfiltered(
                ir::NodeAccessPlan::HybridSearch { plan: plan() },
            )),
        ));
        assert!(access_distinct_is_noop(&node));
        assert!(access_distinct_is_noop(&edge_distinct(
            ir::EdgeAccessPlan::HybridSearch { plan: plan() }
        )));
    }
}
