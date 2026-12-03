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
        super::super::super::sources::edge_source_common_label(source)
    }

    fn path_from_source(source: Self::Source) -> Self::Path {
        logical::EdgeAccessPath::new(source)
    }

    /// Only non-unique edge equality indexes serve reads.
    ///
    /// Edge read plans (`ExecEdgeNonUniqueEqualityIndex`, bitmap point and
    /// batch reads) assume the non-unique bitmap lane, and the executor
    /// rejects a unique edge index behind them as catalog corruption. Until
    /// edge plans gain unique variants, a filter on a unique edge index plans
    /// as a label scan, which is exact. The index still enforces uniqueness on
    /// every write and stays in the catalog for DROP and missing-index checks.
    fn equality_index(
        indexes: &catalog::IndexCatalogSnapshot,
        label: &str,
        property: &str,
    ) -> Option<Self::EqualityIndex> {
        indexes
            .edge_eq
            .get(&(label, property) as &dyn catalog::ScopedPropertyKeyView)
            .filter(|index| index.uniqueness == catalog::IndexUniqueness::NonUnique)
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

    /// Edge equality indexes are never unique.
    fn unique_key(_source: &Self::Source) -> Option<shared::UniqueKey> {
        None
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
mod tests {
    use super::super::super::atoms::{AccessFilterIndexAtom, AccessFilterIndexPlanRejection};
    use super::super::contracts::{
        AccessFilterIndexRejection, IndexedSourceCombination, MissingAccessIndex,
    };
    use super::*;

    fn source(plan: ir::EdgeAccessPlan) -> ir::EdgeAccessSourcePlan {
        ir::EdgeAccessSourcePlan::from_unfiltered(plan)
    }

    #[test]
    fn combine_replaces_broad_sources_and_intersects_narrow_sources() {
        let indexed = source(ir::EdgeAccessPlan::LabelScan {
            label: ir::NonEmptyString::new("LIKES").unwrap(),
        });
        assert_eq!(
            shared::combine_indexed_filter_source::<EdgeIndexFamily>(
                &source(ir::EdgeAccessPlan::AllScan),
                indexed.clone()
            ),
            IndexedSourceCombination::Rewritten(indexed.clone())
        );

        let base = source(ir::EdgeAccessPlan::PointIds {
            ids: ir::ElementIds::new(ir::AtLeast::<_, 1>::from_one(7)).unwrap(),
        });
        assert!(matches!(
            shared::combine_indexed_filter_source::<EdgeIndexFamily>(&base, indexed),
            IndexedSourceCombination::Rewritten(source)
                if matches!(source.as_ref(), ir::EdgeAccessPlan::Intersect(children) if children.len() == 2)
        ));
    }

    #[test]
    fn combine_reports_unchanged_sources() {
        let indexed = source(ir::EdgeAccessPlan::LabelScan {
            label: ir::NonEmptyString::new("LIKES").unwrap(),
        });

        assert_eq!(
            shared::combine_indexed_filter_source::<EdgeIndexFamily>(&indexed, indexed.clone()),
            IndexedSourceCombination::Unchanged
        );
    }

    #[test]
    fn catalog_lookup_reports_missing_equality_and_range_indexes() {
        let label = ir::NonEmptyString::new("LIKES").unwrap();
        let indexes = catalog::IndexCatalogSnapshot::default();
        let equality = AccessFilterIndexAtom::Equality {
            property: ir::NonEmptyString::new("weight").unwrap(),
            domain: super::super::super::atoms::AccessEqualityDomain::One(ir::IndexValue::Param(
                ir::NonEmptyString::new("weight").unwrap(),
            )),
        };
        let range = AccessFilterIndexAtom::Range {
            property: ir::NonEmptyString::new("weight").unwrap(),
            range: ir::IndexRange::All,
        };

        assert_eq!(
            shared::index_source_for_atom::<EdgeIndexFamily>(&label, &equality, &indexes),
            Err(MissingAccessIndex::Equality)
        );
        assert_eq!(
            shared::index_source_for_atom::<EdgeIndexFamily>(&label, &range, &indexes),
            Err(MissingAccessIndex::Range)
        );
    }

    #[test]
    fn unique_edge_equality_indexes_do_not_serve_reads_yet() {
        let label = ir::NonEmptyString::new("PAID").unwrap();
        let key = catalog::ScopedPropertyKey::try_new("PAID", "eventId").unwrap();
        let mut indexes = catalog::IndexCatalogSnapshot::default().with_edge_eq(key.clone());
        let equality = AccessFilterIndexAtom::Equality {
            property: ir::NonEmptyString::new("eventId").unwrap(),
            domain: super::super::super::atoms::AccessEqualityDomain::One(ir::IndexValue::Param(
                ir::NonEmptyString::new("eventId").unwrap(),
            )),
        };
        assert!(
            shared::index_source_for_atom::<EdgeIndexFamily>(&label, &equality, &indexes).is_ok()
        );

        let unique = indexes.edge_eq[&key]
            .clone()
            .with_uniqueness(catalog::IndexUniqueness::Unique);
        indexes.edge_eq.insert(key, unique);
        assert_eq!(
            shared::index_source_for_atom::<EdgeIndexFamily>(&label, &equality, &indexes),
            Err(MissingAccessIndex::Equality)
        );
        let path = logical::EdgeAccessPath::new(source(ir::EdgeAccessPlan::LabelScan { label }));
        assert_eq!(
            index_filter(
                &path,
                &helix_ast::expr::Predicate::eq("eventId", "evt-1"),
                &analysis::FeasibleLabelScope::Unscoped,
                &indexes,
                &context::PlannerLimits::default(),
            ),
            AccessFilterIndexApplication::NotApplicable(AccessFilterIndexRejection::MissingIndex(
                MissingAccessIndex::Equality
            ))
        );
    }

    #[test]
    fn index_filter_reports_no_label_predicate_and_source_noop_rejections() {
        let no_label_path = logical::EdgeAccessPath::new(source(ir::EdgeAccessPlan::AllScan));
        assert_eq!(
            index_filter(
                &no_label_path,
                &helix_ast::expr::Predicate::eq("weight", 42),
                &analysis::FeasibleLabelScope::Unscoped,
                &catalog::IndexCatalogSnapshot::default(),
                &context::PlannerLimits::default(),
            ),
            AccessFilterIndexApplication::NotApplicable(AccessFilterIndexRejection::NoLabel)
        );

        let label_path = logical::EdgeAccessPath::new(source(ir::EdgeAccessPlan::LabelScan {
            label: ir::NonEmptyString::new("LIKES").unwrap(),
        }));
        assert_eq!(
            index_filter(
                &label_path,
                &helix_ast::expr::Predicate::contains("notes", "rust"),
                &analysis::FeasibleLabelScope::Unscoped,
                &catalog::IndexCatalogSnapshot::default(),
                &context::PlannerLimits::default(),
            ),
            AccessFilterIndexApplication::NotApplicable(AccessFilterIndexRejection::Predicate(
                AccessFilterIndexPlanRejection::NotIndexCandidate
            ))
        );

        let key = catalog::ScopedPropertyKey::try_new("LIKES", "weight").unwrap();
        let indexes = catalog::IndexCatalogSnapshot::default().with_edge_eq(key.clone());
        let indexed = source(ir::EdgeAccessPlan::EqualityIndex {
            index: indexes.edge_eq[&key].clone(),
            key,
            value: ir::IndexValue::Literal(
                ir::SecondaryIndexLiteral::new(helix_ast::value::PropertyValue::from(42)).unwrap(),
            ),
        });
        let indexed_path = logical::EdgeAccessPath::new(indexed);
        assert_eq!(
            index_filter(
                &indexed_path,
                &helix_ast::expr::Predicate::eq("weight", 42),
                &analysis::FeasibleLabelScope::Unscoped,
                &indexes,
                &context::PlannerLimits::default(),
            ),
            AccessFilterIndexApplication::NotApplicable(
                AccessFilterIndexRejection::SourceUnchanged
            )
        );
    }
}
