use super::super::super::atoms::{AccessFilterIndexAtom, AccessFilterIndexPlanRejection};
use super::super::contracts::{
    AccessFilterIndexRejection, IndexedSourceCombination, MissingAccessIndex,
    PartialIndexFilterApplication, PartialIndexFilterRejection,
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

fn unique_indexes() -> catalog::IndexCatalogSnapshot {
    let mut indexes = catalog::IndexCatalogSnapshot::default()
        .with_edge_eq(catalog::ScopedPropertyKey::try_new("PAID", "currency").unwrap());
    for (property, index_id) in [("event_id", "paid-event"), ("receipt", "paid-receipt")] {
        indexes.edge_eq.insert(
            catalog::ScopedPropertyKey::try_new("PAID", property).unwrap(),
            catalog::EdgeEqualityIndexMeta::try_new(index_id)
                .unwrap()
                .with_uniqueness(catalog::IndexUniqueness::Unique),
        );
    }
    indexes
}

fn equality(property: &str, value: ir::IndexValue) -> ir::EdgeAccessSourcePlan {
    let indexes = unique_indexes();
    let key = catalog::ScopedPropertyKey::try_new("PAID", property).unwrap();
    source(ir::EdgeAccessPlan::EqualityIndex {
        index: indexes.edge_eq[&key].clone(),
        key,
        value,
    })
}

fn literal(value: helix_ast::value::PropertyValue) -> ir::SecondaryIndexLiteral {
    ir::SecondaryIndexLiteral::new(value).unwrap()
}

#[test]
fn unique_edge_equality_indexes_serve_reads() {
    let label = ir::NonEmptyString::new("PAID").unwrap();
    let indexes = unique_indexes();
    let equality_atom = AccessFilterIndexAtom::Equality {
        property: ir::NonEmptyString::new("event_id").unwrap(),
        domain: super::super::super::atoms::AccessEqualityDomain::One(ir::IndexValue::Param(
            ir::NonEmptyString::new("event_id").unwrap(),
        )),
    };
    assert_eq!(
        shared::index_source_for_atom::<EdgeIndexFamily>(&label, &equality_atom, &indexes),
        Ok(equality(
            "event_id",
            ir::IndexValue::Param(ir::NonEmptyString::new("event_id").unwrap())
        ))
    );
    let path = logical::EdgeAccessPath::new(source(ir::EdgeAccessPlan::LabelScan { label }));
    assert_eq!(
        index_filter(
            &path,
            &helix_ast::expr::Predicate::eq("event_id", "evt-1"),
            &analysis::FeasibleLabelScope::Unscoped,
            &indexes,
            &context::PlannerLimits::default(),
        ),
        AccessFilterIndexApplication::Rewritten(logical::EdgeAccessPath::new(equality(
            "event_id",
            ir::IndexValue::Literal(literal("evt-1".into()))
        )))
    );
}

#[test]
fn unique_keys_are_non_null_unique_edge_lookups_and_unions_of_them() {
    use helix_ast::value::PropertyValue;
    use shared::AccessFilterIndexFamily;

    let param = || ir::NonEmptyString::new("event_id").unwrap();
    let union = |left, right| {
        source(ir::EdgeAccessPlan::Union(ir::AtLeast::<_, 2>::from_pair(
            left, right,
        )))
    };
    for (source, key) in [
        (
            equality("event_id", ir::IndexValue::Literal(literal("a".into()))),
            Some(shared::UniqueKey::One),
        ),
        (
            equality("event_id", ir::IndexValue::Param(param())),
            Some(shared::UniqueKey::One),
        ),
        (
            equality(
                "event_id",
                ir::IndexValue::Literal(literal(PropertyValue::Null)),
            ),
            None,
        ),
        (
            equality(
                "event_id",
                ir::IndexValue::LiteralSet(ir::AtLeast::<_, 2>::from_pair(
                    literal("a".into()),
                    literal("b".into()),
                )),
            ),
            Some(shared::UniqueKey::Many),
        ),
        (
            equality(
                "event_id",
                ir::IndexValue::LiteralSet(ir::AtLeast::<_, 2>::from_pair(
                    literal("a".into()),
                    literal(PropertyValue::Null),
                )),
            ),
            None,
        ),
        (
            equality(
                "event_id",
                ir::IndexValue::ParamSet(ir::RuntimeEqualitySet::new(
                    param(),
                    std::num::NonZeroUsize::MIN,
                )),
            ),
            Some(shared::UniqueKey::Many),
        ),
        // A non-unique edge index is never a key.
        (
            equality("currency", ir::IndexValue::Literal(literal("usd".into()))),
            None,
        ),
        (
            union(
                equality("event_id", ir::IndexValue::Literal(literal("a".into()))),
                equality("receipt", ir::IndexValue::Param(param())),
            ),
            Some(shared::UniqueKey::Many),
        ),
        (
            union(
                equality("event_id", ir::IndexValue::Literal(literal("a".into()))),
                equality("currency", ir::IndexValue::Literal(literal("usd".into()))),
            ),
            None,
        ),
        (
            source(ir::EdgeAccessPlan::PointIds {
                ids: ir::ElementIds::new(ir::AtLeast::<_, 1>::from_one(7)).unwrap(),
            }),
            None,
        ),
    ] {
        assert_eq!(EdgeIndexFamily::unique_key(&source), key, "{source:?}");
    }
}

#[test]
fn unique_edge_key_filter_drives_conjunctions_over_broad_sources() {
    use helix_ast::expr::Predicate;

    let paid = logical::EdgeAccessPath::new(source(ir::EdgeAccessPlan::LabelScan {
        label: ir::NonEmptyString::new("PAID").unwrap(),
    }));
    let keyed = |path: &logical::EdgeAccessPath, predicate: Predicate| {
        shared::unique_key_filter::<EdgeIndexFamily>(
            path,
            &predicate,
            &analysis::FeasibleLabelScope::Unscoped,
            &unique_indexes(),
            &context::PlannerLimits::default(),
        )
    };
    let event = || equality("event_id", ir::IndexValue::Literal(literal("a".into())));

    assert_eq!(
        keyed(
            &paid,
            Predicate::and(vec![
                Predicate::eq("currency", "usd"),
                Predicate::and(vec![
                    Predicate::eq("$label", "PAID"),
                    Predicate::eq("event_id", "a"),
                ]),
                Predicate::eq("receipt", "r"),
            ]),
        ),
        PartialIndexFilterApplication::Rewritten {
            source: event(),
            residual: shared::conjunction_plan(vec![
                Predicate::eq("currency", "usd"),
                Predicate::eq("receipt", "r"),
            ]),
        }
    );
    let listed = keyed(
        &paid,
        Predicate::and(vec![
            Predicate::is_in(
                "event_id",
                helix_ast::value::PropertyValue::StringArray(vec!["a".to_owned(), "b".to_owned()]),
            ),
            Predicate::eq("currency", "usd"),
        ]),
    );
    assert!(
        matches!(
            &listed,
            PartialIndexFilterApplication::Rewritten { source, residual }
                if <EdgeIndexFamily as shared::AccessFilterIndexFamily>::unique_key(source)
                        == Some(shared::UniqueKey::Many)
                    && residual == &shared::conjunction_plan(vec![Predicate::eq("currency", "usd")])
        ),
        "{listed:?}"
    );
    assert_eq!(
        keyed(&paid, Predicate::eq("event_id", "a")),
        PartialIndexFilterApplication::Rewritten {
            source: event(),
            residual: None,
        }
    );

    for (path, predicate, rejection) in [
        (
            paid.clone(),
            Predicate::or(vec![
                Predicate::eq("event_id", "a"),
                Predicate::eq("currency", "usd"),
            ]),
            PartialIndexFilterRejection::NoUniqueKey,
        ),
        (
            paid.clone(),
            Predicate::and(vec![
                Predicate::eq("event_id", helix_ast::value::PropertyValue::Null),
                Predicate::eq("currency", "usd"),
            ]),
            PartialIndexFilterRejection::NoUniqueKey,
        ),
        (
            logical::EdgeAccessPath::new(event()),
            Predicate::and(vec![
                Predicate::eq("receipt", "r"),
                Predicate::eq("currency", "usd"),
            ]),
            PartialIndexFilterRejection::NoUniqueKey,
        ),
        (
            logical::EdgeAccessPath::new(source(ir::EdgeAccessPlan::AllScan)),
            Predicate::eq("event_id", "a"),
            PartialIndexFilterRejection::NoLabel,
        ),
    ] {
        assert_eq!(
            keyed(&path, predicate.clone()),
            PartialIndexFilterApplication::NotApplicable(rejection),
            "{predicate:?}"
        );
    }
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
        AccessFilterIndexApplication::NotApplicable(AccessFilterIndexRejection::SourceUnchanged)
    );
}
