use helix_ast::expr::Predicate;
use helix_ast::value::PropertyValue;

use super::*;

fn plan(predicate: Predicate) -> ir::PredicatePlan {
    ir::PredicatePlan::new(predicate).unwrap()
}

fn indexes() -> catalog::IndexCatalogSnapshot {
    catalog::IndexCatalogSnapshot::default()
        .with_node_eq(catalog::ScopedPropertyKey::try_new("Item", "kind").unwrap())
        .with_node_eq(catalog::ScopedPropertyKey::try_new("Item", "status").unwrap())
        .with_node_range(
            catalog::ScopedPropertyDirectionKey::try_new(
                "Item",
                "rank",
                helix_ast::index::RangeIndexDirection::Asc,
            )
            .unwrap(),
        )
}

fn rewrite(predicate: Predicate) -> Option<ir::NodeIndexMembershipPlan> {
    index_membership_filter(
        &plan(predicate),
        &indexes(),
        &context::PlannerLimits::default(),
    )
}

fn outside_label(plan: &ir::NodeIndexMembershipPlan) -> ir::NodeMembershipOutsideLabel {
    let ir::NodeMembershipSet::Index {
        label,
        outside_label,
        ..
    } = plan.set()
    else {
        panic!("expected an index set: {:?}", plan.set());
    };
    assert_eq!(label.as_ref(), "Item");
    *outside_label
}

fn labels(plan: &ir::NodeIndexMembershipPlan) -> Vec<&str> {
    let ir::NodeMembershipSet::Labels(labels) = plan.set() else {
        panic!("expected a label set: {:?}", plan.set());
    };
    labels.iter().map(AsRef::as_ref).collect()
}

#[test]
fn full_membership_covers_equality_in_and_label_scoped_predicates() {
    for (predicate, outside) in [
        (
            Predicate::eq("kind", "B"),
            ir::NodeMembershipOutsideLabel::Evaluate,
        ),
        (
            Predicate::is_in(
                "kind",
                PropertyValue::StringArray(vec!["A".into(), "B".into()]),
            ),
            ir::NodeMembershipOutsideLabel::Evaluate,
        ),
        (
            Predicate::and(vec![
                Predicate::eq("$label", "Item"),
                Predicate::eq("kind", "B"),
            ]),
            ir::NodeMembershipOutsideLabel::Reject,
        ),
        (
            Predicate::and(vec![
                Predicate::eq("kind", "B"),
                Predicate::eq("status", "live"),
            ]),
            ir::NodeMembershipOutsideLabel::Evaluate,
        ),
    ] {
        let membership = rewrite(predicate.clone()).unwrap();
        assert_eq!(membership.residual(), None, "{predicate:?}");
        assert_eq!(membership.predicate().as_ref(), &predicate);
        assert_eq!(outside_label(&membership), outside);
    }
}

#[test]
fn partial_membership_fuses_unindexed_null_and_range_conjuncts_as_its_residual() {
    let whole = Predicate::and(vec![
        Predicate::eq("$label", "Item"),
        Predicate::eq("kind", "B"),
        Predicate::contains("name", "x"),
        Predicate::eq("status", PropertyValue::Null),
    ]);
    let scoped = rewrite(whole.clone()).unwrap();
    assert_eq!(scoped.predicate().as_ref(), &whole);
    assert_eq!(
        outside_label(&scoped),
        ir::NodeMembershipOutsideLabel::Reject
    );
    assert_eq!(
        scoped.residual().unwrap().as_ref(),
        &Predicate::and(vec![
            Predicate::contains("name", "x"),
            Predicate::eq("status", PropertyValue::Null),
        ])
    );

    // A range conjunct would verify the whole label range, so set matches
    // evaluate it instead.
    for (whole, residual) in [
        (
            Predicate::and(vec![
                Predicate::eq("kind", "B"),
                Predicate::contains("name", "x"),
            ]),
            Predicate::contains("name", "x"),
        ),
        (
            Predicate::and(vec![Predicate::eq("kind", "B"), Predicate::gte("rank", 3)]),
            Predicate::gte("rank", 3),
        ),
    ] {
        let membership = rewrite(whole.clone()).unwrap();
        assert_eq!(membership.predicate().as_ref(), &whole);
        assert_eq!(membership.residual().unwrap().as_ref(), &residual);
        assert_eq!(
            outside_label(&membership),
            ir::NodeMembershipOutsideLabel::Evaluate
        );
    }
}

#[test]
fn nested_residual_conjunctions_still_fuse_into_index_membership() {
    let kind = Predicate::eq("kind", "B");
    let pair = Predicate::and(vec![
        Predicate::contains("title", "x"),
        Predicate::contains("name", "y"),
    ]);
    let impossible = Predicate::and(vec![
        Predicate::eq("$label", "Item"),
        Predicate::eq("$label", "Group"),
    ]);
    for nested in [
        Predicate::and(vec![kind.clone(), pair.clone()]),
        Predicate::and(vec![
            kind.clone(),
            Predicate::or(vec![pair.clone(), impossible]),
        ]),
    ] {
        let membership = rewrite(nested.clone()).unwrap();
        assert_eq!(
            outside_label(&membership),
            ir::NodeMembershipOutsideLabel::Evaluate,
            "{nested:?}"
        );
        assert_eq!(membership.residual().unwrap().as_ref(), &pair);
    }
}

#[test]
fn membership_declines_null_range_unindexed_and_impossible_predicates() {
    for predicate in [
        Predicate::eq("kind", PropertyValue::Null),
        Predicate::gte("rank", 3),
        Predicate::gte_param("rank", "min"),
        Predicate::or(vec![Predicate::eq("kind", "B"), Predicate::gte("rank", 3)]),
        Predicate::and(vec![
            Predicate::eq("kind", PropertyValue::Null),
            Predicate::contains("name", "x"),
        ]),
        Predicate::contains("name", "x"),
        Predicate::eq("color", "red"),
        // Two required labels are statically impossible.
        Predicate::and(vec![
            Predicate::eq("$label", "Item"),
            Predicate::eq("$label", "Group"),
        ]),
    ] {
        assert_eq!(rewrite(predicate.clone()), None, "{predicate:?}");
    }
}

#[test]
fn label_domains_decide_label_only_and_unindexed_label_scoped_predicates() {
    let group = Predicate::eq("$label", "Group");
    let label_only = rewrite(group.clone()).unwrap();
    assert_eq!(labels(&label_only), ["Group"]);
    assert_eq!(label_only.residual(), None);

    // A label with no index answering the predicate reads its bitmap and
    // evaluates the rest for its nodes only.
    let kind = Predicate::eq("kind", "B");
    let unindexed = rewrite(Predicate::and(vec![group.clone(), kind.clone()])).unwrap();
    assert_eq!(labels(&unindexed), ["Group"]);
    assert_eq!(unindexed.residual().unwrap().as_ref(), &kind);

    // The indexed label's range and null conjuncts stay in the residual.
    let item = Predicate::eq("$label", "Item");
    for residual in [
        Predicate::gte("rank", 3),
        Predicate::eq("kind", PropertyValue::Null),
    ] {
        let scoped = rewrite(Predicate::and(vec![item.clone(), residual.clone()])).unwrap();
        assert_eq!(labels(&scoped), ["Item"]);
        assert_eq!(scoped.residual().unwrap().as_ref(), &residual);
    }

    let domain = Predicate::is_in(
        "$label",
        PropertyValue::StringArray(vec!["Item".into(), "Group".into()]),
    );
    assert_eq!(labels(&rewrite(domain.clone()).unwrap()), ["Item", "Group"]);
    let limited = |limit| {
        index_membership_filter(
            &plan(domain.clone()),
            &indexes(),
            &context::PlannerLimits {
                max_index_union_branches: context::IndexUnionBranchLimit::from_usize(limit),
            },
        )
    };
    assert!(limited(2).is_some());
    assert_eq!(limited(1), None);
    assert_eq!(limited(0), None);
}

#[test]
fn membership_never_indexes_virtual_properties() {
    // No secondary index answers `$id`, `$score`, or `$distance`, so an
    // unscoped virtual predicate keeps its per-row filter, and a scoped one
    // only reads its label bitmap.
    for property in ["$id", "$score", "$distance"] {
        let predicate = Predicate::eq(property, 1);
        assert_eq!(rewrite(predicate.clone()), None, "{predicate:?}");
        let scoped = rewrite(Predicate::and(vec![
            Predicate::eq("$label", "Item"),
            predicate.clone(),
        ]))
        .unwrap();
        assert_eq!(labels(&scoped), ["Item"]);
        assert_eq!(scoped.residual().unwrap().as_ref(), &predicate);
    }
}

#[test]
fn membership_keeps_runtime_parameters_for_runtime_classification() {
    let equality = rewrite(Predicate::eq_param("kind", "kind")).unwrap();
    assert!(matches!(
        equality.set(),
        ir::NodeMembershipSet::Index { set, .. } if matches!(
            set.as_ref(),
            ir::NodeAccessPlan::EqualityIndex {
                value: ir::IndexValue::Param(_),
                ..
            }
        )
    ));
    let set = rewrite(Predicate::is_in_param("kind", "kinds")).unwrap();
    assert!(matches!(
        set.set(),
        ir::NodeMembershipSet::Index { set, .. } if matches!(
            set.as_ref(),
            ir::NodeAccessPlan::EqualityIndex {
                value: ir::IndexValue::ParamSet(_),
                ..
            }
        )
    ));
}

#[test]
fn unscoped_membership_needs_exactly_one_answering_label() {
    let rewrite = |predicate: Predicate, indexes: &catalog::IndexCatalogSnapshot| {
        index_membership_filter(
            &plan(predicate),
            indexes,
            &context::PlannerLimits::default(),
        )
        .map(|membership| {
            let ir::NodeMembershipSet::Index { label, .. } = membership.set() else {
                panic!("expected an index set");
            };
            label.as_ref().to_owned()
        })
    };
    let key = |label, property| catalog::ScopedPropertyKey::try_new(label, property).unwrap();
    let one = catalog::IndexCatalogSnapshot::default()
        .with_node_eq(key("Alpha", "other"))
        .with_node_eq(key("Beta", "kind"));
    let two = one.clone().with_node_eq(key("Zeta", "kind"));

    // Alpha has an index, but only Beta's answers the predicate.
    assert_eq!(
        rewrite(Predicate::eq("kind", "B"), &one).as_deref(),
        Some("Beta")
    );
    // Beta and Zeta both answer, and the stream may reach either or
    // neither. No label conjunct offers a label domain instead, so the
    // filter stays per row.
    assert_eq!(rewrite(Predicate::eq("kind", "B"), &two), None);
    assert_eq!(
        rewrite(
            Predicate::and(vec![
                Predicate::eq("kind", "B"),
                Predicate::eq("other", "x")
            ]),
            &one,
        ),
        None
    );
    // A label-scoped predicate names its label, whatever else is indexed.
    assert_eq!(
        rewrite(
            Predicate::and(vec![
                Predicate::eq("$label", "Zeta"),
                Predicate::eq("kind", "B")
            ]),
            &two,
        )
        .as_deref(),
        Some("Zeta")
    );
    assert_eq!(
        rewrite(
            Predicate::eq("kind", "B"),
            &catalog::IndexCatalogSnapshot::default()
        ),
        None
    );
}
