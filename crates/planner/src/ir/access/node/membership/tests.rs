use super::*;
use crate::catalog;

fn equality(label: &str, property: &str, value: ir::IndexValue) -> NodeAccessSourcePlan {
    NodeAccessSourcePlan::new(NodeAccessPlan::EqualityIndex {
        index: catalog::NodeEqualityIndexMeta::try_new(format!("{label}_{property}")).unwrap(),
        key: catalog::ScopedPropertyKey::try_new(label, property).unwrap(),
        value,
    })
    .unwrap()
}

fn literal(value: impl Into<PropertyValue>) -> ir::IndexValue {
    ir::IndexValue::Literal(ir::SecondaryIndexLiteral::new(value.into()).unwrap())
}

fn range(label: &str, property: &str) -> NodeAccessSourcePlan {
    NodeAccessSourcePlan::new(NodeAccessPlan::RangeIndex {
        index: catalog::NodeRangeIndexMeta::try_new(format!("{label}_{property}_range")).unwrap(),
        key: catalog::ScopedPropertyDirectionKey::try_new(
            label,
            property,
            helix_ast::index::RangeIndexDirection::Asc,
        )
        .unwrap(),
        range: ir::IndexRange::All,
        iteration: ir::RangeScanIteration::Forward,
    })
    .unwrap()
}

fn predicate(predicate: Predicate) -> ir::PredicatePlan {
    ir::PredicatePlan::new(predicate).unwrap()
}

fn outside_label_of(plan: &NodeIndexMembershipPlan) -> NodeMembershipOutsideLabel {
    let NodeMembershipSet::Index { outside_label, .. } = plan.set() else {
        panic!("expected an index set, got {:?}", plan.set());
    };
    *outside_label
}

fn labels_of(plan: &NodeIndexMembershipPlan) -> Vec<&str> {
    let NodeMembershipSet::Labels(labels) = plan.set() else {
        panic!("expected a label set, got {:?}", plan.set());
    };
    labels.iter().map(AsRef::as_ref).collect()
}

#[test]
fn membership_accepts_nested_secondary_sets_with_one_label() {
    let set = NodeAccessSourcePlan::new(NodeAccessPlan::Intersect(ir::AtLeast::<_, 2>::from_pair(
        NodeAccessSourcePlan::new(NodeAccessPlan::Union(ir::AtLeast::<_, 2>::from_pair(
            equality("Item", "kind", literal("A")),
            equality("Item", "kind", literal("B")),
        )))
        .unwrap(),
        equality("Item", "status", literal("live")),
    )))
    .unwrap();
    let plan = NodeIndexMembershipPlan::new(
        set.clone(),
        predicate(Predicate::and(vec![
            Predicate::is_in(
                "kind",
                PropertyValue::StringArray(vec!["A".into(), "B".into()]),
            ),
            Predicate::eq("status", "live"),
        ])),
        None,
    )
    .unwrap();

    assert_eq!(
        plan.set(),
        &NodeMembershipSet::Index {
            set,
            label: ir::NonEmptyString::new("Item").unwrap(),
            outside_label: NodeMembershipOutsideLabel::Evaluate,
        }
    );
    assert_eq!(plan.residual(), None);
}

#[test]
fn membership_rejects_range_leaves_at_any_depth() {
    let rank = predicate(Predicate::gte("rank", 1));
    let nested = |children: fn(ir::AtLeast<NodeAccessSourcePlan, 2>) -> NodeAccessPlan| {
        NodeAccessSourcePlan::new(children(ir::AtLeast::<_, 2>::from_pair(
            equality("Item", "kind", literal("B")),
            range("Item", "rank"),
        )))
        .unwrap()
    };
    for set in [
        range("Item", "rank"),
        nested(NodeAccessPlan::Intersect),
        nested(NodeAccessPlan::Union),
    ] {
        assert_eq!(
            NodeIndexMembershipPlan::new(set, rank.clone(), None),
            Err(NodeIndexMembershipError::RangeScan)
        );
    }
}

#[test]
fn membership_rejects_non_secondary_mixed_label_and_null_sets() {
    let kind = predicate(Predicate::eq("kind", "B"));
    assert_eq!(
        NodeIndexMembershipPlan::new(
            NodeAccessSourcePlan::new(NodeAccessPlan::LabelScan {
                label: ir::NonEmptyString::new("Item").unwrap(),
            })
            .unwrap(),
            kind.clone(),
            None,
        ),
        Err(NodeIndexMembershipError::NotSecondarySet)
    );
    assert_eq!(
        NodeIndexMembershipPlan::new(
            NodeAccessSourcePlan::new(NodeAccessPlan::Empty).unwrap(),
            kind.clone(),
            None,
        ),
        Err(NodeIndexMembershipError::NoCommonLabel)
    );
    assert_eq!(
        NodeIndexMembershipPlan::new(
            NodeAccessSourcePlan::new(NodeAccessPlan::Union(ir::AtLeast::<_, 2>::from_pair(
                equality("Item", "kind", literal("B")),
                equality("Group", "kind", literal("B")),
            )))
            .unwrap(),
            kind.clone(),
            None,
        ),
        Err(NodeIndexMembershipError::NoCommonLabel)
    );
    assert_eq!(
        NodeIndexMembershipPlan::new(
            NodeAccessSourcePlan::new(NodeAccessPlan::Intersect(ir::AtLeast::<_, 2>::from_pair(
                equality("Item", "kind", literal("B")),
                equality("Item", "deleted_at", literal(PropertyValue::Null)),
            ),))
            .unwrap(),
            kind,
            None,
        ),
        Err(NodeIndexMembershipError::AuthoritativeNull)
    );
}

#[test]
fn membership_accepts_runtime_parameters_for_runtime_classification() {
    let param = ir::NonEmptyString::new("kind").unwrap();
    let plan = NodeIndexMembershipPlan::new(
        equality("Item", "kind", ir::IndexValue::Param(param)),
        predicate(Predicate::eq_param("kind", "kind")),
        None,
    )
    .unwrap();

    assert_eq!(
        outside_label_of(&plan),
        NodeMembershipOutsideLabel::Evaluate
    );
}

#[test]
fn outside_label_policy_follows_direct_label_conjuncts() {
    let set = || equality("Item", "kind", literal("B"));
    for (predicate_value, expected) in [
        (
            Predicate::eq("$label", "Item"),
            Ok(NodeMembershipOutsideLabel::Reject),
        ),
        (
            Predicate::Compare {
                left: Expr::Constant(PropertyValue::from("Item")),
                op: CompareOp::Eq,
                right: Expr::Property("$label".to_owned()),
            },
            Ok(NodeMembershipOutsideLabel::Reject),
        ),
        (
            Predicate::and(vec![
                Predicate::eq("kind", "B"),
                Predicate::eq("$label", "Item"),
            ]),
            Ok(NodeMembershipOutsideLabel::Reject),
        ),
        (
            Predicate::and(vec![
                Predicate::eq("$label", "Item"),
                Predicate::eq("$label", "Group"),
            ]),
            Err(NodeIndexMembershipError::LabelMismatch),
        ),
        (
            Predicate::eq("$label", "Group"),
            Err(NodeIndexMembershipError::LabelMismatch),
        ),
        (
            Predicate::or(vec![
                Predicate::eq("$label", "Item"),
                Predicate::eq("kind", "B"),
            ]),
            Ok(NodeMembershipOutsideLabel::Evaluate),
        ),
        (
            Predicate::eq("$label", 7),
            Ok(NodeMembershipOutsideLabel::Evaluate),
        ),
        (
            Predicate::Compare {
                left: Expr::Property("$label".to_owned()),
                op: CompareOp::Neq,
                right: Expr::Constant(PropertyValue::from("Item")),
            },
            Ok(NodeMembershipOutsideLabel::Evaluate),
        ),
        (
            Predicate::eq("name", "Item"),
            Ok(NodeMembershipOutsideLabel::Evaluate),
        ),
    ] {
        assert_eq!(
            NodeIndexMembershipPlan::new(set(), predicate(predicate_value), None)
                .map(|plan| outside_label_of(&plan)),
            expected
        );
    }
}

#[test]
fn membership_residual_must_be_a_strict_subset_of_the_predicate_conjuncts() {
    let set = || equality("Item", "kind", literal("B"));
    let kind = Predicate::eq("kind", "B");
    let title = Predicate::contains("title", "x");
    let fused = predicate(Predicate::and(vec![kind.clone(), title.clone()]));

    let plan =
        NodeIndexMembershipPlan::new(set(), fused.clone(), Some(predicate(title.clone()))).unwrap();
    assert_eq!(plan.predicate(), &fused);
    assert_eq!(plan.residual(), Some(&predicate(title.clone())));
    assert_eq!(
        outside_label_of(&plan),
        NodeMembershipOutsideLabel::Evaluate
    );

    for (whole, residual) in [
        // Not among the conjuncts.
        (fused.clone(), Predicate::contains("title", "y")),
        // Leaves nothing decided.
        (fused.clone(), fused.predicate().clone()),
        // A lone predicate has nothing left to decide.
        (predicate(kind.clone()), kind.clone()),
        // Each residual conjunct consumes a distinct predicate conjunct.
        (
            fused.clone(),
            Predicate::and(vec![title.clone(), title.clone()]),
        ),
    ] {
        assert_eq!(
            NodeIndexMembershipPlan::new(set(), whole, Some(predicate(residual))),
            Err(NodeIndexMembershipError::ResidualNotConjunct)
        );
    }

    // A label conjunct left to the residual still proves rejection.
    let label = Predicate::eq("$label", "Item");
    let plan = NodeIndexMembershipPlan::new(
        set(),
        predicate(Predicate::and(vec![label.clone(), kind])),
        Some(predicate(label)),
    )
    .unwrap();
    assert_eq!(outside_label_of(&plan), NodeMembershipOutsideLabel::Reject);
}

#[test]
fn label_membership_derives_labels_from_label_conjuncts() {
    let labels = |whole: Predicate, residual: Option<Predicate>| {
        NodeIndexMembershipPlan::labels(predicate(whole), residual.map(predicate))
    };
    let item = || Predicate::eq("$label", "Item");
    let title = || Predicate::contains("title", "x");

    assert_eq!(labels_of(&labels(item(), None).unwrap()), ["Item"]);
    assert_eq!(
        labels_of(
            &labels(
                Predicate::is_in(
                    "$label",
                    PropertyValue::StringArray(vec![
                        "Item".to_owned(),
                        "Group".to_owned(),
                        "Item".to_owned(),
                    ]),
                ),
                None,
            )
            .unwrap()
        ),
        ["Item", "Group"]
    );
    assert_eq!(
        labels_of(
            &labels(
                Predicate::or(vec![item(), Predicate::eq("$label", "Group")]),
                None
            )
            .unwrap()
        ),
        ["Item", "Group"]
    );
    let fused = labels(Predicate::and(vec![item(), title()]), Some(title())).unwrap();
    assert_eq!(labels_of(&fused), ["Item"]);
    assert_eq!(fused.residual(), Some(&predicate(title())));

    for (whole, residual) in [
        (title(), None),
        (Predicate::and(vec![item(), title()]), None),
        (
            Predicate::is_in("$label", PropertyValue::StringArray(Vec::new())),
            None,
        ),
        (
            Predicate::and(vec![item(), Predicate::eq("$label", "Group")]),
            None,
        ),
    ] {
        assert_eq!(
            labels(whole, residual),
            Err(NodeIndexMembershipError::NotLabelDomain)
        );
    }
    assert_eq!(
        labels(item(), Some(item())),
        Err(NodeIndexMembershipError::ResidualNotConjunct)
    );
}

#[test]
fn membership_serde_revalidates_and_rederives_label_policy() {
    let plan = NodeIndexMembershipPlan::new(
        equality("Item", "kind", literal("B")),
        predicate(Predicate::and(vec![
            Predicate::eq("$label", "Item"),
            Predicate::eq("kind", "B"),
        ])),
        None,
    )
    .unwrap();
    let json = serde_json::to_value(&plan).unwrap();
    let mut keys = json.as_object().unwrap().keys().collect::<Vec<_>>();
    keys.sort();
    assert_eq!(keys, ["predicate", "set"]);
    assert_eq!(
        serde_json::from_value::<NodeIndexMembershipPlan>(json.clone()).unwrap(),
        plan
    );

    let mut null = json;
    null["set"] =
        serde_json::to_value(equality("Item", "kind", literal(PropertyValue::Null))).unwrap();
    assert!(serde_json::from_value::<NodeIndexMembershipPlan>(null).is_err());
    for error in [
        NodeIndexMembershipError::NotSecondarySet,
        NodeIndexMembershipError::NoCommonLabel,
        NodeIndexMembershipError::AuthoritativeNull,
        NodeIndexMembershipError::RangeScan,
        NodeIndexMembershipError::LabelMismatch,
        NodeIndexMembershipError::ResidualNotConjunct,
        NodeIndexMembershipError::NotLabelDomain,
    ] {
        assert!(!error.to_string().is_empty());
    }
}

#[test]
fn membership_serde_round_trips_residuals_and_label_sets() {
    let title = Predicate::contains("title", "x");
    let keys = |plan: &NodeIndexMembershipPlan| {
        let json = serde_json::to_value(plan).unwrap();
        assert_eq!(
            &serde_json::from_value::<NodeIndexMembershipPlan>(json.clone()).unwrap(),
            plan
        );
        let mut keys = json
            .as_object()
            .unwrap()
            .keys()
            .cloned()
            .collect::<Vec<_>>();
        keys.sort();
        keys
    };

    let fused = NodeIndexMembershipPlan::new(
        equality("Item", "kind", literal("B")),
        predicate(Predicate::and(vec![
            Predicate::eq("kind", "B"),
            title.clone(),
        ])),
        Some(predicate(title.clone())),
    )
    .unwrap();
    assert_eq!(keys(&fused), ["predicate", "residual", "set"]);

    let label =
        NodeIndexMembershipPlan::labels(predicate(Predicate::eq("$label", "Item")), None).unwrap();
    assert_eq!(keys(&label), ["predicate"]);

    let label_fused = NodeIndexMembershipPlan::labels(
        predicate(Predicate::and(vec![
            Predicate::eq("$label", "Item"),
            title.clone(),
        ])),
        Some(predicate(title)),
    )
    .unwrap();
    assert_eq!(keys(&label_fused), ["predicate", "residual"]);

    let mut invalid = serde_json::to_value(&fused).unwrap();
    invalid["residual"] =
        serde_json::to_value(predicate(Predicate::contains("title", "y"))).unwrap();
    assert!(serde_json::from_value::<NodeIndexMembershipPlan>(invalid).is_err());
}
