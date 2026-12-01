use super::*;
use crate::ir::{
    IndexValue, NodeAccessPlan, NodeAccessSourcePlan, RangeScanIteration, SecondaryIndexLiteral,
};
use helix_ast::grep::GrepPattern;

fn key(property: &str) -> catalog::SubstringIndexKey {
    catalog::SubstringIndexKey::property(catalog::ElementKind::Node, "Resource", property).unwrap()
}

fn indexes() -> catalog::IndexCatalogSnapshot {
    catalog::IndexCatalogSnapshot::default()
        .with_substring(key("payload"))
        .with_substring(key("title"))
        .with_node_eq(catalog::ScopedPropertyKey::try_new("Resource", "tenant").unwrap())
        .with_node_range(
            catalog::ScopedPropertyDirectionKey::try_new(
                "Resource",
                "at",
                helix_ast::index::RangeIndexDirection::Asc,
            )
            .unwrap(),
        )
}

fn label_scan(label: &str) -> NodeAccessSourcePlan {
    NodeAccessSourcePlan::new(NodeAccessPlan::LabelScan {
        label: NonEmptyString::new(label).unwrap(),
    })
    .unwrap()
}

fn tenant() -> NodeAccessSourcePlan {
    NodeAccessSourcePlan::new(NodeAccessPlan::EqualityIndex {
        index: indexes().node_eq.values().next().unwrap().clone(),
        key: catalog::ScopedPropertyKey::try_new("Resource", "tenant").unwrap(),
        value: IndexValue::Literal(SecondaryIndexLiteral::new(PropertyValue::from("t0")).unwrap()),
    })
    .unwrap()
}

fn derive(scope: NodeAccessSourcePlan, predicate: Predicate) -> Option<SubstringQueryPlan> {
    SubstringFilterPlan::derive(scope, PredicatePlan::new(predicate).unwrap(), &indexes())
        .map(|filter| filter.query().clone())
}

fn texts(query: &SubstringQueryPlan) -> Vec<(String, GrepPatternKind, bool)> {
    query
        .leaves()
        .map(|leaf| {
            let text = match &leaf.pattern.text {
                SubstringPatternText::Text(text) => text.clone(),
                SubstringPatternText::Param(name) => format!("${name}"),
            };
            (text, leaf.pattern.kind, leaf.pattern.case_insensitive)
        })
        .collect()
}

#[test]
fn every_string_predicate_on_an_indexed_property_is_a_leaf() {
    let literal = |text: &str| (text.to_owned(), GrepPatternKind::Literal, false);
    for (predicate, expected) in [
        (
            Predicate::contains("payload", "timeout"),
            literal("timeout"),
        ),
        (Predicate::starts_with("payload", "conn"), literal("conn")),
        (Predicate::ends_with("payload", "peer"), literal("peer")),
        (
            Predicate::contains_param("payload", "needle"),
            literal("$needle"),
        ),
        (
            Predicate::matches("payload", GrepPattern::regex(r"NCT\d{8}")),
            (r"NCT\d{8}".to_owned(), GrepPatternKind::Regex, false),
        ),
        (
            Predicate::matches("payload", GrepPattern::literal("Hazard").case_insensitive()),
            ("Hazard".to_owned(), GrepPatternKind::Literal, true),
        ),
        (
            Predicate::matches("payload", GrepPattern::regex_param("p").case_insensitive()),
            ("$p".to_owned(), GrepPatternKind::Regex, true),
        ),
    ] {
        let query = derive(label_scan("Resource"), predicate.clone())
            .unwrap_or_else(|| panic!("{predicate:?} is indexable"));
        assert_eq!(texts(&query), vec![expected], "{predicate:?}");
    }
}

#[test]
fn only_conjuncts_and_fully_indexable_disjunctions_become_leaves() {
    let query = derive(
        label_scan("Resource"),
        Predicate::and(vec![
            Predicate::eq("tenant", "t0"),
            Predicate::contains("payload", "timeout"),
            Predicate::and(vec![Predicate::contains("title", "report")]),
            Predicate::or(vec![
                Predicate::contains("payload", "refused"),
                Predicate::matches("title", GrepPattern::regex("ERR-[0-9]+")),
            ]),
            // A branch nothing indexes makes the disjunction unindexable.
            Predicate::or(vec![
                Predicate::contains("payload", "reset"),
                Predicate::eq("status", 500),
            ]),
            Predicate::not(Predicate::contains("payload", "debug")),
        ]),
    )
    .unwrap();
    let SubstringQueryPlan::And(operands) = &query else {
        panic!("a conjunction: {query:?}");
    };
    assert_eq!(operands.len(), 3);
    assert!(
        matches!(&operands.as_ref()[2], SubstringQueryPlan::Or(branches) if branches.len() == 2)
    );
    assert_eq!(
        query
            .leaves()
            .map(|leaf| leaf.key.source.to_string())
            .collect::<Vec<_>>(),
        ["payload", "title", "payload", "title"]
    );
}

#[test]
fn nothing_indexable_derives_no_filter() {
    for predicate in [
        // Fewer than three scalars: no gram.
        Predicate::contains("payload", "ab"),
        Predicate::matches("payload", GrepPattern::regex(r"\w+")),
        // No index on the property, or a row-local value.
        Predicate::contains("body", "timeout"),
        Predicate::contains("$id", "timeout"),
        // A negation narrows nothing.
        Predicate::not(Predicate::contains("payload", "timeout")),
        // A needle that is not text.
        Predicate::Contains {
            value: helix_ast::expr::Expr::prop("payload"),
            substring: helix_ast::expr::Expr::val(7),
        },
        Predicate::eq("tenant", "t0"),
    ] {
        assert!(
            derive(label_scan("Resource"), predicate.clone()).is_none(),
            "{predicate:?}"
        );
    }
}

#[test]
fn only_label_scans_and_unordered_index_sets_of_the_label_are_scopes() {
    let predicate = || Predicate::contains("payload", "timeout");
    assert!(derive(tenant(), predicate()).is_some());
    for scope in [
        label_scan("Other"),
        NodeAccessSourcePlan::new(NodeAccessPlan::AllScan).unwrap(),
        NodeAccessSourcePlan::new(NodeAccessPlan::Empty).unwrap(),
        NodeAccessSourcePlan::new(NodeAccessPlan::FromParam {
            param: NonEmptyString::new("ids").unwrap(),
        })
        .unwrap(),
        // A range scan orders its rows by value; the filter would not.
        NodeAccessSourcePlan::new(NodeAccessPlan::RangeIndex {
            index: indexes().node_range.values().next().unwrap().clone(),
            key: indexes().node_range.keys().next().unwrap().clone(),
            range: crate::ir::IndexRange::All,
            iteration: RangeScanIteration::Forward,
        })
        .unwrap(),
    ] {
        assert!(derive(scope.clone(), predicate()).is_none(), "{scope:?}");
    }
}

#[test]
fn wide_disjunctions_are_not_leaves_and_wide_conjunctions_keep_a_prefix() {
    let needles = (0..MAX_SUBSTRING_QUERY_LEAVES + 1)
        .map(|index| Predicate::contains("payload", format!("needle{index:03}")))
        .collect::<Vec<_>>();
    assert!(derive(label_scan("Resource"), Predicate::or(needles.clone())).is_none());
    let query = derive(label_scan("Resource"), Predicate::and(needles)).unwrap();
    assert_eq!(query.leaves().count(), MAX_SUBSTRING_QUERY_LEAVES);
}

#[test]
fn deserialization_checks_the_scope_and_the_leaf_labels() {
    let filter = SubstringFilterPlan::derive(
        label_scan("Resource"),
        PredicatePlan::new(Predicate::contains("payload", "timeout")).unwrap(),
        &indexes(),
    )
    .unwrap();
    let encoded = serde_json::to_value(&filter).unwrap();
    assert_eq!(
        serde_json::from_value::<SubstringFilterPlan<NodeAccessSourcePlan>>(encoded.clone())
            .unwrap(),
        filter
    );
    let mut other_label = encoded.clone();
    other_label["scope"]["label_scan"]["label"] = serde_json::json!("Other");
    assert!(
        serde_json::from_value::<SubstringFilterPlan<NodeAccessSourcePlan>>(other_label).is_err()
    );
    let mut all_scan = encoded;
    all_scan["scope"] = serde_json::json!("all_scan");
    assert!(serde_json::from_value::<SubstringFilterPlan<NodeAccessSourcePlan>>(all_scan).is_err());
}

fn all_strings() -> catalog::SubstringIndexKey {
    catalog::SubstringIndexKey::new(
        catalog::ElementKind::Node,
        NonEmptyString::new("Resource").unwrap(),
        catalog::SubstringSource::AllStrings,
    )
}

fn derive_with(
    indexes: &catalog::IndexCatalogSnapshot,
    predicate: Predicate,
) -> Option<SubstringQueryPlan> {
    SubstringFilterPlan::derive(
        label_scan("Resource"),
        PredicatePlan::new(predicate).unwrap(),
        indexes,
    )
    .map(|filter| filter.query().clone())
}

fn sources(query: &SubstringQueryPlan) -> Vec<String> {
    query
        .leaves()
        .map(|leaf| leaf.key.source.to_string())
        .collect()
}

#[test]
fn an_all_strings_index_serves_every_property_its_label_does_not_index_alone() {
    let only_all = catalog::IndexCatalogSnapshot::default().with_substring(all_strings());
    for property in ["payload", "name", "owner"] {
        let query = derive_with(&only_all, Predicate::contains(property, "timeout")).unwrap();
        let SubstringQueryPlan::Leaf(leaf) = &query else {
            panic!("one leaf: {query:?}");
        };
        assert_eq!(leaf.key, all_strings());
        assert_eq!(leaf.index, only_all.substring[&all_strings()]);
    }
    // A property's own index is more precise, so it wins; the rest fall
    // back to the label's all-strings index.
    let both = indexes().with_substring(all_strings());
    let query = derive_with(
        &both,
        Predicate::and(vec![
            Predicate::contains("payload", "timeout"),
            Predicate::matches("name", GrepPattern::regex(r"ERR-\d{4}")),
            Predicate::contains("title", "report"),
        ]),
    )
    .unwrap();
    assert_eq!(sources(&query), ["payload", "$strings", "title"]);
    // Another label's all-strings index serves nothing here.
    let other = catalog::IndexCatalogSnapshot::default().with_substring(
        catalog::SubstringIndexKey::try_new(
            catalog::ElementKind::Node,
            "Other",
            catalog::SubstringSource::AllStrings,
        )
        .unwrap(),
    );
    assert!(derive_with(&other, Predicate::contains("name", "timeout")).is_none());
    // Nor does an edge index of the same label.
    let edge = catalog::IndexCatalogSnapshot::default().with_substring(
        catalog::SubstringIndexKey::try_new(
            catalog::ElementKind::Edge,
            "Resource",
            catalog::SubstringSource::AllStrings,
        )
        .unwrap(),
    );
    assert!(derive_with(&edge, Predicate::contains("name", "timeout")).is_none());
}

#[test]
fn dotted_and_row_local_names_are_never_leaves() {
    let dotted =
        catalog::SubstringIndexKey::property(catalog::ElementKind::Node, "Resource", "meta.title")
            .unwrap();
    let indexes = indexes()
        .with_substring(all_strings())
        .with_substring(dotted);
    for predicate in [
        // The evaluator walks nested objects for a dotted name the row
        // does not hold; no document holds nested values.
        Predicate::contains("meta.title", "timeout"),
        Predicate::matches("payload.inner", GrepPattern::regex("timeout")),
        Predicate::contains("$label", "Resource"),
        Predicate::contains("$from.name", "timeout"),
    ] {
        assert!(
            derive_with(&indexes, predicate.clone()).is_none(),
            "{predicate:?}"
        );
    }
}

#[test]
fn equal_operands_merge_and_nested_disjunctions_flatten() {
    let indexes = catalog::IndexCatalogSnapshot::default().with_substring(all_strings());
    let needle = |property: &str| {
        Predicate::matches(property, GrepPattern::literal("Timeout").case_insensitive())
    };
    // The customer shape: one `(?i)` needle across every String property.
    let across = Predicate::and(vec![
        Predicate::eq("tenant", "t0"),
        Predicate::or(vec![needle("name"), needle("payload"), needle("owner")]),
    ]);
    let query = derive_with(&indexes, across).unwrap();
    assert!(matches!(query, SubstringQueryPlan::Leaf(_)), "{query:?}");
    assert_eq!(
        texts(&query),
        [("Timeout".to_owned(), GrepPatternKind::Literal, true)]
    );
    // AND of two needles across the properties: two leaves.
    let other = |property: &str| Predicate::contains(property, "refused");
    let query = derive_with(
        &indexes,
        Predicate::and(vec![
            Predicate::or(vec![needle("name"), needle("payload")]),
            Predicate::or(vec![other("name"), other("payload")]),
            Predicate::and(vec![needle("owner")]),
        ]),
    )
    .unwrap();
    let SubstringQueryPlan::And(operands) = &query else {
        panic!("a conjunction: {query:?}");
    };
    assert_eq!(operands.len(), 2);
    // Nested disjunctions are one disjunction, without repeats.
    let query = derive_with(
        &indexes,
        Predicate::or(vec![
            Predicate::or(vec![needle("name"), other("name")]),
            Predicate::or(vec![other("payload"), Predicate::contains("x", "reset")]),
        ]),
    )
    .unwrap();
    let SubstringQueryPlan::Or(branches) = &query else {
        panic!("a disjunction: {query:?}");
    };
    assert_eq!(
        branches
            .iter()
            .map(|branch| texts(branch)[0].0.clone())
            .collect::<Vec<_>>(),
        ["Timeout", "refused", "reset"]
    );
    // Repeats do not count against the leaf bound.
    let repeated = (0..MAX_SUBSTRING_QUERY_LEAVES * 2)
        .map(|index| needle(&format!("p{index}")))
        .collect::<Vec<_>>();
    assert!(matches!(
        derive_with(&indexes, Predicate::or(repeated)),
        Some(SubstringQueryPlan::Leaf(_))
    ));
    // A disjunction with one unindexable branch stays unindexable.
    assert!(derive_with(
        &indexes,
        Predicate::or(vec![needle("name"), Predicate::eq("status", 500)])
    )
    .is_none());
}

#[test]
fn all_strings_plans_round_trip() {
    let indexes = catalog::IndexCatalogSnapshot::default().with_substring(all_strings());
    let filter = SubstringFilterPlan::derive(
        label_scan("Resource"),
        PredicatePlan::new(Predicate::or(vec![
            Predicate::contains("name", "timeout"),
            Predicate::contains("payload", "refused"),
        ]))
        .unwrap(),
        &indexes,
    )
    .unwrap();
    let encoded = serde_json::to_value(&filter).unwrap();
    assert_eq!(
        serde_json::from_value::<SubstringFilterPlan<NodeAccessSourcePlan>>(encoded).unwrap(),
        filter
    );
}

/// The index skips rows the scan evaluates, so a residual that can fail on
/// one row and not another is never narrowed: the scan raises the error the
/// index would hide.
#[test]
fn residuals_that_can_fail_on_some_rows_only_derive_no_filter() {
    use helix_ast::expr::{CompareOp, Expr};
    let needle = || Predicate::contains("payload", "timeout");
    let compare = |left: Expr| Predicate::compare(left, CompareOp::Gt, Expr::val(0));
    let from_row = GrepPattern::Regex {
        text: helix_ast::value::PropertyInput::Expr(Expr::prop("pattern")),
        case_insensitive: false,
    };
    for fallible in [
        compare(Expr::prop("score").add(Expr::val(1))),
        compare(Expr::prop("score").sub(Expr::val(1))),
        compare(Expr::prop("score").mul(Expr::val(2))),
        compare(Expr::prop("score").div(Expr::val(2))),
        compare(Expr::prop("score").modulo(Expr::val(2))),
        compare(Expr::prop("score").neg()),
        Predicate::eq("score", Expr::val(1).add(Expr::prop("score"))),
        compare(Expr::case(
            vec![(Predicate::eq("kind", "a"), Expr::prop("score").neg())],
            None,
        )),
        Predicate::matches("title", from_row.clone()),
    ] {
        for predicate in [
            Predicate::and(vec![fallible.clone(), needle()]),
            Predicate::and(vec![needle(), Predicate::not(fallible.clone())]),
            Predicate::or(vec![
                Predicate::and(vec![needle(), fallible.clone()]),
                needle(),
            ]),
        ] {
            assert!(
                derive(label_scan("Resource"), predicate.clone()).is_none(),
                "{predicate:?}"
            );
            assert!(
                derive(tenant(), predicate.clone()).is_none(),
                "{predicate:?}"
            );
        }
    }
    // Parameters and literal or parameter patterns read the same on every
    // row: the executor checks them before reading the index.
    for total in [
        Predicate::eq_param("tenant", "t"),
        Predicate::matches("title", GrepPattern::regex_param("p")),
        Predicate::matches("title", GrepPattern::literal("x").case_insensitive()),
        Predicate::is_in_param("kind", "kinds"),
        Predicate::compare(Expr::prop("score"), CompareOp::Gt, Expr::param("min")),
        Predicate::compare(Expr::id(), CompareOp::Gt, Expr::val(3)),
        Predicate::between("score", 1, 3),
        Predicate::is_null("score"),
    ] {
        let predicate = Predicate::and(vec![total, needle()]);
        assert!(
            derive(label_scan("Resource"), predicate.clone()).is_some(),
            "{predicate:?}"
        );
    }
    // A deserialized filter holds the same invariant.
    let filter = SubstringFilterPlan::derive(
        label_scan("Resource"),
        PredicatePlan::new(needle()).unwrap(),
        &indexes(),
    )
    .unwrap();
    let mut encoded = serde_json::to_value(&filter).unwrap();
    encoded["residual"] = serde_json::to_value(
        PredicatePlan::new(Predicate::and(vec![
            needle(),
            compare(Expr::prop("score").neg()),
        ]))
        .unwrap(),
    )
    .unwrap();
    assert!(serde_json::from_value::<SubstringFilterPlan<NodeAccessSourcePlan>>(encoded).is_err());
}
