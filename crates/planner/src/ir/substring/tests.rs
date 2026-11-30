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
        // A regex the parser rejects is the evaluator's to report.
        Predicate::matches("payload", GrepPattern::regex("(")),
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
