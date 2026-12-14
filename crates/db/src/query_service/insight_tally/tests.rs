use helix_planner::diagnostics::{
    DeepTraversalInsight, MissingIndexInsight, PlannerDiagnostics, PlannerInsight,
    UnboundedScanInsight,
};

use super::*;

fn name(value: &str) -> NonEmptyString {
    NonEmptyString::new(value).expect("test names are non-empty")
}

fn missing(
    element: ElementKind,
    label: &str,
    property: &str,
    kind: SecondaryIndexKind,
) -> PlannerInsight {
    PlannerInsight::MissingIndex(MissingIndexInsight {
        element,
        label: name(label),
        property: name(property),
        index_kind: kind,
        occurrences: 3,
    })
}

fn scan(label: Option<&str>, properties: &[&str]) -> PlannerInsight {
    PlannerInsight::UnboundedScan(UnboundedScanInsight {
        element: ElementKind::Node,
        label: label.map(name),
        predicate_properties: PredicatePropertySet::new(properties.iter().copied().map(name)),
        occurrences: 1,
    })
}

fn diagnostics(insights: Vec<PlannerInsight>) -> PlannerDiagnostics {
    PlannerDiagnostics {
        insights,
        ..PlannerDiagnostics::default()
    }
}

fn tallied_missing(label: &str, property: &str, kind: SecondaryIndexKind) -> TalliedInsight {
    TalliedInsight::MissingIndex {
        element: ElementKind::Node,
        label: name(label),
        property: name(property),
        index_kind: kind,
    }
}

#[test]
fn executions_without_insights_only_count_analyzed_queries() {
    let tally = InsightTally::default();
    tally.record(&PlannerDiagnostics::default());
    tally.record(&diagnostics(vec![PlannerInsight::DeepTraversal(
        DeepTraversalInsight {
            expansion_count: 4,
            repeat_count: 1,
            maximum_depth: 4,
        },
    )]));

    let snapshot = tally.snapshot(&IndexCatalogSnapshot::default());
    assert_eq!(snapshot.analyzed_queries, 2);
    assert!(
        snapshot.insights.is_empty(),
        "deep traversals are not tallied"
    );
    assert_eq!(snapshot.evicted_insights, 0);
}

#[test]
fn a_scan_a_missing_index_would_bound_counts_only_under_that_index() {
    let tally = InsightTally::default();
    tally.record(&diagnostics(vec![
        scan(Some("User"), &["email", "name"]),
        missing(
            ElementKind::Node,
            "User",
            "email",
            SecondaryIndexKind::Equality,
        ),
    ]));

    let snapshot = tally.snapshot(&IndexCatalogSnapshot::default());
    assert_eq!(
        snapshot
            .insights
            .iter()
            .map(|count| &count.insight)
            .collect::<Vec<_>>(),
        [&tallied_missing(
            "User",
            "email",
            SecondaryIndexKind::Equality
        )]
    );
}

#[test]
fn scans_no_missing_index_bounds_are_tallied_on_their_own() {
    let tally = InsightTally::default();
    tally.record(&diagnostics(vec![
        // Another label's missing index does not bound this scan.
        scan(Some("User"), &["bio"]),
        missing(
            ElementKind::Node,
            "Post",
            "bio",
            SecondaryIndexKind::Equality,
        ),
        // Nor does one whose property the scan never filtered on.
        scan(Some("Post"), &[]),
        // An unlabeled scan has no label for an index.
        scan(None, &["bio"]),
        // An edge index never bounds a node scan.
        missing(
            ElementKind::Edge,
            "User",
            "bio",
            SecondaryIndexKind::Equality,
        ),
    ]));

    let insights = tally
        .snapshot(&IndexCatalogSnapshot::default())
        .insights
        .into_iter()
        .map(|count| count.insight)
        .collect::<Vec<_>>();
    assert_eq!(insights.len(), 5, "{insights:?}");
    for (label, properties) in [
        (Some("User"), vec!["bio"]),
        (Some("Post"), vec![]),
        (None, vec!["bio"]),
    ] {
        let expected = TalliedInsight::UnboundedScan {
            element: ElementKind::Node,
            label: label.map(name),
            predicate_properties: PredicatePropertySet::new(properties.into_iter().map(name)),
        };
        assert!(insights.contains(&expected), "{expected:?} in {insights:?}");
    }
    let indexed = IndexCatalogSnapshot::default()
        .with_node_eq(ScopedPropertyKey::try_new("User", "bio").unwrap());
    assert!(
        !TalliedInsight::UnboundedScan {
            element: ElementKind::Node,
            label: Some(name("User")),
            predicate_properties: PredicatePropertySet::new([name("bio")]),
        }
        .is_answered_by(&indexed),
        "no index answers an unbounded scan"
    );
}

#[test]
fn insights_rank_by_queries_then_recency() {
    let tally = InsightTally::default();
    let start = Instant::now();
    let email = missing(
        ElementKind::Node,
        "User",
        "email",
        SecondaryIndexKind::Equality,
    );
    let age = missing(ElementKind::Node, "User", "age", SecondaryIndexKind::Range);
    let name_index = missing(
        ElementKind::Node,
        "User",
        "name",
        SecondaryIndexKind::Equality,
    );
    tally.record_at(&diagnostics(vec![email.clone()]), start);
    tally.record_at(&diagnostics(vec![email]), start);
    tally.record_at(&diagnostics(vec![name_index]), start);
    tally.record_at(&diagnostics(vec![age]), start + Duration::from_secs(5));

    let snapshot = tally.snapshot_at(
        &IndexCatalogSnapshot::default(),
        start + Duration::from_secs(10),
    );
    let ranked = snapshot
        .insights
        .iter()
        .map(|count| (count.insight.clone(), count.queries, count.last_seen_ago))
        .collect::<Vec<_>>();
    assert_eq!(
        ranked,
        [
            (
                tallied_missing("User", "email", SecondaryIndexKind::Equality),
                2,
                Duration::from_secs(10)
            ),
            (
                tallied_missing("User", "age", SecondaryIndexKind::Range),
                1,
                Duration::from_secs(5)
            ),
            (
                tallied_missing("User", "name", SecondaryIndexKind::Equality),
                1,
                Duration::from_secs(10)
            ),
        ]
    );
    assert_eq!(snapshot.analyzed_queries, 4);
}

#[test]
fn the_window_forgets_insights_and_restarts_their_count() {
    let tally = InsightTally::default();
    let start = Instant::now();
    let email = diagnostics(vec![missing(
        ElementKind::Node,
        "User",
        "email",
        SecondaryIndexKind::Equality,
    )]);
    tally.record_at(&email, start);
    tally.record_at(&email, start);

    let catalog = IndexCatalogSnapshot::default();
    assert_eq!(
        tally.snapshot_at(&catalog, start + INSIGHT_WINDOW).insights[0].queries,
        2,
        "an insight seen exactly one window ago is still reported"
    );
    let later = start + INSIGHT_WINDOW + Duration::from_secs(1);
    assert!(tally.snapshot_at(&catalog, later).insights.is_empty());

    tally.record_at(&email, later);
    let restarted = tally.snapshot_at(&catalog, later);
    assert_eq!(restarted.insights[0].queries, 1);
    assert_eq!(restarted.insights[0].last_seen_ago, Duration::ZERO);
    assert_eq!(restarted.evicted_insights, 0);
}

#[test]
fn a_full_tally_drops_expired_insights_before_evicting_the_least_recent() {
    let tally = InsightTally::default();
    let start = Instant::now();
    let property = |index: usize| format!("p{index}");
    let insight = |index: usize| {
        diagnostics(vec![missing(
            ElementKind::Node,
            "User",
            &property(index),
            SecondaryIndexKind::Equality,
        )])
    };
    // p0 expires; the rest stay within the window.
    tally.record_at(&insight(0), start);
    (1..MAX_TALLIED_INSIGHTS).for_each(|index| {
        tally.record_at(
            &insight(index),
            start + INSIGHT_WINDOW + Duration::from_secs(index as u64),
        );
    });
    let full = start + INSIGHT_WINDOW + Duration::from_secs(1_000);

    tally.record_at(&insight(MAX_TALLIED_INSIGHTS), full);
    let snapshot = tally.snapshot_at(&IndexCatalogSnapshot::default(), full);
    assert_eq!(snapshot.insights.len(), MAX_TALLIED_INSIGHTS);
    assert_eq!(snapshot.evicted_insights, 0, "an expired insight made room");

    tally.record_at(&insight(MAX_TALLIED_INSIGHTS + 1), full);
    let snapshot = tally.snapshot_at(&IndexCatalogSnapshot::default(), full);
    assert_eq!(snapshot.insights.len(), MAX_TALLIED_INSIGHTS);
    assert_eq!(snapshot.evicted_insights, 1);
    let tallied = |index: usize| {
        snapshot.insights.iter().any(|count| {
            count.insight == tallied_missing("User", &property(index), SecondaryIndexKind::Equality)
        })
    };
    assert!(!tallied(1), "p1 was the least recently seen");
    assert!(tallied(2));
    assert!(tallied(MAX_TALLIED_INSIGHTS + 1));
}

#[test]
fn active_indexes_answer_their_missing_index_in_any_range_direction() {
    let tally = InsightTally::default();
    tally.record(&diagnostics(vec![
        missing(
            ElementKind::Node,
            "User",
            "email",
            SecondaryIndexKind::Equality,
        ),
        missing(ElementKind::Node, "User", "age", SecondaryIndexKind::Range),
        missing(
            ElementKind::Edge,
            "Follows",
            "since",
            SecondaryIndexKind::Range,
        ),
        missing(
            ElementKind::Edge,
            "Follows",
            "kind",
            SecondaryIndexKind::Equality,
        ),
    ]));
    let remaining = |catalog: IndexCatalogSnapshot| tally.snapshot(&catalog).insights;
    let key = |label: &str, property: &str| ScopedPropertyKey::try_new(label, property).unwrap();
    let ranged = |label: &str, property: &str, direction| {
        ScopedPropertyDirectionKey::try_new(label, property, direction).unwrap()
    };

    assert_eq!(remaining(IndexCatalogSnapshot::default()).len(), 4);
    let answered = IndexCatalogSnapshot::default()
        .with_node_eq(key("User", "email"))
        .with_node_range(ranged("User", "age", RangeIndexDirection::Desc))
        .with_edge_range(ranged("Follows", "since", RangeIndexDirection::Asc))
        .with_edge_eq(key("Follows", "kind"));
    assert!(remaining(answered).is_empty());

    // An index of another family, element, or label answers nothing.
    let unrelated = IndexCatalogSnapshot::default()
        .with_node_range(ranged("User", "email", RangeIndexDirection::Asc))
        .with_edge_eq(key("User", "email"))
        .with_node_eq(key("Admin", "email"))
        .with_node_eq(key("User", "age"))
        .with_node_eq(key("Follows", "kind"));
    assert_eq!(remaining(unrelated).len(), 4);
}

#[test]
fn oversized_names_are_counted_rather_than_tallied_and_wide_scans_are_capped() {
    let tally = InsightTally::default();
    let longest = "é".repeat(MAX_TALLIED_NAME_BYTES / 2);
    let too_long = format!("{longest}x");
    let wide = (0..MAX_TALLIED_PROPERTIES + 3)
        .map(|index| format!("p{index:02}"))
        .collect::<Vec<_>>();
    tally.record(&diagnostics(vec![
        missing(
            ElementKind::Node,
            &longest,
            "email",
            SecondaryIndexKind::Equality,
        ),
        missing(
            ElementKind::Node,
            "User",
            &too_long,
            SecondaryIndexKind::Equality,
        ),
        scan(
            Some("Post"),
            &wide.iter().map(String::as_str).collect::<Vec<_>>(),
        ),
        scan(Some(&too_long), &[]),
        scan(Some("Tag"), &[too_long.as_str()]),
    ]));

    let snapshot = tally.snapshot(&IndexCatalogSnapshot::default());
    assert_eq!(snapshot.untallied_insights, 3);
    assert_eq!(snapshot.insights.len(), 2, "{:?}", snapshot.insights);
    assert!(
        snapshot.insights.iter().any(|count| count.insight
            == TalliedInsight::MissingIndex {
                element: ElementKind::Node,
                label: name(&longest),
                property: name("email"),
                index_kind: SecondaryIndexKind::Equality,
            }),
        "a name at the limit is kept exactly"
    );
    assert!(snapshot.insights.iter().any(|count| count.insight
        == TalliedInsight::UnboundedScan {
            element: ElementKind::Node,
            label: Some(name("Post")),
            predicate_properties: PredicatePropertySet::new(
                wide.iter()
                    .take(MAX_TALLIED_PROPERTIES)
                    .map(|property| name(property)),
            ),
        }));
}

#[test]
fn concurrent_records_lose_no_counts() {
    let tally = InsightTally::default();
    let email = diagnostics(vec![missing(
        ElementKind::Node,
        "User",
        "email",
        SecondaryIndexKind::Equality,
    )]);
    std::thread::scope(|scope| {
        for _ in 0..8 {
            scope.spawn(|| (0..250).for_each(|_| tally.record(&email)));
        }
    });
    let snapshot = tally.snapshot(&IndexCatalogSnapshot::default());
    assert_eq!(snapshot.analyzed_queries, 2_000);
    assert_eq!(snapshot.insights[0].queries, 2_000);
}
