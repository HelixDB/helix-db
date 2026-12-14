use crate::planning::tests::support::*;

#[test]
fn ordered_range_queries_use_reverse_range_and_runtime_limit() {
    let indexes = IndexCatalogSnapshot::default()
        .with_node_eq(ScopedPropertyKey::try_new("Resource", "tenant").unwrap())
        .with_node_eq(ScopedPropertyKey::try_new("Resource", "type").unwrap())
        .with_node_range(
            ScopedPropertyDirectionKey::try_new("Resource", "last_seen", RangeIndexDirection::Asc)
                .unwrap(),
        );
    for request in [
        include_str!(
            "../../../../../../docker-image/tests/fixtures/ordered-range-wide-projection.json"
        ),
        include_str!(
            "../../../../../../docker-image/tests/fixtures/ordered-range-narrow-projection.json"
        ),
    ] {
        let json: serde_json::Value = serde_json::from_str(request).unwrap();
        let root: AstNode =
            serde_json::from_value(json["query"]["read"]["entries"][0]["query"]["root"].clone())
                .unwrap();
        for stats in [
            StatsSnapshot::default()
                .with_node_label_cardinality(NonEmptyString::new("Resource").unwrap(), 100_000)
                .with_node_eq_cardinality(
                    ScopedPropertyKey::try_new("Resource", "tenant").unwrap(),
                    20_000,
                )
                .with_node_eq_cardinality(
                    ScopedPropertyKey::try_new("Resource", "type").unwrap(),
                    10_000,
                ),
            StatsSnapshot::default()
                .with_node_label_cardinality(NonEmptyString::new("Resource").unwrap(), 100_000)
                .with_node_eq_cardinality(
                    ScopedPropertyKey::try_new("Resource", "tenant").unwrap(),
                    20_000,
                )
                .with_node_eq_cardinality(
                    ScopedPropertyKey::try_new("Resource", "type").unwrap(),
                    10_000,
                )
                .with_node_range_cardinality(
                    ScopedPropertyDirectionKey::try_new(
                        "Resource",
                        "last_seen",
                        RangeIndexDirection::Asc,
                    )
                    .unwrap(),
                    200,
                ),
        ] {
            let context = PlannerContext {
                stats,
                ..ctx(indexes.clone())
            };
            let plan = executable_ast(root.clone(), context.clone());
            let diagnostics = crate::diagnostics::analyze(&plan, &context);
            assert_eq!(
                diagnostics
                    .statistics
                    .node_accesses
                    .reverse_range_index_scans,
                1,
                "{plan:#?}"
            );
            assert_eq!(
                diagnostics
                    .statistics
                    .node_accesses
                    .dynamic_bounded_accesses,
                1
            );
            assert_no_exec_op_family(&plan, ExecOpFamily::Order);
            let access = first_exec_access(&plan);
            assert!(
                matches!(access, ExecAccessPlan::Limited(limited) if matches!(limited.limit(), crate::exec::ExecAccessLimit::Dynamic(_))),
                "{access:#?}"
            );
            assert!(
                matches!(unwrapped_first_exec_access(&plan), ExecAccessPlan::Node(ExecNodeAccessPlan::SecondarySet { set: crate::exec::ExecNodeSecondarySetPlan::OrderedIntersect { driver, filters } })
            if driver.key.property == "last_seen" && driver.key.direction == RangeIndexDirection::Asc
                && driver.iteration == crate::ir::RangeScanIteration::Reverse && filters.len() == 2),
                "{plan:#?}"
            );
        }
    }
}

#[test]
fn ordered_access_preserves_nested_runtime_validation_even_with_zero() {
    let indexes = IndexCatalogSnapshot::default().with_node_range(
        ScopedPropertyDirectionKey::try_new("User", "age", RangeIndexDirection::Asc).unwrap(),
    );
    for outer in [
        StreamBound::Literal(0),
        StreamBound::Literal(10),
        StreamBound::expr(Expr::param("outer")),
    ] {
        let plan = executable_traversal(
            g().n_with_label_where("User", Predicate::gt("age", 0))
                .order_by("age", Order::Desc)
                .limit(StreamBound::expr(Expr::param("inner")))
                .limit(outer),
            ctx(indexes.clone()),
        );
        let mut source = first_exec_access(&plan);
        let mut dynamic = 0;
        while let ExecAccessPlan::Limited(limited) = source {
            dynamic += usize::from(matches!(
                limited.limit(),
                crate::exec::ExecAccessLimit::Dynamic(_)
            ));
            source = limited.source();
        }
        assert!(dynamic >= 1, "inner runtime bound must remain: {plan:#?}");
    }
}

#[test]
fn ordered_edge_intersection_pushes_dynamic_limit_for_both_physical_directions() {
    for direction in [RangeIndexDirection::Asc, RangeIndexDirection::Desc] {
        let indexes = IndexCatalogSnapshot::default()
            .with_edge_eq(ScopedPropertyKey::try_new("LINK", "tenant").unwrap())
            .with_edge_range(
                ScopedPropertyDirectionKey::try_new("LINK", "last_seen", direction).unwrap(),
            );
        let mut context = ctx(indexes);
        context.storage.default_equality_index_rows = crate::cost::EstimatedRows::rows(2_000);
        let plan = executable_traversal(
            g().e_with_label_where(
                "LINK",
                Predicate::and(vec![
                    Predicate::eq("tenant", "one"),
                    Predicate::gt("last_seen", 0),
                ]),
            )
            .order_by("last_seen", Order::Desc)
            .limit(StreamBound::expr(Expr::param("limit"))),
            context.clone(),
        );
        assert_no_exec_op_family(&plan, ExecOpFamily::Order);
        let diagnostics = crate::diagnostics::analyze(&plan, &context);
        assert_eq!(
            diagnostics
                .statistics
                .edge_accesses
                .dynamic_bounded_accesses,
            1
        );
        assert_eq!(
            diagnostics
                .statistics
                .edge_accesses
                .reverse_range_index_scans,
            usize::from(direction == RangeIndexDirection::Asc)
        );
    }
}

/// Range rows tie-break by ascending element ID in both scan directions, so a
/// `[p, $id asc]` page is served by the index alone: no sort, and the window
/// bound reaches the scan whatever the physical index direction.
#[test]
fn value_then_ascending_id_order_is_served_by_either_range_direction() {
    let id_asc = || ("$id", Order::Asc);
    for physical in [RangeIndexDirection::Asc, RangeIndexDirection::Desc] {
        for order in [Order::Asc, Order::Desc] {
            let expected = if (physical == RangeIndexDirection::Asc) == (order == Order::Asc) {
                crate::ir::RangeScanIteration::Forward
            } else {
                crate::ir::RangeScanIteration::Reverse
            };
            let node_indexes = IndexCatalogSnapshot::default().with_node_range(
                ScopedPropertyDirectionKey::try_new("User", "age", physical).unwrap(),
            );
            let edge_indexes = IndexCatalogSnapshot::default().with_edge_range(
                ScopedPropertyDirectionKey::try_new("LINK", "weight", physical).unwrap(),
            );
            for (plan, bound) in [
                (
                    executable_traversal(
                        g().n_with_label_where("User", Predicate::gt("age", 0))
                            .order_by_multiple(vec![("age", order), id_asc()])
                            .limit(10),
                        ctx(node_indexes.clone()),
                    ),
                    Some(10),
                ),
                (
                    executable_traversal(
                        g().n_with_label_where("User", Predicate::gt("age", 0))
                            .order_by_multiple(vec![("age", order), id_asc()])
                            .range(20, 30),
                        ctx(node_indexes.clone()),
                    ),
                    Some(30),
                ),
                (
                    executable_traversal(
                        g().n_with_label_where("User", Predicate::gt("age", 0))
                            .order_by_multiple(vec![("age", order), id_asc()])
                            .skip(5)
                            .limit(7),
                        ctx(node_indexes.clone()),
                    ),
                    Some(12),
                ),
                (
                    executable_traversal(
                        g().n_with_label_where("User", Predicate::gt("age", 0))
                            .order_by_multiple(vec![("age", order), id_asc()]),
                        ctx(node_indexes.clone()),
                    ),
                    None,
                ),
                (
                    executable_traversal(
                        g().e_with_label_where("LINK", Predicate::gt("weight", 0))
                            .order_by_multiple(vec![("weight", order), id_asc()])
                            .range(20, 30),
                        ctx(edge_indexes.clone()),
                    ),
                    Some(30),
                ),
            ] {
                assert_no_exec_op_family(&plan, ExecOpFamily::Order);
                let access = first_exec_access(&plan);
                match bound {
                    Some(bound) => assert!(
                        matches!(access, ExecAccessPlan::Limited(limited)
                            if matches!(limited.limit(), crate::exec::ExecAccessLimit::Static(limit) if limit.get() == bound)),
                        "{physical:?}/{order:?}: {plan:#?}"
                    ),
                    None => assert!(
                        !matches!(access, ExecAccessPlan::Limited(_)),
                        "{plan:#?}"
                    ),
                }
                let iteration = match unwrapped_first_exec_access(&plan) {
                    ExecAccessPlan::Node(ExecNodeAccessPlan::RangeIndex { iteration, .. })
                    | ExecAccessPlan::Edge(crate::exec::ExecEdgeAccessPlan::RangeIndex {
                        iteration,
                        ..
                    }) => *iteration,
                    other => panic!("expected a range scan, got {other:#?}"),
                };
                assert_eq!(iteration, expected, "{physical:?}/{order:?}: {plan:#?}");
            }
        }
    }
}

/// Only ascending ID ties come from the index: descending ID ties, other tie
/// keys, keys after `$id` and an ID-first order keep their explicit sort.
#[test]
fn orders_the_range_index_cannot_deliver_keep_their_sort() {
    let indexes = IndexCatalogSnapshot::default()
        .with_node_range(
            ScopedPropertyDirectionKey::try_new("User", "age", RangeIndexDirection::Asc).unwrap(),
        )
        .with_node_range(
            ScopedPropertyDirectionKey::try_new("User", "age", RangeIndexDirection::Desc).unwrap(),
        );
    for orderings in [
        vec![("age", Order::Asc), ("$id", Order::Desc)],
        vec![("age", Order::Desc), ("$id", Order::Desc)],
        vec![("age", Order::Asc), ("name", Order::Asc)],
        vec![("age", Order::Asc), ("$id", Order::Asc), ("name", Order::Asc)],
        vec![("$id", Order::Asc), ("age", Order::Asc)],
        vec![("name", Order::Asc), ("$id", Order::Asc)],
    ] {
        let plan = executable_traversal(
            g().n_with_label_where("User", Predicate::gt("age", 0))
                .order_by_multiple(orderings.clone())
                .limit(10),
            ctx(indexes.clone()),
        );
        assert!(
            has_exec_op_family(&plan, ExecOpFamily::Order),
            "{orderings:?} must sort: {plan:#?}"
        );
    }
}
