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
                    None => assert!(!matches!(access, ExecAccessPlan::Limited(_)), "{plan:#?}"),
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
        vec![
            ("age", Order::Asc),
            ("$id", Order::Asc),
            ("name", Order::Asc),
        ],
        vec![("$id", Order::Asc), ("age", Order::Asc)],
        vec![("name", Order::Asc), ("$id", Order::Asc)],
    ] {
        for traversal in [
            g().n_with_label_where("User", Predicate::gt("age", 0))
                .order_by_multiple(orderings.clone())
                .limit(10),
            g().n_with_label("User")
                .order_by_multiple(orderings.clone())
                .limit(10),
        ] {
            let plan = executable_traversal(traversal, ctx(indexes.clone()));
            assert!(
                has_exec_op_family(&plan, ExecOpFamily::Order),
                "{orderings:?} must sort: {plan:#?}"
            );
        }
    }
}

#[test]
fn unfiltered_label_order_by_with_limit_uses_ordered_range_index_for_nodes_and_edges() {
    let id_asc = || ("$id", Order::Asc);
    for physical in [RangeIndexDirection::Asc, RangeIndexDirection::Desc] {
        for order in [Order::Asc, Order::Desc] {
            let expected_iteration =
                if (physical == RangeIndexDirection::Asc) == (order == Order::Asc) {
                    crate::ir::RangeScanIteration::Forward
                } else {
                    crate::ir::RangeScanIteration::Reverse
                };
            let node_indexes = IndexCatalogSnapshot::default().with_node_range(
                ScopedPropertyDirectionKey::try_new("Doc", "created_at", physical).unwrap(),
            );
            let edge_indexes = IndexCatalogSnapshot::default().with_edge_range(
                ScopedPropertyDirectionKey::try_new("LINK", "weight", physical).unwrap(),
            );
            let node_ctx = ctx(node_indexes);
            let edge_ctx = ctx(edge_indexes);

            let node_cases = [
                (
                    executable_traversal(
                        g().n_with_label("Doc")
                            .order_by("created_at", order)
                            .limit(20),
                        node_ctx.clone(),
                    ),
                    Some(20),
                ),
                (
                    executable_traversal(
                        g().n_with_label("Doc")
                            .order_by("created_at", order)
                            .limit(20)
                            .id(),
                        node_ctx.clone(),
                    ),
                    Some(20),
                ),
                (
                    executable_traversal(
                        g().n_with_label("Doc")
                            .order_by("created_at", order)
                            .limit(20)
                            .values(vec!["created_at"]),
                        node_ctx.clone(),
                    ),
                    Some(20),
                ),
                (
                    executable_traversal(
                        g().n_with_label("Doc")
                            .order_by_multiple(vec![("created_at", order), id_asc()])
                            .skip(5)
                            .limit(15),
                        node_ctx.clone(),
                    ),
                    Some(20),
                ),
                (
                    executable_traversal(
                        g().n_with_label("Doc")
                            .order_by_multiple(vec![("created_at", order), id_asc()])
                            .range(10, 25),
                        node_ctx.clone(),
                    ),
                    Some(25),
                ),
                (
                    executable_traversal(
                        g().n_with_label("Doc")
                            .dedup()
                            .order_by("created_at", order)
                            .limit(20),
                        node_ctx.clone(),
                    ),
                    Some(20),
                ),
                (
                    executable_traversal(
                        g().n_with_label("Doc")
                            .order_by("created_at", order)
                            .dedup()
                            .limit(20),
                        node_ctx.clone(),
                    ),
                    Some(20),
                ),
                (
                    executable_traversal(
                        g().n_with_label("Doc")
                            .order_by("created_at", order)
                            .limit(StreamBound::expr(Expr::param("k"))),
                        node_ctx.clone(),
                    ),
                    None,
                ),
            ];

            for (plan, static_bound) in node_cases {
                assert_no_exec_op_family(&plan, ExecOpFamily::Order);
                assert_no_exec_op_family(&plan, ExecOpFamily::Distinct);
                let access = first_exec_access(&plan);
                match static_bound {
                    Some(bound) => assert!(
                        matches!(
                            access,
                            ExecAccessPlan::Limited(limited)
                                if matches!(
                                    limited.limit(),
                                    crate::exec::ExecAccessLimit::Static(limit)
                                        if limit.get() == bound
                                )
                        ),
                        "{physical:?}/{order:?}: {plan:#?}"
                    ),
                    None => assert!(
                        matches!(
                            access,
                            ExecAccessPlan::Limited(limited)
                                if matches!(limited.limit(), crate::exec::ExecAccessLimit::Dynamic(_))
                        ),
                        "{physical:?}/{order:?}: {plan:#?}"
                    ),
                }
                assert!(
                    matches!(
                        unwrapped_first_exec_access(&plan),
                        ExecAccessPlan::Node(ExecNodeAccessPlan::OrderedRange {
                            key,
                            iteration,
                            scope: crate::exec::ExecNodeOrderedRangeScope::Label(label),
                            ..
                        }) if key.property == "created_at"
                            && key.direction == physical
                            && *iteration == expected_iteration
                            && label == "Doc"
                    ),
                    "{physical:?}/{order:?}: {plan:#?}"
                );
                let diagnostics = crate::diagnostics::analyze(&plan, &node_ctx);
                assert_eq!(
                    diagnostics
                        .statistics
                        .node_accesses
                        .reverse_range_index_scans,
                    usize::from(expected_iteration == crate::ir::RangeScanIteration::Reverse),
                    "{physical:?}/{order:?}: {plan:#?}"
                );
            }

            let edge_cases = [
                (
                    executable_traversal(
                        g().e_with_label("LINK").order_by("weight", order).limit(12),
                        edge_ctx.clone(),
                    ),
                    12,
                ),
                (
                    executable_traversal(
                        g().e_with_label("LINK")
                            .dedup()
                            .order_by_multiple(vec![("weight", order), id_asc()])
                            .range(4, 16)
                            .id(),
                        edge_ctx.clone(),
                    ),
                    16,
                ),
            ];
            for (plan, bound) in edge_cases {
                assert_no_exec_op_family(&plan, ExecOpFamily::Order);
                assert_no_exec_op_family(&plan, ExecOpFamily::Distinct);
                assert!(
                    matches!(
                        first_exec_access(&plan),
                        ExecAccessPlan::Limited(limited)
                            if matches!(
                                limited.limit(),
                                crate::exec::ExecAccessLimit::Static(limit)
                                    if limit.get() == bound
                            )
                    ),
                    "{physical:?}/{order:?}: {plan:#?}"
                );
                assert!(
                    matches!(
                        unwrapped_first_exec_access(&plan),
                        ExecAccessPlan::Edge(crate::exec::ExecEdgeAccessPlan::OrderedRange {
                            key,
                            iteration,
                            scope: crate::exec::ExecEdgeOrderedRangeScope::Label(label),
                            ..
                        }) if key.property == "weight"
                            && key.direction == physical
                            && *iteration == expected_iteration
                            && label == "LINK"
                    ),
                    "{physical:?}/{order:?}: {plan:#?}"
                );
            }
        }
    }
}

#[test]
fn unfiltered_order_by_prefers_forward_matching_physical_range_direction() {
    let indexes = IndexCatalogSnapshot::default()
        .with_node_range(
            ScopedPropertyDirectionKey::try_new("Doc", "created_at", RangeIndexDirection::Asc)
                .unwrap(),
        )
        .with_node_range(
            ScopedPropertyDirectionKey::try_new("Doc", "created_at", RangeIndexDirection::Desc)
                .unwrap(),
        );
    for (order, expected_direction) in [
        (Order::Asc, RangeIndexDirection::Asc),
        (Order::Desc, RangeIndexDirection::Desc),
    ] {
        let plan = executable_traversal(
            g().n_with_label("Doc")
                .order_by("created_at", order)
                .limit(20),
            ctx(indexes.clone()),
        );
        assert_no_exec_op_family(&plan, ExecOpFamily::Order);
        assert!(
            matches!(
                unwrapped_first_exec_access(&plan),
                ExecAccessPlan::Node(ExecNodeAccessPlan::OrderedRange {
                    key,
                    iteration: crate::ir::RangeScanIteration::Forward,
                    ..
                }) if key.direction == expected_direction
            ),
            "{order:?}: {plan:#?}"
        );
    }
}

#[test]
fn unfiltered_order_by_with_residual_filter_uses_ordered_range_without_pushing_limit_past_filter() {
    let indexes = IndexCatalogSnapshot::default().with_node_range(
        ScopedPropertyDirectionKey::try_new("Doc", "created_at", RangeIndexDirection::Asc).unwrap(),
    );
    let plan = executable_traversal(
        g().n_with_label_where("Doc", Predicate::neq("status", "deleted"))
            .order_by("created_at", Order::Desc)
            .limit(20),
        ctx(indexes),
    );
    assert_no_exec_op_family(&plan, ExecOpFamily::Order);
    assert!(has_exec_op_family(&plan, ExecOpFamily::Filter), "{plan:#?}");
    assert!(
        has_exec_op_family(&plan, ExecOpFamily::Limit)
            || has_exec_op_family(&plan, ExecOpFamily::Range),
        "{plan:#?}"
    );
    assert!(
        !matches!(first_exec_access(&plan), ExecAccessPlan::Limited(_)),
        "limit must not bypass residual filter: {plan:#?}"
    );
    assert!(
        matches!(
            unwrapped_first_exec_access(&plan),
            ExecAccessPlan::Node(ExecNodeAccessPlan::OrderedRange {
                key,
                iteration: crate::ir::RangeScanIteration::Reverse,
                scope: crate::exec::ExecNodeOrderedRangeScope::Label(label),
                ..
            }) if key.property == "created_at" && label == "Doc"
        ),
        "{plan:#?}"
    );
}

#[test]
fn is_not_null_and_has_key_use_pure_range_index_all_for_order_by() {
    let indexes = IndexCatalogSnapshot::default()
        .with_node_range(
            ScopedPropertyDirectionKey::try_new("Doc", "created_at", RangeIndexDirection::Asc)
                .unwrap(),
        )
        .with_edge_range(
            ScopedPropertyDirectionKey::try_new("LINK", "weight", RangeIndexDirection::Desc)
                .unwrap(),
        );
    for order in [Order::Asc, Order::Desc] {
        for predicate in [
            Predicate::is_not_null("created_at"),
            Predicate::has_key("created_at"),
        ] {
            let plan = executable_traversal(
                g().n_with_label_where("Doc", predicate.clone())
                    .order_by("created_at", order)
                    .limit(20),
                ctx(indexes.clone()),
            );
            assert_no_exec_op_family(&plan, ExecOpFamily::Order);
            assert_no_exec_op_family(&plan, ExecOpFamily::Filter);
            assert_no_exec_op_family(&plan, ExecOpFamily::Limit);
            assert!(
                matches!(
                    unwrapped_first_exec_access(&plan),
                    ExecAccessPlan::Node(ExecNodeAccessPlan::RangeIndex {
                        key,
                        range: crate::ir::IndexRange::All,
                        ..
                    }) if key.property == "created_at"
                ),
                "{order:?}/{predicate:?}: {plan:#?}"
            );
        }
        for predicate in [
            Predicate::is_not_null("weight"),
            Predicate::has_key("weight"),
        ] {
            let plan = executable_traversal(
                g().e_with_label_where("LINK", predicate.clone())
                    .order_by("weight", order)
                    .limit(10),
                ctx(indexes.clone()),
            );
            assert_no_exec_op_family(&plan, ExecOpFamily::Order);
            assert_no_exec_op_family(&plan, ExecOpFamily::Filter);
            assert!(
                matches!(
                    unwrapped_first_exec_access(&plan),
                    ExecAccessPlan::Edge(crate::exec::ExecEdgeAccessPlan::RangeIndex {
                        key,
                        range: crate::ir::IndexRange::All,
                        ..
                    }) if key.property == "weight"
                ),
                "{order:?}/{predicate:?}: {plan:#?}"
            );
        }
    }
}

#[test]
fn ordered_range_cost_model_guards_unbounded_and_selective_sources() {
    let mut indexes = IndexCatalogSnapshot::default()
        .with_node_eq(ScopedPropertyKey::try_new("Doc", "tenant").unwrap())
        .with_text(
            crate::catalog::SearchIndexKey::try_new(
                crate::catalog::ElementKind::Node,
                "Doc",
                "body",
            )
            .unwrap(),
            crate::catalog::SearchIndexScope::Unscoped,
        )
        .with_node_range(
            ScopedPropertyDirectionKey::try_new("Doc", "created_at", RangeIndexDirection::Asc)
                .unwrap(),
        );
    indexes.node_eq.insert(
        ScopedPropertyKey::try_new("Doc", "slug").unwrap(),
        crate::catalog::NodeEqualityIndexMeta::try_new("node_eq:Doc:slug")
            .unwrap()
            .with_uniqueness(crate::catalog::IndexUniqueness::Unique),
    );

    for order in [Order::Asc, Order::Desc] {
        let plan = executable_traversal(
            g().n_with_label("Doc").order_by("created_at", order),
            ctx(indexes.clone()),
        );
        assert!(
            has_exec_op_family(&plan, ExecOpFamily::Order),
            "unbounded {order:?} should keep explicit sort: {plan:#?}"
        );
        assert!(
            matches!(
                unwrapped_first_exec_access(&plan),
                ExecAccessPlan::Node(ExecNodeAccessPlan::LabelScan { .. })
            ),
            "unbounded {order:?} should keep LabelScan: {plan:#?}"
        );
    }

    let selective_eq = executable_traversal(
        g().n_with_label_where("Doc", Predicate::eq("tenant", "rare"))
            .order_by("created_at", Order::Desc)
            .limit(20),
        ctx(indexes.clone()),
    );
    assert!(
        has_exec_op_family(&selective_eq, ExecOpFamily::Order),
        "selective equality should keep explicit sort: {selective_eq:#?}"
    );
    assert!(
        !matches!(
            unwrapped_first_exec_access(&selective_eq),
            ExecAccessPlan::Node(ExecNodeAccessPlan::OrderedRange { .. })
        ),
        "selective equality must not switch to OrderedRange: {selective_eq:#?}"
    );

    let broad_context = PlannerContext {
        stats: StatsSnapshot::default()
            .with_node_label_cardinality(NonEmptyString::new("Doc").unwrap(), 100_000)
            .with_node_eq_cardinality(ScopedPropertyKey::try_new("Doc", "tenant").unwrap(), 50_000),
        ..ctx(indexes.clone())
    };
    let broad_eq = executable_traversal(
        g().n_with_label_where("Doc", Predicate::eq("tenant", "common"))
            .order_by("created_at", Order::Desc)
            .limit(20),
        broad_context,
    );
    assert_no_exec_op_family(&broad_eq, ExecOpFamily::Order);
    assert!(
        matches!(
            unwrapped_first_exec_access(&broad_eq),
            ExecAccessPlan::Node(ExecNodeAccessPlan::OrderedRange {
                scope: crate::exec::ExecNodeOrderedRangeScope::Set(_),
                iteration: crate::ir::RangeScanIteration::Reverse,
                ..
            })
        ),
        "broad equality with limit should pick OrderedRange: {broad_eq:#?}"
    );

    for traversal in [
        g().n_with_label_where("Doc", Predicate::eq("slug", "hello"))
            .order_by("created_at", Order::Desc)
            .limit(20),
        g().n(NodeRef::ids(vec![1, 2, 3]))
            .order_by("created_at", Order::Desc)
            .limit(20),
        g().text_search_nodes("Doc", "body", "rust", 50, None)
            .order_by("created_at", Order::Desc)
            .limit(20),
    ] {
        let plan = executable_traversal(traversal, ctx(indexes.clone()));
        let uses_ordered_range = plan.steps().as_ref().iter().any(|step| {
            let crate::exec::ExecOp::Access { plan } = &step.op else {
                return false;
            };
            let mut source = plan.as_ref();
            while let ExecAccessPlan::Limited(limited) = source {
                source = limited.source();
            }
            matches!(
                source,
                ExecAccessPlan::Node(ExecNodeAccessPlan::OrderedRange { .. })
            )
        });
        assert!(
            !uses_ordered_range,
            "point/unique/text source must not become OrderedRange: {plan:#?}"
        );
    }
}
