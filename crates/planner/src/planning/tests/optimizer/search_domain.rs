//! End-to-end: a text search over its index's whole domain plans as the
//! index-wide search, never as a scan of the scope followed by a restricted
//! search. Vector searches keep their restricted search.

use crate::planning::tests::support::*;

fn tenant() -> SearchIndexScope {
    SearchIndexScope::Tenant {
        property: NonEmptyString::new("tenant").unwrap(),
    }
}

fn indexes() -> IndexCatalogSnapshot {
    builtin_label_indexes()
        .with_node_eq(ScopedPropertyKey::try_new("TDoc", "$label").unwrap())
        .with_node_eq(ScopedPropertyKey::try_new("TDoc", "tenant").unwrap())
        .with_node_eq(ScopedPropertyKey::try_new("TDoc", "kind").unwrap())
        .with_node_eq(ScopedPropertyKey::try_new("Doc", "kind").unwrap())
        .with_edge_eq(ScopedPropertyKey::try_new("TCITES", "$label").unwrap())
        .with_edge_eq(ScopedPropertyKey::try_new("TCITES", "tenant").unwrap())
        .with_vector(
            SearchIndexKey::try_new(ElementKind::Node, "Doc", "embedding").unwrap(),
            SearchIndexScope::Unscoped,
        )
        .with_text(
            SearchIndexKey::try_new(ElementKind::Node, "Doc", "body").unwrap(),
            SearchIndexScope::Unscoped,
        )
        .with_vector(
            SearchIndexKey::try_new(ElementKind::Edge, "MENTIONS", "embedding").unwrap(),
            SearchIndexScope::Unscoped,
        )
        .with_text(
            SearchIndexKey::try_new(ElementKind::Edge, "MENTIONS", "body").unwrap(),
            SearchIndexScope::Unscoped,
        )
        .with_vector(
            SearchIndexKey::try_new(ElementKind::Node, "TDoc", "embedding").unwrap(),
            tenant(),
        )
        .with_text(
            SearchIndexKey::try_new(ElementKind::Node, "TDoc", "body").unwrap(),
            tenant(),
        )
        .with_vector(
            SearchIndexKey::try_new(ElementKind::Edge, "TCITES", "embedding").unwrap(),
            tenant(),
        )
        .with_text(
            SearchIndexKey::try_new(ElementKind::Edge, "TCITES", "body").unwrap(),
            tenant(),
        )
}

fn plan<S: TraversalState>(traversal: Traversal<S, ReadOnly>) -> ExecutablePlan {
    executable_traversal(traversal, ctx(indexes()))
}

fn has_restricted_search(plan: &ExecutablePlan) -> bool {
    plan.steps().iter().any(|step| {
        matches!(
            step.op,
            ExecOp::VectorSearch { .. } | ExecOp::TextSearch { .. }
        )
    })
}

fn access_steps(plan: &ExecutablePlan) -> usize {
    plan.steps()
        .iter()
        .filter(|step| matches!(step.op, ExecOp::Access { .. }))
        .count()
}

/// The plan reads only the index-wide search: one search access, no scan of
/// the scope and no restricted ranking.
fn assert_index_wide(plan: &ExecutablePlan, k: usize) {
    assert!(!has_restricted_search(plan), "{:#?}", plan.steps());
    assert_eq!(access_steps(plan), 1, "{:#?}", plan.steps());
    assert_eq!(literal_exec_search_k(plan), k, "{:#?}", plan.steps());
}

fn assert_restricted(plan: &ExecutablePlan) {
    assert!(has_restricted_search(plan), "{:#?}", plan.steps());
}

fn query() -> Vec<f32> {
    vec![0.1, 0.2]
}

#[test]
fn label_scoped_node_and_edge_text_searches_plan_as_index_wide_searches() {
    for plan in [
        plan(
            g().n_with_label("Doc")
                .text_search("Doc", "body", "alpha beta", 10, None),
        ),
        plan(
            g().e_with_label("MENTIONS")
                .text_search("MENTIONS", "body", "alpha beta", 10, None),
        ),
    ] {
        assert_index_wide(&plan, 10);
    }
}

#[test]
fn full_scans_cover_every_label_text_index() {
    for plan in [
        plan(
            g().n(NodeRef::All)
                .text_search("Doc", "body", "alpha", 7, None),
        ),
        plan(
            g().e(EdgeRef::All)
                .text_search("MENTIONS", "body", "alpha", 7, None),
        ),
    ] {
        assert_index_wide(&plan, 7);
    }
}

#[test]
fn the_rewrite_reaches_searches_inside_root_wrappers_and_keeps_later_steps() {
    let text = || {
        g().n_with_label("Doc")
            .text_search("Doc", "body", "alpha", 10, None)
    };

    // A later limit stays behind the index-wide search.
    let limited = plan(text().limit(3usize));
    assert_index_wide(&limited, 10);
    assert!(has_exec_op_family(&limited, ExecOpFamily::Limit));

    for wrapped in [
        plan(text().project(vec![Projection::property("$id", "id")])),
        plan(text().values(vec!["$score"])),
    ] {
        assert!(!has_restricted_search(&wrapped), "{:#?}", wrapped.steps());
        assert_eq!(literal_exec_search_k(&wrapped), 10);
    }

    // A count reads the index-wide search's count cursor.
    let counted = plan(text().count());
    let [step] = counted.steps() else {
        panic!("expected one count step: {:#?}", counted.steps());
    };
    assert!(
        matches!(
            &step.op,
            ExecOp::Count { plan } if matches!(
                plan.as_ref(),
                crate::exec::ExecCountPlan::NodeTextSearch(_)
            )
        ),
        "{:#?}",
        counted.steps()
    );

    // Steps after the search stay behind it.
    let expanded = plan(text().out(Some("MENTIONS")));
    assert!(!has_restricted_search(&expanded), "{:#?}", expanded.steps());
    assert!(has_exec_op_family(&expanded, ExecOpFamily::Expand));
}

#[test]
fn an_exhausted_exploration_budget_still_plans_the_index_wide_search() {
    let mut planner_ctx = ctx(indexes());
    planner_ctx.optimizer_limits.exploration_rule_fires =
        crate::properties::PositiveUsize::at_least_one(1);
    let plan = executable_traversal(
        g().n_with_label("Doc")
            .text_search("Doc", "body", "alpha", 10, None),
        planner_ctx,
    );
    assert_index_wide(&plan, 10);
}

#[test]
fn tenant_lookups_of_the_searched_tenant_plan_as_the_scoped_search() {
    let literal = PropertyValue::from("t0");
    for plan in [
        plan(
            g().n_with_label_where("TDoc", Predicate::eq("tenant", "t0"))
                .text_search("TDoc", "body", "alpha", 10, Some(literal.clone())),
        ),
        plan(
            g().n_with_label_where("TDoc", Predicate::eq("tenant", 7_i64))
                .text_search("TDoc", "body", "alpha", 10, Some(PropertyValue::I64(7))),
        ),
        plan(
            g().n_with_label_where("TDoc", Predicate::eq("tenant", true))
                .text_search("TDoc", "body", "alpha", 10, Some(PropertyValue::Bool(true))),
        ),
        plan(
            g().e_with_label_where("TCITES", Predicate::eq("tenant", "t0"))
                .text_search("TCITES", "body", "alpha", 10, Some(literal.clone())),
        ),
        // A label scan covers every tenant, so it covers the searched one.
        plan(g().n_with_label("TDoc").text_search(
            "TDoc",
            "body",
            "alpha",
            10,
            Some(literal.clone()),
        )),
    ] {
        assert_index_wide(&plan, 10);
    }
}

/// A restricted vector search ranks a scope of at most 8,192 rows by an
/// exact scan, which the index-wide graph walk cannot match for recall, so a
/// vector search keeps its scope whatever covers it.
#[test]
fn vector_searches_keep_the_restricted_search_over_any_scope() {
    let t0 = || Some(PropertyValue::from("t0"));
    for plan in [
        plan(
            g().n_with_label("Doc")
                .vector_search("Doc", "embedding", query(), 10, None),
        ),
        plan(g().e_with_label("MENTIONS").vector_search(
            "MENTIONS",
            "embedding",
            query(),
            10,
            None,
        )),
        plan(
            g().n(NodeRef::All)
                .vector_search("Doc", "embedding", query(), 10, None),
        ),
        plan(
            g().n_with_label_where("TDoc", Predicate::eq("tenant", "t0"))
                .vector_search("TDoc", "embedding", query(), 10, t0()),
        ),
        plan(
            g().e_with_label_where("TCITES", Predicate::eq("tenant", "t0"))
                .vector_search("TCITES", "embedding", query(), 10, t0()),
        ),
    ] {
        assert_restricted(&plan);
    }
}

fn plan_with<S: TraversalState>(
    traversal: Traversal<S, ReadOnly>,
    indexes: IndexCatalogSnapshot,
    params: ParamBindings,
) -> ExecutablePlan {
    let mut planner_ctx = ctx(indexes);
    planner_ctx.params = params.into();
    executable_traversal(traversal, planner_ctx)
}

fn indexes_without_tenant_equality() -> IndexCatalogSnapshot {
    builtin_label_indexes()
        .with_node_eq(ScopedPropertyKey::try_new("TDoc", "$label").unwrap())
        .with_edge_eq(ScopedPropertyKey::try_new("TCITES", "$label").unwrap())
        .with_text(
            SearchIndexKey::try_new(ElementKind::Node, "TDoc", "body").unwrap(),
            tenant(),
        )
        .with_text(
            SearchIndexKey::try_new(ElementKind::Edge, "TCITES", "body").unwrap(),
            tenant(),
        )
        .with_vector(
            SearchIndexKey::try_new(ElementKind::Node, "TDoc", "embedding").unwrap(),
            tenant(),
        )
}

#[test]
fn bound_tenant_parameters_plan_as_index_wide_text_searches() {
    let t_name = NonEmptyString::new("tenant").unwrap();
    let bound_values = [
        PropertyValue::from("t0"),
        PropertyValue::I64(7),
        PropertyValue::Bool(true),
        PropertyValue::DateTime(1_700_000_000_000),
    ];

    for catalog in [indexes(), indexes_without_tenant_equality()] {
        for value in &bound_values {
            let params = ParamBindings::default().with_value(t_name.clone(), value.clone());
            for planned in [
                plan_with(
                    g().n_with_label_where("TDoc", Predicate::eq("tenant", Expr::param("tenant")))
                        .text_search_with(
                            "TDoc",
                            "body",
                            "alpha".to_string(),
                            10usize,
                            Some(PropertyInput::param("tenant")),
                        ),
                    catalog.clone(),
                    params.clone(),
                ),
                plan_with(
                    g().n_with_label("TDoc")
                        .where_(Predicate::Eq {
                            left: Expr::param("tenant"),
                            right: Expr::prop("tenant"),
                        })
                        .text_search_with(
                            "TDoc",
                            "body",
                            "alpha".to_string(),
                            10usize,
                            Some(PropertyInput::param("tenant")),
                        ),
                    catalog.clone(),
                    params.clone(),
                ),
                plan_with(
                    g().e_with_label_where(
                        "TCITES",
                        Predicate::eq("tenant", Expr::param("tenant")),
                    )
                    .text_search_with(
                        "TCITES",
                        "body",
                        "alpha".to_string(),
                        10usize,
                        Some(PropertyInput::param("tenant")),
                    ),
                    catalog.clone(),
                    params.clone(),
                ),
                plan_with(
                    g().n_with_label("TDoc")
                        .has("tenant", value.clone())
                        .text_search_with(
                            "TDoc",
                            "body",
                            "alpha".to_string(),
                            10usize,
                            Some(PropertyInput::param("tenant")),
                        ),
                    catalog.clone(),
                    params.clone(),
                ),
            ] {
                assert_index_wide(&planned, 10);
            }
        }
    }

    let query_value_params = ParamBindings::default()
        .with_query_value(t_name.clone(), QueryValue::String("t0".to_owned()));
    let mut low_budget = ctx(indexes_without_tenant_equality());
    low_budget.params = query_value_params.into();
    low_budget.optimizer_limits.exploration_rule_fires =
        crate::properties::PositiveUsize::at_least_one(1);
    let planned = executable_traversal(
        g().n_with_label_where("TDoc", Predicate::eq("tenant", Expr::param("tenant")))
            .text_search_with(
                "TDoc",
                "body",
                "alpha".to_string(),
                10usize,
                Some(PropertyInput::param("tenant")),
            ),
        low_budget,
    );
    assert_index_wide(&planned, 10);
}

#[test]
fn non_covering_bound_tenant_parameters_keep_restricted_search() {
    let t_name = NonEmptyString::new("tenant").unwrap();
    let other_name = NonEmptyString::new("other").unwrap();

    for catalog in [indexes(), indexes_without_tenant_equality()] {
        for (traversal, params) in [
            (
                g().n_with_label_where("TDoc", Predicate::eq("tenant", Expr::param("other")))
                    .text_search_with(
                        "TDoc",
                        "body",
                        "alpha".to_string(),
                        10usize,
                        Some(PropertyInput::param("tenant")),
                    ),
                ParamBindings::default()
                    .with_value(t_name.clone(), "t0")
                    .with_value(other_name.clone(), "t1"),
            ),
            (
                g().n_with_label_where("TDoc", Predicate::eq("tenant", Expr::param("tenant")))
                    .text_search_with(
                        "TDoc",
                        "body",
                        "alpha".to_string(),
                        10usize,
                        Some(PropertyInput::param("tenant")),
                    ),
                ParamBindings::default().with_value(t_name.clone(), PropertyValue::F64(1.0)),
            ),
            (
                g().n_with_label_where("TDoc", Predicate::eq("tenant", Expr::param("tenant")))
                    .text_search_with(
                        "TDoc",
                        "body",
                        "alpha".to_string(),
                        10usize,
                        Some(PropertyInput::param("tenant")),
                    ),
                ParamBindings::default().with_value(t_name.clone(), PropertyValue::F64(f64::NAN)),
            ),
            (
                g().n_with_label_where(
                    "TDoc",
                    Predicate::and(vec![
                        Predicate::eq("tenant", Expr::param("tenant")),
                        Predicate::eq("kind", "a"),
                    ]),
                )
                .text_search_with(
                    "TDoc",
                    "body",
                    "alpha".to_string(),
                    10usize,
                    Some(PropertyInput::param("tenant")),
                ),
                ParamBindings::default().with_value(t_name.clone(), "t0"),
            ),
            (
                g().n_with_label_where("TDoc", Predicate::eq("tenant", Expr::param("tenant")))
                    .vector_search_with(
                        "TDoc",
                        "embedding",
                        PropertyInput::from(query()),
                        10usize,
                        Some(PropertyInput::param("tenant")),
                    ),
                ParamBindings::default().with_value(t_name.clone(), "t0"),
            ),
        ] {
            let planned = plan_with(traversal, catalog.clone(), params);
            assert_restricted(&planned);
        }
    }

    let null_planned = plan_with(
        g().n_with_label_where("TDoc", Predicate::eq("tenant", Expr::param("tenant")))
            .text_search_with(
                "TDoc",
                "body",
                "alpha".to_string(),
                10usize,
                Some(PropertyInput::param("tenant")),
            ),
        indexes(),
        ParamBindings::default().with_query_value(t_name.clone(), QueryValue::Null),
    );
    assert!(!matches!(
        null_planned.steps().first().map(|step| &step.op),
        Some(ExecOp::Access { plan })
            if matches!(
                plan.as_ref(),
                ExecAccessPlan::Node(ExecNodeAccessPlan::TextSearch { .. })
            )
    ));

    let mut late_bound = ctx(indexes());
    late_bound.params = ParamBindings::default().with_value(t_name, "t0").into();
    late_bound
        .late_bound_params
        .insert(NonEmptyString::new("rows").unwrap());
    let late_planned = executable_traversal(
        g().n_with_label_where("TDoc", Predicate::eq("tenant", Expr::param("tenant")))
            .text_search_with(
                "TDoc",
                "body",
                "alpha".to_string(),
                10usize,
                Some(PropertyInput::param("tenant")),
            ),
        late_bound,
    );
    assert_restricted(&late_planned);
}

#[test]
fn scopes_that_may_not_cover_the_searched_partition_keep_the_restricted_search() {
    let t0 = || Some(PropertyValue::from("t0"));
    for plan in [
        // Another label.
        plan(
            g().n_with_label("User")
                .text_search("Doc", "body", "alpha", 10, None),
        ),
        // A filter narrows the scope.
        plan(
            g().n_with_label_where("Doc", Predicate::eq("kind", "a"))
                .text_search("Doc", "body", "alpha", 10, None),
        ),
        // A traversal produces the scope.
        plan(
            g().n_with_label("Doc")
                .out(Some("MENTIONS"))
                .text_search("Doc", "body", "alpha", 10, None),
        ),
        // A step before the search changes which rows reach it.
        plan(
            g().n_with_label("Doc")
                .limit(5usize)
                .text_search("Doc", "body", "alpha", 10, None),
        ),
        // Another tenant.
        plan(
            g().e_with_label_where("TCITES", Predicate::eq("tenant", "t1"))
                .text_search("TCITES", "body", "alpha", 10, t0()),
        ),
        plan(
            g().n_with_label_where("TDoc", Predicate::eq("tenant", "t1"))
                .text_search("TDoc", "body", "alpha", 10, t0()),
        ),
        // A lookup on another property.
        plan(
            g().n_with_label_where("TDoc", Predicate::eq("kind", "t0"))
                .text_search("TDoc", "body", "alpha", 10, t0()),
        ),
        // A tenant lookup with another conjunct.
        plan(
            g().n_with_label_where(
                "TDoc",
                Predicate::and(vec![
                    Predicate::eq("tenant", "t0"),
                    Predicate::eq("kind", "a"),
                ]),
            )
            .text_search("TDoc", "body", "alpha", 10, t0()),
        ),
        // Float equality can differ from the partition's exact value.
        plan(
            g().n_with_label_where("TDoc", Predicate::eq("tenant", 1.0_f64))
                .text_search("TDoc", "body", "alpha", 10, Some(PropertyValue::F64(1.0))),
        ),
        // A parameter may bind NaN, whose lookup is empty while its
        // partition need not be.
        plan(
            g().n_with_label_where("TDoc", Predicate::eq("tenant", Expr::param("tenant")))
                .text_search_with(
                    "TDoc",
                    "body",
                    "alpha".to_string(),
                    10usize,
                    Some(PropertyInput::from(Expr::param("tenant"))),
                ),
        ),
        // A literal against a parameter.
        plan(
            g().n_with_label_where("TDoc", Predicate::eq("tenant", "t0"))
                .text_search_with(
                    "TDoc",
                    "body",
                    "alpha".to_string(),
                    10usize,
                    Some(PropertyInput::from(Expr::param("tenant"))),
                ),
        ),
        // A tenant-scoped index searched without a tenant value.
        plan(
            g().n_with_label("TDoc")
                .text_search("TDoc", "body", "alpha", 10, None),
        ),
        plan(
            g().n(NodeRef::All)
                .text_search("TDoc", "body", "alpha", 10, None),
        ),
    ] {
        assert_restricted(&plan);
    }
}

#[test]
fn virtual_and_endpoint_property_filters_never_rewrite_to_index_wide_text_search() {
    for (element, label, prop) in [
        (ElementKind::Edge, "TCITES", "$from.tenant"),
        (ElementKind::Edge, "TCITES", "$to.tenant"),
        (ElementKind::Edge, "TCITES", "$from"),
        (ElementKind::Edge, "TCITES", "$to"),
        (ElementKind::Edge, "TCITES", "$id"),
        (ElementKind::Node, "TDoc", "$id"),
    ] {
        let catalog = builtin_label_indexes().with_text(
            SearchIndexKey::try_new(element, label, "body").unwrap(),
            SearchIndexScope::Tenant {
                property: NonEmptyString::new(prop).unwrap(),
            },
        );
        let t_name = NonEmptyString::new("tenant").unwrap();
        let params = ParamBindings::default().with_value(t_name, "t0");
        let planned = match element {
            ElementKind::Edge => plan_with(
                g().e_with_label_where(label, Predicate::eq(prop, Expr::param("tenant")))
                    .text_search_with(
                        label,
                        "body",
                        "alpha".to_string(),
                        10usize,
                        Some(PropertyInput::param("tenant")),
                    ),
                catalog,
                params,
            ),
            ElementKind::Node => plan_with(
                g().n_with_label_where(label, Predicate::eq(prop, Expr::param("tenant")))
                    .text_search_with(
                        label,
                        "body",
                        "alpha".to_string(),
                        10usize,
                        Some(PropertyInput::param("tenant")),
                    ),
                catalog,
                params,
            ),
        };
        assert_restricted(&planned);
    }
}
