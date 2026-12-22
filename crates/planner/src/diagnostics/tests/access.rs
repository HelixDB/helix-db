use super::support::{name, plan, plan_batch};
use crate::{catalog, context, diagnostics, properties};
use helix_ast::batch::read_batch;
use helix_ast::expr::Predicate;
use helix_ast::hybrid::{HybridTextArm, HybridVectorArm, RrfK};
use helix_ast::query::QueryValue;
use helix_ast::traversal::g;
use helix_ast::value::{PropertyInput, PropertyValue};

fn ctx_with_indexes(indexes: catalog::IndexCatalogSnapshot) -> context::PlannerContext {
    context::PlannerContext {
        indexes,
        ..context::PlannerContext::default()
    }
}

fn edge_non_unique_stable_key() -> catalog::IndexCatalogSnapshot {
    catalog::IndexCatalogSnapshot::default()
        .with_edge_eq(catalog::ScopedPropertyKey::try_new("REL", "stableKey").unwrap())
}

fn node_non_unique_stable_key() -> catalog::IndexCatalogSnapshot {
    catalog::IndexCatalogSnapshot::default()
        .with_node_eq(catalog::ScopedPropertyKey::try_new("Passage", "stableKey").unwrap())
}

fn edge_unique_stable_key() -> catalog::IndexCatalogSnapshot {
    let mut indexes = catalog::IndexCatalogSnapshot::default()
        .with_edge_eq(catalog::ScopedPropertyKey::try_new("REL", "namespace").unwrap());
    indexes.edge_eq.insert(
        catalog::ScopedPropertyKey::try_new("REL", "stableKey").unwrap(),
        catalog::EdgeEqualityIndexMeta::try_new("rel-stable-key-unique")
            .unwrap()
            .with_uniqueness(catalog::IndexUniqueness::Unique),
    );
    indexes
}

#[test]
fn chained_has_edge_lookup_reports_scan_vs_indexed_access_and_residual() {
    let query = g()
        .e_with_label("REL")
        .has("namespace", "ns-alpha")
        .has("stableKey", "key-42");

    let unindexed = plan(query.clone(), &context::PlannerContext::default());
    assert_eq!(
        unindexed.diagnostics().accesses,
        vec![diagnostics::AccessDiagnostic {
            element: catalog::ElementKind::Edge,
            label: Some(name("REL")),
            strategy: diagnostics::AccessStrategy::LabelScan,
            bounded: false,
            indexes: Vec::new(),
            residual_predicates: vec!["namespace = ?".to_owned(), "stableKey = ?".to_owned()],
            residual_properties: diagnostics::PredicatePropertySet::new([
                name("namespace"),
                name("stableKey"),
            ]),
        }]
    );
    assert!(!unindexed.diagnostics().accesses[0].uses_index());

    let indexed = plan(
        query.clone(),
        &ctx_with_indexes(edge_non_unique_stable_key()),
    );
    assert_eq!(
        indexed.diagnostics().accesses,
        vec![diagnostics::AccessDiagnostic {
            element: catalog::ElementKind::Edge,
            label: Some(name("REL")),
            strategy: diagnostics::AccessStrategy::EqualityIndex,
            bounded: false,
            indexes: vec![diagnostics::SelectedIndex::Equality {
                property: name("stableKey"),
                unique: false,
            }],
            residual_predicates: vec!["namespace = ?".to_owned()],
            residual_properties: diagnostics::PredicatePropertySet::new([name("namespace")]),
        }]
    );
    assert!(indexed.diagnostics().accesses[0].uses_index());

    let unique = plan(query.clone(), &ctx_with_indexes(edge_unique_stable_key()));
    assert_eq!(
        unique.diagnostics().accesses,
        vec![diagnostics::AccessDiagnostic {
            element: catalog::ElementKind::Edge,
            label: Some(name("REL")),
            strategy: diagnostics::AccessStrategy::UniqueEqualityIndex,
            bounded: false,
            indexes: vec![diagnostics::SelectedIndex::Equality {
                property: name("stableKey"),
                unique: true,
            }],
            residual_predicates: vec!["namespace = ?".to_owned()],
            residual_properties: diagnostics::PredicatePropertySet::new([name("namespace")]),
        }]
    );

    let both_non_unique = edge_non_unique_stable_key()
        .with_edge_eq(catalog::ScopedPropertyKey::try_new("REL", "namespace").unwrap());
    let intersected = plan(query, &ctx_with_indexes(both_non_unique));
    assert_eq!(
        intersected.diagnostics().accesses,
        vec![diagnostics::AccessDiagnostic {
            element: catalog::ElementKind::Edge,
            label: Some(name("REL")),
            strategy: diagnostics::AccessStrategy::IndexIntersection,
            bounded: false,
            indexes: vec![
                diagnostics::SelectedIndex::Equality {
                    property: name("namespace"),
                    unique: false,
                },
                diagnostics::SelectedIndex::Equality {
                    property: name("stableKey"),
                    unique: false,
                },
            ],
            residual_predicates: Vec::new(),
            residual_properties: diagnostics::PredicatePropertySet::default(),
        }]
    );
}

#[test]
fn membership_filters_for_edges_and_nodes_use_index_and_keep_namespace_residual() {
    let literal_edge =
        g().e_with_label("REL")
            .has("namespace", "ns-alpha")
            .where_(Predicate::is_in(
                "stableKey",
                PropertyValue::StringArray(vec!["k-1".into(), "k-2".into()]),
            ));
    let literal_node = g()
        .n_with_label("Passage")
        .has("namespace", "ns-alpha")
        .where_(Predicate::is_in(
            "stableKey",
            PropertyValue::StringArray(vec!["k-1".into(), "k-2".into()]),
        ));

    let edge_unindexed = plan(literal_edge.clone(), &context::PlannerContext::default());
    assert_eq!(
        edge_unindexed.diagnostics().accesses[0].strategy,
        diagnostics::AccessStrategy::LabelScan
    );
    assert_eq!(
        edge_unindexed.diagnostics().accesses[0].residual_predicates,
        vec!["namespace = ?", "stableKey IN (?)"]
    );

    let edge_indexed = plan(
        literal_edge,
        &ctx_with_indexes(edge_non_unique_stable_key()),
    );
    assert_eq!(
        edge_indexed.diagnostics().accesses,
        vec![diagnostics::AccessDiagnostic {
            element: catalog::ElementKind::Edge,
            label: Some(name("REL")),
            strategy: diagnostics::AccessStrategy::EqualityIndex,
            bounded: false,
            indexes: vec![diagnostics::SelectedIndex::Equality {
                property: name("stableKey"),
                unique: false,
            }],
            residual_predicates: vec!["namespace = ?".to_owned()],
            residual_properties: diagnostics::PredicatePropertySet::new([name("namespace")]),
        }]
    );

    let node_indexed = plan(
        literal_node,
        &ctx_with_indexes(node_non_unique_stable_key()),
    );
    assert_eq!(
        node_indexed.diagnostics().accesses,
        vec![diagnostics::AccessDiagnostic {
            element: catalog::ElementKind::Node,
            label: Some(name("Passage")),
            strategy: diagnostics::AccessStrategy::EqualityIndex,
            bounded: false,
            indexes: vec![diagnostics::SelectedIndex::Equality {
                property: name("stableKey"),
                unique: false,
            }],
            residual_predicates: vec!["namespace = ?".to_owned()],
            residual_properties: diagnostics::PredicatePropertySet::new([name("namespace")]),
        }]
    );

    let param_edge = g()
        .e_with_label("REL")
        .has("namespace", "ns-alpha")
        .where_(Predicate::is_in_param("stableKey", "keys"));
    let bound_ctx = context::PlannerContext {
        indexes: edge_non_unique_stable_key(),
        params: context::ParamBindings::default()
            .with_query_value(
                name("keys"),
                QueryValue::Array(vec![
                    QueryValue::String("k-1".into()),
                    QueryValue::String("k-2".into()),
                ]),
            )
            .into(),
        ..context::PlannerContext::default()
    };
    let bound_param = plan(param_edge.clone(), &bound_ctx);
    assert_eq!(
        bound_param.diagnostics().accesses[0].strategy,
        diagnostics::AccessStrategy::EqualityIndex
    );
    assert_eq!(
        bound_param.diagnostics().accesses[0].residual_predicates,
        vec!["namespace = ?"]
    );

    let late_bound = plan(param_edge, &ctx_with_indexes(edge_non_unique_stable_key()));
    assert_eq!(
        late_bound.diagnostics().accesses[0].strategy,
        diagnostics::AccessStrategy::EqualityIndex
    );
    assert_eq!(
        late_bound.diagnostics().accesses[0].residual_predicates,
        vec!["namespace = ?"]
    );
}

#[test]
fn count_terminals_report_the_same_access_choice_and_residual() {
    let batch = read_batch()
        .var_as(
            "point",
            g().e_with_label("REL")
                .has("namespace", "ns-alpha")
                .has("stableKey", "k-1")
                .count(),
        )
        .var_as(
            "membership",
            g().e_with_label("REL")
                .has("namespace", "ns-alpha")
                .where_(Predicate::is_in(
                    "stableKey",
                    PropertyValue::StringArray(vec!["k-1".into(), "k-2".into()]),
                ))
                .count(),
        )
        .returning(["point", "membership"]);

    let unindexed = plan_batch(&batch, &context::PlannerContext::default());
    assert_eq!(unindexed.diagnostics().accesses.len(), 2);
    assert!(unindexed
        .diagnostics()
        .accesses
        .iter()
        .all(|access| access.strategy == diagnostics::AccessStrategy::LabelScan));
    assert_eq!(
        unindexed.diagnostics().accesses[0].residual_predicates,
        vec!["namespace = ?", "stableKey = ?"]
    );
    assert_eq!(
        unindexed.diagnostics().accesses[1].residual_predicates,
        vec!["namespace = ?", "stableKey IN (?)"]
    );

    let indexed = plan_batch(&batch, &ctx_with_indexes(edge_non_unique_stable_key()));
    assert_eq!(indexed.diagnostics().accesses.len(), 2);
    for access in &indexed.diagnostics().accesses {
        assert_eq!(access.strategy, diagnostics::AccessStrategy::EqualityIndex);
        assert_eq!(
            access.indexes,
            vec![diagnostics::SelectedIndex::Equality {
                property: name("stableKey"),
                unique: false,
            }]
        );
        assert_eq!(access.residual_predicates, vec!["namespace = ?"]);
    }
}

#[test]
fn access_diagnostics_redact_literals_and_parameter_names() {
    let ctx = context::PlannerContext {
        params: context::ParamBindings::default()
            .with_value(name("secret_param_name"), "secret-param-value")
            .into(),
        ..context::PlannerContext::default()
    };
    let output = plan(
        g().e_with_label("REL")
            .has("namespace", "secret-namespace-literal")
            .where_(Predicate::eq_param("stableKey", "secret_param_name")),
        &ctx,
    );
    let encoded = serde_json::to_string(output.diagnostics()).unwrap();
    for secret in [
        "secret_param_name",
        "secret-param-value",
        "secret-namespace-literal",
    ] {
        assert!(!encoded.contains(secret), "leaked `{secret}`: {encoded}");
    }
    assert_eq!(
        output.diagnostics().accesses[0].residual_predicates,
        vec!["namespace = ?", "stableKey = ?"]
    );
}

#[test]
fn count_after_expand_does_not_attach_post_expand_filter_to_source_access() {
    let indexes = catalog::IndexCatalogSnapshot::default()
        .with_node_eq(catalog::ScopedPropertyKey::try_new("Group", "slug").unwrap());
    let output = plan(
        g().n_with_label("Group")
            .has("slug", "g1")
            .out(Some("HAS_ATTR"))
            .where_(Predicate::gte("rank", 3_i64))
            .count(),
        &ctx_with_indexes(indexes),
    );
    assert_eq!(
        output.diagnostics().accesses,
        vec![diagnostics::AccessDiagnostic {
            element: catalog::ElementKind::Node,
            label: Some(name("Group")),
            strategy: diagnostics::AccessStrategy::EqualityIndex,
            bounded: false,
            indexes: vec![diagnostics::SelectedIndex::Equality {
                property: name("slug"),
                unique: false,
            }],
            residual_predicates: Vec::new(),
            residual_properties: diagnostics::PredicatePropertySet::default(),
        }]
    );
}

#[test]
fn count_union_with_branch_local_filter_keeps_branch_sites_separate() {
    let indexes = catalog::IndexCatalogSnapshot::default()
        .with_node_eq(catalog::ScopedPropertyKey::try_new("Item", "p0").unwrap())
        .with_node_eq(catalog::ScopedPropertyKey::try_new("Item", "p1").unwrap());
    let output = plan(
        g().n_with_label("Item")
            .where_(Predicate::or(vec![
                Predicate::and(vec![
                    Predicate::eq("p0", 0_i64),
                    Predicate::eq("keep", 1_i64),
                ]),
                Predicate::eq("p1", 0_i64),
            ]))
            .count(),
        &ctx_with_indexes(indexes),
    );
    assert_eq!(output.diagnostics().accesses.len(), 2);
    let mut by_property = std::collections::BTreeMap::new();
    for access in &output.diagnostics().accesses {
        assert_eq!(access.strategy, diagnostics::AccessStrategy::EqualityIndex);
        assert_eq!(access.indexes.len(), 1);
        let diagnostics::SelectedIndex::Equality { property, .. } = &access.indexes[0] else {
            panic!("expected equality index, got {:?}", access.indexes);
        };
        by_property.insert(property.as_ref(), access.residual_predicates.clone());
    }
    assert_eq!(by_property.get("p0"), Some(&vec!["keep = ?".to_owned()]));
    assert_eq!(by_property.get("p1"), Some(&Vec::new()));
}

fn hybrid_search_indexes() -> catalog::IndexCatalogSnapshot {
    catalog::IndexCatalogSnapshot::default()
        .with_vector(
            catalog::SearchIndexKey::try_new(catalog::ElementKind::Node, "Doc", "embedding")
                .unwrap(),
            catalog::SearchIndexScope::Unscoped,
        )
        .with_text(
            catalog::SearchIndexKey::try_new(catalog::ElementKind::Node, "Doc", "body").unwrap(),
            catalog::SearchIndexScope::Unscoped,
        )
        .with_vector(
            catalog::SearchIndexKey::try_new(catalog::ElementKind::Edge, "MENTIONS", "embedding")
                .unwrap(),
            catalog::SearchIndexScope::Unscoped,
        )
        .with_text(
            catalog::SearchIndexKey::try_new(catalog::ElementKind::Edge, "MENTIONS", "body")
                .unwrap(),
            catalog::SearchIndexScope::Unscoped,
        )
        .with_vector(
            catalog::SearchIndexKey::try_new(catalog::ElementKind::Node, "OrgDoc", "embedding")
                .unwrap(),
            catalog::SearchIndexScope::try_new(Some("org")).unwrap(),
        )
        .with_text(
            catalog::SearchIndexKey::try_new(catalog::ElementKind::Node, "OrgDoc", "body").unwrap(),
            catalog::SearchIndexScope::try_new(Some("org")).unwrap(),
        )
        .with_node_eq(catalog::ScopedPropertyKey::try_new("Doc", "category").unwrap())
}

#[test]
fn hybrid_search_sources_report_both_indexes_residuals_and_redaction() {
    let ctx = ctx_with_indexes(hybrid_search_indexes());
    let vector_arm = HybridVectorArm::new("embedding", vec![91_827.125_f32, 72_611.5], 8);
    let text_arm = HybridTextArm::new("body", "secret-hybrid-query-token", 8);

    let node_plan = plan(
        g().hybrid_search_nodes(
            "Doc",
            vector_arm.clone(),
            text_arm.clone(),
            5usize,
            RrfK::DEFAULT,
            None,
        )
        .where_(Predicate::gt("$rrf_score", 0.01)),
        &ctx,
    );
    assert_eq!(
        node_plan.diagnostics().accesses,
        vec![diagnostics::AccessDiagnostic {
            element: catalog::ElementKind::Node,
            label: Some(name("Doc")),
            strategy: diagnostics::AccessStrategy::HybridSearch,
            bounded: false,
            indexes: vec![
                diagnostics::SelectedIndex::Vector {
                    property: name("embedding"),
                },
                diagnostics::SelectedIndex::Text {
                    property: name("body"),
                },
            ],
            residual_predicates: vec!["$rrf_score > ?".to_owned()],
            residual_properties: diagnostics::PredicatePropertySet::new([name("$rrf_score")]),
        }]
    );
    assert!(node_plan.diagnostics().accesses[0].uses_index());

    let edge_plan = plan(
        g().hybrid_search_edges(
            "MENTIONS",
            vector_arm.clone(),
            text_arm.clone(),
            5usize,
            RrfK::DEFAULT,
            None,
        )
        .count(),
        &ctx,
    );
    assert_eq!(
        edge_plan.diagnostics().accesses,
        vec![diagnostics::AccessDiagnostic {
            element: catalog::ElementKind::Edge,
            label: Some(name("MENTIONS")),
            strategy: diagnostics::AccessStrategy::HybridSearch,
            bounded: false,
            indexes: vec![
                diagnostics::SelectedIndex::Vector {
                    property: name("embedding"),
                },
                diagnostics::SelectedIndex::Text {
                    property: name("body"),
                },
            ],
            residual_predicates: Vec::new(),
            residual_properties: diagnostics::PredicatePropertySet::default(),
        }]
    );

    let scoped_plan = plan(
        g().hybrid_search_nodes(
            "OrgDoc",
            vector_arm,
            text_arm,
            5usize,
            RrfK::DEFAULT,
            Some(PropertyInput::from("secret-tenant-acme")),
        ),
        &ctx,
    );
    let encoded = serde_json::to_string(scoped_plan.diagnostics()).unwrap();
    for secret in [
        "secret-hybrid-query-token",
        "secret-tenant-acme",
        "91827.125",
        "72611.5",
    ] {
        assert!(!encoded.contains(secret), "leaked `{secret}`: {encoded}");
    }
    assert_eq!(
        scoped_plan.diagnostics().accesses[0].strategy,
        diagnostics::AccessStrategy::HybridSearch
    );
}

#[test]
fn restricted_hybrid_search_reports_prefilter_and_post_search_residuals_separately() {
    let ctx = ctx_with_indexes(hybrid_search_indexes());
    let vector_arm = HybridVectorArm::new("embedding", vec![1.0_f32, 0.0], 6);
    let text_arm = HybridTextArm::new("body", "graph", 6);

    let prefiltered_nodes = plan(
        g().n_with_label("Doc")
            .has("category", "tech")
            .has("lang", "en")
            .hybrid_search(
                "Doc",
                vector_arm.clone(),
                text_arm.clone(),
                4usize,
                RrfK::DEFAULT,
                None,
            )
            .where_(Predicate::gt("$rrf_score", 0.02)),
        &ctx,
    );
    assert_eq!(
        prefiltered_nodes.diagnostics().accesses,
        vec![
            diagnostics::AccessDiagnostic {
                element: catalog::ElementKind::Node,
                label: Some(name("Doc")),
                strategy: diagnostics::AccessStrategy::EqualityIndex,
                bounded: false,
                indexes: vec![diagnostics::SelectedIndex::Equality {
                    property: name("category"),
                    unique: false,
                }],
                residual_predicates: vec!["lang = ?".to_owned()],
                residual_properties: diagnostics::PredicatePropertySet::new([name("lang")]),
            },
            diagnostics::AccessDiagnostic {
                element: catalog::ElementKind::Node,
                label: Some(name("Doc")),
                strategy: diagnostics::AccessStrategy::RestrictedHybridSearch,
                bounded: false,
                indexes: vec![
                    diagnostics::SelectedIndex::Vector {
                        property: name("embedding"),
                    },
                    diagnostics::SelectedIndex::Text {
                        property: name("body"),
                    },
                ],
                residual_predicates: vec!["$rrf_score > ?".to_owned()],
                residual_properties: diagnostics::PredicatePropertySet::new([name("$rrf_score")]),
            },
        ]
    );
    assert!(prefiltered_nodes.diagnostics().accesses[1].uses_index());

    let prefiltered_edges = plan(
        g().e_with_label("MENTIONS")
            .hybrid_search(
                "MENTIONS",
                vector_arm.clone(),
                text_arm.clone(),
                4usize,
                RrfK::DEFAULT,
                None,
            )
            .where_(Predicate::gte("weight", 2_i64)),
        &ctx,
    );
    assert_eq!(
        prefiltered_edges.diagnostics().accesses,
        vec![
            diagnostics::AccessDiagnostic {
                element: catalog::ElementKind::Edge,
                label: Some(name("MENTIONS")),
                strategy: diagnostics::AccessStrategy::LabelScan,
                bounded: false,
                indexes: Vec::new(),
                residual_predicates: Vec::new(),
                residual_properties: diagnostics::PredicatePropertySet::default(),
            },
            diagnostics::AccessDiagnostic {
                element: catalog::ElementKind::Edge,
                label: Some(name("MENTIONS")),
                strategy: diagnostics::AccessStrategy::RestrictedHybridSearch,
                bounded: false,
                indexes: vec![
                    diagnostics::SelectedIndex::Vector {
                        property: name("embedding"),
                    },
                    diagnostics::SelectedIndex::Text {
                        property: name("body"),
                    },
                ],
                residual_predicates: vec!["weight >= ?".to_owned()],
                residual_properties: diagnostics::PredicatePropertySet::new([name("weight")]),
            },
        ]
    );

    let after_expand = plan(
        g().n_with_label("Group")
            .out(Some("HAS_DOC"))
            .hybrid_search("Doc", vector_arm, text_arm, 4usize, RrfK::DEFAULT, None)
            .where_(Predicate::eq("published", true)),
        &ctx,
    );
    assert_eq!(
        after_expand.diagnostics().accesses,
        vec![
            diagnostics::AccessDiagnostic {
                element: catalog::ElementKind::Node,
                label: Some(name("Group")),
                strategy: diagnostics::AccessStrategy::LabelScan,
                bounded: false,
                indexes: Vec::new(),
                residual_predicates: Vec::new(),
                residual_properties: diagnostics::PredicatePropertySet::default(),
            },
            diagnostics::AccessDiagnostic {
                element: catalog::ElementKind::Node,
                label: Some(name("Doc")),
                strategy: diagnostics::AccessStrategy::RestrictedHybridSearch,
                bounded: false,
                indexes: vec![
                    diagnostics::SelectedIndex::Vector {
                        property: name("embedding"),
                    },
                    diagnostics::SelectedIndex::Text {
                        property: name("body"),
                    },
                ],
                residual_predicates: vec!["published = ?".to_owned()],
                residual_properties: diagnostics::PredicatePropertySet::new([name("published")]),
            },
        ]
    );
}

#[test]
fn point_id_filters_report_point_lookup_including_multi_batch_concat_and_counts() {
    let mut ctx = context::PlannerContext {
        params: context::ParamBindings::default()
            .with_value(name("secret_id_param"), PropertyValue::I64(42))
            .with_value(
                name("secret_ids_param"),
                PropertyValue::I64Array(vec![7, 5, 9]),
            )
            .into(),
        ..context::PlannerContext::default()
    };
    ctx.storage.close_key_multi_get_batch = properties::PositiveUsize::at_least_one(16);

    let single_unlabeled = plan(
        g().n_where(Predicate::eq_param("$id", "secret_id_param")),
        &ctx,
    );
    assert_eq!(
        single_unlabeled.diagnostics().accesses,
        vec![diagnostics::AccessDiagnostic {
            element: catalog::ElementKind::Node,
            label: None,
            strategy: diagnostics::AccessStrategy::PointLookup,
            bounded: true,
            indexes: Vec::new(),
            residual_predicates: Vec::new(),
            residual_properties: diagnostics::PredicatePropertySet::default(),
        }]
    );
    let encoded = serde_json::to_string(single_unlabeled.diagnostics()).unwrap();
    assert!(!encoded.contains("secret_id_param"), "{encoded}");

    let labeled_list = plan(
        g().n_with_label_where(
            "User",
            Predicate::and(vec![
                Predicate::is_in_param("$id", "secret_ids_param"),
                Predicate::eq("active", true),
            ]),
        ),
        &ctx,
    );
    assert_eq!(
        labeled_list.diagnostics().accesses,
        vec![diagnostics::AccessDiagnostic {
            element: catalog::ElementKind::Node,
            label: None,
            strategy: diagnostics::AccessStrategy::PointLookup,
            bounded: true,
            indexes: Vec::new(),
            residual_predicates: vec!["active = ?".to_owned(), "$label = ?".to_owned()],
            residual_properties: diagnostics::PredicatePropertySet::new([name("active")]),
        }]
    );

    let multi_batch_ids: Vec<i64> = (1..=64).collect();
    let multi_batch_edges = plan(
        g().e_with_label_where(
            "FOLLOWS",
            Predicate::and(vec![
                Predicate::is_in("$id", PropertyValue::I64Array(multi_batch_ids)),
                Predicate::gte("weight", 1_i64),
            ]),
        ),
        &ctx,
    );
    assert_eq!(
        multi_batch_edges.diagnostics().accesses,
        vec![diagnostics::AccessDiagnostic {
            element: catalog::ElementKind::Edge,
            label: None,
            strategy: diagnostics::AccessStrategy::PointLookup,
            bounded: true,
            indexes: Vec::new(),
            residual_predicates: vec!["weight >= ?".to_owned(), "$label = ?".to_owned()],
            residual_properties: diagnostics::PredicatePropertySet::new([name("weight")]),
        }]
    );

    let labeled_count = plan(
        g().n_with_label_where(
            "User",
            Predicate::is_in("$id", PropertyValue::I64Array(vec![1, 2, 3])),
        )
        .count(),
        &ctx,
    );
    assert_eq!(
        labeled_count.diagnostics().accesses,
        vec![diagnostics::AccessDiagnostic {
            element: catalog::ElementKind::Node,
            label: None,
            strategy: diagnostics::AccessStrategy::PointLookup,
            bounded: true,
            indexes: Vec::new(),
            residual_predicates: vec!["$label = ?".to_owned()],
            residual_properties: diagnostics::PredicatePropertySet::default(),
        }]
    );

    let unlabeled_count = plan(
        g().e_where(Predicate::is_in(
            "$id",
            PropertyValue::I64Array(vec![10, 20]),
        ))
        .count(),
        &ctx,
    );
    assert_eq!(
        unlabeled_count.diagnostics().accesses,
        vec![diagnostics::AccessDiagnostic {
            element: catalog::ElementKind::Edge,
            label: None,
            strategy: diagnostics::AccessStrategy::PointLookup,
            bounded: true,
            indexes: Vec::new(),
            residual_predicates: Vec::new(),
            residual_properties: diagnostics::PredicatePropertySet::default(),
        }]
    );
}
