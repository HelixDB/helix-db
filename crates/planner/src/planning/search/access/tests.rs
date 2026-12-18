use helix_ast::expr::StreamBound;
use helix_ast::value::{PropertyInput, PropertyValue};

use super::*;
use crate::{catalog, error, ir};

fn search_key(
    element: catalog::ElementKind,
    label: &str,
    property: &str,
) -> catalog::SearchIndexKey {
    catalog::SearchIndexKey::try_new(element, label, property).unwrap()
}

fn indexes() -> catalog::IndexCatalogSnapshot {
    catalog::IndexCatalogSnapshot::default()
        .with_vector(
            search_key(catalog::ElementKind::Node, "Doc", "embedding"),
            catalog::SearchIndexScope::Unscoped,
        )
        .with_text(
            search_key(catalog::ElementKind::Node, "Doc", "body"),
            catalog::SearchIndexScope::Unscoped,
        )
        .with_vector(
            search_key(catalog::ElementKind::Edge, "MENTIONS", "embedding"),
            catalog::SearchIndexScope::Unscoped,
        )
        .with_text(
            search_key(catalog::ElementKind::Edge, "MENTIONS", "body"),
            catalog::SearchIndexScope::try_new(Some("tenant_id")).unwrap(),
        )
}

fn vector_input() -> PropertyInput {
    PropertyInput::from(PropertyValue::F32Array(vec![0.1, 0.2]))
}

#[test]
fn search_access_builders_validate_all_element_and_search_families() {
    let node_vector = node_vector_search(
        &indexes(),
        "Doc",
        "embedding",
        None,
        &vector_input(),
        &StreamBound::Literal(10),
    )
    .unwrap();
    assert!(matches!(
        node_vector.plan,
        ir::NodeAccessPlan::VectorSearch { .. }
    ));
    assert_eq!(node_vector.index_id.as_ref(), "vector:node:Doc:embedding");

    let node_text = node_text_search(
        &indexes(),
        "Doc",
        "body",
        None,
        &PropertyInput::from("needle"),
        &StreamBound::Literal(4),
    )
    .unwrap();
    assert!(matches!(
        node_text.plan,
        ir::NodeAccessPlan::TextSearch { .. }
    ));
    assert_eq!(node_text.index_id.as_ref(), "text:node:Doc:body");

    let edge_vector = edge_vector_search(
        &indexes(),
        "MENTIONS",
        "embedding",
        None,
        &vector_input(),
        &StreamBound::Literal(2),
    )
    .unwrap();
    assert!(matches!(
        edge_vector.plan,
        ir::EdgeAccessPlan::VectorSearch { .. }
    ));
    assert_eq!(
        edge_vector.index_id.as_ref(),
        "vector:edge:MENTIONS:embedding"
    );

    let edge_text = edge_text_search(
        &indexes(),
        "MENTIONS",
        "body",
        Some(&PropertyInput::from("tenant-a")),
        &PropertyInput::from("needle"),
        &StreamBound::Literal(3),
    )
    .unwrap();
    match edge_text.plan {
        ir::EdgeAccessPlan::TextSearch { index, .. } => {
            assert_eq!(edge_text.index_id.as_ref(), "text:edge:MENTIONS:body");
            assert!(matches!(
                index.tenant,
                ir::SearchTenantPlan::ScopedValue { .. }
            ));
        }
        other => panic!("expected edge text search, got {other:?}"),
    }
}

#[test]
fn search_access_builders_report_catalog_and_name_errors() {
    let missing = node_text_search(
        &catalog::IndexCatalogSnapshot::default(),
        "Doc",
        "body",
        None,
        &PropertyInput::from("needle"),
        &StreamBound::Literal(3),
    )
    .unwrap_err();
    assert!(matches!(
        missing,
        error::PlannerError::MissingSearchIndex {
            element: catalog::ElementKind::Node,
            kind: catalog::SearchIndexKind::Text,
            ..
        }
    ));

    let invalid_name = edge_vector_search(
        &indexes(),
        "",
        "embedding",
        None,
        &vector_input(),
        &StreamBound::Literal(3),
    )
    .unwrap_err();
    assert!(matches!(
        invalid_name,
        error::PlannerError::InvalidEmptyName {
            field: ir::NameField::Label
        }
    ));
}

mod hybrid {
    use helix_ast::error_code::QueryErrorCode as Code;
    use helix_ast::expr::{Expr, StreamBound};
    use helix_ast::hybrid::{HybridTextArm, HybridVectorArm, RrfK};
    use helix_ast::value::{PropertyInput, PropertyValue};

    use super::super::*;
    use super::search_key;
    use crate::{catalog, error, ir};

    fn tenant(property: &str) -> catalog::SearchIndexScope {
        catalog::SearchIndexScope::try_new(Some(property)).unwrap()
    }

    /// `Doc` nodes and `MENTIONS` edges with unscoped `embedding`/`body`
    /// indexes; `Org` nodes with both indexes scoped by `org`; `Mixed` nodes
    /// with the vector index scoped by `org` and the text index by `tenant`;
    /// `Half` nodes with only the vector index scoped.
    fn indexes() -> catalog::IndexCatalogSnapshot {
        let both =
            |snapshot: catalog::IndexCatalogSnapshot, element, label, vector_scope, text_scope| {
                snapshot
                    .with_vector(search_key(element, label, "embedding"), vector_scope)
                    .with_text(search_key(element, label, "body"), text_scope)
            };
        let unscoped = || catalog::SearchIndexScope::Unscoped;
        let snapshot = both(
            catalog::IndexCatalogSnapshot::default(),
            catalog::ElementKind::Node,
            "Doc",
            unscoped(),
            unscoped(),
        );
        let snapshot = both(
            snapshot,
            catalog::ElementKind::Edge,
            "MENTIONS",
            unscoped(),
            unscoped(),
        );
        let snapshot = both(
            snapshot,
            catalog::ElementKind::Node,
            "Org",
            tenant("org"),
            tenant("org"),
        );
        let snapshot = both(
            snapshot,
            catalog::ElementKind::Node,
            "Mixed",
            tenant("org"),
            tenant("tenant"),
        );
        both(
            snapshot,
            catalog::ElementKind::Node,
            "Half",
            tenant("org"),
            unscoped(),
        )
    }

    fn vector(k: impl Into<StreamBound>) -> HybridVectorArm {
        HybridVectorArm::with("embedding", PropertyValue::F32Array(vec![1.0, 0.0]), k)
    }

    fn text(k: impl Into<StreamBound>) -> HybridTextArm {
        HybridTextArm::with("body", PropertyValue::from("graph"), k)
    }

    fn node(
        label: &str,
        tenant_value: Option<&PropertyInput>,
        vector: &HybridVectorArm,
        text: &HybridTextArm,
        limit: impl Into<StreamBound>,
    ) -> Result<ir::HybridSearchPlan, error::PlannerError> {
        node_hybrid_search(
            &indexes(),
            HybridSearchAst {
                label,
                tenant_value,
                vector,
                text,
                rrf_k: RrfK::DEFAULT,
                limit: &limit.into(),
            },
        )
    }

    fn literal(value: usize) -> ir::SearchLimitPlan {
        ir::SearchLimitPlan::new(StreamBound::Literal(value)).unwrap()
    }

    #[test]
    fn node_and_edge_builders_carry_both_arms() {
        let vector = vector(3);
        let text = text(4);
        let step = |label| HybridSearchAst {
            label,
            tenant_value: None,
            vector: &vector,
            text: &text,
            rrf_k: RrfK::new(10).unwrap(),
            limit: &StreamBound::Literal(5),
        };
        for (plan, label, element) in [
            (
                node_hybrid_search(&indexes(), step("Doc")).unwrap(),
                "Doc",
                "node",
            ),
            (
                edge_hybrid_search(&indexes(), step("MENTIONS")).unwrap(),
                "MENTIONS",
                "edge",
            ),
        ] {
            assert_eq!(plan.label().as_ref(), label);
            assert_eq!(plan.rrf_k(), RrfK::new(10).unwrap());
            assert_eq!(plan.limit(), &literal(5));
            assert_eq!(plan.hard_upper_bound(), Some(5));
            let [ir::RankArmRef::Vector(vector), ir::RankArmRef::Text(text)] = plan.arms() else {
                panic!("arms must be [vector, text]");
            };
            assert_eq!(vector.property.as_ref(), "embedding");
            assert_eq!(
                vector.index.index_id.as_ref(),
                format!("vector:{element}:{label}:embedding")
            );
            assert_eq!(vector.index.tenant, ir::SearchTenantPlan::Unscoped);
            assert_eq!(vector.k, literal(3));
            assert_eq!(text.property.as_ref(), "body");
            assert_eq!(
                text.index.index_id.as_ref(),
                format!("text:{element}:{label}:body")
            );
            assert_eq!(text.index.tenant, ir::SearchTenantPlan::Unscoped);
            assert_eq!(text.k, literal(4));
        }

        // Edge arms look up edge indexes only.
        assert!(matches!(
            edge_hybrid_search(&indexes(), step("Doc")),
            Err(error::PlannerError::MissingSearchIndex {
                element: catalog::ElementKind::Edge,
                kind: catalog::SearchIndexKind::Vector,
                ..
            })
        ));
        assert!(matches!(
            edge_hybrid_search(
                &catalog::IndexCatalogSnapshot::default().with_vector(
                    search_key(catalog::ElementKind::Edge, "MENTIONS", "embedding"),
                    catalog::SearchIndexScope::Unscoped,
                ),
                step("MENTIONS"),
            ),
            Err(error::PlannerError::MissingSearchIndex {
                element: catalog::ElementKind::Edge,
                kind: catalog::SearchIndexKind::Text,
                ..
            })
        ));
    }

    #[test]
    fn both_arms_bind_the_same_tenant() {
        let tenant_value = PropertyInput::from("acme");
        let plan = node("Org", Some(&tenant_value), &vector(2), &text(2), 2).unwrap();
        let [ir::RankArmRef::Vector(vector_arm), ir::RankArmRef::Text(text_arm)] = plan.arms()
        else {
            panic!("arms must be [vector, text]");
        };
        assert!(matches!(
            &vector_arm.index.tenant,
            ir::SearchTenantPlan::ScopedValue { property, .. } if property.as_ref() == "org"
        ));
        assert_eq!(vector_arm.index.tenant, text_arm.index.tenant);

        // Without a value both arms plan as scoped; the executor rejects it.
        let plan = node("Org", None, &vector(2), &text(2), 2).unwrap();
        let [ir::RankArmRef::Vector(vector_arm), ir::RankArmRef::Text(text_arm)] = plan.arms()
        else {
            panic!("arms must be [vector, text]");
        };
        assert!(matches!(
            vector_arm.index.tenant,
            ir::SearchTenantPlan::Scoped { .. }
        ));
        assert_eq!(vector_arm.index.tenant, text_arm.index.tenant);

        // A runtime tenant stays an expression.
        let param = PropertyInput::from(Expr::param("tenant"));
        assert!(node("Org", Some(&param), &vector(2), &text(2), 2).is_ok());
    }

    #[test]
    fn runtime_counts_stay_expressions() {
        let plan = node(
            "Doc",
            None,
            &vector(Expr::param("kv")),
            &text(Expr::param("kt")),
            Expr::param("limit"),
        )
        .unwrap();
        let [ir::RankArmRef::Vector(vector_arm), ir::RankArmRef::Text(text_arm)] = plan.arms()
        else {
            panic!("arms must be [vector, text]");
        };
        assert!(matches!(vector_arm.k, ir::SearchLimitPlan::Expr(_)));
        assert!(matches!(text_arm.k, ir::SearchLimitPlan::Expr(_)));
        assert!(matches!(plan.limit(), ir::SearchLimitPlan::Expr(_)));
        assert_eq!(plan.hard_upper_bound(), None);
    }

    #[test]
    fn every_invalid_step_has_an_exact_error_and_code() {
        let tenant_value = PropertyInput::from("acme");
        let null_tenant = PropertyInput::from(PropertyValue::Null);
        let hybrid = error::PlannerError::InvalidHybridSearch;
        let cases: Vec<(
            &str,
            Result<ir::HybridSearchPlan, error::PlannerError>,
            error::PlannerError,
            Code,
        )> = vec![
            (
                "vector k 0",
                node("Doc", None, &vector(0), &text(1), 1),
                error::PlannerError::InvalidSearchResultCount {
                    kind: catalog::SearchIndexKind::Vector,
                    actual: 0,
                },
                Code::InvalidSearchResultCount,
            ),
            (
                "text k 801",
                node("Doc", None, &vector(1), &text(801), 1),
                hybrid(ir::HybridSearchPlanError::ArmCountExceeded {
                    kind: catalog::SearchIndexKind::Text,
                    actual: 801,
                }),
                Code::InvalidSearchResultCount,
            ),
            (
                "limit 0",
                node("Doc", None, &vector(1), &text(1), 0),
                hybrid(ir::HybridSearchPlanError::NonPositiveLimit),
                Code::InvalidSearchResultCount,
            ),
            (
                "limit above k_v + k_t",
                node("Doc", None, &vector(5), &text(5), 11),
                hybrid(ir::HybridSearchPlanError::LimitExceedsArms {
                    limit: 11,
                    arms: 10,
                }),
                Code::InvalidSearchResultCount,
            ),
            (
                "literal limit 1601 over expression arms",
                node(
                    "Doc",
                    None,
                    &vector(Expr::param("kv")),
                    &text(Expr::param("kt")),
                    1601,
                ),
                hybrid(ir::HybridSearchPlanError::LimitExceedsArms {
                    limit: 1601,
                    arms: 1600,
                }),
                Code::InvalidSearchResultCount,
            ),
            (
                "literal limit 811 over one expression arm",
                node("Doc", None, &vector(Expr::param("k")), &text(10), 811),
                hybrid(ir::HybridSearchPlanError::LimitExceedsArms {
                    limit: 811,
                    arms: 810,
                }),
                Code::InvalidSearchResultCount,
            ),
            (
                "static non-integer limit",
                node("Doc", None, &vector(1), &text(1), Expr::val("ten")),
                hybrid(ir::HybridSearchPlanError::LimitExpression {
                    expected: ir::SearchLimitExpected::PositiveInteger,
                }),
                Code::InvalidSearchResultCountExpression,
            ),
            (
                "limit parameter with an empty name",
                node("Doc", None, &vector(1), &text(1), Expr::param("")),
                error::PlannerError::InvalidEmptyName {
                    field: ir::NameField::Param,
                },
                Code::InvalidEmptyName,
            ),
            (
                "missing vector index",
                node(
                    "Doc",
                    None,
                    &HybridVectorArm::new("missing", vec![1.0], 1),
                    &text(1),
                    1,
                ),
                error::PlannerError::MissingSearchIndex {
                    element: catalog::ElementKind::Node,
                    kind: catalog::SearchIndexKind::Vector,
                    label: ir::NonEmptyString::new("Doc").unwrap(),
                    property: ir::NonEmptyString::new("missing").unwrap(),
                },
                Code::IndexNotFound,
            ),
            (
                "missing text index",
                node(
                    "Doc",
                    None,
                    &vector(1),
                    &HybridTextArm::new("missing", "graph", 1),
                    1,
                ),
                error::PlannerError::MissingSearchIndex {
                    element: catalog::ElementKind::Node,
                    kind: catalog::SearchIndexKind::Text,
                    label: ir::NonEmptyString::new("Doc").unwrap(),
                    property: ir::NonEmptyString::new("missing").unwrap(),
                },
                Code::IndexNotFound,
            ),
            (
                "numeric text query",
                node(
                    "Doc",
                    None,
                    &vector(1),
                    &HybridTextArm::with("body", PropertyValue::I64(7), 1),
                    1,
                ),
                error::PlannerError::InvalidSearchInput {
                    kind: catalog::SearchIndexKind::Text,
                    expected: ir::SearchQueryInputExpected::NonEmptyString,
                },
                Code::InvalidSearchInput,
            ),
            (
                "empty query vector",
                node(
                    "Doc",
                    None,
                    &HybridVectorArm::new("embedding", Vec::new(), 1),
                    &text(1),
                    1,
                ),
                error::PlannerError::InvalidSearchInput {
                    kind: catalog::SearchIndexKind::Vector,
                    expected: ir::SearchQueryInputExpected::NonEmptyFiniteF32Array,
                },
                Code::InvalidSearchInput,
            ),
            (
                "tenant on unscoped indexes",
                node("Doc", Some(&tenant_value), &vector(1), &text(1), 1),
                error::PlannerError::InvalidSearchTenant {
                    kind: catalog::SearchIndexKind::Vector,
                    index_id: ir::NonEmptyString::new("vector:node:Doc:embedding").unwrap(),
                },
                Code::InvalidSearchTenant,
            ),
            (
                "tenant on an unscoped text index",
                node("Half", Some(&tenant_value), &vector(1), &text(1), 1),
                error::PlannerError::InvalidSearchTenant {
                    kind: catalog::SearchIndexKind::Text,
                    index_id: ir::NonEmptyString::new("text:node:Half:body").unwrap(),
                },
                Code::InvalidSearchTenant,
            ),
            (
                "null tenant",
                node("Org", Some(&null_tenant), &vector(1), &text(1), 1),
                error::PlannerError::InvalidSearchTenantValue {
                    kind: catalog::SearchIndexKind::Vector,
                    expected: error::SearchTenantValueExpected::NonNullPropertyInput,
                },
                Code::InvalidSearchTenantValue,
            ),
            (
                "tenant property mismatch",
                node("Mixed", Some(&tenant_value), &vector(1), &text(1), 1),
                hybrid(ir::HybridSearchPlanError::TenantMismatch {
                    vector: Box::new(ir::SearchTenantPlan::ScopedValue {
                        property: ir::NonEmptyString::new("org").unwrap(),
                        value: ir::SearchTenantValuePlan::new(ir::PropertyInputPlan::Value(
                            PropertyValue::from("acme"),
                        ))
                        .unwrap(),
                    }),
                    text: Box::new(ir::SearchTenantPlan::ScopedValue {
                        property: ir::NonEmptyString::new("tenant").unwrap(),
                        value: ir::SearchTenantValuePlan::new(ir::PropertyInputPlan::Value(
                            PropertyValue::from("acme"),
                        ))
                        .unwrap(),
                    }),
                }),
                Code::InvalidSearchTenant,
            ),
            (
                "scoped vector index, unscoped text index",
                node("Half", None, &vector(1), &text(1), 1),
                hybrid(ir::HybridSearchPlanError::TenantMismatch {
                    vector: Box::new(ir::SearchTenantPlan::Scoped {
                        property: ir::NonEmptyString::new("org").unwrap(),
                    }),
                    text: Box::new(ir::SearchTenantPlan::Unscoped),
                }),
                Code::InvalidSearchTenant,
            ),
            (
                "empty label",
                node("", None, &vector(1), &text(1), 1),
                error::PlannerError::InvalidEmptyName {
                    field: ir::NameField::Label,
                },
                Code::InvalidEmptyName,
            ),
            (
                "empty vector property",
                node(
                    "Doc",
                    None,
                    &HybridVectorArm::new("", vec![1.0], 1),
                    &text(1),
                    1,
                ),
                error::PlannerError::InvalidEmptyName {
                    field: ir::NameField::Property,
                },
                Code::InvalidEmptyName,
            ),
            (
                "empty text property",
                node(
                    "Doc",
                    None,
                    &vector(1),
                    &HybridTextArm::new("", "graph", 1),
                    1,
                ),
                error::PlannerError::InvalidEmptyName {
                    field: ir::NameField::Property,
                },
                Code::InvalidEmptyName,
            ),
        ];

        for (case, result, expected, code) in cases {
            assert_eq!(expected.error_code(), code, "{case}");
            assert_eq!(result, Err(expected), "{case}");
        }
    }
}
