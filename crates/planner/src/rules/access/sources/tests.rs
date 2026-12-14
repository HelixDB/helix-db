use super::*;

use crate::{catalog, ir, logical};

fn literal(value: i64) -> ir::IndexValue {
    ir::IndexValue::Literal(
        ir::SecondaryIndexLiteral::new(helix_ast::value::PropertyValue::from(value)).unwrap(),
    )
}

fn name(value: &str) -> ir::NonEmptyString {
    ir::NonEmptyString::new(value).unwrap()
}

fn ids(values: Vec<u64>) -> ir::ElementIds {
    ir::ElementIds::new(ir::AtLeast::<_, 1>::try_from_vec(values).unwrap()).unwrap()
}

fn node_source(plan: ir::NodeAccessPlan) -> ir::NodeAccessSourcePlan {
    ir::NodeAccessSourcePlan::new(plan).unwrap()
}

fn edge_source(plan: ir::EdgeAccessPlan) -> ir::EdgeAccessSourcePlan {
    ir::EdgeAccessSourcePlan::new(plan).unwrap()
}

fn literal_limit(value: usize) -> ir::SearchLimitPlan {
    ir::SearchLimitPlan::Literal(std::num::NonZeroUsize::new(value).unwrap())
}

fn dynamic_limit() -> ir::SearchLimitPlan {
    ir::SearchLimitPlan::Expr(
        ir::SearchLimitExprPlan::new(helix_ast::expr::Expr::param("k")).unwrap(),
    )
}

fn search_index(name_value: &str) -> ir::SearchIndexPlan {
    ir::SearchIndexPlan {
        index_id: name(name_value),
        tenant: ir::SearchTenantPlan::Unscoped,
    }
}

fn vector_query() -> ir::VectorQueryInputPlan {
    ir::VectorQueryInputPlan::new(helix_ast::value::PropertyInput::from(
        helix_ast::value::PropertyValue::F32Array(vec![0.5]),
    ))
    .unwrap()
}

#[test]
fn path_helpers_preserve_residual_free_boundaries() {
    let AccessPathFromPlan::Access(node_path) =
        node_access_path_from_plan(ir::NodeAccessPlan::Empty)
    else {
        panic!("empty node access should be residual-free");
    };
    assert!(node_path.is_direct_empty());
    assert!(matches!(
        node_path.empty_like(),
        logical::AccessPath::Node(path)
            if matches!(path.source().as_ref(), ir::NodeAccessPlan::Empty)
    ));

    let source = node_source(ir::NodeAccessPlan::AllScan);
    let filtered = ir::NodeAccessPlan::ScanThenFilter {
        source,
        residual: ir::PredicatePlan::new(helix_ast::expr::Predicate::eq("active", true)).unwrap(),
    };
    assert_eq!(
        node_access_path_from_plan(filtered),
        AccessPathFromPlan::NotResidualFree
    );

    let AccessPathFromPlan::Access(edge_path) =
        edge_access_path_from_plan(ir::EdgeAccessPlan::Empty)
    else {
        panic!("empty edge access should be residual-free");
    };
    assert!(edge_path.is_direct_empty());
    assert!(matches!(
        edge_path.empty_like(),
        logical::AccessPath::Edge(path)
            if matches!(path.source().as_ref(), ir::EdgeAccessPlan::Empty)
    ));
}

#[test]
fn hard_cardinality_bounds_cover_point_unique_search_and_sets() {
    let unique = node_source(ir::NodeAccessPlan::EqualityIndex {
        index: catalog::NodeEqualityIndexMeta::try_new("user_email")
            .unwrap()
            .with_uniqueness(catalog::IndexUniqueness::Unique),
        key: catalog::ScopedPropertyKey::try_new("User", "email").unwrap(),
        value: literal(1),
    });
    assert_eq!(unique.hard_cardinality_upper_bound(), Some(1));

    let point = edge_source(ir::EdgeAccessPlan::PointIds {
        ids: ids(vec![10, 20, 30]),
    });
    let search = edge_source(ir::EdgeAccessPlan::TextSearch {
        key: catalog::EdgeSearchIndexKey::try_new("LIKES", "comment").unwrap(),
        index: ir::SearchIndexPlan {
            index_id: name("likes_comment"),
            tenant: ir::SearchTenantPlan::Unscoped,
        },
        query_text: ir::TextQueryInputPlan::new(helix_ast::value::PropertyInput::from(
            helix_ast::value::PropertyValue::from("great"),
        ))
        .unwrap(),
        k: literal_limit(5),
    });
    let union = edge_source(ir::EdgeAccessPlan::Union(ir::AtLeast::<_, 2>::from_pair(
        point.clone(),
        search.clone(),
    )));
    let intersection = edge_source(ir::EdgeAccessPlan::Intersect(
        ir::AtLeast::<_, 2>::from_pair(point, search),
    ));

    assert_eq!(union.hard_cardinality_upper_bound(), Some(8));
    assert_eq!(intersection.hard_cardinality_upper_bound(), Some(3));
    assert!(node_source(ir::NodeAccessPlan::AllScan)
        .hard_cardinality_upper_bound()
        .is_none());

    let dynamic_search = node_source(ir::NodeAccessPlan::VectorSearch {
        key: catalog::NodeSearchIndexKey::try_new("User", "embedding").unwrap(),
        index: search_index("user_embedding"),
        query_vector: vector_query(),
        k: dynamic_limit(),
    });
    assert!(dynamic_search.hard_cardinality_upper_bound().is_none());

    let unknown_union = node_source(ir::NodeAccessPlan::Union(ir::AtLeast::<_, 2>::from_pair(
        node_source(ir::NodeAccessPlan::PointIds { ids: ids(vec![1]) }),
        node_source(ir::NodeAccessPlan::AllScan),
    )));
    assert!(unknown_union.hard_cardinality_upper_bound().is_none());
}

#[test]
fn dedupe_preserves_first_occurrence_order_and_reports_changes() {
    let first = node_source(ir::NodeAccessPlan::LabelScan {
        label: name("User"),
    });
    let duplicate = first.clone();
    let second = node_source(ir::NodeAccessPlan::LabelScan {
        label: name("Account"),
    });
    let mut plans = vec![first.clone(), second.clone(), duplicate];
    let mut changed = false;

    dedupe_node_sources(&mut plans, &mut changed);

    assert!(changed);
    assert_eq!(plans, vec![first, second]);

    changed = false;
    dedupe_node_sources(&mut plans, &mut changed);
    assert!(!changed);
}

#[test]
fn set_constructors_encode_empty_single_and_many_shapes() {
    assert!(matches!(
        node_union_from_sources(Vec::new()),
        ir::NodeAccessPlan::Empty
    ));
    assert!(matches!(
        node_intersection_from_sources(vec![node_source(ir::NodeAccessPlan::AllScan)]),
        ir::NodeAccessPlan::AllScan
    ));
    assert!(matches!(
        node_union_from_sources(vec![
            node_source(ir::NodeAccessPlan::LabelScan {
                label: name("User"),
            }),
            node_source(ir::NodeAccessPlan::LabelScan {
                label: name("Account"),
            }),
        ]),
        ir::NodeAccessPlan::Union(children) if children.as_ref().len() == 2
    ));
    assert!(matches!(
        edge_intersection_from_sources(vec![
            edge_source(ir::EdgeAccessPlan::LabelScan {
                label: name("LIKES"),
            }),
            edge_source(ir::EdgeAccessPlan::LabelScan {
                label: name("KNOWS"),
            }),
        ]),
        ir::EdgeAccessPlan::Intersect(children) if children.as_ref().len() == 2
    ));
    assert!(matches!(
        edge_union_from_sources(Vec::new()),
        ir::EdgeAccessPlan::Empty
    ));
    assert!(matches!(
        edge_union_from_sources(vec![edge_source(ir::EdgeAccessPlan::AllScan)]),
        ir::EdgeAccessPlan::AllScan
    ));
}
