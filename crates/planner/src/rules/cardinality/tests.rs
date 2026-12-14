use std::collections::BTreeSet;
use std::num::NonZeroUsize;

use helix_ast::{
    expr::{Expr, Predicate},
    index::RangeIndexDirection,
    query::QueryValue,
    traversal::Order,
    value::{PropertyInput, PropertyValue},
};

use super::*;
use crate::optimizer::OptimizerRule;

fn name(value: &str) -> ir::NonEmptyString {
    ir::NonEmptyString::new(value).unwrap()
}

fn node_path(plan: ir::NodeAccessPlan) -> logical::AccessPath {
    logical::AccessPath::Node(logical::NodeAccessPath::new(
        ir::NodeAccessSourcePlan::new(plan).unwrap(),
    ))
}

fn edge_path(plan: ir::EdgeAccessPlan) -> logical::AccessPath {
    logical::AccessPath::Edge(logical::EdgeAccessPath::new(
        ir::EdgeAccessSourcePlan::new(plan).unwrap(),
    ))
}

fn literal(value: PropertyValue) -> ir::IndexValue {
    ir::IndexValue::Literal(ir::SecondaryIndexLiteral::new(value).unwrap())
}

fn exec_indexed(value: &str) -> exec::ExecIndexedEqualityValue {
    ir::SecondaryIndexLiteral::new(PropertyValue::from(value))
        .unwrap()
        .try_into()
        .unwrap()
}

fn exec_node_point(value: &str) -> exec::ExecNodeBitmapExpr {
    exec::ExecNodeBitmapExpr::PointRead {
        index: catalog::NodeEqualityIndexMeta::new(name("node_eq:User:status"))
            .try_into()
            .unwrap(),
        key: catalog::ScopedPropertyKey::try_new("User", "status").unwrap(),
        value: exec_indexed(value),
    }
}

fn exec_edge_point(value: &str) -> exec::ExecEdgeBitmapExpr {
    exec::ExecEdgeBitmapExpr::PointRead {
        index: exec::ExecEdgeNonUniqueEqualityIndex::try_from(catalog::EdgeEqualityIndexMeta::new(
            name("edge_eq:LIKES:status"),
        ))
        .unwrap(),
        key: catalog::ScopedPropertyKey::try_new("LIKES", "status").unwrap(),
        value: exec_indexed(value),
    }
}

fn element_ids() -> ir::ElementIds {
    ir::ElementIds::new(ir::AtLeast::from_one_and_rest(1, vec![2])).unwrap()
}

fn predicate() -> ir::PredicatePlan {
    ir::PredicatePlan::new(Predicate::has_key("status")).unwrap()
}

fn search_index() -> ir::SearchIndexPlan {
    ir::SearchIndexPlan {
        index_id: name("search-index"),
        tenant: ir::SearchTenantPlan::Unscoped,
    }
}

fn search_limit() -> ir::SearchLimitPlan {
    ir::SearchLimitPlan::Literal(NonZeroUsize::MIN)
}

fn ordering() -> ir::OrderKeys {
    ir::OrderKeys::from(ir::OrderKey {
        property: name("age"),
        order: Order::Asc,
    })
}

fn expand() -> ir::ExpandPlan {
    ir::ExpandPlan {
        direction: ir::ExpandDirection::Out,
        output: ir::ExpandOutput::Nodes,
        label: ir::ExpandLabelPlan::Any,
    }
}

fn restricted_vector() -> Box<ir::RestrictedVectorSearchPlan> {
    Box::new(ir::RestrictedVectorSearchPlan::Nodes {
        key: catalog::NodeSearchIndexKey::try_new("User", "embedding").unwrap(),
        index: search_index(),
        query_vector: ir::VectorQueryInputPlan::new(PropertyInput::from(vec![1.0_f32])).unwrap(),
        k: search_limit(),
    })
}

fn restricted_text() -> Box<ir::RestrictedTextSearchPlan> {
    Box::new(ir::RestrictedTextSearchPlan::Edges {
        key: catalog::EdgeSearchIndexKey::try_new("LIKES", "body").unwrap(),
        index: search_index(),
        query_text: ir::TextQueryInputPlan::new(PropertyInput::from("needle")).unwrap(),
        k: search_limit(),
    })
}

fn node_vector_search() -> ir::NodeAccessPlan {
    ir::NodeAccessPlan::VectorSearch {
        key: catalog::NodeSearchIndexKey::try_new("User", "embedding").unwrap(),
        index: search_index(),
        query_vector: ir::VectorQueryInputPlan::new(PropertyInput::from(vec![1.0_f32])).unwrap(),
        k: search_limit(),
    }
}

fn edge_vector_search() -> ir::EdgeAccessPlan {
    ir::EdgeAccessPlan::VectorSearch {
        key: catalog::EdgeSearchIndexKey::try_new("LIKES", "embedding").unwrap(),
        index: search_index(),
        query_vector: ir::VectorQueryInputPlan::new(PropertyInput::from(vec![1.0_f32])).unwrap(),
        k: search_limit(),
    }
}

fn node_text_search() -> ir::NodeAccessPlan {
    ir::NodeAccessPlan::TextSearch {
        key: catalog::NodeSearchIndexKey::try_new("User", "body").unwrap(),
        index: search_index(),
        query_text: ir::TextQueryInputPlan::new(PropertyInput::from("needle")).unwrap(),
        k: search_limit(),
    }
}

fn edge_text_search() -> ir::EdgeAccessPlan {
    ir::EdgeAccessPlan::TextSearch {
        key: catalog::EdgeSearchIndexKey::try_new("LIKES", "body").unwrap(),
        index: search_index(),
        query_text: ir::TextQueryInputPlan::new(PropertyInput::from("needle")).unwrap(),
        k: search_limit(),
    }
}

fn node_range_plan() -> ir::NodeAccessPlan {
    ir::NodeAccessPlan::RangeIndex {
        iteration: crate::ir::RangeScanIteration::Forward,
        index: catalog::NodeRangeIndexMeta::try_new("node-range").unwrap(),
        key: catalog::ScopedPropertyDirectionKey::try_new("User", "age", RangeIndexDirection::Asc)
            .unwrap(),
        range: ir::IndexRange::All,
    }
}

fn edge_range_plan() -> ir::EdgeAccessPlan {
    ir::EdgeAccessPlan::RangeIndex {
        iteration: crate::ir::RangeScanIteration::Forward,
        index: catalog::EdgeRangeIndexMeta::try_new("edge-range").unwrap(),
        key: catalog::ScopedPropertyDirectionKey::try_new(
            "LIKES",
            "age",
            RangeIndexDirection::Desc,
        )
        .unwrap(),
        range: ir::IndexRange::All,
    }
}

fn node_equality(
    index_id: &str,
    property: &str,
    value: ir::IndexValue,
    uniqueness: catalog::IndexUniqueness,
) -> ir::NodeAccessPlan {
    ir::NodeAccessPlan::EqualityIndex {
        index: catalog::NodeEqualityIndexMeta::new(name(index_id)).with_uniqueness(uniqueness),
        key: catalog::ScopedPropertyKey::try_new("User", property).unwrap(),
        value,
    }
}

fn edge_equality(index_id: &str, property: &str, value: ir::IndexValue) -> ir::EdgeAccessPlan {
    ir::EdgeAccessPlan::EqualityIndex {
        index: catalog::EdgeEqualityIndexMeta::new(name(index_id)),
        key: catalog::ScopedPropertyKey::try_new("LIKES", property).unwrap(),
        value,
    }
}

fn apply(
    input: logical::RootStream,
    params: context::ParamBindings,
    late_bound_params: BTreeSet<ir::NonEmptyString>,
) -> optimizer::RuleResult {
    let expr = logical::LogicalExpr::StreamCardinality(
        logical::StreamCardinality::new(input).with_planning_bindings(params, late_bound_params),
    );
    let storage = cost::StorageCostProfile::default();
    let indexes = catalog::IndexCatalogSnapshot::default();
    let limits = context::PlannerLimits::default();
    let stats = context::StatsSnapshot::default();
    StreamCardinalityImplementationRule::default().apply(optimizer::RuleInput {
        expr: &expr,
        planner_limits: &limits,
        stats: &stats,
        storage: &storage,
        indexes: &indexes,
    })
}

fn with_rule_input_bindings<T>(
    params: context::ParamBindings,
    late_bound_params: BTreeSet<ir::NonEmptyString>,
    run: impl FnOnce(&optimizer::RuleInput<'_>) -> T,
) -> T {
    let expr = logical::LogicalExpr::StreamCardinality(
        logical::StreamCardinality::new(access(node_path(ir::NodeAccessPlan::AllScan)))
            .with_planning_bindings(params, late_bound_params),
    );
    let storage = cost::StorageCostProfile::default();
    let indexes = catalog::IndexCatalogSnapshot::default();
    let limits = context::PlannerLimits::default();
    let stats = context::StatsSnapshot::default();
    run(&optimizer::RuleInput {
        expr: &expr,
        planner_limits: &limits,
        stats: &stats,
        storage: &storage,
        indexes: &indexes,
    })
}

fn with_rule_input<T>(run: impl FnOnce(&optimizer::RuleInput<'_>) -> T) -> T {
    with_rule_input_bindings(context::ParamBindings::default(), BTreeSet::new(), run)
}

fn plans(result: optimizer::RuleResult) -> Vec<exec::ExecCountPlan> {
    let optimizer::RuleResult::Applied(optimizer::RuleEffect::Physical(alternatives)) = result
    else {
        panic!("expected physical cardinality alternatives");
    };
    alternatives
        .into_iter()
        .map(|alternative| {
            let physical::PhysicalExpr::Cardinality(plan) = alternative.expr else {
                panic!("expected physical cardinality plan");
            };
            plan.into_executable()
        })
        .collect()
}

fn access(input: logical::AccessPath) -> logical::RootStream {
    logical::RootStream::Access(logical::AccessStream::Path(input))
}

#[test]
fn rule_outcome_matrix_covers_not_applicable_applied_and_rejected() {
    let non_cardinality = logical::LogicalExpr::AccessPath(node_path(ir::NodeAccessPlan::AllScan));
    let storage = cost::StorageCostProfile::default();
    let indexes = catalog::IndexCatalogSnapshot::default();
    let limits = context::PlannerLimits::default();
    let stats = context::StatsSnapshot::default();
    assert_eq!(
        StreamCardinalityImplementationRule::default().apply(optimizer::RuleInput {
            expr: &non_cardinality,
            planner_limits: &limits,
            stats: &stats,
            storage: &storage,
            indexes: &indexes,
        }),
        optimizer::RuleResult::NotApplicable
    );

    assert!(matches!(
        apply(
            access(node_path(ir::NodeAccessPlan::AllScan)),
            context::ParamBindings::default(),
            BTreeSet::new(),
        ),
        optimizer::RuleResult::Applied(_)
    ));

    let rejected = apply(
        access(node_path(node_equality(
            "user_email",
            "email",
            ir::IndexValue::Param(name("missing")),
            catalog::IndexUniqueness::NonUnique,
        ))),
        context::ParamBindings::default(),
        BTreeSet::new(),
    );
    assert!(matches!(
        rejected,
        optimizer::RuleResult::Rejected(RuleRejection { reason })
            if reason.as_ref() == "missing_planning_equality_parameter"
    ));
}

#[test]
fn node_equality_values_choose_exact_physical_algorithms() {
    let cases = [
        (
            literal(PropertyValue::from("alice@example.test")),
            catalog::IndexUniqueness::NonUnique,
            physical::PhysicalCardinality::BitmapPoint,
        ),
        (
            literal(PropertyValue::from("alice@example.test")),
            catalog::IndexUniqueness::Unique,
            physical::PhysicalCardinality::UniqueVerified,
        ),
        (
            literal(PropertyValue::Null),
            catalog::IndexUniqueness::NonUnique,
            physical::PhysicalCardinality::AuthoritativeScan,
        ),
        (
            literal(PropertyValue::F64(f64::NAN)),
            catalog::IndexUniqueness::NonUnique,
            physical::PhysicalCardinality::Constant,
        ),
        (
            literal(PropertyValue::F32(f32::NAN)),
            catalog::IndexUniqueness::NonUnique,
            physical::PhysicalCardinality::Constant,
        ),
        (
            literal(PropertyValue::F64Array(vec![1.0, f64::NAN])),
            catalog::IndexUniqueness::NonUnique,
            physical::PhysicalCardinality::Constant,
        ),
        (
            literal(PropertyValue::F32Array(vec![f32::NAN])),
            catalog::IndexUniqueness::NonUnique,
            physical::PhysicalCardinality::Constant,
        ),
    ];

    for (value, uniqueness, expected) in cases {
        let [plan] = plans(apply(
            access(node_path(node_equality(
                "user_email",
                "email",
                value,
                uniqueness,
            ))),
            context::ParamBindings::default(),
            BTreeSet::new(),
        ))
        .try_into()
        .unwrap();
        assert_eq!(physical::PhysicalCountPlan::new(plan).family(), expected);
    }
}

#[test]
fn edge_equality_values_choose_bitmap_scan_and_constant() {
    for (value, expected) in [
        (
            literal(PropertyValue::I64(7)),
            physical::PhysicalCardinality::BitmapPoint,
        ),
        (
            literal(PropertyValue::Null),
            physical::PhysicalCardinality::AuthoritativeScan,
        ),
        (
            literal(PropertyValue::F64(f64::NAN)),
            physical::PhysicalCardinality::Constant,
        ),
    ] {
        let [plan] = plans(apply(
            access(edge_path(edge_equality("likes_weight", "weight", value))),
            context::ParamBindings::default(),
            BTreeSet::new(),
        ))
        .try_into()
        .unwrap();
        assert_eq!(physical::PhysicalCountPlan::new(plan).family(), expected);
    }
}

#[test]
fn ordinary_and_scoped_parameters_are_classified_at_the_correct_boundary() {
    let parameter = name("email");
    let foreach_container = name("items");
    let source = || {
        access(node_path(node_equality(
            "user_email",
            "email",
            ir::IndexValue::Param(parameter.clone()),
            catalog::IndexUniqueness::NonUnique,
        )))
    };
    let property_params =
        context::ParamBindings::default().with_value(parameter.clone(), "alice@example.test");
    let query_params =
        context::ParamBindings::default().with_query_value(parameter.clone(), QueryValue::Null);

    assert!(matches!(
        plans(apply(source(), property_params, BTreeSet::new())).as_slice(),
        [exec::ExecCountPlan::NodeBitmap(_)]
    ));
    assert!(matches!(
        plans(apply(source(), query_params, BTreeSet::new())).as_slice(),
        [exec::ExecCountPlan::NodeAuthoritativeScan(_)]
    ));
    assert!(matches!(
        plans(apply(
            source(),
            context::ParamBindings::default(),
            BTreeSet::from([foreach_container.clone()]),
        ))
        .as_slice(),
        [exec::ExecCountPlan::NodeDynamicEquality(_)]
    ));

    let edge_source = || {
        access(edge_path(edge_equality(
            "likes_status",
            "status",
            ir::IndexValue::Param(parameter.clone()),
        )))
    };
    assert!(matches!(
        plans(apply(
            edge_source(),
            context::ParamBindings::default(),
            BTreeSet::from([foreach_container]),
        ))
        .as_slice(),
        [exec::ExecCountPlan::EdgeDynamicEquality(_)]
    ));
}

#[test]
fn every_scalar_query_parameter_is_inlined_before_algorithm_selection() {
    let parameter = name("value");
    let source = || {
        access(node_path(node_equality(
            "user_value",
            "value",
            ir::IndexValue::Param(parameter.clone()),
            catalog::IndexUniqueness::NonUnique,
        )))
    };
    for value in [
        QueryValue::Bool(true),
        QueryValue::I64(7),
        QueryValue::F64(7.5),
        QueryValue::F32(3.5),
        QueryValue::String("value".to_string()),
    ] {
        assert!(matches!(
            plans(apply(
                source(),
                context::ParamBindings::default().with_query_value(parameter.clone(), value),
                BTreeSet::new(),
            ))
            .as_slice(),
            [exec::ExecCountPlan::NodeBitmap(_)]
        ));
    }
}

#[test]
fn nested_query_parameters_are_rejected_before_physical_lowering() {
    let parameter = name("value");
    for nested in [
        QueryValue::Array(vec![QueryValue::I64(1)]),
        QueryValue::Object(std::collections::BTreeMap::from([(
            "key".to_string(),
            QueryValue::Bool(true),
        )])),
    ] {
        let result = apply(
            access(edge_path(edge_equality(
                "likes_weight",
                "weight",
                ir::IndexValue::Param(parameter.clone()),
            ))),
            context::ParamBindings::default().with_query_value(parameter.clone(), nested),
            BTreeSet::new(),
        );
        assert!(matches!(
            result,
            optimizer::RuleResult::Rejected(RuleRejection { reason })
                if reason.as_ref() == "unsupported_planning_equality_parameter"
        ));
    }

    for nested in [
        PropertyValue::array([PropertyValue::I64(1)]),
        PropertyValue::object([("key", PropertyValue::Bool(true))]),
    ] {
        let result = apply(
            access(node_path(node_equality(
                "user_value",
                "value",
                ir::IndexValue::Param(parameter.clone()),
                catalog::IndexUniqueness::NonUnique,
            ))),
            context::ParamBindings::default().with_value(parameter.clone(), nested),
            BTreeSet::new(),
        );
        assert!(matches!(
            result,
            optimizer::RuleResult::Rejected(RuleRejection { reason })
                if reason.as_ref() == "unsupported_planning_equality_parameter"
        ));
    }
}

#[test]
fn same_index_union_is_batched_and_different_indexes_preserve_driver_order() {
    let left = ir::NodeAccessSourcePlan::new(node_equality(
        "user_age",
        "age",
        literal(PropertyValue::I64(21)),
        catalog::IndexUniqueness::NonUnique,
    ))
    .unwrap();
    let same = ir::NodeAccessSourcePlan::new(node_equality(
        "user_age",
        "age",
        literal(PropertyValue::I64(42)),
        catalog::IndexUniqueness::NonUnique,
    ))
    .unwrap();
    let different = ir::NodeAccessSourcePlan::new(node_equality(
        "user_score",
        "score",
        literal(PropertyValue::I64(90)),
        catalog::IndexUniqueness::NonUnique,
    ))
    .unwrap();

    let [batched] = plans(apply(
        access(node_path(ir::NodeAccessPlan::Union(
            ir::AtLeast::from_pair(left.clone(), same),
        ))),
        context::ParamBindings::default(),
        BTreeSet::new(),
    ))
    .try_into()
    .unwrap();
    assert!(matches!(
        batched,
        exec::ExecCountPlan::NodeBitmap(exec::ExecNodeBitmapCountPlan {
            bitmap: exec::ExecNodeBitmapExpr::BatchedUnionRead { values, .. },
            ..
        }) if values.len() == 2
    ));

    let [union] = plans(apply(
        access(node_path(ir::NodeAccessPlan::Union(
            ir::AtLeast::from_pair(left, different),
        ))),
        context::ParamBindings::default(),
        BTreeSet::new(),
    ))
    .try_into()
    .unwrap();
    let exec::ExecCountPlan::NodeBitmap(exec::ExecNodeBitmapCountPlan {
        bitmap: exec::ExecNodeBitmapExpr::Union { driver, rest },
        ..
    }) = union
    else {
        panic!("expected explicit bitmap union");
    };
    assert!(matches!(
        driver.as_ref(),
        exec::ExecNodeBitmapExpr::PointRead { key, .. } if key.property.as_ref() == "age"
    ));
    assert!(matches!(
        rest.first(),
        Some(exec::ExecNodeBitmapExpr::PointRead { key, .. })
            if key.property.as_ref() == "score"
    ));
}

#[test]
fn edge_batches_bitmap_sets_and_range_drivers_are_all_explicit() {
    let edge_source = |index_id: &str, property: &str, value: i64| {
        ir::EdgeAccessSourcePlan::new(edge_equality(
            index_id,
            property,
            literal(PropertyValue::I64(value)),
        ))
        .unwrap()
    };
    let [batched] = plans(apply(
        access(edge_path(ir::EdgeAccessPlan::Union(
            ir::AtLeast::from_pair(
                edge_source("likes_weight", "weight", 1),
                edge_source("likes_weight", "weight", 2),
            ),
        ))),
        context::ParamBindings::default(),
        BTreeSet::new(),
    ))
    .try_into()
    .unwrap();
    assert!(matches!(
        batched,
        exec::ExecCountPlan::EdgeBitmap(exec::ExecEdgeBitmapCountPlan {
            bitmap: exec::ExecEdgeBitmapExpr::BatchedUnionRead { .. },
            ..
        })
    ));

    let intersections = plans(apply(
        access(edge_path(ir::EdgeAccessPlan::Intersect(
            ir::AtLeast::from_pair(
                edge_source("likes_weight", "weight", 1),
                edge_source("likes_score", "score", 2),
            ),
        ))),
        context::ParamBindings::default(),
        BTreeSet::new(),
    ));
    assert_eq!(intersections.len(), 2);
    assert!(intersections.iter().all(|intersection| matches!(
        intersection,
        exec::ExecCountPlan::EdgeBitmap(exec::ExecEdgeBitmapCountPlan {
            bitmap: exec::ExecEdgeBitmapExpr::Intersect { .. },
            ..
        })
    )));

    let range = ir::EdgeAccessSourcePlan::new(edge_range_plan()).unwrap();
    let [range_driven] = plans(apply(
        access(edge_path(ir::EdgeAccessPlan::Intersect(
            ir::AtLeast::from_pair(range.clone(), edge_source("likes_weight", "weight", 1)),
        ))),
        context::ParamBindings::default(),
        BTreeSet::new(),
    ))
    .try_into()
    .unwrap();
    assert!(matches!(range_driven, exec::ExecCountPlan::EdgeRange(_)));

    let [materialized] = plans(apply(
        access(edge_path(ir::EdgeAccessPlan::Intersect(
            ir::AtLeast::from_pair(
                range,
                ir::EdgeAccessSourcePlan::new(edge_range_plan()).unwrap(),
            ),
        ))),
        context::ParamBindings::default(),
        BTreeSet::new(),
    ))
    .try_into()
    .unwrap();
    assert!(matches!(materialized, exec::ExecCountPlan::Stream(_)));

    let node_bitmap = |value: i64| {
        ir::NodeAccessSourcePlan::new(node_equality(
            "user_age",
            "age",
            literal(PropertyValue::I64(value)),
            catalog::IndexUniqueness::NonUnique,
        ))
        .unwrap()
    };
    let node_intersections = plans(apply(
        access(node_path(ir::NodeAccessPlan::Intersect(
            ir::AtLeast::from_pair(node_bitmap(1), node_bitmap(2)),
        ))),
        context::ParamBindings::default(),
        BTreeSet::new(),
    ));
    assert_eq!(node_intersections.len(), 2);
    assert!(node_intersections
        .iter()
        .all(|plan| matches!(plan, exec::ExecCountPlan::NodeBitmap(_))));

    let [node_materialized] = plans(apply(
        access(node_path(ir::NodeAccessPlan::Intersect(
            ir::AtLeast::from_pair(
                ir::NodeAccessSourcePlan::new(node_range_plan()).unwrap(),
                ir::NodeAccessSourcePlan::new(node_range_plan()).unwrap(),
            ),
        ))),
        context::ParamBindings::default(),
        BTreeSet::new(),
    ))
    .try_into()
    .unwrap();
    assert!(matches!(node_materialized, exec::ExecCountPlan::Stream(_)));
}

#[test]
fn verified_range_intersection_encodes_driver_membership_and_window() {
    let range = ir::NodeAccessSourcePlan::new(ir::NodeAccessPlan::RangeIndex {
        iteration: crate::ir::RangeScanIteration::Forward,
        index: catalog::NodeRangeIndexMeta::try_new("user_age").unwrap(),
        key: catalog::ScopedPropertyDirectionKey::try_new("User", "age", RangeIndexDirection::Desc)
            .unwrap(),
        range: ir::IndexRange::All,
    })
    .unwrap();
    let bitmap = ir::NodeAccessSourcePlan::new(node_equality(
        "user_active",
        "active",
        literal(PropertyValue::Bool(true)),
        catalog::IndexUniqueness::NonUnique,
    ))
    .unwrap();
    let pipeline = logical::AccessPipeline::new(
        node_path(ir::NodeAccessPlan::Intersect(ir::AtLeast::from_pair(
            range, bitmap,
        ))),
        ir::AtLeast::from_one_and_rest(
            logical::StreamPipelineOp::Skip {
                count: ir::StreamBoundPlan::Literal(100),
            },
            vec![logical::StreamPipelineOp::Limit {
                count: ir::StreamBoundPlan::Literal(10),
            }],
        ),
    )
    .unwrap();
    let [plan] = plans(apply(
        logical::RootStream::Access(logical::AccessStream::Pipeline(pipeline)),
        context::ParamBindings::default(),
        BTreeSet::new(),
    ))
    .try_into()
    .unwrap();
    let exec::ExecCountPlan::NodeRange(plan) = plan else {
        panic!("expected range-driven count");
    };
    assert_eq!(plan.driver.key.direction, RangeIndexDirection::Desc);
    assert!(matches!(
        plan.membership,
        exec::ExecNodeRangeMembershipPlan::BitmapFilters(ref filters)
            if filters.len() == 1
    ));
    assert_eq!(plan.window.skip, exec::ExecUsizeExpr::Literal(100));
    assert_eq!(
        plan.window.take,
        exec::ExecCountTake::AtMost(exec::ExecUsizeExpr::Literal(10))
    );
}

#[test]
fn bitmap_intersection_alternatives_read_every_child_concurrently() {
    let child = |index: &str, property: &str| {
        ir::NodeAccessSourcePlan::new(node_equality(
            index,
            property,
            literal(PropertyValue::I64(1)),
            catalog::IndexUniqueness::NonUnique,
        ))
        .unwrap()
    };
    let children = ir::AtLeast::from_pair_and_rest(
        child("user_wide", "wide"),
        child("user_medium", "medium"),
        vec![child("user_narrow", "narrow")],
    );
    let alternatives = with_rule_input(|rule| {
        node_intersection_count_plans(&children, exec::ExecCountWindowPlan::identity(), rule)
            .unwrap()
    });
    assert_eq!(alternatives.len(), 3);

    let storage = cost::StorageCostProfile::default();
    // Every child bitmap is read concurrently, so no driver order is
    // cheaper than another, whichever child is the most selective.
    for (wide, medium, narrow) in [(1, 10, 100), (100, 1, 10), (10, 100, 1)] {
        let stats = context::StatsSnapshot::default()
            .with_node_eq_cardinality(
                catalog::ScopedPropertyKey::try_new("User", "wide").unwrap(),
                wide,
            )
            .with_node_eq_cardinality(
                catalog::ScopedPropertyKey::try_new("User", "medium").unwrap(),
                medium,
            )
            .with_node_eq_cardinality(
                catalog::ScopedPropertyKey::try_new("User", "narrow").unwrap(),
                narrow,
            );
        let costs = alternatives
            .iter()
            .map(|plan| count_cost(plan, &stats, &storage))
            .collect::<Vec<_>>();
        assert!(costs.iter().all(|cost| *cost == costs[0]), "{costs:?}");
        assert_eq!(costs[0].parallel_width, 3);
        assert_eq!(costs[0].object_reads, 3);
    }
}

#[test]
fn verified_range_costs_membership_order_and_literal_early_stopping() {
    let range_key =
        catalog::ScopedPropertyDirectionKey::try_new("User", "age", RangeIndexDirection::Asc)
            .unwrap();
    let range = ir::NodeAccessSourcePlan::new(ir::NodeAccessPlan::RangeIndex {
        iteration: crate::ir::RangeScanIteration::Forward,
        index: catalog::NodeRangeIndexMeta::try_new("user_age").unwrap(),
        key: range_key.clone(),
        range: ir::IndexRange::All,
    })
    .unwrap();
    let filter = |index: &str, property: &str| {
        ir::NodeAccessSourcePlan::new(node_equality(
            index,
            property,
            literal(PropertyValue::Bool(true)),
            catalog::IndexUniqueness::NonUnique,
        ))
        .unwrap()
    };
    let children = ir::AtLeast::from_pair_and_rest(
        range,
        filter("user_wide", "wide"),
        vec![filter("user_narrow", "narrow")],
    );
    let window = exec::ExecCountWindowPlan::identity()
        .then_skip(exec::ExecUsizeExpr::literal(20))
        .then_limit(exec::ExecUsizeExpr::literal(5));
    let alternatives =
        with_rule_input(|rule| node_intersection_count_plans(&children, window, rule).unwrap());
    assert_eq!(alternatives.len(), 2);

    let stats = context::StatsSnapshot::default()
        .with_node_range_cardinality(range_key, 1_000)
        .with_node_eq_cardinality(
            catalog::ScopedPropertyKey::try_new("User", "wide").unwrap(),
            800,
        )
        .with_node_eq_cardinality(
            catalog::ScopedPropertyKey::try_new("User", "narrow").unwrap(),
            500,
        );
    let storage = cost::StorageCostProfile::default();
    let winner = alternatives
        .iter()
        .min_by_key(|plan| count_cost(plan, &stats, &storage).latency)
        .unwrap();
    let winner_cost = count_cost(winner, &stats, &storage);
    let exec::ExecCountPlan::NodeRange(exec::ExecNodeRangeCountPlan {
        membership: exec::ExecNodeRangeMembershipPlan::BitmapFilters(filters),
        ..
    }) = winner
    else {
        panic!("expected a range membership alternative")
    };
    assert!(matches!(
        filters.first(),
        Some(exec::ExecNodeBitmapExpr::PointRead { key, .. })
            if key.property.as_ref() == "narrow"
    ));
    assert_eq!(winner_cost.range_nexts, 63);
    assert_eq!(winner_cost.authoritative_graph_reads, 63);
    assert_eq!(winner_cost.object_reads, 65);
}

#[test]
fn set_order_generation_obeys_the_planner_guardrail() {
    let values = ir::AtLeast::from_one_and_rest(1, vec![2, 3]);
    assert_eq!(planner_selected_orders(&values, 1).len(), 1);
    assert_eq!(planner_selected_orders(&values, 3).len(), 3);
    assert_eq!(
        set_order_alternative_limit(&context::PlannerLimits {
            max_index_union_branches: context::IndexUnionBranchLimit::Disabled,
        }),
        1
    );
    assert_eq!(
        set_order_alternative_limit(&context::PlannerLimits {
            max_index_union_branches: context::IndexUnionBranchLimit::limited(2).unwrap(),
        }),
        2
    );
}

#[test]
fn set_order_guardrail_stops_range_driver_enumeration() {
    let node_children = ir::AtLeast::from_pair_and_rest(
        ir::NodeAccessSourcePlan::new(node_range_plan()).unwrap(),
        ir::NodeAccessSourcePlan::new(node_equality(
            "user_active",
            "active",
            literal(PropertyValue::Bool(true)),
            catalog::IndexUniqueness::NonUnique,
        ))
        .unwrap(),
        vec![ir::NodeAccessSourcePlan::new(node_equality(
            "user_status",
            "status",
            literal(PropertyValue::from("enabled")),
            catalog::IndexUniqueness::NonUnique,
        ))
        .unwrap()],
    );
    let edge_children = ir::AtLeast::from_pair_and_rest(
        ir::EdgeAccessSourcePlan::new(edge_range_plan()).unwrap(),
        ir::EdgeAccessSourcePlan::new(edge_equality(
            "likes_active",
            "active",
            literal(PropertyValue::Bool(true)),
        ))
        .unwrap(),
        vec![ir::EdgeAccessSourcePlan::new(edge_equality(
            "likes_status",
            "status",
            literal(PropertyValue::from("enabled")),
        ))
        .unwrap()],
    );
    let expr = logical::LogicalExpr::StreamCardinality(logical::StreamCardinality::new(access(
        node_path(ir::NodeAccessPlan::AllScan),
    )));
    let storage = cost::StorageCostProfile::default();
    let indexes = catalog::IndexCatalogSnapshot::default();
    let limits = context::PlannerLimits {
        max_index_union_branches: context::IndexUnionBranchLimit::Disabled,
    };
    let stats = context::StatsSnapshot::default();
    let rule = optimizer::RuleInput {
        expr: &expr,
        planner_limits: &limits,
        stats: &stats,
        storage: &storage,
        indexes: &indexes,
    };

    assert_eq!(
        node_intersection_count_plans(
            &node_children,
            exec::ExecCountWindowPlan::identity(),
            &rule,
        )
        .unwrap()
        .len(),
        1
    );
    assert_eq!(
        edge_intersection_count_plans(
            &edge_children,
            exec::ExecCountWindowPlan::identity(),
            &rule,
        )
        .unwrap()
        .len(),
        1
    );
}

#[test]
fn bitmap_row_estimates_cover_nested_node_and_edge_sets() {
    let storage = cost::StorageCostProfile::default();
    let stats = context::StatsSnapshot::default()
        .with_node_eq_cardinality(
            catalog::ScopedPropertyKey::try_new("User", "status").unwrap(),
            3,
        )
        .with_edge_eq_cardinality(
            catalog::ScopedPropertyKey::try_new("LIKES", "status").unwrap(),
            5,
        );
    let node_union = exec::ExecNodeBitmapExpr::Union {
        driver: Box::new(exec_node_point("first")),
        rest: ir::AtLeast::from_one(exec_node_point("second")),
    };
    let node_intersection = exec::ExecNodeBitmapExpr::Intersect {
        driver: Box::new(node_union.clone()),
        rest: ir::AtLeast::from_one(exec_node_point("third")),
    };
    assert_eq!(node_bitmap_rows(&node_union, &stats, &storage).as_rows(), 6);
    assert_eq!(
        node_bitmap_rows(&node_intersection, &stats, &storage).as_rows(),
        3
    );

    let edge_union = exec::ExecEdgeBitmapExpr::Union {
        driver: Box::new(exec_edge_point("first")),
        rest: ir::AtLeast::from_one(exec_edge_point("second")),
    };
    let edge_intersection = exec::ExecEdgeBitmapExpr::Intersect {
        driver: Box::new(edge_union.clone()),
        rest: ir::AtLeast::from_one(exec_edge_point("third")),
    };
    assert_eq!(
        edge_bitmap_rows(&edge_union, &stats, &storage).as_rows(),
        10
    );
    assert_eq!(
        edge_bitmap_rows(&edge_intersection, &stats, &storage).as_rows(),
        5
    );
}

#[test]
fn verified_range_cost_boundaries_and_dynamic_windows_are_exhaustive() {
    let storage = cost::StorageCostProfile::default();
    let zero_window =
        exec::ExecCountWindowPlan::identity().then_limit(exec::ExecUsizeExpr::literal(0));
    let zero_cost = verified_range_count_cost(
        cost::EstimatedRows::rows(10),
        &[(cost::CostVector::ZERO, cost::EstimatedRows::rows(5))],
        &zero_window,
        &storage,
    );
    assert_eq!(zero_cost.range_nexts, 0);

    let no_matches = verified_range_count_cost(
        cost::EstimatedRows::rows(10),
        &[(cost::CostVector::ZERO, cost::EstimatedRows::rows(0))],
        &exec::ExecCountWindowPlan::identity().then_limit(exec::ExecUsizeExpr::literal(1)),
        &storage,
    );
    assert_eq!(no_matches.range_nexts, 10);
    assert_eq!(apply_membership_selectivity(10, 5, 0), 0);

    let parameter = exec::ExecUsizeExpr::Param(name("bound"));
    assert_eq!(
        static_window_threshold(&exec::ExecCountWindowPlan {
            skip: parameter.clone(),
            take: exec::ExecCountTake::AtMost(exec::ExecUsizeExpr::literal(1)),
        }),
        None
    );
    assert_eq!(
        static_window_threshold(&exec::ExecCountWindowPlan {
            skip: exec::ExecUsizeExpr::literal(1),
            take: exec::ExecCountTake::AtMost(parameter),
        }),
        None
    );
}

#[test]
fn positioned_windows_distinct_and_variable_write_keep_their_semantic_boundaries() {
    let predicate = ir::PredicatePlan::new(helix_ast::expr::Predicate::eq("active", true)).unwrap();
    let positioned = logical::AccessPipeline::new(
        node_path(ir::NodeAccessPlan::AllScan),
        ir::AtLeast::from_one_and_rest(
            logical::StreamPipelineOp::Limit {
                count: ir::StreamBoundPlan::Literal(5),
            },
            vec![logical::StreamPipelineOp::Filter { predicate }],
        ),
    )
    .unwrap();
    let [plan] = plans(apply(
        logical::RootStream::Access(logical::AccessStream::Pipeline(positioned)),
        context::ParamBindings::default(),
        BTreeSet::new(),
    ))
    .try_into()
    .unwrap();
    assert!(matches!(
        plan,
        exec::ExecCountPlan::Stream(exec::ExecCountStreamPlan {
            cursor: exec::ExecCountCursorPlan::Filter { input, .. },
            ..
        }) if matches!(input.as_ref(), exec::ExecCountCursorPlan::Window { .. })
    ));

    let distinct = logical::AccessDistinct::new(node_path(ir::NodeAccessPlan::AllScan));
    assert!(matches!(
        plans(apply(
            logical::RootStream::Access(logical::AccessStream::Distinct(distinct)),
            context::ParamBindings::default(),
            BTreeSet::new(),
        ))
        .as_slice(),
        [exec::ExecCountPlan::Stream(exec::ExecCountStreamPlan {
            cursor: exec::ExecCountCursorPlan::Distinct { .. },
            ..
        })]
    ));

    let write = logical::AccessPipeline::new(
        node_path(ir::NodeAccessPlan::AllScan),
        ir::AtLeast::from_one(logical::StreamPipelineOp::VariableWrite {
            op: logical::StreamVariableWriteOp::Store(name("saved")),
        }),
    )
    .unwrap();
    assert!(matches!(
        plans(apply(
            logical::RootStream::Access(logical::AccessStream::Pipeline(write)),
            context::ParamBindings::default(),
            BTreeSet::new(),
        ))
        .as_slice(),
        [exec::ExecCountPlan::InputRows { .. }]
    ));
}

#[test]
fn every_node_access_source_has_an_exact_count_family() {
    let point_source = || {
        ir::NodeAccessSourcePlan::new(ir::NodeAccessPlan::PointIds { ids: element_ids() }).unwrap()
    };
    let cases = vec![
        (
            ir::NodeAccessPlan::Empty,
            physical::PhysicalCardinality::Constant,
        ),
        (
            ir::NodeAccessPlan::PointIds { ids: element_ids() },
            physical::PhysicalCardinality::VerifiedPointReads,
        ),
        (
            ir::NodeAccessPlan::FromParam {
                param: name("nodes"),
            },
            physical::PhysicalCardinality::RuntimeInput,
        ),
        (
            ir::NodeAccessPlan::FromVar {
                variable: name("nodes"),
            },
            physical::PhysicalCardinality::RuntimeInput,
        ),
        (
            ir::NodeAccessPlan::AllScan,
            physical::PhysicalCardinality::FullScan,
        ),
        (
            ir::NodeAccessPlan::LabelScan {
                label: name("User"),
            },
            physical::PhysicalCardinality::LabelBitmap,
        ),
        (
            node_range_plan(),
            physical::PhysicalCardinality::VerifiedRange,
        ),
        (
            node_vector_search(),
            physical::PhysicalCardinality::VectorSearch,
        ),
        (
            node_text_search(),
            physical::PhysicalCardinality::TextSearch,
        ),
        (
            ir::NodeAccessPlan::Union(ir::AtLeast::from_pair(point_source(), point_source())),
            physical::PhysicalCardinality::SetUnion,
        ),
        (
            ir::NodeAccessPlan::Intersect(ir::AtLeast::from_pair(point_source(), point_source())),
            physical::PhysicalCardinality::SetIntersection,
        ),
    ];

    for (source, expected) in cases {
        let alternatives = plans(apply(
            access(node_path(source)),
            context::ParamBindings::default(),
            BTreeSet::new(),
        ));
        assert_eq!(alternatives.len(), 1);
        assert_eq!(
            physical::PhysicalCountPlan::new(alternatives.into_iter().next().unwrap()).family(),
            expected
        );
    }
}

#[test]
fn every_edge_access_source_has_an_exact_count_family() {
    let point_source = || {
        ir::EdgeAccessSourcePlan::new(ir::EdgeAccessPlan::PointIds { ids: element_ids() }).unwrap()
    };
    let cases = vec![
        (
            ir::EdgeAccessPlan::Empty,
            physical::PhysicalCardinality::Constant,
        ),
        (
            ir::EdgeAccessPlan::PointIds { ids: element_ids() },
            physical::PhysicalCardinality::VerifiedPointReads,
        ),
        (
            ir::EdgeAccessPlan::FromParam {
                param: name("edges"),
            },
            physical::PhysicalCardinality::RuntimeInput,
        ),
        (
            ir::EdgeAccessPlan::FromVar {
                variable: name("edges"),
            },
            physical::PhysicalCardinality::RuntimeInput,
        ),
        (
            ir::EdgeAccessPlan::AllScan,
            physical::PhysicalCardinality::FullScan,
        ),
        (
            ir::EdgeAccessPlan::LabelScan {
                label: name("LIKES"),
            },
            physical::PhysicalCardinality::LabelBitmap,
        ),
        (
            edge_range_plan(),
            physical::PhysicalCardinality::VerifiedRange,
        ),
        (
            edge_vector_search(),
            physical::PhysicalCardinality::VectorSearch,
        ),
        (
            edge_text_search(),
            physical::PhysicalCardinality::TextSearch,
        ),
        (
            ir::EdgeAccessPlan::Union(ir::AtLeast::from_pair(point_source(), point_source())),
            physical::PhysicalCardinality::SetUnion,
        ),
        (
            ir::EdgeAccessPlan::Intersect(ir::AtLeast::from_pair(point_source(), point_source())),
            physical::PhysicalCardinality::SetIntersection,
        ),
    ];

    for (source, expected) in cases {
        let alternatives = plans(apply(
            access(edge_path(source)),
            context::ParamBindings::default(),
            BTreeSet::new(),
        ));
        assert_eq!(alternatives.len(), 1);
        assert_eq!(
            physical::PhysicalCountPlan::new(alternatives.into_iter().next().unwrap()).family(),
            expected
        );
    }
}

#[test]
fn access_unary_shapes_preserve_only_semantically_safe_windows() {
    let path = node_path(ir::NodeAccessPlan::AllScan);
    let ordering = ir::OrderKeys::from(ir::OrderKey {
        property: name("age"),
        order: Order::Asc,
    });
    for access_stream in [
        logical::AccessStream::Order(logical::AccessOrder::new(path.clone(), ordering.clone())),
        logical::AccessStream::Window(logical::AccessWindow::new(
            path.clone(),
            logical::AccessWindowRange::new(2, None).unwrap(),
        )),
        logical::AccessStream::Window(logical::AccessWindow::new(
            path.clone(),
            logical::AccessWindowRange::new(2, Some(5)).unwrap(),
        )),
        logical::AccessStream::Filter(logical::AccessFilter::new(path.clone(), predicate())),
    ] {
        assert_eq!(
            plans(apply(
                logical::RootStream::Access(access_stream),
                context::ParamBindings::default(),
                BTreeSet::new(),
            ))
            .len(),
            1
        );
    }
}

#[test]
fn recursive_access_cursors_cover_every_unary_shape_and_residual_source() {
    with_rule_input(|rule| {
        let node_residual = ir::NodeAccessPlan::ScanThenFilter {
            source: ir::NodeAccessSourcePlan::from_unfiltered(ir::NodeAccessPlan::AllScan),
            residual: predicate(),
        };
        assert!(matches!(
            node_count_plans(&node_residual, exec::ExecCountWindowPlan::identity(), rule,)
                .unwrap()
                .as_slice(),
            [exec::ExecCountPlan::Stream(exec::ExecCountStreamPlan {
                cursor: exec::ExecCountCursorPlan::Filter { .. },
                ..
            })]
        ));
        let edge_residual = ir::EdgeAccessPlan::ScanThenFilter {
            source: ir::EdgeAccessSourcePlan::from_unfiltered(ir::EdgeAccessPlan::AllScan),
            residual: predicate(),
        };
        assert!(matches!(
            edge_count_plans(&edge_residual, exec::ExecCountWindowPlan::identity(), rule,)
                .unwrap()
                .as_slice(),
            [exec::ExecCountPlan::Stream(exec::ExecCountStreamPlan {
                cursor: exec::ExecCountCursorPlan::Filter { .. },
                ..
            })]
        ));

        let node = node_path(ir::NodeAccessPlan::AllScan);
        let edge = edge_path(ir::EdgeAccessPlan::AllScan);
        let streams = [
            logical::AccessStream::Path(edge),
            logical::AccessStream::Order(logical::AccessOrder::new(node.clone(), ordering())),
            logical::AccessStream::Distinct(logical::AccessDistinct::new(node.clone())),
            logical::AccessStream::Window(logical::AccessWindow::new(
                node.clone(),
                logical::AccessWindowRange::new(1, Some(3)).unwrap(),
            )),
            logical::AccessStream::Filter(logical::AccessFilter::new(node.clone(), predicate())),
            logical::AccessStream::Pipeline(
                logical::AccessPipeline::new(
                    node,
                    ir::AtLeast::from_one(logical::StreamPipelineOp::Distinct),
                )
                .unwrap(),
            ),
        ];
        for stream in &streams {
            assert!(access_stream_cursor(stream, rule).is_ok());
        }
        let write = logical::AccessStream::Pipeline(
            logical::AccessPipeline::new(
                node_path(ir::NodeAccessPlan::AllScan),
                ir::AtLeast::from_one(logical::StreamPipelineOp::VariableWrite {
                    op: logical::StreamVariableWriteOp::Store(name("saved")),
                }),
            )
            .unwrap(),
        );
        assert!(access_stream_cursor(&write, rule).is_err());
        assert!(matches!(
            access_count_plans(&write, rule).unwrap().as_slice(),
            [exec::ExecCountPlan::InputRows { .. }]
        ));
    });
}

#[test]
fn bitmap_batch_detection_covers_empty_non_point_and_identity_mismatch_inputs() {
    let node_other_key = exec::ExecNodeBitmapExpr::PointRead {
        index: catalog::NodeEqualityIndexMeta::new(name("node_eq:User:status"))
            .try_into()
            .unwrap(),
        key: catalog::ScopedPropertyKey::try_new("User", "role").unwrap(),
        value: exec_indexed("admin"),
    };
    let node_non_point = exec::ExecNodeBitmapExpr::Union {
        driver: Box::new(exec_node_point("active")),
        rest: ir::AtLeast::from_one(exec_node_point("paused")),
    };
    assert!(node_bitmap_batch(&[]).is_none());
    assert!(node_bitmap_batch(core::slice::from_ref(&node_non_point)).is_none());
    assert!(node_bitmap_batch(&[exec_node_point("active"), node_non_point.clone()]).is_none());
    assert!(node_bitmap_batch(&[exec_node_point("active"), node_other_key]).is_none());

    let edge_other_key = exec::ExecEdgeBitmapExpr::PointRead {
        index: exec::ExecEdgeNonUniqueEqualityIndex::try_from(catalog::EdgeEqualityIndexMeta::new(
            name("edge_eq:LIKES:status"),
        ))
        .unwrap(),
        key: catalog::ScopedPropertyKey::try_new("LIKES", "kind").unwrap(),
        value: exec_indexed("friend"),
    };
    let edge_non_point = exec::ExecEdgeBitmapExpr::Intersect {
        driver: Box::new(exec_edge_point("active")),
        rest: ir::AtLeast::from_one(exec_edge_point("paused")),
    };
    assert!(edge_bitmap_batch(&[]).is_none());
    assert!(edge_bitmap_batch(core::slice::from_ref(&edge_non_point)).is_none());
    assert!(edge_bitmap_batch(&[exec_edge_point("active"), edge_non_point.clone()]).is_none());
    assert!(edge_bitmap_batch(&[exec_edge_point("active"), edge_other_key]).is_none());
}

#[test]
fn bitmap_classification_declines_unique_null_nan_dynamic_and_non_equality_sources() {
    let node_cases = [
        node_equality(
            "node_eq:User:email",
            "email",
            literal(PropertyValue::from("alice@example.test")),
            catalog::IndexUniqueness::Unique,
        ),
        node_equality(
            "node_eq:User:status",
            "status",
            literal(PropertyValue::Null),
            catalog::IndexUniqueness::NonUnique,
        ),
        node_equality(
            "node_eq:User:score",
            "score",
            literal(PropertyValue::F64(f64::NAN)),
            catalog::IndexUniqueness::NonUnique,
        ),
        ir::NodeAccessPlan::AllScan,
    ];
    with_rule_input(|rule| {
        for source in &node_cases {
            assert!(node_bitmap_expr(source, rule).unwrap().is_none());
        }
        for source in [
            edge_equality(
                "edge_eq:LIKES:status",
                "status",
                literal(PropertyValue::Null),
            ),
            edge_equality(
                "edge_eq:LIKES:score",
                "score",
                literal(PropertyValue::F32(f32::NAN)),
            ),
            ir::EdgeAccessPlan::AllScan,
        ] {
            assert!(edge_bitmap_expr(&source, rule).unwrap().is_none());
        }

        let node_children = ir::AtLeast::from_pair(
            ir::NodeAccessSourcePlan::new(node_equality(
                "node_eq:User:status",
                "status",
                literal(PropertyValue::from("active")),
                catalog::IndexUniqueness::NonUnique,
            ))
            .unwrap(),
            ir::NodeAccessSourcePlan::new(node_equality(
                "node_eq:User:role",
                "role",
                literal(PropertyValue::from("admin")),
                catalog::IndexUniqueness::NonUnique,
            ))
            .unwrap(),
        );
        assert!(
            node_bitmap_expr(&ir::NodeAccessPlan::Union(node_children.clone()), rule)
                .unwrap()
                .is_some()
        );
        assert!(
            node_bitmap_expr(&ir::NodeAccessPlan::Intersect(node_children), rule)
                .unwrap()
                .is_some()
        );

        let edge_children = ir::AtLeast::from_pair(
            ir::EdgeAccessSourcePlan::new(edge_equality(
                "edge_eq:LIKES:status",
                "status",
                literal(PropertyValue::from("active")),
            ))
            .unwrap(),
            ir::EdgeAccessSourcePlan::new(edge_equality(
                "edge_eq:LIKES:kind",
                "kind",
                literal(PropertyValue::from("friend")),
            ))
            .unwrap(),
        );
        assert!(
            edge_bitmap_expr(&ir::EdgeAccessPlan::Union(edge_children.clone()), rule)
                .unwrap()
                .is_some()
        );
        assert!(
            edge_bitmap_expr(&ir::EdgeAccessPlan::Intersect(edge_children), rule)
                .unwrap()
                .is_some()
        );
    });

    let late_scope = name("items");
    let shadowed_field = name("status");
    with_rule_input_bindings(
        context::ParamBindings::default(),
        BTreeSet::from([late_scope]),
        |rule| {
            assert!(node_bitmap_expr(
                &node_equality(
                    "node_eq:User:status",
                    "status",
                    ir::IndexValue::Param(shadowed_field.clone()),
                    catalog::IndexUniqueness::NonUnique,
                ),
                rule,
            )
            .unwrap()
            .is_none());
            assert!(edge_bitmap_expr(
                &edge_equality(
                    "edge_eq:LIKES:status",
                    "status",
                    ir::IndexValue::Param(shadowed_field),
                ),
                rule,
            )
            .unwrap()
            .is_none());
        },
    );
}

#[test]
fn every_nested_planning_error_is_propagated_without_late_algorithm_selection() {
    let invalid_bound =
        || ir::StreamBoundPlan::Expr(ir::StreamBoundExprPlan::new(Expr::Id).unwrap());
    let invalid_limit = || logical::StreamPipelineOp::Limit {
        count: invalid_bound(),
    };
    let invalid_skip = logical::StreamPipelineOp::Skip {
        count: invalid_bound(),
    };
    let invalid_range_start = ir::StreamRangePlan::Dynamic(
        ir::StreamDynamicRange::new(
            invalid_bound(),
            ir::StreamBoundPlan::Expr(ir::StreamBoundExprPlan::new(Expr::param("end")).unwrap()),
        )
        .unwrap(),
    );
    let invalid_range_end = ir::StreamRangePlan::Dynamic(
        ir::StreamDynamicRange::new(
            ir::StreamBoundPlan::Expr(ir::StreamBoundExprPlan::new(Expr::param("start")).unwrap()),
            invalid_bound(),
        )
        .unwrap(),
    );
    assert!(append_window(exec::ExecCountWindowPlan::identity(), &invalid_limit()).is_err());
    assert!(append_window(exec::ExecCountWindowPlan::identity(), &invalid_skip).is_err());
    assert!(range_exprs(&invalid_range_start).is_err());
    assert!(range_exprs(&invalid_range_end).is_err());
    assert!(append_window(
        exec::ExecCountWindowPlan::identity(),
        &logical::StreamPipelineOp::Range {
            range: invalid_range_start.clone(),
        },
    )
    .is_err());
    assert!(trailing_count_window(&[invalid_limit()]).is_err());
    assert!(fold_cursor(exec::ExecCountCursorPlan::NodeFullScan, &[invalid_limit()],).is_err());

    let missing_node = || {
        node_equality(
            "node_eq:User:status",
            "status",
            ir::IndexValue::Param(name("missing")),
            catalog::IndexUniqueness::NonUnique,
        )
    };
    let missing_edge = || {
        edge_equality(
            "edge_eq:LIKES:status",
            "status",
            ir::IndexValue::Param(name("missing")),
        )
    };
    let node_source = |plan| ir::NodeAccessSourcePlan::new(plan).unwrap();
    let edge_source = |plan| ir::EdgeAccessSourcePlan::new(plan).unwrap();

    with_rule_input(|rule| {
        let missing_path = node_path(missing_node());
        for stream in [
            logical::AccessStream::Path(missing_path.clone()),
            logical::AccessStream::Order(logical::AccessOrder::new(
                missing_path.clone(),
                ordering(),
            )),
            logical::AccessStream::Distinct(logical::AccessDistinct::new(missing_path.clone())),
            logical::AccessStream::Window(logical::AccessWindow::new(
                missing_path.clone(),
                logical::AccessWindowRange::new(1, Some(2)).unwrap(),
            )),
            logical::AccessStream::Filter(logical::AccessFilter::new(
                missing_path.clone(),
                predicate(),
            )),
            logical::AccessStream::Pipeline(
                logical::AccessPipeline::new(
                    missing_path,
                    ir::AtLeast::from_one(logical::StreamPipelineOp::Distinct),
                )
                .unwrap(),
            ),
        ] {
            assert!(access_stream_cursor(&stream, rule).is_err());
            assert!(access_count_plans(&stream, rule).is_err());
        }
        assert!(access_stream_cursor(
            &logical::AccessStream::Path(edge_path(missing_edge())),
            rule,
        )
        .is_err());

        let invalid_access_suffix = logical::AccessPipeline::new(
            node_path(ir::NodeAccessPlan::AllScan),
            ir::AtLeast::from_one(invalid_limit()),
        )
        .unwrap();
        assert!(access_pipeline_count(&invalid_access_suffix, rule).is_err());
        let invalid_access_cursor = logical::AccessPipeline::new(
            node_path(missing_node()),
            ir::AtLeast::from_one(logical::StreamPipelineOp::Distinct),
        )
        .unwrap();
        assert!(access_pipeline_count(&invalid_access_cursor, rule).is_err());
        let invalid_access_fold = logical::AccessPipeline::new(
            node_path(ir::NodeAccessPlan::AllScan),
            ir::AtLeast::from_one_and_rest(
                invalid_limit(),
                vec![logical::StreamPipelineOp::Distinct],
            ),
        )
        .unwrap();
        assert!(access_pipeline_count(&invalid_access_fold, rule).is_err());

        let invalid_root_suffix = logical::RootPipeline::new(
            access(node_path(ir::NodeAccessPlan::AllScan)),
            ir::AtLeast::from_one(invalid_limit()),
        )
        .unwrap();
        assert!(root_pipeline_count(&invalid_root_suffix, rule).is_err());
        assert!(count_plans(
            &logical::RootStream::Pipeline(Box::new(invalid_root_suffix)),
            rule,
        )
        .is_err());
        let invalid_root_cursor = logical::RootPipeline::new(
            logical::RootStream::Access(logical::AccessStream::Path(node_path(missing_node()))),
            ir::AtLeast::from_one(logical::StreamPipelineOp::Distinct),
        )
        .unwrap();
        assert!(root_pipeline_count(&invalid_root_cursor, rule).is_err());
        let invalid_root_fold = logical::RootPipeline::new(
            access(node_path(ir::NodeAccessPlan::AllScan)),
            ir::AtLeast::from_one_and_rest(
                invalid_limit(),
                vec![logical::StreamPipelineOp::Distinct],
            ),
        )
        .unwrap();
        assert!(root_pipeline_count(&invalid_root_fold, rule).is_err());

        let node_bitmap_error = ir::NodeAccessPlan::Union(ir::AtLeast::from_pair(
            node_source(missing_node()),
            node_source(node_equality(
                "node_eq:User:role",
                "role",
                literal(PropertyValue::from("admin")),
                catalog::IndexUniqueness::NonUnique,
            )),
        ));
        assert!(node_count_plans(
            &node_bitmap_error,
            exec::ExecCountWindowPlan::identity(),
            rule,
        )
        .is_err());
        let node_cursor_error = ir::NodeAccessPlan::Union(ir::AtLeast::from_pair(
            node_source(ir::NodeAccessPlan::AllScan),
            node_source(missing_node()),
        ));
        assert!(node_count_plans(
            &node_cursor_error,
            exec::ExecCountWindowPlan::identity(),
            rule,
        )
        .is_err());
        let node_residual_error = ir::NodeAccessPlan::ScanThenFilter {
            source: node_source(missing_node()),
            residual: predicate(),
        };
        assert!(node_count_plans(
            &node_residual_error,
            exec::ExecCountWindowPlan::identity(),
            rule,
        )
        .is_err());
        let node_intersection_error = ir::NodeAccessPlan::Intersect(ir::AtLeast::from_pair(
            node_source(missing_node()),
            node_source(node_range_plan()),
        ));
        assert!(node_count_plans(
            &node_intersection_error,
            exec::ExecCountWindowPlan::identity(),
            rule,
        )
        .is_err());
        let node_range_filter_error = ir::NodeAccessPlan::Intersect(ir::AtLeast::from_pair(
            node_source(node_range_plan()),
            node_source(missing_node()),
        ));
        assert!(node_count_plans(
            &node_range_filter_error,
            exec::ExecCountWindowPlan::identity(),
            rule,
        )
        .is_err());
        let node_fallback_error = ir::NodeAccessPlan::Intersect(ir::AtLeast::from_pair_and_rest(
            node_source(node_range_plan()),
            node_source(node_range_plan()),
            vec![node_source(missing_node())],
        ));
        assert!(node_count_plans(
            &node_fallback_error,
            exec::ExecCountWindowPlan::identity(),
            rule,
        )
        .is_err());

        let edge_bitmap_error = ir::EdgeAccessPlan::Union(ir::AtLeast::from_pair(
            edge_source(missing_edge()),
            edge_source(edge_equality(
                "edge_eq:LIKES:kind",
                "kind",
                literal(PropertyValue::from("friend")),
            )),
        ));
        assert!(edge_count_plans(
            &edge_bitmap_error,
            exec::ExecCountWindowPlan::identity(),
            rule,
        )
        .is_err());
        let edge_cursor_error = ir::EdgeAccessPlan::Union(ir::AtLeast::from_pair(
            edge_source(ir::EdgeAccessPlan::AllScan),
            edge_source(missing_edge()),
        ));
        assert!(edge_count_plans(
            &edge_cursor_error,
            exec::ExecCountWindowPlan::identity(),
            rule,
        )
        .is_err());
        let edge_residual_error = ir::EdgeAccessPlan::ScanThenFilter {
            source: edge_source(missing_edge()),
            residual: predicate(),
        };
        assert!(edge_count_plans(
            &edge_residual_error,
            exec::ExecCountWindowPlan::identity(),
            rule,
        )
        .is_err());
        let edge_intersection_error = ir::EdgeAccessPlan::Intersect(ir::AtLeast::from_pair(
            edge_source(missing_edge()),
            edge_source(edge_range_plan()),
        ));
        assert!(edge_count_plans(
            &edge_intersection_error,
            exec::ExecCountWindowPlan::identity(),
            rule,
        )
        .is_err());
        let edge_range_filter_error = ir::EdgeAccessPlan::Intersect(ir::AtLeast::from_pair(
            edge_source(edge_range_plan()),
            edge_source(missing_edge()),
        ));
        assert!(edge_count_plans(
            &edge_range_filter_error,
            exec::ExecCountWindowPlan::identity(),
            rule,
        )
        .is_err());
        let edge_fallback_error = ir::EdgeAccessPlan::Intersect(ir::AtLeast::from_pair_and_rest(
            edge_source(edge_range_plan()),
            edge_source(edge_range_plan()),
            vec![edge_source(missing_edge())],
        ));
        assert!(edge_count_plans(
            &edge_fallback_error,
            exec::ExecCountWindowPlan::identity(),
            rule,
        )
        .is_err());
    });
}

#[test]
fn pipeline_operator_matrix_normalizes_only_the_trailing_safe_region() {
    let dynamic = |param: &str| {
        ir::StreamBoundPlan::Expr(
            ir::StreamBoundExprPlan::new(helix_ast::expr::Expr::param(param)).unwrap(),
        )
    };
    let window_ops = vec![
        logical::StreamPipelineOp::Window {
            window: logical::AccessWindowRange::new(2, None).unwrap(),
        },
        logical::StreamPipelineOp::Window {
            window: logical::AccessWindowRange::new(1, Some(5)).unwrap(),
        },
        logical::StreamPipelineOp::Limit {
            count: ir::StreamBoundPlan::Literal(8),
        },
        logical::StreamPipelineOp::Skip {
            count: dynamic("skip"),
        },
        logical::StreamPipelineOp::Range {
            range: ir::StreamRangePlan::Literal(ir::StreamLiteralRange::new(1, 4).unwrap()),
        },
        logical::StreamPipelineOp::Range {
            range: ir::StreamRangePlan::Dynamic(
                ir::StreamDynamicRange::new(dynamic("start"), dynamic("end")).unwrap(),
            ),
        },
        logical::StreamPipelineOp::Order {
            ordering: ordering(),
        },
    ];
    let (prefix, normalized) = trailing_count_window(&window_ops).unwrap();
    assert!(prefix.is_empty());
    assert_ne!(normalized, exec::ExecCountWindowPlan::identity());

    let semantic_ops = vec![
        logical::StreamPipelineOp::Filter {
            predicate: predicate(),
        },
        logical::StreamPipelineOp::Expand { plan: expand() },
        logical::StreamPipelineOp::VectorSearch {
            plan: restricted_vector(),
        },
        logical::StreamPipelineOp::TextSearch {
            plan: restricted_text(),
        },
        logical::StreamPipelineOp::Variable {
            op: logical::PureStreamVariableOp::Select(name("saved")),
        },
        logical::StreamPipelineOp::Distinct,
    ];
    for op in &semantic_ops {
        assert!(append_window(exec::ExecCountWindowPlan::identity(), op).is_err());
        assert!(fold_cursor(
            exec::ExecCountCursorPlan::NodeFullScan,
            std::slice::from_ref(op),
        )
        .is_ok());
    }
    assert!(matches!(
        fold_cursor(
            exec::ExecCountCursorPlan::NodeFullScan,
            &[logical::StreamPipelineOp::Order {
                ordering: ordering(),
            }],
        )
        .unwrap(),
        exec::ExecCountCursorPlan::Order { .. }
    ));
    assert!(matches!(
        fold_cursor(
            exec::ExecCountCursorPlan::NodeFullScan,
            &[logical::StreamPipelineOp::Limit {
                count: ir::StreamBoundPlan::Literal(2),
            }],
        )
        .unwrap(),
        exec::ExecCountCursorPlan::Window { .. }
    ));

    let mixed = vec![
        logical::StreamPipelineOp::Limit {
            count: ir::StreamBoundPlan::Literal(5),
        },
        logical::StreamPipelineOp::Filter {
            predicate: predicate(),
        },
        logical::StreamPipelineOp::Skip {
            count: ir::StreamBoundPlan::Literal(1),
        },
    ];
    let (prefix, normalized) = trailing_count_window(&mixed).unwrap();
    assert_eq!(prefix.len(), 2);
    assert_eq!(normalized.skip, exec::ExecUsizeExpr::Literal(1));
    let cursor = fold_cursor(exec::ExecCountCursorPlan::NodeFullScan, prefix).unwrap();
    assert!(matches!(
        cursor,
        exec::ExecCountCursorPlan::Filter { input, .. }
            if matches!(input.as_ref(), exec::ExecCountCursorPlan::Window { .. })
    ));

    let write = logical::StreamPipelineOp::VariableWrite {
        op: logical::StreamVariableWriteOp::Store(name("saved")),
    };
    assert!(append_window(exec::ExecCountWindowPlan::identity(), &write).is_err());
    assert!(fold_cursor(exec::ExecCountCursorPlan::NodeFullScan, &[write]).is_err());
}

#[test]
fn window_expression_matrix_accepts_params_and_rejects_interpretive_expressions() {
    let literal_bound = ir::StreamBoundPlan::Literal(3);
    assert_eq!(
        bound_expr(&literal_bound).unwrap(),
        exec::ExecUsizeExpr::Literal(3)
    );
    let param_bound = ir::StreamBoundPlan::Expr(
        ir::StreamBoundExprPlan::new(helix_ast::expr::Expr::param("limit")).unwrap(),
    );
    assert_eq!(
        bound_expr(&param_bound).unwrap(),
        exec::ExecUsizeExpr::Param(name("limit"))
    );

    for expression in [
        Expr::Id,
        Expr::Timestamp,
        Expr::DateTimeNow,
        Expr::prop("limit"),
        Expr::param("missing").add_expr(Expr::val(1)),
        Expr::param("missing").sub_expr(Expr::val(1)),
        Expr::param("missing").mul_expr(Expr::val(1)),
        Expr::param("missing").div_expr(Expr::val(0)),
        Expr::param("missing").modulo(Expr::val(0)),
        Expr::param("missing").neg_expr(),
        Expr::case(vec![], Some(Expr::param("missing"))),
    ] {
        let expression = ir::StreamBoundExprPlan::new(expression).unwrap();
        assert_eq!(
            bound_expr(&ir::StreamBoundPlan::Expr(expression))
                .unwrap_err()
                .reason
                .as_ref(),
            "unsupported_count_window_expression"
        );
    }
}

#[test]
fn access_pipeline_with_only_windows_becomes_a_direct_count() {
    let pipeline = logical::AccessPipeline::new(
        node_path(ir::NodeAccessPlan::AllScan),
        ir::AtLeast::from_one_and_rest(
            logical::StreamPipelineOp::Window {
                window: logical::AccessWindowRange::new(1, None).unwrap(),
            },
            vec![
                logical::StreamPipelineOp::Range {
                    range: ir::StreamRangePlan::Literal(ir::StreamLiteralRange::new(2, 8).unwrap()),
                },
                logical::StreamPipelineOp::Order {
                    ordering: ordering(),
                },
            ],
        ),
    )
    .unwrap();
    assert!(matches!(
        plans(apply(
            logical::RootStream::Access(logical::AccessStream::Pipeline(pipeline)),
            context::ParamBindings::default(),
            BTreeSet::new(),
        ))
        .as_slice(),
        [exec::ExecCountPlan::NodeFullScan { .. }]
    ));
}

#[test]
fn root_shape_matrix_uses_exact_scalar_row_and_runtime_dependencies() {
    let access_root = || access(node_path(ir::NodeAccessPlan::AllScan));
    let scalar_roots = [
        logical::RootStream::Project(Box::new(logical::StreamProject::new(
            access_root(),
            ir::ProjectionPlan::Id,
        ))),
        logical::RootStream::Cardinality(Box::new(logical::StreamCardinality::new(access_root()))),
        logical::RootStream::Aggregate(Box::new(logical::StreamAggregate::new(
            access_root(),
            ir::AggregatePlan::Group(name("status")),
        ))),
    ];
    for root in scalar_roots {
        assert!(matches!(
            plans(apply(
                root,
                context::ParamBindings::default(),
                BTreeSet::new(),
            ))
            .as_slice(),
            [exec::ExecCountPlan::InputScalars { .. }]
        ));
    }

    assert!(matches!(
        plans(apply(
            logical::RootStream::VariableSource(logical::VariableSource::new(name("saved"))),
            context::ParamBindings::default(),
            BTreeSet::new(),
        ))
        .as_slice(),
        [exec::ExecCountPlan::RuntimeInput { .. }]
    ));
    assert!(matches!(
        plans(apply(
            logical::RootStream::VariableWrite(Box::new(logical::StreamVariableWrite::new(
                access_root(),
                logical::StreamVariableWriteOp::Store(name("saved")),
            ))),
            context::ParamBindings::default(),
            BTreeSet::new(),
        ))
        .as_slice(),
        [exec::ExecCountPlan::InputRows { .. }]
    ));
}

#[test]
fn root_pipelines_preserve_access_runtime_and_barrier_cursor_shapes() {
    let pipeline = |input| {
        logical::RootPipeline::new(
            input,
            ir::AtLeast::from_one(logical::StreamPipelineOp::Distinct),
        )
        .unwrap()
    };
    for (input, expected_dependency) in [
        (
            access(node_path(ir::NodeAccessPlan::AllScan)),
            exec::ExecCountDependency::Direct,
        ),
        (
            logical::RootStream::VariableSource(logical::VariableSource::new(name("saved"))),
            exec::ExecCountDependency::Direct,
        ),
        (
            logical::RootStream::Project(Box::new(logical::StreamProject::new(
                access(node_path(ir::NodeAccessPlan::AllScan)),
                ir::ProjectionPlan::Id,
            ))),
            exec::ExecCountDependency::Rows,
        ),
    ] {
        let [plan] = plans(apply(
            logical::RootStream::Pipeline(Box::new(pipeline(input))),
            context::ParamBindings::default(),
            BTreeSet::new(),
        ))
        .try_into()
        .unwrap();
        assert_eq!(plan.dependency().unwrap(), expected_dependency);
    }

    let write_pipeline = logical::RootPipeline::new(
        access(node_path(ir::NodeAccessPlan::AllScan)),
        ir::AtLeast::from_one(logical::StreamPipelineOp::VariableWrite {
            op: logical::StreamVariableWriteOp::Store(name("saved")),
        }),
    )
    .unwrap();
    assert!(matches!(
        plans(apply(
            logical::RootStream::Pipeline(Box::new(write_pipeline)),
            context::ParamBindings::default(),
            BTreeSet::new(),
        ))
        .as_slice(),
        [exec::ExecCountPlan::InputRows { .. }]
    ));
}

#[test]
fn count_plan_cursor_and_cost_matrix_cover_every_physical_family() {
    let mut direct = Vec::new();
    for source in [
        ir::NodeAccessPlan::Empty,
        ir::NodeAccessPlan::PointIds { ids: element_ids() },
        ir::NodeAccessPlan::FromParam {
            param: name("nodes"),
        },
        ir::NodeAccessPlan::FromVar {
            variable: name("nodes"),
        },
        ir::NodeAccessPlan::AllScan,
        ir::NodeAccessPlan::LabelScan {
            label: name("User"),
        },
        node_range_plan(),
        node_vector_search(),
        node_text_search(),
    ] {
        direct.extend(plans(apply(
            access(node_path(source)),
            context::ParamBindings::default(),
            BTreeSet::new(),
        )));
    }
    for source in [
        ir::EdgeAccessPlan::Empty,
        ir::EdgeAccessPlan::PointIds { ids: element_ids() },
        ir::EdgeAccessPlan::FromParam {
            param: name("edges"),
        },
        ir::EdgeAccessPlan::FromVar {
            variable: name("edges"),
        },
        ir::EdgeAccessPlan::AllScan,
        ir::EdgeAccessPlan::LabelScan {
            label: name("LIKES"),
        },
        edge_range_plan(),
        edge_vector_search(),
        edge_text_search(),
    ] {
        direct.extend(plans(apply(
            access(edge_path(source)),
            context::ParamBindings::default(),
            BTreeSet::new(),
        )));
    }
    for (source, params, late) in [
        (
            access(node_path(node_equality(
                "node_eq:User:status",
                "status",
                literal(PropertyValue::from("active")),
                catalog::IndexUniqueness::NonUnique,
            ))),
            context::ParamBindings::default(),
            BTreeSet::new(),
        ),
        (
            access(node_path(node_equality(
                "node_eq:User:email",
                "email",
                literal(PropertyValue::from("alice@example.test")),
                catalog::IndexUniqueness::Unique,
            ))),
            context::ParamBindings::default(),
            BTreeSet::new(),
        ),
        (
            access(node_path(node_equality(
                "node_eq:User:status",
                "status",
                literal(PropertyValue::Null),
                catalog::IndexUniqueness::NonUnique,
            ))),
            context::ParamBindings::default(),
            BTreeSet::new(),
        ),
        (
            access(node_path(node_equality(
                "node_eq:User:status",
                "status",
                ir::IndexValue::Param(name("status")),
                catalog::IndexUniqueness::NonUnique,
            ))),
            context::ParamBindings::default(),
            BTreeSet::from([name("status")]),
        ),
        (
            access(edge_path(edge_equality(
                "edge_eq:LIKES:status",
                "status",
                literal(PropertyValue::from("active")),
            ))),
            context::ParamBindings::default(),
            BTreeSet::new(),
        ),
        (
            access(edge_path(edge_equality(
                "edge_eq:LIKES:status",
                "status",
                literal(PropertyValue::Null),
            ))),
            context::ParamBindings::default(),
            BTreeSet::new(),
        ),
        (
            access(edge_path(edge_equality(
                "edge_eq:LIKES:status",
                "status",
                ir::IndexValue::Param(name("status")),
            ))),
            context::ParamBindings::default(),
            BTreeSet::from([name("status")]),
        ),
    ] {
        direct.extend(plans(apply(source, params, late)));
    }
    direct.extend([
        exec::ExecCountPlan::RuntimeInput {
            input: exec::ExecRuntimeInputPlan::Variable(name("rows")),
            window: exec::ExecCountWindowPlan::identity(),
        },
        exec::ExecCountPlan::InputRows {
            window: exec::ExecCountWindowPlan::identity(),
        },
    ]);

    let scalar_input = exec::ExecCountPlan::InputScalars {
        window: exec::ExecCountWindowPlan::identity(),
    };

    let stats = context::StatsSnapshot::default()
        .with_node_label_cardinality(name("User"), 17)
        .with_edge_label_cardinality(name("LIKES"), 19)
        .with_node_eq_cardinality(
            catalog::ScopedPropertyKey::try_new("User", "status").unwrap(),
            3,
        )
        .with_node_eq_cardinality(
            catalog::ScopedPropertyKey::try_new("User", "email").unwrap(),
            1,
        )
        .with_edge_eq_cardinality(
            catalog::ScopedPropertyKey::try_new("LIKES", "status").unwrap(),
            4,
        )
        .with_node_range_cardinality(
            catalog::ScopedPropertyDirectionKey::try_new("User", "age", RangeIndexDirection::Asc)
                .unwrap(),
            11,
        )
        .with_edge_range_cardinality(
            catalog::ScopedPropertyDirectionKey::try_new("LIKES", "age", RangeIndexDirection::Desc)
                .unwrap(),
            13,
        );
    let storage = cost::StorageCostProfile::default();
    assert_eq!(
        count_cost(&scalar_input, &stats, &storage),
        count_cost(
            &exec::ExecCountPlan::InputRows {
                window: exec::ExecCountWindowPlan::identity(),
            },
            &stats,
            &storage,
        )
    );
    let mut cursors = Vec::new();
    let stream = exec::ExecCountPlan::Stream(exec::ExecCountStreamPlan {
        cursor: exec::ExecCountCursorPlan::NodeFullScan,
        window: exec::ExecCountWindowPlan::identity(),
    });
    assert_eq!(
        count_cost(&stream, &stats, &storage),
        cursor_cost(&exec::ExecCountCursorPlan::NodeFullScan, &stats, &storage,)
    );
    cursors.push(count_plan_cursor(stream).unwrap());
    for plan in direct {
        let cost = count_cost(&plan, &stats, &storage);
        assert_eq!(cost, count_cost(&plan, &stats, &storage));
        cursors.push(count_plan_cursor(plan).unwrap());
    }

    let node_batch = exec::ExecNodeBitmapExpr::BatchedUnionRead {
        index: catalog::NodeEqualityIndexMeta::new(name("node_eq:User:status"))
            .try_into()
            .unwrap(),
        key: catalog::ScopedPropertyKey::try_new("User", "status").unwrap(),
        values: ir::AtLeast::from_pair(exec_indexed("active"), exec_indexed("inactive")),
    };
    let edge_batch = exec::ExecEdgeBitmapExpr::BatchedUnionRead {
        index: exec::ExecEdgeNonUniqueEqualityIndex::try_from(catalog::EdgeEqualityIndexMeta::new(
            name("edge_eq:LIKES:status"),
        ))
        .unwrap(),
        key: catalog::ScopedPropertyKey::try_new("LIKES", "status").unwrap(),
        values: ir::AtLeast::from_pair(exec_indexed("active"), exec_indexed("inactive")),
    };
    cursors.extend([
        exec::ExecCountCursorPlan::NodeBitmap(exec::ExecNodeBitmapExpr::Union {
            driver: Box::new(node_batch),
            rest: ir::AtLeast::from_one(exec_node_point("pending")),
        }),
        exec::ExecCountCursorPlan::EdgeBitmap(exec::ExecEdgeBitmapExpr::Intersect {
            driver: Box::new(edge_batch),
            rest: ir::AtLeast::from_one(exec_edge_point("pending")),
        }),
        exec::ExecCountCursorPlan::EdgeBitmap(exec::ExecEdgeBitmapExpr::Union {
            driver: Box::new(exec_edge_point("active")),
            rest: ir::AtLeast::from_one(exec_edge_point("paused")),
        }),
        exec::ExecCountCursorPlan::Union {
            driver: Box::new(exec::ExecCountCursorPlan::NodeFullScan),
            rest: ir::AtLeast::from_one(exec::ExecCountCursorPlan::EdgeFullScan),
        },
        exec::ExecCountCursorPlan::Intersect {
            driver: Box::new(exec::ExecCountCursorPlan::NodeFullScan),
            rest: ir::AtLeast::from_one(exec::ExecCountCursorPlan::EdgeFullScan),
        },
        exec::ExecCountCursorPlan::Filter {
            input: Box::new(exec::ExecCountCursorPlan::NodeFullScan),
            predicate: predicate(),
        },
        exec::ExecCountCursorPlan::Window {
            input: Box::new(exec::ExecCountCursorPlan::NodeFullScan),
            window: exec::ExecCountWindowPlan::identity(),
        },
        exec::ExecCountCursorPlan::Order {
            input: Box::new(exec::ExecCountCursorPlan::NodeFullScan),
            plan: ir::OrderPlan::ExplicitSort(ordering()),
        },
        exec::ExecCountCursorPlan::Expand {
            input: Box::new(exec::ExecCountCursorPlan::NodeFullScan),
            plan: expand(),
        },
        exec::ExecCountCursorPlan::VectorSearch {
            input: Box::new(exec::ExecCountCursorPlan::NodeFullScan),
            plan: restricted_vector(),
        },
        exec::ExecCountCursorPlan::TextSearch {
            input: Box::new(exec::ExecCountCursorPlan::NodeFullScan),
            plan: restricted_text(),
        },
        exec::ExecCountCursorPlan::Variable {
            input: Box::new(exec::ExecCountCursorPlan::NodeFullScan),
            op: logical::PureStreamVariableOp::Select(name("saved")),
        },
        exec::ExecCountCursorPlan::Distinct {
            input: Box::new(exec::ExecCountCursorPlan::NodeFullScan),
            plan: exec::ExecCountDistinctPlan::HashRows,
        },
        exec::ExecCountCursorPlan::NodeAuthoritativeScan(
            exec::ExecNodeAuthoritativeScanPredicate::Predicate(predicate()),
        ),
        exec::ExecCountCursorPlan::EdgeAuthoritativeScan(
            exec::ExecEdgeAuthoritativeScanPredicate::Predicate(predicate()),
        ),
    ]);
    for cursor in cursors {
        let cost = cursor_cost(&cursor, &stats, &storage);
        assert_eq!(cost, cursor_cost(&cursor, &stats, &storage));
    }

    assert!(count_plan_cursor(exec::ExecCountPlan::Constant(1)).is_err());
    assert!(count_plan_cursor(exec::ExecCountPlan::InputScalars {
        window: exec::ExecCountWindowPlan::identity(),
    })
    .is_err());
}

/// A range count plan with bitmap filters becomes a cursor intersecting
/// the range driver with every filter, which the executor streams in range
/// order; an unfiltered range keeps its bare range cursor. Dropping the
/// filters would count every range match.
#[test]
fn filtered_range_count_cursors_keep_every_filter() {
    let node_driver = exec::ExecNodeVerifiedRangeScanPlan {
        index: catalog::NodeRangeIndexMeta::try_new("node-range").unwrap(),
        key: catalog::ScopedPropertyDirectionKey::try_new("User", "age", RangeIndexDirection::Asc)
            .unwrap(),
        range: ir::IndexRange::All,
    };
    let node = |membership| {
        exec::ExecCountPlan::NodeRange(exec::ExecNodeRangeCountPlan {
            driver: node_driver.clone(),
            membership,
            window: exec::ExecCountWindowPlan::identity(),
        })
    };
    assert_eq!(
        count_plan_cursor(node(exec::ExecNodeRangeMembershipPlan::All)).unwrap(),
        exec::ExecCountCursorPlan::NodeRange(node_driver.clone())
    );
    assert_eq!(
        count_plan_cursor(node(exec::ExecNodeRangeMembershipPlan::BitmapFilters(
            ir::AtLeast::try_from_vec(vec![exec_node_point("active"), exec_node_point("pending"),])
                .unwrap(),
        )))
        .unwrap(),
        exec::ExecCountCursorPlan::Intersect {
            driver: Box::new(exec::ExecCountCursorPlan::NodeRange(node_driver)),
            rest: ir::AtLeast::try_from_vec(vec![
                exec::ExecCountCursorPlan::NodeBitmap(exec_node_point("active")),
                exec::ExecCountCursorPlan::NodeBitmap(exec_node_point("pending")),
            ])
            .unwrap(),
        }
    );

    let edge_driver = exec::ExecEdgeVerifiedRangeScanPlan {
        index: catalog::EdgeRangeIndexMeta::try_new("edge-range").unwrap(),
        key: catalog::ScopedPropertyDirectionKey::try_new(
            "LIKES",
            "age",
            RangeIndexDirection::Desc,
        )
        .unwrap(),
        range: ir::IndexRange::All,
    };
    let edge = |membership| {
        exec::ExecCountPlan::EdgeRange(exec::ExecEdgeRangeCountPlan {
            driver: edge_driver.clone(),
            membership,
            window: exec::ExecCountWindowPlan::identity(),
        })
    };
    assert_eq!(
        count_plan_cursor(edge(exec::ExecEdgeRangeMembershipPlan::All)).unwrap(),
        exec::ExecCountCursorPlan::EdgeRange(edge_driver.clone())
    );
    assert_eq!(
        count_plan_cursor(edge(exec::ExecEdgeRangeMembershipPlan::BitmapFilters(
            ir::AtLeast::try_from_vec(vec![exec_edge_point("active")]).unwrap(),
        )))
        .unwrap(),
        exec::ExecCountCursorPlan::Intersect {
            driver: Box::new(exec::ExecCountCursorPlan::EdgeRange(edge_driver)),
            rest: ir::AtLeast::try_from_vec(vec![exec::ExecCountCursorPlan::EdgeBitmap(
                exec_edge_point("active"),
            )])
            .unwrap(),
        }
    );
}

/// A substring count costs what the count of its rows cost before it
/// read substring candidates, the filter over the count cursor of its IR
/// scope, for every scope a substring filter has (a label scan or an
/// unordered index-only set; a range scan or a range-driven intersection
/// delivers order and scopes none): the index only ever spares rows, so
/// plan choices around it do not move. Every scope is counted with `p`
/// late-bound: native lowering makes a bound parameter a literal, so a
/// parameter left in a scope is late-bound, and literals count the same
/// either way.
///
/// The one exception is a union of unique equalities on one key (`eq
/// email a OR eq email b`). Its set reads every owner in one batch, as an
/// `IN` list's does; the substring count prices that batch, which costs
/// less than the separate owner reads the count priced before.
#[test]
fn substring_counts_cost_the_filter_over_their_scope() {
    let storage = cost::StorageCostProfile::default();
    let node_key = |property: &str| catalog::ScopedPropertyKey::try_new("User", property);
    let edge_key = |property: &str| catalog::ScopedPropertyKey::try_new("LIKES", property);
    let ir::NodeAccessPlan::RangeIndex { key: node_age, .. } = node_range_plan() else {
        panic!("a range plan");
    };
    let ir::EdgeAccessPlan::RangeIndex { key: edge_age, .. } = edge_range_plan() else {
        panic!("a range plan");
    };
    let stats = context::StatsSnapshot::default()
        .with_node_label_cardinality(name("User"), 40_000)
        .with_node_eq_cardinality(node_key("status").unwrap(), 3_000)
        .with_node_eq_cardinality(node_key("tier").unwrap(), 500)
        .with_node_eq_cardinality(node_key("email").unwrap(), 1)
        .with_node_range_cardinality(node_age, 7_000)
        .with_edge_label_cardinality(name("LIKES"), 9_000)
        .with_edge_eq_cardinality(edge_key("status").unwrap(), 800)
        .with_edge_eq_cardinality(edge_key("kind").unwrap(), 120)
        .with_edge_range_cardinality(edge_age, 2_000);
    let residual = ir::PredicatePlan::new(Predicate::contains("bio", "timeout")).unwrap();
    let indexes = catalog::IndexCatalogSnapshot::default()
        .with_substring(
            catalog::SubstringIndexKey::property(catalog::ElementKind::Node, "User", "bio")
                .unwrap(),
        )
        .with_substring(
            catalog::SubstringIndexKey::property(catalog::ElementKind::Edge, "LIKES", "bio")
                .unwrap(),
        );
    let text = |value: &str| literal(PropertyValue::from(value));
    let set = |values: [PropertyValue; 2]| {
        ir::IndexValue::LiteralSet(ir::AtLeast::from_pair(
            ir::SecondaryIndexLiteral::new(values[0].clone()).unwrap(),
            ir::SecondaryIndexLiteral::new(values[1].clone()).unwrap(),
        ))
    };
    let param = || ir::IndexValue::Param(name("p"));
    let params = || {
        ir::IndexValue::ParamSet(ir::RuntimeEqualitySet::new(
            name("p"),
            NonZeroUsize::new(4).unwrap(),
        ))
    };
    let nodes = |plans: Vec<ir::NodeAccessPlan>| {
        ir::AtLeast::try_from_vec(
            plans
                .into_iter()
                .map(|plan| ir::NodeAccessSourcePlan::new(plan).unwrap())
                .collect(),
        )
        .unwrap()
    };
    let edges = |plans: Vec<ir::EdgeAccessPlan>| {
        ir::AtLeast::try_from_vec(
            plans
                .into_iter()
                .map(|plan| ir::EdgeAccessSourcePlan::new(plan).unwrap())
                .collect(),
        )
        .unwrap()
    };
    let point_range = |value: i64| {
        ir::IndexRange::Between(
            ir::IndexBetweenRange::new(
                ir::IndexBound::Inclusive(ir::RangeIndexValue::literal(value.into()).unwrap()),
                ir::IndexBound::Inclusive(ir::RangeIndexValue::literal(value.into()).unwrap()),
            )
            .unwrap(),
        )
    };
    let node_age = |value: i64| {
        let ir::NodeAccessPlan::RangeIndex {
            index,
            key,
            iteration,
            ..
        } = node_range_plan()
        else {
            panic!("a range plan");
        };
        ir::NodeAccessPlan::RangeIndex {
            index,
            key,
            range: point_range(value),
            iteration,
        }
    };
    let edge_age = |value: i64| {
        let ir::EdgeAccessPlan::RangeIndex {
            index,
            key,
            iteration,
            ..
        } = edge_range_plan()
        else {
            panic!("a range plan");
        };
        ir::EdgeAccessPlan::RangeIndex {
            index,
            key,
            range: point_range(value),
            iteration,
        }
    };
    let status = |value: ir::IndexValue| {
        node_equality(
            "node_eq:User:status",
            "status",
            value,
            catalog::IndexUniqueness::NonUnique,
        )
    };
    let tier = |value: &str| {
        node_equality(
            "node_eq:User:tier",
            "tier",
            text(value),
            catalog::IndexUniqueness::NonUnique,
        )
    };
    let email = |value: ir::IndexValue| {
        node_equality(
            "node_eq:User:email",
            "email",
            value,
            catalog::IndexUniqueness::Unique,
        )
    };
    let edge_status =
        |value: ir::IndexValue| edge_equality("edge_eq:LIKES:status", "status", value);
    let edge_kind = |value: &str| edge_equality("edge_eq:LIKES:kind", "kind", text(value));
    let node_costs = |scope: ir::NodeAccessPlan| {
        let filter = ir::SubstringFilterPlan::derive(
            ir::NodeAccessSourcePlan::new(scope.clone()).unwrap(),
            residual.clone(),
            &indexes,
        )
        .unwrap_or_else(|| panic!("{scope:?} scopes a substring filter"));
        let late = BTreeSet::from([name("p")]);
        let before = with_rule_input_bindings(context::ParamBindings::default(), late, |rule| {
            exec::ExecCountCursorPlan::Filter {
                input: Box::new(node_cursor(&scope, rule).unwrap()),
                predicate: residual.clone(),
            }
        });
        let substring = exec::ExecCountCursorPlan::NodeSubstring {
            scope: exec::ExecNodeSubstringScope::of(&scope),
            query: filter.query().clone(),
            residual: residual.clone(),
        };
        assert_eq!(
            physical::PhysicalCountPlan::new(exec::ExecCountPlan::Stream(
                exec::ExecCountStreamPlan {
                    cursor: substring.clone(),
                    window: exec::ExecCountWindowPlan::identity(),
                }
            ))
            .family(),
            physical::PhysicalCardinality::SubstringStream
        );
        (
            cursor_cost(&before, &stats, &storage),
            cursor_cost(&substring, &stats, &storage),
        )
    };
    let edge_costs = |scope: ir::EdgeAccessPlan| {
        let filter = ir::SubstringFilterPlan::derive(
            ir::EdgeAccessSourcePlan::new(scope.clone()).unwrap(),
            residual.clone(),
            &indexes,
        )
        .unwrap_or_else(|| panic!("{scope:?} scopes a substring filter"));
        let late = BTreeSet::from([name("p")]);
        let before = with_rule_input_bindings(context::ParamBindings::default(), late, |rule| {
            exec::ExecCountCursorPlan::Filter {
                input: Box::new(edge_cursor(&scope, rule).unwrap()),
                predicate: residual.clone(),
            }
        });
        let substring = exec::ExecCountCursorPlan::EdgeSubstring {
            scope: exec::ExecEdgeSubstringScope::of(&scope),
            query: filter.query().clone(),
            residual: residual.clone(),
        };
        (
            cursor_cost(&before, &stats, &storage),
            cursor_cost(&substring, &stats, &storage),
        )
    };
    let equalities = [
        text("active"),
        literal(PropertyValue::Null),
        literal(PropertyValue::F64(f64::NAN)),
        set([PropertyValue::from("a"), PropertyValue::from("b")]),
        set([PropertyValue::from("a"), PropertyValue::Null]),
        param(),
        params(),
    ];
    let mut node_scopes = vec![
        ir::NodeAccessPlan::LabelScan {
            label: name("User"),
        },
        email(text("a@example.test")),
        email(set([PropertyValue::from("a"), PropertyValue::from("b")])),
        // Two keys: one bitmap program, intersected or unioned.
        ir::NodeAccessPlan::Intersect(nodes(vec![status(text("active")), tier("gold")])),
        ir::NodeAccessPlan::Union(nodes(vec![status(text("active")), tier("gold")])),
        ir::NodeAccessPlan::Intersect(nodes(vec![
            status(text("active")),
            ir::NodeAccessPlan::Union(nodes(vec![tier("gold"), tier("silver")])),
        ])),
        ir::NodeAccessPlan::Union(nodes(vec![status(text("a")), status(text("b"))])),
        ir::NodeAccessPlan::Intersect(nodes(vec![tier("gold"), email(text("a@example.test"))])),
        ir::NodeAccessPlan::Intersect(nodes(vec![tier("gold"), status(param())])),
        ir::NodeAccessPlan::Intersect(nodes(vec![
            tier("gold"),
            status(literal(PropertyValue::Null)),
        ])),
        // Point ranges of an equality without its own index.
        ir::NodeAccessPlan::Union(nodes(vec![node_age(30), node_age(40)])),
        ir::NodeAccessPlan::Intersect(nodes(vec![
            tier("gold"),
            ir::NodeAccessPlan::Union(nodes(vec![node_age(30), node_age(40)])),
        ])),
        ir::NodeAccessPlan::Union(nodes(vec![tier("gold"), node_age(30)])),
    ];
    node_scopes.extend(equalities.iter().cloned().map(status));
    for scope in node_scopes {
        let (before, after) = node_costs(scope.clone());
        assert_eq!(after, before, "{scope:?}");
    }
    let (before, after) = node_costs(ir::NodeAccessPlan::Union(nodes(vec![
        email(text("a@example.test")),
        email(text("b@example.test")),
    ])));
    assert!(after.latency < before.latency, "{after:?} {before:?}");
    assert_eq!(
        after,
        node_costs(email(set([
            PropertyValue::from("a@example.test"),
            PropertyValue::from("b@example.test"),
        ])),)
        .1
    );
    let mut edge_scopes = vec![
        ir::EdgeAccessPlan::LabelScan {
            label: name("LIKES"),
        },
        ir::EdgeAccessPlan::Intersect(edges(vec![edge_status(text("active")), edge_kind("call")])),
        ir::EdgeAccessPlan::Union(edges(vec![edge_status(text("active")), edge_kind("call")])),
        ir::EdgeAccessPlan::Intersect(edges(vec![
            edge_status(text("active")),
            ir::EdgeAccessPlan::Union(edges(vec![edge_kind("call"), edge_kind("cast")])),
        ])),
        ir::EdgeAccessPlan::Union(edges(vec![edge_status(text("a")), edge_status(text("b"))])),
        ir::EdgeAccessPlan::Intersect(edges(vec![
            edge_kind("call"),
            edge_status(literal(PropertyValue::Null)),
        ])),
        ir::EdgeAccessPlan::Union(edges(vec![edge_age(30), edge_age(40)])),
        ir::EdgeAccessPlan::Union(edges(vec![edge_kind("call"), edge_age(30)])),
    ];
    edge_scopes.extend(equalities.iter().cloned().map(edge_status));
    for scope in edge_scopes {
        let (before, after) = edge_costs(scope.clone());
        assert_eq!(after, before, "{scope:?}");
    }
}

#[test]
fn membership_count_cursor_prices_set_reads_not_records() {
    let storage = cost::StorageCostProfile::default();
    let input = || Box::new(exec::ExecCountCursorPlan::NodeLabelBitmap(name("Group")));
    let membership = |predicate: Predicate| exec::ExecCountCursorPlan::IndexMembership {
        input: input(),
        plan: Box::new(exec::ExecNodeIndexMembershipPlan::from(
            &ir::NodeIndexMembershipPlan::new(
                ir::NodeAccessSourcePlan::new(ir::NodeAccessPlan::EqualityIndex {
                    index: catalog::NodeEqualityIndexMeta::new(name("node_eq:Attribute:kind")),
                    key: catalog::ScopedPropertyKey::try_new("Attribute", "kind").unwrap(),
                    value: literal(PropertyValue::from("B")),
                })
                .unwrap(),
                ir::PredicatePlan::new(predicate).unwrap(),
                None,
            )
            .unwrap(),
        )),
    };
    let evaluate = membership(Predicate::eq("kind", "B"));
    let reject = membership(Predicate::and(vec![
        Predicate::eq("$label", "Attribute"),
        Predicate::eq("kind", "B"),
    ]));
    let filter = exec::ExecCountCursorPlan::Filter {
        input: input(),
        predicate: ir::PredicatePlan::new(Predicate::eq("kind", "B")).unwrap(),
    };
    let stats = context::StatsSnapshot::default();
    let per_row = cursor_cost(&filter, &stats, &storage);

    for (membership, outside_label) in [
        (&evaluate, ir::NodeMembershipOutsideLabel::Evaluate),
        (&reject, ir::NodeMembershipOutsideLabel::Reject),
    ] {
        let exec::ExecCountCursorPlan::IndexMembership { plan, .. } = membership else {
            panic!("expected an index membership cursor");
        };
        assert!(matches!(
            &plan.set,
            exec::ExecNodeMembershipSet::Index { outside_label: policy, .. }
                if *policy == outside_label
        ));
        assert!(cursor_cost(membership, &stats, &storage).latency < per_row.latency);
    }

    // A `$label` set rejects every node outside its labels without a
    // label-domain read, so it also beats the filter.
    let labels = exec::ExecCountCursorPlan::IndexMembership {
        input: input(),
        plan: Box::new(exec::ExecNodeIndexMembershipPlan::from(
            &ir::NodeIndexMembershipPlan::labels(
                ir::PredicatePlan::new(Predicate::eq("$label", "Attribute")).unwrap(),
                None,
            )
            .unwrap(),
        )),
    };
    assert!(cursor_cost(&labels, &stats, &storage).latency < per_row.latency);

    // No membership reads a record, and a huge label bitmap only raises
    // the unscoped membership's latency.
    let source = cursor_cost(&input(), &stats, &storage);
    for membership in [&evaluate, &reject, &labels] {
        assert_eq!(
            cursor_cost(membership, &stats, &storage).authoritative_graph_reads,
            source.authoritative_graph_reads
        );
    }
    let huge_label = context::StatsSnapshot::default()
        .with_node_label_cardinality(name("Attribute"), 10_000_000);
    let huge = cursor_cost(&evaluate, &huge_label, &storage);
    assert!(huge.latency > cursor_cost(&evaluate, &stats, &storage).latency);
    assert_eq!(
        huge.authoritative_graph_reads,
        source.authoritative_graph_reads
    );
}
