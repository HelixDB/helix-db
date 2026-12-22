use super::*;

#[test]
fn access_pipeline_implementation_rule_keeps_composed_streams_in_cascades() {
    let rule = AccessPipelineImplementationRule::default();
    let storage = cost::StorageCostProfile {
        range_seek: cost::LatencyEstimate::micros(7),
        range_next: cost::LatencyEstimate::micros(11),
        cpu_predicate_eval: cost::LatencyEstimate::micros(5),
        stream_operator_eval: cost::LatencyEstimate::micros(3),
        default_unknown_scan_rows: cost::EstimatedRows::rows(20),
        ..cost::StorageCostProfile::default()
    };
    let predicate = ir::PredicatePlan::new(helix_ast::expr::Predicate::eq("active", true)).unwrap();
    let expr = logical::LogicalExpr::AccessPipeline(
        logical::AccessPipeline::new(
            node_access_path(ir::NodeAccessPlan::AllScan),
            ir::AtLeast::<_, 1>::from_one_and_rest(
                logical::StreamPipelineOp::Filter { predicate },
                vec![logical::StreamPipelineOp::Window {
                    window: logical::AccessWindowRange::new(1, Some(3)).unwrap(),
                }],
            ),
        )
        .unwrap(),
    );

    let alternative = physical_alternative(rule.apply(optimizer::RuleInput {
        expr: &expr,
        storage: &storage,
        indexes: empty_indexes(),
        planner_limits: default_planner_limits(),
        stats: default_stats(),
    }));

    assert_eq!(rule.metadata().id.as_ref(), "seed_access_pipeline");
    let physical::PhysicalExpr::Pipeline(pipeline) = &alternative.expr else {
        panic!("expected physical access pipeline");
    };
    assert!(matches!(
        pipeline.ops(),
        [
            physical::PhysicalPipelineOp::Access {
                element: properties::ElementKind::Node,
                access: physical::PhysicalAccess::Kv(exec::KvReadPlan::RangeScan { .. }),
            },
            physical::PhysicalPipelineOp::ResidualFilter,
            physical::PhysicalPipelineOp::Stream(physical::PhysicalStreamOp::Range),
        ]
    ));
    assert_eq!(alternative.delivered.cardinality.upper(), Some(2));
    let rows = storage.default_unknown_scan_rows;
    assert_eq!(
        alternative.cost,
        storage
            .element_scan(rows)
            .serial(storage.stored_predicate_filter(rows))
            .serial(storage.stream_operator(cost::EstimatedRows::rows(2)))
    );
}

#[test]
fn access_pipeline_implementation_rule_lowers_dynamic_stream_bounds() {
    let rule = AccessPipelineImplementationRule::default();
    let storage = cost::StorageCostProfile {
        range_seek: cost::LatencyEstimate::micros(7),
        range_next: cost::LatencyEstimate::micros(11),
        stream_operator_eval: cost::LatencyEstimate::micros(3),
        default_unknown_scan_rows: cost::EstimatedRows::rows(20),
        ..cost::StorageCostProfile::default()
    };
    let expr = logical::LogicalExpr::AccessPipeline(
        logical::AccessPipeline::new(
            node_access_path(ir::NodeAccessPlan::AllScan),
            ir::AtLeast::<_, 1>::from_one_and_rest(
                logical::StreamPipelineOp::Limit {
                    count: ir::StreamBoundPlan::Expr(
                        ir::StreamBoundExprPlan::new(helix_ast::expr::Expr::param("limit"))
                            .unwrap(),
                    ),
                },
                vec![
                    logical::StreamPipelineOp::Skip {
                        count: ir::StreamBoundPlan::Expr(
                            ir::StreamBoundExprPlan::new(helix_ast::expr::Expr::param("offset"))
                                .unwrap(),
                        ),
                    },
                    logical::StreamPipelineOp::Range {
                        range: ir::StreamRangePlan::Dynamic(
                            ir::StreamDynamicRange::new(
                                ir::StreamBoundPlan::Expr(
                                    ir::StreamBoundExprPlan::new(helix_ast::expr::Expr::param(
                                        "start",
                                    ))
                                    .unwrap(),
                                ),
                                ir::StreamBoundPlan::Expr(
                                    ir::StreamBoundExprPlan::new(helix_ast::expr::Expr::param(
                                        "end",
                                    ))
                                    .unwrap(),
                                ),
                            )
                            .unwrap(),
                        ),
                    },
                ],
            ),
        )
        .unwrap(),
    );

    let alternative = physical_alternative(rule.apply(optimizer::RuleInput {
        expr: &expr,
        storage: &storage,
        indexes: empty_indexes(),
        planner_limits: default_planner_limits(),
        stats: default_stats(),
    }));

    let physical::PhysicalExpr::Pipeline(pipeline) = &alternative.expr else {
        panic!("expected physical access pipeline");
    };
    assert!(matches!(
        pipeline.ops(),
        [
            physical::PhysicalPipelineOp::Access {
                element: properties::ElementKind::Node,
                access: physical::PhysicalAccess::Kv(exec::KvReadPlan::RangeScan { .. }),
            },
            physical::PhysicalPipelineOp::Stream(physical::PhysicalStreamOp::Limit),
            physical::PhysicalPipelineOp::Stream(physical::PhysicalStreamOp::Skip),
            physical::PhysicalPipelineOp::Stream(physical::PhysicalStreamOp::Range),
        ]
    ));
    assert_eq!(alternative.delivered.cardinality.upper(), None);
    let rows = storage.default_unknown_scan_rows;
    assert_eq!(
        alternative.cost,
        storage
            .element_scan(rows)
            .serial(storage.stream_operator(rows))
            .serial(storage.stream_operator(rows))
            .serial(storage.stream_operator(rows))
    );
}

#[test]
fn access_pipeline_implementation_rule_repeats_sorts_the_access_does_not_deliver() {
    let rule = AccessPipelineImplementationRule::default();
    let storage = cost::StorageCostProfile::default();
    let expand = logical::StreamPipelineOp::Expand {
        plan: ir::ExpandPlan {
            direction: ir::ExpandDirection::Out,
            output: ir::ExpandOutput::Nodes,
            label: ir::ExpandLabelPlan::Label(name("FOLLOWS")),
        },
    };
    let sort = logical::StreamPipelineOp::Order {
        ordering: order_keys(),
    };
    let one_row = logical::StreamPipelineOp::Limit {
        count: ir::StreamBoundPlan::Literal(1),
    };
    let satisfied = || physical::PhysicalPipelineOp::OrderSatisfiedByAccess {
        ordering: order_keys(),
    };
    let stream = physical::PhysicalPipelineOp::Stream;

    // The source's one row is ordered; the rows a hop from it reaches are only
    // ordered by the sort before, which is no order of the access.
    for (source, last) in [
        (
            ir::NodeAccessPlan::PointIds {
                ids: element_ids(vec![7]),
            },
            physical::PhysicalPipelineOp::Sort,
        ),
        (
            ir::NodeAccessPlan::Empty,
            physical::PhysicalPipelineOp::Sort,
        ),
        (
            ir::NodeAccessPlan::from(node_range_source("User", "age", lower_range(18))),
            satisfied(),
        ),
    ] {
        let expr = logical::LogicalExpr::AccessPipeline(
            logical::AccessPipeline::new(
                node_access_path(source.clone()),
                ir::AtLeast::<_, 1>::from_one_and_rest(
                    sort.clone(),
                    vec![expand.clone(), sort.clone(), sort.clone()],
                ),
            )
            .unwrap(),
        );
        let alternative = physical_alternative(rule.apply(optimizer::RuleInput {
            expr: &expr,
            storage: &storage,
            indexes: empty_indexes(),
            planner_limits: default_planner_limits(),
            stats: default_stats(),
        }));
        let physical::PhysicalExpr::Pipeline(pipeline) = &alternative.expr else {
            panic!("expected physical access pipeline");
        };
        assert_eq!(
            &pipeline.ops()[1..],
            [
                satisfied(),
                stream(physical::PhysicalStreamOp::Expand),
                physical::PhysicalPipelineOp::Sort,
                last,
            ],
            "{source:?}"
        );
    }

    // One row is ordered wherever it is.
    let expr = logical::LogicalExpr::AccessPipeline(
        logical::AccessPipeline::new(
            node_access_path(ir::NodeAccessPlan::PointIds {
                ids: element_ids(vec![7]),
            }),
            ir::AtLeast::<_, 1>::from_one_and_rest(expand, vec![one_row, sort]),
        )
        .unwrap(),
    );
    let alternative = physical_alternative(rule.apply(optimizer::RuleInput {
        expr: &expr,
        storage: &storage,
        indexes: empty_indexes(),
        planner_limits: default_planner_limits(),
        stats: default_stats(),
    }));
    let physical::PhysicalExpr::Pipeline(pipeline) = &alternative.expr else {
        panic!("expected physical access pipeline");
    };
    assert_eq!(
        &pipeline.ops()[1..],
        [
            stream(physical::PhysicalStreamOp::Expand),
            stream(physical::PhysicalStreamOp::Limit),
            satisfied(),
        ]
    );
}
