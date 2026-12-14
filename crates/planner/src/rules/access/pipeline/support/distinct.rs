//! Access-pipeline distinct simplification contracts.

use super::super::super::order::access_distinct_is_noop;
use super::super::contracts;
use crate::logical;

pub(super) fn simplify_pipeline_distinct(
    pipeline: &logical::AccessPipeline,
) -> contracts::PipelineDistinctSimplification {
    let ops = pipeline.ops();
    // Filters only drop rows, a binding keeps each row's element and an
    // ordering only moves rows, so a distinct after them is a no-op whenever
    // it would be one directly over the access.
    let filters = ops
        .iter()
        .take_while(|op| {
            matches!(
                op.row_effect(),
                logical::StreamRowEffect::Retains
                    | logical::StreamRowEffect::Binds
                    | logical::StreamRowEffect::Reorders
            )
        })
        .count();
    if matches!(ops.get(filters), Some(logical::StreamPipelineOp::Distinct))
        && access_distinct_is_noop(&logical::AccessDistinct::new(pipeline.access().clone()))
    {
        let mut ops = ops.to_vec();
        ops.remove(filters);
        return contracts::PipelineDistinctSimplification::Rewritten(
            super::access_pipeline_result(pipeline.access().clone(), ops),
        );
    }

    match adjacent_distinct_pair(ops) {
        contracts::PipelineDistinctPair::Adjacent { first_index } => {
            let mut ops = ops.to_vec();
            ops.remove(first_index + 1);
            contracts::PipelineDistinctSimplification::Rewritten(super::access_pipeline_result(
                pipeline.access().clone(),
                ops,
            ))
        }
        contracts::PipelineDistinctPair::NotFound => {
            contracts::PipelineDistinctSimplification::NotApplicable(
                contracts::PipelineDistinctRejection::NoReducibleDistinct,
            )
        }
    }
}

fn adjacent_distinct_pair(ops: &[logical::StreamPipelineOp]) -> contracts::PipelineDistinctPair {
    ops.windows(2)
        .enumerate()
        .find_map(|(index, window)| {
            matches!(
                window,
                [
                    logical::StreamPipelineOp::Distinct,
                    logical::StreamPipelineOp::Distinct
                ]
            )
            .then_some(contracts::PipelineDistinctPair::Adjacent { first_index: index })
        })
        .unwrap_or(contracts::PipelineDistinctPair::NotFound)
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::ir;

    fn limit_op() -> logical::StreamPipelineOp {
        logical::StreamPipelineOp::Limit {
            count: ir::StreamBoundPlan::Literal(10),
        }
    }

    #[test]
    fn a_distinct_after_filters_over_a_duplicate_free_access_is_dropped() {
        let filter = || logical::StreamPipelineOp::Filter {
            predicate: ir::PredicatePlan::new(helix_ast::expr::Predicate::eq("active", true))
                .unwrap(),
        };
        let pipeline = |source| {
            logical::AccessPipeline::new(
                logical::AccessPath::Node(logical::NodeAccessPath::new(
                    ir::NodeAccessSourcePlan::from_unfiltered(source),
                )),
                ir::AtLeast::<_, 1>::from_one_and_rest(
                    filter(),
                    vec![filter(), logical::StreamPipelineOp::Distinct, limit_op()],
                ),
            )
            .unwrap()
        };
        let ids = ir::NodeAccessPlan::PointIds {
            ids: ir::ElementIds::new(ir::AtLeast::<_, 1>::from_one_and_rest(1, vec![2])).unwrap(),
        };
        assert!(matches!(
            simplify_pipeline_distinct(&pipeline(ids)),
            contracts::PipelineDistinctSimplification::Rewritten(_)
        ));
        assert!(matches!(
            simplify_pipeline_distinct(&pipeline(ir::NodeAccessPlan::AllScan)),
            contracts::PipelineDistinctSimplification::Rewritten(_)
        ));
        assert!(matches!(
            simplify_pipeline_distinct(&pipeline(ir::NodeAccessPlan::FromParam {
                param: ir::NonEmptyString::new("ids").unwrap(),
            })),
            contracts::PipelineDistinctSimplification::NotApplicable(_)
        ));
    }

    #[test]
    fn a_distinct_after_orderings_and_bindings_is_dropped_but_not_after_a_limit() {
        let order = logical::StreamPipelineOp::Order {
            ordering: ir::OrderKeys::from(ir::OrderKey {
                property: ir::NonEmptyString::new("seq").unwrap(),
                order: helix_ast::traversal::Order::Desc,
            }),
        };
        let bind = logical::StreamPipelineOp::Variable {
            op: logical::PureStreamVariableOp::Bind(ir::NonEmptyString::new("u").unwrap()),
        };
        let pipeline = |first: logical::StreamPipelineOp, second: logical::StreamPipelineOp| {
            logical::AccessPipeline::new(
                logical::AccessPath::Node(logical::NodeAccessPath::new(
                    ir::NodeAccessSourcePlan::from_unfiltered(ir::NodeAccessPlan::AllScan),
                )),
                ir::AtLeast::<_, 1>::from_one_and_rest(
                    first,
                    vec![second, logical::StreamPipelineOp::Distinct, limit_op()],
                ),
            )
            .unwrap()
        };

        let contracts::PipelineDistinctSimplification::Rewritten(
            crate::optimizer::RuleResult::Applied(crate::optimizer::RuleEffect::Logical(rewritten)),
        ) = simplify_pipeline_distinct(&pipeline(order.clone(), bind.clone()))
        else {
            panic!("a distinct after an ordering and a binding is a no-op");
        };
        let [logical::LogicalExpr::AccessPipeline(rewritten)] = &rewritten[..] else {
            panic!("dropping the distinct keeps one pipeline");
        };
        assert_eq!(rewritten.ops(), [order.clone(), bind, limit_op()]);
        assert!(matches!(
            simplify_pipeline_distinct(&pipeline(order, limit_op())),
            contracts::PipelineDistinctSimplification::NotApplicable(_)
        ));
    }

    #[test]
    fn adjacent_distinct_pair_reports_first_reducible_pair() {
        let ops = vec![
            logical::StreamPipelineOp::Distinct,
            limit_op(),
            logical::StreamPipelineOp::Distinct,
            logical::StreamPipelineOp::Distinct,
        ];

        assert_eq!(
            adjacent_distinct_pair(&ops),
            contracts::PipelineDistinctPair::Adjacent { first_index: 2 }
        );
        assert_eq!(
            adjacent_distinct_pair(&ops[..3]),
            contracts::PipelineDistinctPair::NotFound
        );
    }
}
