//! Ordering rewrites for access-rooted pipelines.

use super::super::order::{
    access_order_satisfaction, rewrite_access_order_range_direction,
    AccessOrderRangeDirectionRewrite, AccessOrderSatisfaction,
};
use super::support;
use crate::{logical, optimizer, rules};

/// Rewrite or elide access-rooted pipelines whose next order-sensitive
/// operation is an ordering request.
///
/// The steps before the order must keep rows in access order and decide
/// each row by its element alone (filters, membership, `within`/`without`,
/// `bind`) or keep the first row of each element (`dedup`): reversing the
/// scan then reverses what reaches the order and nothing else. A dedup
/// keeps a different row of a duplicated element in reverse, but every row
/// of one element is identical until a step that annotates or expands, which
/// stops the search.
pub struct AccessPipelineOrderRule {
    metadata: rules::RuleMetadata,
}

impl Default for AccessPipelineOrderRule {
    fn default() -> Self {
        Self {
            metadata: rules::RuleMetadata::new(
                rules::RuleId::known(rules::KnownRuleId::AccessPipelineOrder),
                rules::RuleKind::Exploration,
            ),
        }
    }
}

impl optimizer::OptimizerRule for AccessPipelineOrderRule {
    fn metadata(&self) -> &rules::RuleMetadata {
        &self.metadata
    }

    fn apply(&self, input: optimizer::RuleInput<'_>) -> optimizer::RuleResult {
        let logical::LogicalExpr::AccessPipeline(pipeline) = input.expr else {
            return optimizer::RuleResult::NotApplicable;
        };
        let Some(logical::StreamPipelineOp::Order { ordering }) =
            pipeline.ops().iter().find(|op| {
                !matches!(
                    op.row_effect(),
                    logical::StreamRowEffect::Retains
                        | logical::StreamRowEffect::Binds
                        | logical::StreamRowEffect::Deduplicates
                )
            })
        else {
            return optimizer::RuleResult::NotApplicable;
        };
        let order = logical::AccessOrder::new(pipeline.access().clone(), ordering.clone());
        match rewrite_access_order_range_direction(&order, input.indexes) {
            AccessOrderRangeDirectionRewrite::Rewritten(access) if &access != pipeline.access() => {
                return support::access_pipeline_result(access, pipeline.ops().to_vec());
            }
            _ => {}
        }
        match access_order_satisfaction(&order, input.indexes) {
            AccessOrderSatisfaction::Satisfied(access) if &access != pipeline.access() => {
                support::access_pipeline_result(access, pipeline.ops().to_vec())
            }
            _ => optimizer::RuleResult::NotApplicable,
        }
    }
}
