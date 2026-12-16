//! Filter-family logical exploration rules.

use crate::{ir, logical, optimizer, rules};

/// Merge adjacent residual filters into one conjunctive predicate.
pub struct FilterMergeRule {
    metadata: rules::RuleMetadata,
}

impl Default for FilterMergeRule {
    fn default() -> Self {
        Self {
            metadata: rules::RuleMetadata::new(
                rules::RuleId::known(rules::KnownRuleId::FilterMerge),
                rules::RuleKind::Exploration,
            ),
        }
    }
}

impl optimizer::OptimizerRule for FilterMergeRule {
    fn metadata(&self) -> &rules::RuleMetadata {
        &self.metadata
    }

    fn apply(&self, input: optimizer::RuleInput<'_>) -> optimizer::RuleResult {
        let logical::LogicalExpr::FilterChain(chain) = input.expr else {
            return optimizer::RuleResult::NotApplicable;
        };
        optimizer::RuleResult::Applied(optimizer::RuleEffect::Logical(
            ir::AtLeast::<_, 1>::from_one(logical::LogicalExpr::Pure(
                logical::PureLogicalOp::Filter {
                    predicate: chain.merged_predicate(),
                },
            )),
        ))
    }
}
