//! Optimizer exploration guardrail checks.

use crate::{context, memo, optimizer};

/// Check memo-wide group and expression budgets.
pub(super) fn memo_size_guardrail(
    memo: &memo::Memo,
    limits: &context::RequestLimits,
) -> Option<optimizer::OptimizerGuardrail> {
    if memo.group_count() > limits.memo_groups() {
        Some(optimizer::OptimizerGuardrail::MemoGroups)
    } else if memo.expression_count() > limits.memo_expressions() {
        Some(optimizer::OptimizerGuardrail::MemoExpressions)
    } else {
        None
    }
}

#[cfg(test)]
mod tests {
    use crate::{context, logical, memo, optimizer, properties};

    fn request_limits(limits: &context::OptimizerLimits) -> context::RequestLimits {
        limits.for_request(properties::PositiveUsize::new(1).unwrap())
    }

    #[test]
    fn memo_size_guardrail_distinguishes_group_and_expression_limits() {
        let mut memo = crate::memo::Memo::default();
        let source = logical::LogicalExpr::Pure(logical::PureLogicalOp::Source {
            element: properties::ElementKind::Node,
        });
        memo.insert_group(
            memo::MemoExpression::new(source.clone(), memo::MemoChildGroups::empty()).unwrap(),
        )
        .expect("test memo group allocation should fit");
        memo.insert_group(
            memo::MemoExpression::new(source, memo::MemoChildGroups::empty()).unwrap(),
        )
        .expect("test memo group allocation should fit");

        let mut limits = context::OptimizerLimits {
            memo_groups: properties::PositiveUsize::new(1).unwrap(),
            ..context::OptimizerLimits::default()
        };
        assert_eq!(
            super::memo_size_guardrail(&memo, &request_limits(&limits)),
            Some(optimizer::OptimizerGuardrail::MemoGroups)
        );
        // The same memo fits two roots' pooled group allowance.
        assert_eq!(
            super::memo_size_guardrail(
                &memo,
                &limits.for_request(properties::PositiveUsize::new(2).unwrap())
            ),
            None
        );

        limits.memo_groups = properties::PositiveUsize::new(3).unwrap();
        limits.memo_expressions = properties::PositiveUsize::new(1).unwrap();
        assert_eq!(
            super::memo_size_guardrail(&memo, &request_limits(&limits)),
            Some(optimizer::OptimizerGuardrail::MemoExpressions)
        );
    }
}
