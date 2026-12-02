//! Optimizer exploration guardrail checks.

use crate::{context, memo, optimizer};

/// What reaching `cap` on `limit` does to the request: a pooled cap ends
/// exploration with the matching guardrail, and a ceiling fails the request.
pub(super) fn reached(
    cap: context::HardCap,
    limit: context::HardLimit,
) -> Result<Option<optimizer::OptimizerGuardrail>, optimizer::OptimizeError> {
    match cap {
        context::HardCap::Pooled(_) => Ok(Some(match limit {
            context::HardLimit::MemoGroups => optimizer::OptimizerGuardrail::MemoGroups,
            context::HardLimit::MemoExpressions => optimizer::OptimizerGuardrail::MemoExpressions,
            context::HardLimit::RuleFires => optimizer::OptimizerGuardrail::RuleFires,
        })),
        context::HardCap::Ceiling(ceiling) => {
            Err(optimizer::OptimizeError::RequestCeiling { limit, ceiling })
        }
    }
}

/// Check memo-wide group and expression caps.
///
/// A ceiling the memo passed fails the request even when a pooled cap was
/// passed too, so seeding, which ignores pooled caps, still stops at every
/// ceiling.
pub(super) fn memo_size_guardrail(
    memo: &memo::Memo,
    limits: &context::RequestLimits,
) -> Result<Option<optimizer::OptimizerGuardrail>, optimizer::OptimizeError> {
    let passed = [
        (
            memo.group_count(),
            limits.memo_groups(),
            context::HardLimit::MemoGroups,
        ),
        (
            memo.expression_count(),
            limits.memo_expressions(),
            context::HardLimit::MemoExpressions,
        ),
    ]
    .into_iter()
    .filter(|(count, cap, _)| *count > cap.get())
    .map(|(_, cap, limit)| reached(cap, limit))
    .collect::<Result<Vec<_>, _>>()?;
    Ok(passed.into_iter().flatten().next())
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
            Ok(Some(optimizer::OptimizerGuardrail::MemoGroups))
        );
        // The same memo fits two roots' pooled group allowance.
        assert_eq!(
            super::memo_size_guardrail(
                &memo,
                &limits.for_request(properties::PositiveUsize::new(2).unwrap())
            ),
            Ok(None)
        );

        limits.memo_groups = properties::PositiveUsize::new(3).unwrap();
        limits.memo_expressions = properties::PositiveUsize::new(1).unwrap();
        assert_eq!(
            super::memo_size_guardrail(&memo, &request_limits(&limits)),
            Ok(Some(optimizer::OptimizerGuardrail::MemoExpressions))
        );
    }

    #[test]
    fn memo_size_guardrail_fails_a_request_at_any_ceiling_it_passed() {
        // Three groups of one expression each.
        let mut memo = crate::memo::Memo::default();
        let source = logical::LogicalExpr::Pure(logical::PureLogicalOp::Source {
            element: properties::ElementKind::Node,
        });
        for _ in 0..3 {
            memo.insert_group(
                memo::MemoExpression::new(source.clone(), memo::MemoChildGroups::empty()).unwrap(),
            )
            .expect("test memo group allocation should fit");
        }
        let one = properties::PositiveUsize::new(1).unwrap();
        // Two roots pool two groups, but the ceiling holds one: the group cap
        // is a ceiling, so passing it fails the request.
        let groups = context::OptimizerLimits {
            memo_groups: one,
            request_memo_groups: one,
            ..context::OptimizerLimits::default()
        };
        let two_roots = properties::PositiveUsize::new(2).unwrap();
        assert_eq!(
            super::memo_size_guardrail(&memo, &groups.for_request(two_roots)),
            Err(optimizer::OptimizeError::RequestCeiling {
                limit: context::HardLimit::MemoGroups,
                ceiling: 1,
            })
        );
        // Passing the pooled group cap (two) and the expression ceiling (one)
        // together fails the request on the ceiling.
        let expressions = context::OptimizerLimits {
            memo_groups: one,
            memo_expressions: one,
            request_memo_expressions: one,
            ..context::OptimizerLimits::default()
        };
        assert_eq!(
            super::memo_size_guardrail(&memo, &expressions.for_request(two_roots)),
            Err(optimizer::OptimizeError::RequestCeiling {
                limit: context::HardLimit::MemoExpressions,
                ceiling: 1,
            })
        );
        // Within every cap, nothing stops.
        assert_eq!(
            super::memo_size_guardrail(
                &memo,
                &context::OptimizerLimits::default().for_request(two_roots)
            ),
            Ok(None)
        );
    }
}
