//! Request-scoped selected Cascades optimization session.
//!
//! This module owns memo search invocation, selected-root caching, and batched
//! optimization. It intentionally does not construct selected executable IR
//! directly; reconstruction is delegated to the sibling `lowering` contract.

use super::cache;
use super::metrics;
use super::rejection;
use super::root::SelectableRunRoot;
use crate::{context, error, exec, optimizer, rules};

/// Request-scoped selected Cascades lowering state.
///
/// The planner owns optimizer configuration and a selected-root cache for one
/// executable-plan request. The cache is an optimization only: digest buckets
/// are always checked with full logical-expression equality before reuse.
pub(super) struct SelectedCascadesPlanner<'a> {
    ctx: &'a context::PlannerContext,
    config: optimizer::OptimizerConfig<'a>,
    selected_roots: cache::SelectedRunRootCache,
}

impl<'a> SelectedCascadesPlanner<'a> {
    pub(super) fn new(ctx: &'a context::PlannerContext) -> Self {
        Self {
            ctx,
            config: optimizer::OptimizerConfig::from_context(ctx),
            selected_roots: cache::SelectedRunRootCache::default(),
        }
    }

    pub(super) const fn ctx(&self) -> &context::PlannerContext {
        self.ctx
    }

    #[cfg(test)]
    pub(super) fn selected_logical_run_root(
        &mut self,
        logical_root: SelectableRunRoot,
    ) -> Result<cache::SelectedRunRoot, error::PlannerError> {
        if let Some(selected) = self.cached_selected_run_root(&logical_root) {
            return Ok(selected);
        }

        let root_expr = logical_root.expr().clone();
        let result = {
            let optimizer = rules::SeedRuleSet::shared_optimizer();
            optimizer.optimize(root_expr.clone(), &self.config)
        }
        .map_err(optimizer_error)?;
        let mut selection = result.selection_session();
        let budget = result
            .guardrail()
            .and_then(optimizer::OptimizerGuardrail::request_budget);
        let selected = selection
            .best_plan(result.root())
            .map_err(|error| selection_error(error, budget))?;
        let mut metrics = result.metrics().clone();
        let root =
            self.selected_run_root_from_optimizer_plan(&mut selection, selected, &mut metrics)?;
        let selected = cache::SelectedRunRoot { root, metrics };
        self.selected_roots.insert(logical_root, selected.clone());
        Ok(selected)
    }

    pub(super) fn cached_selected_run_root(
        &self,
        logical_root: &SelectableRunRoot,
    ) -> Option<cache::SelectedRunRoot> {
        self.selected_roots.get(logical_root)
    }

    pub(super) fn selected_uncached_logical_run_roots(
        &mut self,
        pending: cache::PendingSelectedRunRoots,
    ) -> Result<cache::OptimizedSelectedRunRoots, error::PlannerError> {
        let Some(pending) = pending.into_optimizer_batch() else {
            return Ok(cache::OptimizedSelectedRunRoots::empty());
        };

        let pending_len = pending.len();
        let (root_exprs, pending_entries) = pending.into_parts();
        let result = {
            let optimizer = rules::SeedRuleSet::shared_optimizer();
            optimizer.optimize_many(root_exprs, &self.config)
        }
        .map_err(optimizer_error)?;
        // A request-wide budget that runs out stops the run early: roots it
        // never seeded are missing from the result, and roots it never
        // implemented have no physical alternative. Either way the request is
        // too large to plan, not a broken planner contract.
        let budget = result
            .guardrail()
            .and_then(optimizer::OptimizerGuardrail::request_budget);
        if result.roots().len() != pending_len {
            return Err(budget.map_or_else(
                || rejection::unsupported(rejection::Reason::OptimizerRootCountMismatch),
                |budget| error::PlannerError::PlanningBudgetExceeded { budget },
            ));
        }
        let mut selected_roots = Vec::with_capacity(pending_len);
        let mut selection = result.selection_session();
        for (index, (root_group, pending)) in result.roots().iter().zip(pending_entries).enumerate()
        {
            let selected = selection
                .best_plan(*root_group)
                .map_err(|error| selection_error(error, budget))?;
            let mut metrics = exec::PlannerMetrics {
                selected_cost: selected.selected_cost,
                ..exec::PlannerMetrics::default()
            };
            if index == 0 {
                metrics::merge_planner_work_metrics(&mut metrics, result.metrics());
            }
            let root =
                self.selected_run_root_from_optimizer_plan(&mut selection, selected, &mut metrics)?;
            let selected = cache::SelectedRunRoot { root, metrics };
            self.selected_roots
                .insert(pending.logical_root, selected.clone());
            selected_roots.push(selected);
        }
        cache::OptimizedSelectedRunRoots::new(selected_roots, pending_len)
            .map_err(optimized_root_batch_error)
    }
}

fn optimized_root_batch_error(
    _error: cache::OptimizedSelectedRunRootsError,
) -> error::PlannerError {
    rejection::unsupported(rejection::Reason::OptimizedRootBatchMismatch)
}

fn optimizer_error(error: crate::memo::MemoError) -> error::PlannerError {
    error::PlannerError::OptimizerFailure { memo_error: error }
}

/// `budget` is the request-wide budget that stopped the run, if one did.
fn selection_error(
    error: optimizer::SelectionError,
    budget: Option<optimizer::PlanningBudget>,
) -> error::PlannerError {
    // A group the budget stopped before it was implemented fails every parent
    // above it as a child failure, so look through those to the group itself.
    let unimplemented = std::iter::successors(Some(&error), |error| match error {
        optimizer::SelectionError::ChildSelectionFailed { reason, .. } => Some(reason.as_ref()),
        _ => None,
    })
    .any(|error| {
        matches!(
            error,
            optimizer::SelectionError::NoPhysicalAlternatives { .. }
        )
    });
    match (budget, error) {
        (Some(budget), _) if unimplemented => {
            error::PlannerError::PlanningBudgetExceeded { budget }
        }
        (
            _,
            optimizer::SelectionError::NoPhysicalAlternatives { .. }
            | optimizer::SelectionError::UnsatisfiedRequiredProperties { .. },
        ) => rejection::unsupported(rejection::Reason::BestPlanMissing),
        (_, selection_error) => error::PlannerError::OptimizerSelectionFailure { selection_error },
    }
}

pub(super) fn selected_root_provenance(
    selected: optimizer::SelectedPhysicalAlternative<'_>,
) -> exec::SelectedRootProvenance {
    exec::SelectedRootProvenance::from_optimizer(exec::SelectedOptimizerProvenance::new(
        selected.entry.provenance.rule_id().clone(),
        selected.group,
        selected.source_expr.id,
        selected.entry.id,
        selected.source_expr.children.clone(),
    ))
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::memo;

    #[test]
    fn optimizer_errors_map_to_planner_failures() {
        assert_eq!(
            optimizer_error(memo::MemoError::ExprIdSpaceExhausted),
            error::PlannerError::OptimizerFailure {
                memo_error: memo::MemoError::ExprIdSpaceExhausted
            }
        );
    }

    #[test]
    fn selection_contract_failures_map_to_planner_failures() {
        let group = memo::MemoGroupId::first();
        assert_eq!(
            selection_error(
                optimizer::SelectionError::NoPhysicalAlternatives { group },
                None
            ),
            rejection::unsupported(rejection::Reason::BestPlanMissing)
        );
        assert_eq!(
            selection_error(optimizer::SelectionError::MissingMemoGroup { group }, None),
            error::PlannerError::OptimizerSelectionFailure {
                selection_error: optimizer::SelectionError::MissingMemoGroup { group }
            }
        );
    }

    #[test]
    fn a_group_the_budget_left_unimplemented_is_a_budget_error_at_any_depth() {
        let root = memo::MemoGroupId::first();
        let child = memo::MemoGroupId::new(2).unwrap();
        let grandchild = memo::MemoGroupId::new(3).unwrap();
        let nested = |reason| optimizer::SelectionError::ChildSelectionFailed {
            parent_group: root,
            child_group: child,
            reason: Box::new(optimizer::SelectionError::ChildSelectionFailed {
                parent_group: child,
                child_group: grandchild,
                reason: Box::new(reason),
            }),
        };
        let budget = Some(optimizer::PlanningBudget::RuleFires);
        let exceeded = error::PlannerError::PlanningBudgetExceeded {
            budget: optimizer::PlanningBudget::RuleFires,
        };
        let unimplemented = optimizer::SelectionError::NoPhysicalAlternatives { group: grandchild };

        assert_eq!(
            selection_error(
                optimizer::SelectionError::NoPhysicalAlternatives { group: root },
                budget
            ),
            exceeded
        );
        assert_eq!(
            selection_error(nested(unimplemented.clone()), budget),
            exceeded
        );

        // Without a budget stop the same failure is still a planner fault.
        assert_eq!(
            selection_error(nested(unimplemented.clone()), None),
            error::PlannerError::OptimizerSelectionFailure {
                selection_error: nested(unimplemented)
            }
        );
        // Other failures under a budget stop keep their own errors.
        let cycle = optimizer::SelectionError::RecursiveSelectionCycle { group: grandchild };
        assert_eq!(
            selection_error(nested(cycle.clone()), budget),
            error::PlannerError::OptimizerSelectionFailure {
                selection_error: nested(cycle)
            }
        );
    }
}
