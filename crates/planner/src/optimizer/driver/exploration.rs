//! Request-scoped Cascades exploration loop.

mod state;

use super::CascadesOptimizer;
use crate::{context, ir, logical, memo, optimizer, rules};

use self::state::ExplorationRun;

/// Seeded roots paired with the caller's tags, in seed order.
type TaggedRoots<T> = ir::AtLeast<(T, memo::MemoGroupId), 1>;

/// How a request's memo and rule-fire limits scale with its seeded roots.
#[derive(Clone, Copy)]
pub(super) enum RootBudget<'c> {
    /// The roots are parts of one query, such as the candidate sources of
    /// one pattern, and share that query's limits. The request runs to
    /// completion.
    Shared,
    /// The roots are independent queries, such as the entries of a batch,
    /// and each brings its own allowance up to the request ceilings (see
    /// [`crate::context::OptimizerLimits::for_request`]). The control may
    /// stop the request between seeds and explored tasks.
    PerRoot(&'c dyn context::PlanningControl),
}

impl<'c> RootBudget<'c> {
    /// The control the request runs under.
    fn control(self) -> &'c dyn context::PlanningControl {
        match self {
            Self::Shared => &context::Unstoppable,
            Self::PerRoot(control) => control,
        }
    }
}

/// Explore all seeded logical roots under one request budget. Index
/// rewrites are derived once per filter for the whole run (see
/// [`rules::with_index_rewrite_cache`]).
pub(super) fn optimize_tagged<T>(
    optimizer: &CascadesOptimizer<'_>,
    seeds: ir::AtLeast<(T, logical::LogicalExpr), 1>,
    budget: RootBudget<'_>,
    config: &optimizer::OptimizerConfig,
) -> Result<(optimizer::OptimizationResult, TaggedRoots<T>), optimizer::OptimizeError> {
    rules::with_index_rewrite_cache(&config.indexes, &config.planner_limits, || {
        let (run, roots) = ExplorationRun::seed(seeds, budget, config)?;
        Ok((explore(optimizer, run, config, budget.control())?, roots))
    })
}

fn explore(
    optimizer: &CascadesOptimizer<'_>,
    mut run: ExplorationRun,
    config: &optimizer::OptimizerConfig,
    control: &dyn context::PlanningControl,
) -> Result<optimizer::OptimizationResult, optimizer::OptimizeError> {
    // The exploration budget bounds optional exploration only. It counts rule
    // fires, never elapsed time, so where it stops depends only on the query
    // and limits and the same input always yields the same plan. Once it is
    // reached no further optional logical alternatives are explored, but
    // required rewrites and implementation rules still run for every
    // expression already queued so each memo group keeps the physical
    // alternatives selection needs. A required rewrite is one whose paired
    // implementation rule rejects the shapes the rewrite matches (see
    // `RuleApplicability::is_required_rewrite`), so it is the only route to a
    // physical alternative; skipping it, or stopping outright, could leave a
    // root group with no physical alternative and fail an otherwise plannable
    // request. Rewritten expressions are re-queued into the same group and the
    // loop keeps draining, so multi-step simplifications such as collapsing
    // several adjacent distinct operators still reach an implementable form.
    //
    // The caller's control is asked once per task, a bounded unit of rule
    // work, so a stopped request ends within one task.
    let mut exploration_guardrail = None;
    while let Some(task) = run.pop_task() {
        if control.should_stop() {
            return Err(optimizer::OptimizeError::Stopped);
        }
        if exploration_guardrail.is_none() {
            exploration_guardrail = run.exploration_budget_guardrail();
        }

        for optimizer_rule in optimizer.rules.rules_for_expr(&task.expr) {
            let metadata = optimizer_rule.metadata();
            if exploration_guardrail.is_some()
                && metadata.kind != rules::RuleKind::Implementation
                && !metadata.applicability.is_required_rewrite()
            {
                continue;
            }
            if let Some(guardrail) = run.rule_budget_guardrail()? {
                return Ok(run.finish(Some(guardrail)));
            }
            run.record_rule_fire();
            let rule_result = optimizer_rule.apply(optimizer::RuleInput {
                expr: &task.expr,
                planner_limits: &config.planner_limits,
                stats: &config.stats,
                storage: &config.storage,
                indexes: &config.indexes,
            });

            match rule_result {
                optimizer::RuleResult::NotApplicable => continue,
                optimizer::RuleResult::Rejected(_) => {
                    run.record_rejection();
                }
                optimizer::RuleResult::Applied(optimizer::RuleEffect::Logical(expressions)) => {
                    if let Some(guardrail) = run.apply_logical_effect(task.group, expressions)? {
                        return Ok(run.finish(Some(guardrail)));
                    }
                }
                optimizer::RuleResult::Applied(optimizer::RuleEffect::Physical(alternatives)) => {
                    let provenance = optimizer::RuleProvenance::from_metadata(metadata);
                    if let Some(guardrail) = run.apply_physical_effect(
                        task.group,
                        task.source_expr,
                        provenance,
                        alternatives,
                    ) {
                        return Ok(run.finish(Some(guardrail)));
                    }
                }
            }
        }
    }

    Ok(run.finish(exploration_guardrail))
}
