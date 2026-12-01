//! Cascades exploration driver facade.
//!
//! The facade owns public construction and entry points only. Request-scoped
//! exploration, queue adaptation, guardrail checks, and result finalization are
//! split into child modules so each contract can be tested independently.

mod exploration;
mod finish;
mod guardrails;
mod queue;
mod schedule;

use super::{config, registry, result, rule};
use crate::{ir, logical, memo};

/// Cascades exploration driver.
pub struct CascadesOptimizer<'a> {
    rules: schedule::RuleSchedule<'a>,
}

impl<'a> CascadesOptimizer<'a> {
    /// Build an optimizer with an ordered rule registry.
    pub fn new(rules: registry::OptimizerRuleRegistry<'a>) -> Self {
        Self {
            rules: schedule::RuleSchedule::new(rules),
        }
    }

    /// Build an optimizer from raw ordered rule references, rejecting invalid
    /// registries before they can reach scheduling.
    pub fn try_from_rules(
        rules: Vec<&'a dyn rule::OptimizerRule>,
    ) -> Result<Self, registry::OptimizerRuleRegistryError> {
        registry::OptimizerRuleRegistry::try_from_rules(rules).map(Self::new)
    }

    /// Explore one logical root under the configured guardrails.
    pub fn optimize(
        &self,
        root_expr: logical::LogicalExpr,
        config: &config::OptimizerConfig,
    ) -> Result<result::OptimizationResult, memo::MemoError> {
        self.optimize_many(ir::AtLeast::<_, 1>::from_one(root_expr), config)
    }

    /// Explore logical roots that are parts of one query under that one
    /// query's limits.
    ///
    /// This keeps related logical roots, such as the candidate sources of one
    /// pattern, in one optimizer request so memo sharing, metrics, and
    /// guardrails stay request-scoped rather than root-scoped. Every root is
    /// seeded before any guardrail can stop exploration, so the result holds
    /// one root group per input, in input order. Independent queries use
    /// [`Self::optimize_independent`] instead.
    pub fn optimize_many(
        &self,
        root_exprs: ir::AtLeast<logical::LogicalExpr, 1>,
        config: &config::OptimizerConfig,
    ) -> Result<result::OptimizationResult, memo::MemoError> {
        exploration::optimize_tagged(
            self,
            root_exprs.map(|expr| ((), expr)),
            exploration::RootBudget::Shared,
            config,
        )
        .map(|(result, _)| result)
    }

    /// Explore independent tagged logical roots, such as the entries of one
    /// batch, in one request and pair every tag with its root memo group.
    ///
    /// Every seed is memoized before any guardrail can stop exploration, so
    /// the returned pairs always hold exactly one entry per seed, in seed
    /// order; identical seeds share a group. Memo and rule-fire limits are
    /// per-root allowances pooled across the request, so a batch plans
    /// whenever its roots would each plan alone, while optional exploration
    /// keeps one request-wide budget (see
    /// [`crate::context::OptimizerLimits::for_request`]).
    ///
    /// ```
    /// use helix_planner::context::PlannerContext;
    /// use helix_planner::ir::AtLeast;
    /// use helix_planner::logical::{LogicalExpr, PureLogicalOp};
    /// use helix_planner::optimizer::OptimizerConfig;
    /// use helix_planner::properties::{ElementKind, PositiveUsize};
    /// use helix_planner::rules::SeedRuleSet;
    ///
    /// let source = |element| LogicalExpr::Pure(PureLogicalOp::Source { element });
    /// let mut ctx = PlannerContext::default();
    /// // One memo group per root is less than these seeds need together.
    /// ctx.optimizer_limits.memo_groups = PositiveUsize::new(1).unwrap();
    ///
    /// let (result, roots) = SeedRuleSet::shared_optimizer()
    ///     .optimize_independent(
    ///         AtLeast::<_, 1>::from_one_and_rest(
    ///             ("nodes", source(ElementKind::Node)),
    ///             vec![("edges", source(ElementKind::Edge))],
    ///         ),
    ///         &OptimizerConfig::from_context(&ctx),
    ///     )
    ///     .unwrap();
    ///
    /// assert_eq!(
    ///     roots.iter().map(|(tag, _)| *tag).collect::<Vec<_>>(),
    ///     ["nodes", "edges"]
    /// );
    /// for (_, group) in roots.iter() {
    ///     assert!(result.best_alternative(*group).is_ok());
    /// }
    /// ```
    pub fn optimize_independent<T>(
        &self,
        seeds: ir::AtLeast<(T, logical::LogicalExpr), 1>,
        config: &config::OptimizerConfig,
    ) -> Result<
        (
            result::OptimizationResult,
            ir::AtLeast<(T, memo::MemoGroupId), 1>,
        ),
        memo::MemoError,
    > {
        exploration::optimize_tagged(self, seeds, exploration::RootBudget::PerRoot, config)
    }
}
