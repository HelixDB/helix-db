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

    /// Explore multiple logical roots under one request budget.
    ///
    /// This keeps related top-level and nested logical roots in one optimizer
    /// request so memo sharing, metrics, and guardrails stay request-scoped
    /// rather than root-scoped. The result holds one root group per input, in
    /// input order (see [`Self::optimize_tagged`]).
    pub fn optimize_many(
        &self,
        root_exprs: ir::AtLeast<logical::LogicalExpr, 1>,
        config: &config::OptimizerConfig,
    ) -> Result<result::OptimizationResult, memo::MemoError> {
        self.optimize_tagged(root_exprs.map(|expr| ((), expr)), config)
            .map(|(result, _)| result)
    }

    /// Explore tagged logical roots under one request budget and pair every
    /// tag with its root memo group.
    ///
    /// Every seed is memoized before any guardrail can stop exploration, so
    /// the returned pairs always hold exactly one entry per seed, in seed
    /// order; identical seeds share a group. Memo and rule-fire limits are
    /// per-root allowances pooled across the request, while optional
    /// exploration has one request-wide budget (see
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
    ///     .optimize_tagged(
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
    pub fn optimize_tagged<T>(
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
        exploration::optimize_tagged(self, seeds, config)
    }
}
