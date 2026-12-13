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
use crate::{context, ir, logical, memo};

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
    ) -> Result<result::OptimizationResult, OptimizeError> {
        self.optimize_many(ir::AtLeast::<_, 1>::from_one(root_expr), config)
    }

    /// Explore logical roots that are parts of one query under that one
    /// query's limits.
    ///
    /// This keeps related logical roots, such as the candidate sources of one
    /// pattern, in one optimizer request so memo sharing, metrics, and
    /// guardrails stay request-scoped rather than root-scoped. Every root is
    /// seeded before any guardrail can stop exploration, so the result holds
    /// one root group per input, in input order. The roots share one
    /// root's limits and run to completion, so the request fails only with
    /// [`OptimizeError::Memo`]. Independent queries use
    /// [`Self::optimize_independent`] instead.
    pub fn optimize_many(
        &self,
        root_exprs: ir::AtLeast<logical::LogicalExpr, 1>,
        config: &config::OptimizerConfig,
    ) -> Result<result::OptimizationResult, OptimizeError> {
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
    /// per-root allowances pooled across the request up to request ceilings,
    /// while optional exploration keeps one request-wide budget (see
    /// [`crate::context::OptimizerLimits::for_request`]). A batch plans
    /// whenever its roots would each plan alone and fit the ceilings
    /// together; one that needs more than a ceiling fails with
    /// [`OptimizeError::RequestCeiling`], never with fewer roots. `control`
    /// is asked before each seed and each explored task; once it says stop,
    /// the request fails with [`OptimizeError::Stopped`].
    ///
    /// ```
    /// use helix_planner::context::{PlannerContext, Unstoppable};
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
    ///         &Unstoppable,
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
        control: &dyn context::PlanningControl,
    ) -> Result<
        (
            result::OptimizationResult,
            ir::AtLeast<(T, memo::MemoGroupId), 1>,
        ),
        OptimizeError,
    > {
        exploration::optimize_tagged(
            self,
            seeds,
            exploration::RootBudget::PerRoot(control),
            config,
        )
    }
}

/// Why an optimizer request produced no result.
///
/// ```
/// use helix_planner::context::HardLimit;
/// use helix_planner::optimizer::OptimizeError;
///
/// let error = OptimizeError::RequestCeiling {
///     limit: HardLimit::MemoGroups,
///     ceiling: 50_000,
/// };
/// assert_eq!(
///     error.to_string(),
///     "the request needs more than 50000 memo groups to plan"
/// );
/// ```
#[derive(Debug, Clone, PartialEq, Eq, thiserror::Error)]
pub enum OptimizeError {
    /// Memo bookkeeping failed.
    #[error("{0}")]
    Memo(memo::MemoError),
    /// The request needs more of `limit` than any one request may use (see
    /// [`context::HardCap::Ceiling`]). Its roots would plan in smaller
    /// requests.
    #[error("the request needs more than {ceiling} {limit} to plan")]
    RequestCeiling {
        /// The work the request ran out of.
        limit: context::HardLimit,
        /// The request-wide ceiling it reached.
        ceiling: usize,
    },
    /// The caller's [`context::PlanningControl`] stopped the request.
    #[error("planning stopped")]
    Stopped,
}

impl From<memo::MemoError> for OptimizeError {
    fn from(error: memo::MemoError) -> Self {
        Self::Memo(error)
    }
}
