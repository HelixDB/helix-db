use std::num::NonZeroUsize;

use serde::{Deserialize, Deserializer, Serialize, Serializer};

use crate::properties;

/// Planner guardrails.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct PlannerLimits {
    /// Maximum Boolean index-union branches before a scan fallback.
    pub max_index_union_branches: IndexUnionBranchLimit,
}

impl Default for PlannerLimits {
    fn default() -> Self {
        Self {
            max_index_union_branches: IndexUnionBranchLimit::Limited(
                IndexUnionBranchLimit::DEFAULT_LIMIT,
            ),
        }
    }
}

/// Cascades optimizer guardrails.
///
/// These limits keep planner work bounded and deterministic while allowing
/// experiments to tune the search envelope. Every limit counts planner work,
/// never elapsed time, so the same query and context always produce the same
/// plan regardless of host speed or load. Memo and rule-fire limits are per
/// independent root, pooled up to request-wide ceilings;
/// [`OptimizerLimits::for_request`] resolves them for a request.
///
/// ```
/// use helix_planner::context::OptimizerLimits;
///
/// let limits = OptimizerLimits::default();
/// assert!(limits.memo_groups.get() > 0);
/// assert!(limits.rule_fires.get() > limits.memo_groups.get());
/// assert!(limits.exploration_rule_fires.get() < limits.rule_fires.get());
/// assert!(limits.request_memo_groups.get() > limits.memo_groups.get());
/// ```
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct OptimizerLimits {
    /// Maximum memo groups per independent root.
    pub memo_groups: properties::PositiveUsize,
    /// Maximum memo expressions per independent root.
    pub memo_expressions: properties::PositiveUsize,
    /// Maximum rule fires per independent root.
    pub rule_fires: properties::PositiveUsize,
    /// Maximum alternatives retained per group/property requirement.
    pub alternatives_per_group: properties::PositiveUsize,
    /// Rule fires after which optional exploration stops, for the whole
    /// request. Implementation rules and required rewrites keep running for
    /// every queued expression, so each memo group still reaches selection
    /// with a physical alternative. `rule_fires` remains the hard stop.
    pub exploration_rule_fires: properties::PositiveUsize,
    /// Most memo groups one request may pool across its roots.
    ///
    /// Planner memory grows with the memo, about 6 to 8 KiB per memo group of
    /// a write batch with everything planning holds, so this bounds what one
    /// request can hold however many roots it brings: about 400 MiB at the
    /// default, reached by 12,000 lookup-guarded upserts. A request that needs more fails with
    /// [`crate::error::PlannerError::PlanningLimitExceeded`], and smaller
    /// requests plan.
    pub request_memo_groups: properties::PositiveUsize,
    /// Most memo expressions one request may pool across its roots.
    pub request_memo_expressions: properties::PositiveUsize,
    /// Most rule fires one request may pool across its roots.
    pub request_rule_fires: properties::PositiveUsize,
}

impl Default for OptimizerLimits {
    fn default() -> Self {
        Self {
            memo_groups: properties::PositiveUsize::at_least_one(10_000),
            memo_expressions: properties::PositiveUsize::at_least_one(100_000),
            rule_fires: properties::PositiveUsize::at_least_one(250_000),
            alternatives_per_group: properties::PositiveUsize::at_least_one(32),
            exploration_rule_fires: properties::PositiveUsize::at_least_one(50_000),
            request_memo_groups: properties::PositiveUsize::at_least_one(50_000),
            request_memo_expressions: properties::PositiveUsize::at_least_one(100_000),
            request_rule_fires: properties::PositiveUsize::at_least_one(250_000),
        }
    }
}

impl OptimizerLimits {
    /// Resolve these limits for one optimizer request that seeds `roots`
    /// independent roots, such as the entries of a batch (see
    /// [`crate::optimizer::CascadesOptimizer::optimize_independent`]). Roots
    /// that are parts of one query share one root's limits.
    ///
    /// `memo_groups`, `memo_expressions` and `rule_fires` are per-root
    /// allowances pooled across the request, so a batch of `n` roots may use
    /// `n` times each one: its cap grows with its size the way its own
    /// required work does. Each pooled allowance stops at its request ceiling
    /// (`request_memo_groups` and so on), which bounds what any one request
    /// may hold, but never below one root's allowance, so a lone root plans
    /// exactly as it would without the ceiling. The resolved [`HardCap`] says
    /// which of the two binds. `exploration_rule_fires` stays request-wide,
    /// so a batch never explores more optional alternatives than a single
    /// query does. `alternatives_per_group` already applies to each memo
    /// group.
    ///
    /// ```
    /// use helix_planner::context::{HardCap, OptimizerLimits};
    /// use helix_planner::properties::PositiveUsize;
    ///
    /// let limits = OptimizerLimits::default();
    /// let roots = |n| limits.for_request(PositiveUsize::new(n).unwrap());
    ///
    /// // One root gets its own allowance.
    /// assert_eq!(roots(1).memo_groups(), HardCap::Pooled(limits.memo_groups.get()));
    /// assert_eq!(roots(1).rule_fires(), HardCap::Pooled(limits.rule_fires.get()));
    /// // A batch pools one allowance per root...
    /// assert_eq!(roots(3).memo_groups(), HardCap::Pooled(3 * limits.memo_groups.get()));
    /// // ...up to the request ceiling.
    /// assert_eq!(
    ///     roots(1_000).memo_groups(),
    ///     HardCap::Ceiling(limits.request_memo_groups.get())
    /// );
    /// assert_eq!(
    ///     roots(2).rule_fires(),
    ///     HardCap::Ceiling(limits.request_rule_fires.get())
    /// );
    /// assert_eq!(roots(3).exploration_rule_fires(), limits.exploration_rule_fires.get());
    /// assert_eq!(roots(3).alternatives_per_group(), limits.alternatives_per_group.get());
    /// ```
    pub fn for_request(&self, roots: properties::PositiveUsize) -> RequestLimits {
        let cap = |per_root: properties::PositiveUsize, ceiling: properties::PositiveUsize| {
            let pooled = per_root.get().saturating_mul(roots.get());
            let ceiling = ceiling.get().max(per_root.get());
            match pooled <= ceiling {
                true => HardCap::Pooled(pooled),
                false => HardCap::Ceiling(ceiling),
            }
        };
        RequestLimits {
            memo_groups: cap(self.memo_groups, self.request_memo_groups),
            memo_expressions: cap(self.memo_expressions, self.request_memo_expressions),
            rule_fires: cap(self.rule_fires, self.request_rule_fires),
            exploration_rule_fires: self.exploration_rule_fires.get(),
            alternatives_per_group: self.alternatives_per_group.get(),
        }
    }
}

/// A hard cap on one kind of optimizer work in one request.
///
/// Reaching a pooled cap ends exploration with the best plan found so far,
/// as reaching a single query's limit always has. Reaching a ceiling fails
/// the request instead: its roots would each plan alone, so the caller can
/// split it into smaller requests.
///
/// ```
/// use helix_planner::context::HardCap;
///
/// assert_eq!(HardCap::Pooled(3).get(), 3);
/// assert_eq!(HardCap::Ceiling(5).get(), 5);
/// ```
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum HardCap {
    /// The roots' pooled allowance, at or below the request ceiling.
    Pooled(usize),
    /// The request ceiling, below the roots' pooled allowance.
    Ceiling(usize),
}

impl HardCap {
    /// The capped amount of work.
    pub const fn get(self) -> usize {
        match self {
            Self::Pooled(cap) | Self::Ceiling(cap) => cap,
        }
    }
}

/// A kind of optimizer work that a [`HardCap`] bounds.
///
/// ```
/// use helix_planner::context::HardLimit;
///
/// assert_eq!(HardLimit::MemoGroups.to_string(), "memo groups");
/// ```
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum HardLimit {
    /// Memo groups.
    MemoGroups,
    /// Memo expressions.
    MemoExpressions,
    /// Rule fires.
    RuleFires,
}

impl std::fmt::Display for HardLimit {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.write_str(match self {
            Self::MemoGroups => "memo groups",
            Self::MemoExpressions => "memo expressions",
            Self::RuleFires => "rule fires",
        })
    }
}

/// Optimizer limits resolved for one request by
/// [`OptimizerLimits::for_request`].
///
/// Every value is positive, and no cap is below its configured per-root
/// allowance.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct RequestLimits {
    memo_groups: HardCap,
    memo_expressions: HardCap,
    rule_fires: HardCap,
    exploration_rule_fires: usize,
    alternatives_per_group: usize,
}

impl RequestLimits {
    /// Maximum memo groups for the whole request.
    pub const fn memo_groups(&self) -> HardCap {
        self.memo_groups
    }

    /// Maximum memo expressions for the whole request.
    pub const fn memo_expressions(&self) -> HardCap {
        self.memo_expressions
    }

    /// Maximum rule fires for the whole request.
    pub const fn rule_fires(&self) -> HardCap {
        self.rule_fires
    }

    /// Rule fires after which the request stops optional exploration.
    pub const fn exploration_rule_fires(&self) -> usize {
        self.exploration_rule_fires
    }

    /// Maximum alternatives retained per memo group.
    pub const fn alternatives_per_group(&self) -> usize {
        self.alternatives_per_group
    }
}

/// Boolean index-union branch limit.
///
/// A zero raw value explicitly disables index-union planning; positive values
/// allow unions up to that branch count.
///
/// ```
/// use helix_planner::context::IndexUnionBranchLimit;
/// use std::num::NonZeroUsize;
///
/// assert_eq!(IndexUnionBranchLimit::from_usize(0), IndexUnionBranchLimit::Disabled);
/// assert_eq!(
///     IndexUnionBranchLimit::from_usize(2),
///     IndexUnionBranchLimit::Limited(NonZeroUsize::new(2).unwrap())
/// );
/// ```
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum IndexUnionBranchLimit {
    /// Never plan Boolean index unions.
    Disabled,
    /// Plan Boolean index unions up to this positive branch count.
    Limited(NonZeroUsize),
}

impl IndexUnionBranchLimit {
    /// The branch count [`PlannerLimits::default`] allows.
    ///
    /// ```
    /// use helix_planner::context::{IndexUnionBranchLimit, PlannerLimits};
    ///
    /// assert_eq!(
    ///     PlannerLimits::default().max_index_union_branches,
    ///     IndexUnionBranchLimit::Limited(IndexUnionBranchLimit::DEFAULT_LIMIT)
    /// );
    /// assert_eq!(IndexUnionBranchLimit::DEFAULT_LIMIT.get(), 64);
    /// ```
    pub const DEFAULT_LIMIT: NonZeroUsize = NonZeroUsize::new(64).expect("64 is positive");

    /// Interpret a raw limit value.
    pub fn from_usize(value: usize) -> Self {
        match NonZeroUsize::new(value) {
            Some(value) => Self::Limited(value),
            None => Self::Disabled,
        }
    }

    /// Build a positive limited branch count.
    pub fn limited(value: usize) -> Option<Self> {
        NonZeroUsize::new(value).map(Self::Limited)
    }
}

impl Serialize for IndexUnionBranchLimit {
    fn serialize<S>(&self, serializer: S) -> Result<S::Ok, S::Error>
    where
        S: Serializer,
    {
        serializer.serialize_u64(match self {
            Self::Disabled => 0,
            Self::Limited(value) => value.get() as u64,
        })
    }
}

impl<'de> Deserialize<'de> for IndexUnionBranchLimit {
    fn deserialize<D>(deserializer: D) -> Result<Self, D::Error>
    where
        D: Deserializer<'de>,
    {
        let value = usize::deserialize(deserializer)?;
        Ok(Self::from_usize(value))
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn default_planner_limits_enable_bounded_index_unions() {
        assert_eq!(
            PlannerLimits::default().max_index_union_branches,
            IndexUnionBranchLimit::Limited(NonZeroUsize::new(64).unwrap())
        );
    }

    #[test]
    fn optimizer_limits_defaults_are_positive_and_ordered() {
        let limits = OptimizerLimits::default();

        assert!(limits.memo_groups.get() > 0);
        assert!(limits.memo_expressions.get() > limits.memo_groups.get());
        assert!(limits.rule_fires.get() > limits.memo_groups.get());
        assert!(limits.alternatives_per_group.get() > 0);
        assert!(limits.exploration_rule_fires.get() < limits.rule_fires.get());
        // No default ceiling tightens a lone root's allowance.
        assert!(limits.request_memo_groups.get() >= limits.memo_groups.get());
        assert!(limits.request_memo_expressions.get() >= limits.memo_expressions.get());
        assert!(limits.request_rule_fires.get() >= limits.rule_fires.get());
    }

    #[test]
    fn hard_caps_pool_per_root_up_to_the_ceiling_but_never_below_one_root() {
        let limits = OptimizerLimits {
            memo_groups: properties::PositiveUsize::at_least_one(10),
            request_memo_groups: properties::PositiveUsize::at_least_one(25),
            rule_fires: properties::PositiveUsize::at_least_one(40),
            request_rule_fires: properties::PositiveUsize::at_least_one(25),
            ..OptimizerLimits::default()
        };
        let groups = |roots| {
            limits
                .for_request(properties::PositiveUsize::at_least_one(roots))
                .memo_groups()
        };
        assert_eq!(groups(1), HardCap::Pooled(10));
        assert_eq!(groups(2), HardCap::Pooled(20));
        assert_eq!(groups(3), HardCap::Ceiling(25));
        assert_eq!(groups(usize::MAX), HardCap::Ceiling(25));

        // A ceiling below one root's allowance never binds a lone root, and
        // caps a batch at that one root's allowance.
        let fires = |roots| {
            limits
                .for_request(properties::PositiveUsize::at_least_one(roots))
                .rule_fires()
        };
        assert_eq!(fires(1), HardCap::Pooled(40));
        assert_eq!(fires(2), HardCap::Ceiling(40));
    }

    #[test]
    fn index_union_branch_limit_serde_uses_raw_limit_values() {
        assert_eq!(
            serde_json::to_string(&IndexUnionBranchLimit::Disabled).unwrap(),
            "0"
        );
        assert_eq!(
            serde_json::to_string(&IndexUnionBranchLimit::limited(3).unwrap()).unwrap(),
            "3"
        );
        assert_eq!(
            serde_json::from_str::<IndexUnionBranchLimit>("0").unwrap(),
            IndexUnionBranchLimit::Disabled
        );
        assert_eq!(
            serde_json::from_str::<IndexUnionBranchLimit>("3").unwrap(),
            IndexUnionBranchLimit::limited(3).unwrap()
        );
        assert!(serde_json::from_str::<IndexUnionBranchLimit>(r#""3""#).is_err());
    }
}
