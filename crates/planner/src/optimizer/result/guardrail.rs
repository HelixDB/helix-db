//! Optimizer exploration guardrail contracts.

use serde::{Deserialize, Serialize};

/// Guardrail that stopped exploration.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum OptimizerGuardrail {
    /// Memo group limit reached.
    MemoGroups,
    /// Memo expression limit reached.
    MemoExpressions,
    /// Rule-fire limit reached.
    RuleFires,
    /// Physical alternatives-per-group limit reached.
    AlternativesPerGroup,
    /// Exploration rule-fire budget reached; optional exploration stopped
    /// while implementation and required rewrites continued.
    ExplorationBudget,
    /// Memo ownership or identity invariant failed during exploration.
    MemoIntegrity,
}

impl OptimizerGuardrail {
    /// The request-wide budget this guardrail reports running out, if it is
    /// one. These budgets grow with the size of the request, so a request
    /// that runs one out plans once it is split. The per-group alternatives
    /// cap does not shrink with the request, the exploration budget only ends
    /// optional exploration, and a memo integrity failure is a bug.
    ///
    /// ```
    /// use helix_planner::optimizer::{OptimizerGuardrail, PlanningBudget};
    /// assert_eq!(
    ///     OptimizerGuardrail::MemoGroups.request_budget(),
    ///     Some(PlanningBudget::MemoGroups)
    /// );
    /// assert_eq!(OptimizerGuardrail::ExplorationBudget.request_budget(), None);
    /// ```
    #[must_use]
    pub const fn request_budget(self) -> Option<PlanningBudget> {
        match self {
            Self::MemoGroups => Some(PlanningBudget::MemoGroups),
            Self::MemoExpressions => Some(PlanningBudget::MemoExpressions),
            Self::RuleFires => Some(PlanningBudget::RuleFires),
            Self::AlternativesPerGroup | Self::ExplorationBudget | Self::MemoIntegrity => None,
        }
    }
}

/// A planner budget shared by every root of one request.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum PlanningBudget {
    /// Memo groups (`OptimizerLimits::memo_groups`).
    MemoGroups,
    /// Memo expressions (`OptimizerLimits::memo_expressions`).
    MemoExpressions,
    /// Rule fires (`OptimizerLimits::rule_fires`).
    RuleFires,
}

impl core::fmt::Display for PlanningBudget {
    fn fmt(&self, formatter: &mut core::fmt::Formatter<'_>) -> core::fmt::Result {
        formatter.write_str(match self {
            Self::MemoGroups => "memo group",
            Self::MemoExpressions => "memo expression",
            Self::RuleFires => "rule fire",
        })
    }
}
