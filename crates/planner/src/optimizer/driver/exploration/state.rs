//! Mutable request-scoped exploration state.
//!
//! `ExplorationRun` is the only module that owns the mutable memo, queue,
//! retained physical alternatives, and request metrics at the same time. The
//! public driver loop can then route rules while state transitions stay behind
//! one guardrail-aware contract.

use std::collections::BTreeMap;
use std::time::Instant;

use crate::{context, exec, ir, logical, memo, optimizer, properties};

use super::super::{finish, guardrails, queue};

pub(super) struct ExplorationRun {
    started: Instant,
    limits: context::RequestLimits,
    memo: memo::Memo,
    memoizer: optimizer::memoize::MemoExpressionMemoizer,
    queue: queue::ExplorationQueue,
    roots: ir::AtLeast<memo::MemoGroupId, 1>,
    physical: BTreeMap<memo::MemoGroupId, Vec<optimizer::result::PendingPhysicalAlternative>>,
    metrics: exec::PlannerMetrics,
}

impl ExplorationRun {
    /// Memoize every seed and queue its expressions for exploration.
    ///
    /// Seeding is never cut short by a pooled cap: the seeded memo is a copy
    /// of the request's own input, and selection needs a root group for
    /// every seed. The returned roots pair each seed's tag with its group, in
    /// seed order, so a caller can never see fewer roots than it submitted.
    /// The request limits are resolved for one root when `budget` is
    /// shared and for every seed otherwise (see
    /// [`context::OptimizerLimits::for_request`]). A request whose seeds
    /// alone pass a request ceiling fails as soon as they do, before the rest
    /// are memoized, and so does one whose control stops it.
    pub(super) fn seed<T>(
        seeds: ir::AtLeast<(T, logical::LogicalExpr), 1>,
        budget: super::RootBudget<'_>,
        config: &optimizer::OptimizerConfig,
    ) -> Result<(Self, ir::AtLeast<(T, memo::MemoGroupId), 1>), optimizer::OptimizeError> {
        let started = Instant::now();
        let limits = config.limits.for_request(match budget {
            super::RootBudget::Shared => properties::PositiveUsize::at_least_one(1),
            super::RootBudget::PerRoot(_) => properties::PositiveUsize::at_least_one(seeds.len()),
        });
        let control = budget.control();
        let mut memo = memo::Memo::default();
        let mut memoizer = optimizer::memoize::MemoExpressionMemoizer::default();
        let mut queue = queue::ExplorationQueue::default();
        let seeded = seeds.try_map(|(tag, expr)| {
            if control.should_stop() {
                return Err(optimizer::OptimizeError::Stopped);
            }
            let inserted = memoizer.insert_root(&mut memo, expr)?;
            queue::push_memoized(&mut queue, memoizer.drain_queued());
            // Only a ceiling stops seeding; a passed pooled cap is reported
            // once exploration starts.
            guardrails::memo_size_guardrail(&memo, &limits)?;
            Ok((tag, inserted.group))
        })?;
        let roots = seeded.map_ref(|(_, group)| *group);
        let metrics = exec::PlannerMetrics {
            memo_groups: memo.group_count(),
            memo_exprs: memo.expression_count(),
            ..exec::PlannerMetrics::default()
        };

        Ok((
            Self {
                started,
                limits,
                memo,
                memoizer,
                queue,
                roots,
                physical: BTreeMap::new(),
                metrics,
            },
            seeded,
        ))
    }

    pub(super) fn pop_task(&mut self) -> Option<queue::ExplorationTask> {
        self.queue.pop_front()
    }

    pub(super) fn exploration_budget_guardrail(&self) -> Option<optimizer::OptimizerGuardrail> {
        (self.metrics.rule_fires >= self.limits.exploration_rule_fires())
            .then_some(optimizer::OptimizerGuardrail::ExplorationBudget)
    }

    pub(super) fn rule_budget_guardrail(
        &self,
    ) -> Result<Option<optimizer::OptimizerGuardrail>, optimizer::OptimizeError> {
        match self.metrics.rule_fires >= self.limits.rule_fires().get() {
            true => guardrails::reached(self.limits.rule_fires(), context::HardLimit::RuleFires),
            false => Ok(None),
        }
    }

    pub(super) fn record_rule_fire(&mut self) {
        self.metrics.rule_fires += 1;
    }

    pub(super) fn record_rejection(&mut self) {
        self.metrics.rejected_alternatives = self.metrics.rejected_alternatives.saturating_add(1);
    }

    pub(super) fn apply_logical_effect(
        &mut self,
        group: memo::MemoGroupId,
        expressions: ir::AtLeast<logical::LogicalExpr, 1>,
    ) -> Result<Option<optimizer::OptimizerGuardrail>, optimizer::OptimizeError> {
        for expression in expressions {
            if self.memo.expression_count() >= self.limits.memo_expressions().get() {
                return guardrails::reached(
                    self.limits.memo_expressions(),
                    context::HardLimit::MemoExpressions,
                );
            }
            let memo_expression = self
                .memoizer
                .memo_expression_for_expr(&mut self.memo, expression.clone())?;
            queue::push_memoized(&mut self.queue, self.memoizer.drain_queued());
            if let Some(guardrail) = guardrails::memo_size_guardrail(&self.memo, &self.limits)? {
                return Ok(Some(guardrail));
            }
            match self.memo.contains_expr(group, &memo_expression) {
                Ok(true) => continue,
                Ok(false) => {}
                Err(_) => return Ok(Some(optimizer::OptimizerGuardrail::MemoIntegrity)),
            }
            let inserted = match self.memo.insert_expr(group, memo_expression) {
                Ok(inserted) => inserted,
                Err(_) => return Ok(Some(optimizer::OptimizerGuardrail::MemoIntegrity)),
            };
            self.queue.push_back(queue::ExplorationTask {
                group: inserted.group,
                source_expr: inserted.expr,
                expr: expression,
            });
            self.metrics.memo_groups = self.memo.group_count();
            self.metrics.memo_exprs = self.memo.expression_count();
        }
        Ok(None)
    }

    pub(super) fn apply_physical_effect(
        &mut self,
        group: memo::MemoGroupId,
        source_expr: memo::MemoExprId,
        provenance: optimizer::RuleProvenance,
        alternatives: ir::AtLeast<crate::physical::PhysicalAlternative, 1>,
    ) -> Option<optimizer::OptimizerGuardrail> {
        let retained = self.physical.entry(group).or_default();
        for alternative in alternatives {
            if retained.len() >= self.limits.alternatives_per_group() {
                return Some(optimizer::OptimizerGuardrail::AlternativesPerGroup);
            }
            retained.push(optimizer::result::PendingPhysicalAlternative {
                source_expr,
                provenance: provenance.clone(),
                alternative,
            });
        }
        None
    }

    pub(super) fn finish(
        self,
        guardrail: Option<optimizer::OptimizerGuardrail>,
    ) -> optimizer::OptimizationResult {
        finish::finish(
            self.memo,
            self.roots,
            self.physical,
            self.metrics,
            guardrail,
            self.started,
        )
    }
}

#[cfg(test)]
mod tests;
