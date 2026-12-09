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
mod tests {
    use crate::{context, cost, physical, properties, rules};

    use super::*;

    fn source() -> logical::LogicalExpr {
        logical::LogicalExpr::Pure(logical::PureLogicalOp::Source {
            element: properties::ElementKind::Node,
        })
    }

    fn edge_source() -> logical::LogicalExpr {
        logical::LogicalExpr::Pure(logical::PureLogicalOp::Source {
            element: properties::ElementKind::Edge,
        })
    }

    fn limit() -> logical::LogicalExpr {
        logical::LogicalExpr::Pure(logical::PureLogicalOp::Limit {
            count: ir::StreamBoundPlan::Literal(1),
        })
    }

    fn variable_root_pipeline(count: usize) -> logical::LogicalExpr {
        logical::LogicalExpr::RootPipeline(
            logical::RootPipeline::new(
                logical::RootStream::VariableSource(logical::VariableSource::new(
                    ir::NonEmptyString::new("seed").unwrap(),
                )),
                ir::AtLeast::<_, 1>::from_one(logical::StreamPipelineOp::Limit {
                    count: ir::StreamBoundPlan::Literal(count),
                }),
            )
            .unwrap(),
        )
    }

    fn nested_variable_root_pipeline() -> logical::LogicalExpr {
        let inner = match variable_root_pipeline(1) {
            logical::LogicalExpr::RootPipeline(pipeline) => pipeline,
            _ => unreachable!("helper always builds a root pipeline"),
        };
        logical::LogicalExpr::RootPipeline(
            logical::RootPipeline::new(
                logical::RootStream::Pipeline(Box::new(inner)),
                ir::AtLeast::<_, 1>::from_one(logical::StreamPipelineOp::Limit {
                    count: ir::StreamBoundPlan::Literal(2),
                }),
            )
            .unwrap(),
        )
    }

    fn config() -> optimizer::OptimizerConfig<'static> {
        optimizer::OptimizerConfig::from_context(&context::PlannerContext::default()).into_owned()
    }

    fn alternative(latency: u64) -> physical::PhysicalAlternative {
        physical::PhysicalAlternative::new(
            physical::PhysicalExpr::Sort,
            properties::DeliveredProperties::default(),
            cost::CostVector {
                latency: cost::LatencyEstimate::micros(latency),
                ..cost::CostVector::ZERO
            },
        )
    }

    fn provenance() -> optimizer::RuleProvenance {
        let metadata = rules::RuleMetadata::new(
            rules::RuleId::new("state_test_rule").unwrap(),
            rules::RuleKind::Implementation,
        );
        optimizer::RuleProvenance::from_metadata(&metadata)
    }

    fn ready_run(
        roots: ir::AtLeast<logical::LogicalExpr, 1>,
        config: &optimizer::OptimizerConfig,
    ) -> ExplorationRun {
        ExplorationRun::seed(
            roots.map(|root| ((), root)),
            super::super::RootBudget::PerRoot(&context::Unstoppable),
            config,
        )
        .unwrap()
        .0
    }

    fn root_ids(run: &ExplorationRun) -> Vec<usize> {
        run.roots.iter().map(|root| root.get()).collect()
    }

    #[test]
    fn seed_initializes_roots_queue_and_metrics() {
        let config = config();
        let mut run = ready_run(
            ir::AtLeast::<_, 1>::from_one_and_rest(source(), vec![edge_source()]),
            &config,
        );

        assert_eq!(root_ids(&run), vec![1, 2]);
        assert_eq!(run.metrics.memo_groups, 2);
        assert_eq!(run.metrics.memo_exprs, 2);
        assert_eq!(run.pop_task().unwrap().group.get(), 1);
        assert_eq!(run.pop_task().unwrap().group.get(), 2);
        assert!(run.pop_task().is_none());
    }

    #[test]
    fn seed_pairs_every_tag_with_its_root_in_order() {
        let config = config();
        let (run, roots) = ExplorationRun::seed(
            ir::AtLeast::<_, 1>::from_one_and_rest(
                ("node", source()),
                vec![("edge", edge_source()), ("again", source())],
            ),
            super::super::RootBudget::PerRoot(&context::Unstoppable),
            &config,
        )
        .unwrap();

        // An identical seed shares its group but still gets its own entry.
        assert_eq!(
            roots
                .iter()
                .map(|(tag, group)| (*tag, group.get()))
                .collect::<Vec<_>>(),
            vec![("node", 1), ("edge", 2), ("again", 1)]
        );
        assert_eq!(root_ids(&run), vec![1, 2, 1]);
    }

    #[test]
    fn seed_keeps_every_root_when_the_seed_alone_exceeds_the_request_budget() {
        let mut config = config();
        config.limits.memo_groups = properties::PositiveUsize::new(1).unwrap();
        config.limits.memo_expressions = properties::PositiveUsize::new(1).unwrap();

        // A nested pipeline seeds two groups: more than one root's budget.
        let (mut run, roots) = ExplorationRun::seed(
            ir::AtLeast::<_, 1>::from_one(((), nested_variable_root_pipeline())),
            super::super::RootBudget::PerRoot(&context::Unstoppable),
            &config,
        )
        .unwrap();
        assert_eq!(roots.len(), 1);
        assert_eq!(run.memo.group_count(), 2);
        assert!(run.memo.group_count() > run.limits.memo_groups().get());
        let mut queued = 0;
        while run.pop_task().is_some() {
            queued += 1;
        }
        assert_eq!(queued, run.memo.expression_count());

        // Later roots are seeded too, duplicates included.
        let seeds = ir::AtLeast::<_, 1>::from_one_and_rest(
            nested_variable_root_pipeline(),
            vec![source(), edge_source(), nested_variable_root_pipeline()],
        );
        let (run, roots) = ExplorationRun::seed(
            seeds.map(|root| ((), root)),
            super::super::RootBudget::PerRoot(&context::Unstoppable),
            &config,
        )
        .unwrap();
        assert_eq!(roots.len(), 4);
        let ids = root_ids(&run);
        assert_eq!(ids[0], ids[3]);
        assert_eq!(
            ids.iter().collect::<std::collections::BTreeSet<_>>().len(),
            3
        );
        assert_eq!(run.memo.group_count(), 4);
    }

    #[test]
    fn seed_pools_hard_limits_per_root_and_keeps_exploration_request_wide() {
        let mut config = config();
        config.limits.memo_groups = properties::PositiveUsize::new(5).unwrap();
        config.limits.memo_expressions = properties::PositiveUsize::new(7).unwrap();
        config.limits.rule_fires = properties::PositiveUsize::new(11).unwrap();
        config.limits.exploration_rule_fires = properties::PositiveUsize::new(3).unwrap();
        config.limits.alternatives_per_group = properties::PositiveUsize::new(2).unwrap();

        let run = ready_run(
            ir::AtLeast::<_, 1>::from_one_and_rest(source(), vec![edge_source(), limit()]),
            &config,
        );

        assert_eq!(run.limits.memo_groups(), context::HardCap::Pooled(15));
        assert_eq!(run.limits.memo_expressions(), context::HardCap::Pooled(21));
        assert_eq!(run.limits.rule_fires(), context::HardCap::Pooled(33));
        assert_eq!(run.limits.exploration_rule_fires(), 3);
        assert_eq!(run.limits.alternatives_per_group(), 2);

        // Parts of one query share that query's limits, yet every root is
        // still seeded.
        let (shared, roots) = ExplorationRun::seed(
            ir::AtLeast::<_, 1>::from_one_and_rest(source(), vec![edge_source(), limit()])
                .map(|root| ((), root)),
            super::super::RootBudget::Shared,
            &config,
        )
        .unwrap();
        assert_eq!(roots.len(), 3);
        assert_eq!(
            shared.limits,
            config
                .limits
                .for_request(properties::PositiveUsize::new(1).unwrap())
        );
    }

    #[test]
    fn seed_fails_as_soon_as_the_seeds_pass_a_request_ceiling() {
        let mut config = config();
        config.limits.memo_groups = properties::PositiveUsize::new(1).unwrap();
        config.limits.request_memo_groups = properties::PositiveUsize::new(2).unwrap();
        // Asked once before each seed.
        let checks = std::cell::Cell::new(0);
        let control = || {
            checks.set(checks.get() + 1);
            false
        };

        // Four roots pool four groups, but the ceiling holds two: the third
        // seed passes it, and the fourth is never memoized.
        let error = ExplorationRun::seed(
            ir::AtLeast::<_, 1>::from_one_and_rest(
                ((), source()),
                vec![((), edge_source()), ((), limit()), ((), source())],
            ),
            super::super::RootBudget::PerRoot(&control),
            &config,
        )
        .err()
        .expect("the seeds pass the ceiling");
        assert_eq!(
            error,
            optimizer::OptimizeError::RequestCeiling {
                limit: context::HardLimit::MemoGroups,
                ceiling: 2,
            }
        );
        assert_eq!(checks.get(), 3);

        // The same seeds as parts of one query share one root's allowance,
        // which no ceiling lowers, and seed in full.
        let (run, roots) = ExplorationRun::seed(
            ir::AtLeast::<_, 1>::from_one_and_rest(
                ((), source()),
                vec![((), edge_source()), ((), limit()), ((), source())],
            ),
            super::super::RootBudget::Shared,
            &config,
        )
        .unwrap();
        assert_eq!(roots.len(), 4);
        assert_eq!(run.memo.group_count(), 3);
    }

    #[test]
    fn seed_stops_before_the_next_root_once_the_control_says_stop() {
        let checks = std::cell::Cell::new(0);
        // Stops on its third check: two roots are seeded first.
        let control = || {
            checks.set(checks.get() + 1);
            checks.get() > 2
        };
        let error = ExplorationRun::seed(
            ir::AtLeast::<_, 1>::from_one_and_rest(
                ((), source()),
                vec![((), edge_source()), ((), limit()), ((), source())],
            ),
            super::super::RootBudget::PerRoot(&control),
            &config(),
        )
        .err()
        .expect("the control stops seeding");
        assert_eq!(error, optimizer::OptimizeError::Stopped);
        assert_eq!(checks.get(), 3);
    }

    #[test]
    fn rule_fire_ceiling_fails_the_request_and_a_pooled_cap_ends_it() {
        let mut config = config();
        config.limits.rule_fires = properties::PositiveUsize::new(2).unwrap();
        config.limits.request_rule_fires = properties::PositiveUsize::new(3).unwrap();
        let seeds = || ir::AtLeast::<_, 1>::from_one_and_rest(source(), vec![edge_source()]);

        // Two roots pool four fires, above the ceiling of three.
        let mut run = ready_run(seeds(), &config);
        for _ in 0..3 {
            assert_eq!(run.rule_budget_guardrail(), Ok(None));
            run.record_rule_fire();
        }
        assert_eq!(
            run.rule_budget_guardrail(),
            Err(optimizer::OptimizeError::RequestCeiling {
                limit: context::HardLimit::RuleFires,
                ceiling: 3,
            })
        );

        // Under a higher ceiling the pooled four fires bind instead and end
        // exploration with the best plan found.
        config.limits.request_rule_fires = properties::PositiveUsize::new(4).unwrap();
        let mut run = ready_run(seeds(), &config);
        for _ in 0..4 {
            run.record_rule_fire();
        }
        assert_eq!(
            run.rule_budget_guardrail(),
            Ok(Some(optimizer::OptimizerGuardrail::RuleFires))
        );
    }

    #[test]
    fn logical_effect_at_an_expression_ceiling_fails_the_request() {
        let mut config = config();
        // Two roots pool four expressions, above the ceiling of three. They
        // seed two; a third fits, and reaching the fourth fails.
        config.limits.memo_expressions = properties::PositiveUsize::new(2).unwrap();
        config.limits.request_memo_expressions = properties::PositiveUsize::new(3).unwrap();
        let mut run = ready_run(
            ir::AtLeast::<_, 1>::from_one_and_rest(source(), vec![edge_source()]),
            &config,
        );
        let task = run.pop_task().unwrap();
        assert_eq!(
            run.apply_logical_effect(task.group, ir::AtLeast::<_, 1>::from_one(limit())),
            Ok(None)
        );
        assert_eq!(
            run.apply_logical_effect(
                task.group,
                ir::AtLeast::<_, 1>::from_one(variable_root_pipeline(3))
            ),
            Err(optimizer::OptimizeError::RequestCeiling {
                limit: context::HardLimit::MemoExpressions,
                ceiling: 3,
            })
        );
    }

    #[test]
    fn logical_effect_inserts_new_expression_and_skips_duplicates() {
        let config = config();
        let mut run = ready_run(ir::AtLeast::<_, 1>::from_one(source()), &config);
        let task = run.pop_task().unwrap();

        assert_eq!(
            run.apply_logical_effect(task.group, ir::AtLeast::<_, 1>::from_one(limit()))
                .unwrap(),
            None
        );
        assert_eq!(run.metrics.memo_exprs, 2);
        assert_eq!(run.pop_task().unwrap().group, task.group);

        assert_eq!(
            run.apply_logical_effect(task.group, ir::AtLeast::<_, 1>::from_one(limit()))
                .unwrap(),
            None
        );
        assert_eq!(run.metrics.memo_exprs, 2);
    }

    #[test]
    fn logical_effect_reports_expression_budget_before_insert() {
        let mut config = config();
        config.limits.memo_expressions = properties::PositiveUsize::new(1).unwrap();
        let mut run = ready_run(ir::AtLeast::<_, 1>::from_one(source()), &config);
        let task = run.pop_task().unwrap();

        assert_eq!(
            run.apply_logical_effect(task.group, ir::AtLeast::<_, 1>::from_one(limit()))
                .unwrap(),
            Some(optimizer::OptimizerGuardrail::MemoExpressions)
        );
    }

    #[test]
    fn logical_effect_reports_guardrail_when_derived_children_exceed_budget() {
        let mut config = config();
        config.limits.memo_groups = properties::PositiveUsize::new(1).unwrap();
        let mut run = ready_run(ir::AtLeast::<_, 1>::from_one(source()), &config);
        let task = run.pop_task().unwrap();

        assert_eq!(
            run.apply_logical_effect(
                task.group,
                ir::AtLeast::<_, 1>::from_one(nested_variable_root_pipeline()),
            )
            .unwrap(),
            Some(optimizer::OptimizerGuardrail::MemoGroups)
        );
    }

    #[test]
    fn logical_effect_reports_memo_integrity_for_missing_target_group() {
        let config = config();
        let mut run = ready_run(ir::AtLeast::<_, 1>::from_one(source()), &config);
        let missing_group = memo::MemoGroupId::new(999).unwrap();

        assert_eq!(
            run.apply_logical_effect(missing_group, ir::AtLeast::<_, 1>::from_one(limit()),)
                .unwrap(),
            Some(optimizer::OptimizerGuardrail::MemoIntegrity)
        );
    }

    #[test]
    fn physical_effect_retains_alternatives_until_group_budget() {
        let mut config = config();
        config.limits.alternatives_per_group = properties::PositiveUsize::new(1).unwrap();
        let mut run = ready_run(ir::AtLeast::<_, 1>::from_one(source()), &config);
        let task = run.pop_task().unwrap();

        assert_eq!(
            run.apply_physical_effect(
                task.group,
                task.source_expr,
                provenance(),
                ir::AtLeast::<_, 1>::from_one(alternative(7)),
            ),
            None
        );
        assert_eq!(
            run.apply_physical_effect(
                task.group,
                task.source_expr,
                provenance(),
                ir::AtLeast::<_, 1>::from_one(alternative(9)),
            ),
            Some(optimizer::OptimizerGuardrail::AlternativesPerGroup)
        );
    }

    #[test]
    fn counters_and_finish_preserve_request_metrics() {
        let mut config = config();
        config.limits.rule_fires = properties::PositiveUsize::new(1).unwrap();
        config.limits.exploration_rule_fires = properties::PositiveUsize::new(1).unwrap();
        let mut run = ready_run(ir::AtLeast::<_, 1>::from_one(source()), &config);

        assert_eq!(run.rule_budget_guardrail(), Ok(None));
        assert_eq!(run.exploration_budget_guardrail(), None);
        run.record_rule_fire();
        run.record_rejection();
        assert_eq!(
            run.rule_budget_guardrail(),
            Ok(Some(optimizer::OptimizerGuardrail::RuleFires))
        );
        assert_eq!(
            run.exploration_budget_guardrail(),
            Some(optimizer::OptimizerGuardrail::ExplorationBudget)
        );

        let result = run.finish(Some(optimizer::OptimizerGuardrail::RuleFires));
        assert_eq!(result.metrics().rule_fires, 1);
        assert_eq!(result.metrics().rejected_alternatives, 1);
        assert_eq!(
            result.guardrail(),
            Some(optimizer::OptimizerGuardrail::RuleFires)
        );
    }

    #[test]
    fn rule_budget_is_pooled_across_roots_but_exploration_budget_is_not() {
        let mut config = config();
        config.limits.rule_fires = properties::PositiveUsize::new(2).unwrap();
        config.limits.exploration_rule_fires = properties::PositiveUsize::new(1).unwrap();
        let mut run = ready_run(
            ir::AtLeast::<_, 1>::from_one_and_rest(source(), vec![edge_source(), limit()]),
            &config,
        );

        run.record_rule_fire();
        assert_eq!(
            run.exploration_budget_guardrail(),
            Some(optimizer::OptimizerGuardrail::ExplorationBudget)
        );
        // Three roots pool 3 x 2 rule fires: one below the budget is open,
        // exactly at it is closed.
        for _ in 1..5 {
            run.record_rule_fire();
        }
        assert_eq!(run.metrics.rule_fires, 5);
        assert_eq!(run.rule_budget_guardrail(), Ok(None));
        run.record_rule_fire();
        assert_eq!(
            run.rule_budget_guardrail(),
            Ok(Some(optimizer::OptimizerGuardrail::RuleFires))
        );
    }
}
