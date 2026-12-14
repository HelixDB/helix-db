//! Executable DAG stage scheduling.
//!
//! The planner validates dependency order and labels independent ready stages.
//! The interpreter still owns the runtime safety decision: only context-isolated
//! read/stream operations run concurrently, and their outputs are merged back in
//! stable stage order.

use std::collections::BTreeMap;
use std::num::NonZeroUsize;
use std::sync::Arc;

use futures::future;

use super::*;

pub(super) mod fusion;

impl<'db> ExecutionContext<'db> {
    /// Nested plans recurse through here, so the stage loop's state is boxed
    /// and each level holds only pointers to its stages and steps. Each level
    /// pairs its own fused vector searches (see [`fusion`]).
    pub(super) fn execute_steps<'a>(
        &'a mut self,
        steps: &'a [exec::ExecStep],
        order: exec::ExecExecutionOrder,
        root: exec::ExecStepId,
        program: &'a exec::ExecProgram,
    ) -> futures::future::BoxFuture<'a, Result<()>> {
        Box::pin(async move {
            self.initialize_step_output_uses(steps, root)?;
            let by_id = steps
                .iter()
                .map(|step| (step.id, step))
                .collect::<BTreeMap<_, _>>();
            let fused = fusion::plan(&by_id, &self.step_output_uses, program);

            for stage in order.stages() {
                self.check_execution_deadline()?;
                self.execute_stage(stage, &by_id, program, &fused).await?;
            }
            Ok(())
        })
    }

    /// Choose how one stage runs. Only the chosen kind's future polls below
    /// the stage loop, so a nested plan's level never carries the others.
    fn execute_stage<'a>(
        &'a mut self,
        stage: &'a exec::ExecExecutionStage,
        by_id: &'a BTreeMap<exec::ExecStepId, &'a exec::ExecStep>,
        program: &'a exec::ExecProgram,
        fused: &'a BTreeMap<exec::ExecStepId, fusion::Role<'a>>,
    ) -> futures::future::BoxFuture<'a, Result<()>> {
        let serial_only =
            self.has_active_write_tx() || self.request_read_view_requires_serial_stages();
        if stage
            .iter()
            .any(|id| program.is_absorbed(id) || program.region(id).is_some())
        {
            return match stage {
                exec::ExecExecutionStage::Parallel(parallel)
                    if !serial_only
                        && stage
                            .iter()
                            .filter(|id| !program.is_absorbed(*id))
                            .all(|id| {
                                program.region(id).map_or_else(
                                    || is_parallel_isolated_step(by_id[&id]),
                                    |region| {
                                        region
                                            .steps()
                                            .iter()
                                            .all(|member| is_parallel_isolated_step(by_id[member]))
                                    },
                                )
                            }) =>
                {
                    Box::pin(self.execute_parallel_pull_stage(
                        stage,
                        by_id,
                        program,
                        parallel.policy(),
                        fused,
                    ))
                }
                exec::ExecExecutionStage::Parallel(_) | exec::ExecExecutionStage::Single(_) => {
                    self.execute_region_stage(stage, by_id, program, fused)
                }
            };
        }
        match StageExecutionMode::for_stage(stage, by_id) {
            Err(error) => Box::pin(std::future::ready(Err(error))),
            Ok(StageExecutionMode::ParallelIsolated(policy)) if !serial_only => {
                Box::pin(self.execute_parallel_isolated_stage(stage, by_id, policy, fused))
            }
            Ok(StageExecutionMode::Serial | StageExecutionMode::ParallelIsolated(_)) => {
                self.execute_serial_stage(stage, by_id, fused)
            }
        }
    }

    /// A stage holding pull regions or steps they absorbed, run in order.
    fn execute_region_stage<'a>(
        &'a mut self,
        stage: &'a exec::ExecExecutionStage,
        by_id: &'a BTreeMap<exec::ExecStepId, &'a exec::ExecStep>,
        program: &'a exec::ExecProgram,
        fused: &'a BTreeMap<exec::ExecStepId, fusion::Role<'a>>,
    ) -> futures::future::BoxFuture<'a, Result<()>> {
        Box::pin(async move {
            for id in stage.iter() {
                if program.is_absorbed(id) {
                    continue;
                }
                let step = step_by_id(by_id, id)?;
                let value = match program.region(id) {
                    Some(region) => {
                        let control = self.execution_control.clone();
                        control.run(self.execute_pull_region(region, by_id)).await?
                    }
                    None => self.execute_step(step, fused.get(&id).copied()).await?,
                };
                self.record_step_value(step, value);
            }
            Ok(())
        })
    }

    fn execute_serial_stage<'a>(
        &'a mut self,
        stage: &'a exec::ExecExecutionStage,
        by_id: &'a BTreeMap<exec::ExecStepId, &'a exec::ExecStep>,
        fused: &'a BTreeMap<exec::ExecStepId, fusion::Role<'a>>,
    ) -> futures::future::BoxFuture<'a, Result<()>> {
        Box::pin(async move {
            for id in stage.iter() {
                self.check_execution_deadline()?;
                let step = step_by_id(by_id, id)?;
                let value = self.execute_step(step, fused.get(&id).copied()).await?;
                self.check_execution_deadline()?;
                self.record_step_value(step, value);
            }
            Ok(())
        })
    }

    async fn execute_parallel_isolated_stage(
        &mut self,
        stage: &exec::ExecExecutionStage,
        by_id: &BTreeMap<exec::ExecStepId, &exec::ExecStep>,
        policy: exec::ExecParallelStagePolicy,
        fused: &BTreeMap<exec::ExecStepId, fusion::Role<'_>>,
    ) -> Result<()> {
        let ids = stage.iter().collect::<Vec<_>>();
        for chunk in ids.chunks(policy.max_concurrency().get()) {
            let futures = chunk
                .iter()
                .map(|id| {
                    let step = step_by_id(by_id, *id)?;
                    let role = fused.get(id).copied();
                    let mut context = self.parallel_step_context(step)?;
                    Ok(async move {
                        context
                            .execute_step(step, role)
                            .await
                            .map(|value| CompletedStep::new(step, value))
                    })
                })
                .collect::<Result<Vec<_>>>()?;

            for completed in future::try_join_all(futures).await? {
                self.record_step_value(completed.step, completed.value);
            }
        }
        Ok(())
    }

    async fn execute_parallel_pull_stage(
        &mut self,
        stage: &exec::ExecExecutionStage,
        by_id: &BTreeMap<exec::ExecStepId, &exec::ExecStep>,
        program: &exec::ExecProgram,
        policy: exec::ExecParallelStagePolicy,
        fused: &BTreeMap<exec::ExecStepId, fusion::Role<'_>>,
    ) -> Result<()> {
        let ids = stage
            .iter()
            .filter(|id| !program.is_absorbed(*id))
            .collect::<Vec<_>>();
        for chunk in ids.chunks(policy.max_concurrency().get()) {
            let mut futures = Vec::new();
            for id in chunk {
                let step = step_by_id(by_id, *id)?;
                let region = program.region(*id);
                let mut uses = runtime_context::StepOutputUsePlan::default();
                for member in region.map_or(std::slice::from_ref(id), exec::ExecPullRegion::steps) {
                    for (dependency, count) in step_output_references(by_id[member])?.iter() {
                        add_output_uses(&mut uses, *dependency, *count)?;
                    }
                }
                let role = fused.get(id).copied();
                let mut context = self.parallel_context(step, uses)?;
                futures.push(async move {
                    let control = context.execution_control.clone();
                    let value = match region {
                        Some(region) => {
                            control
                                .run(context.execute_pull_region(region, by_id))
                                .await?
                        }
                        None => context.execute_step(step, role).await?,
                    };
                    Ok::<_, HelixDbError>(CompletedStep::new(step, value))
                });
            }
            for completed in future::try_join_all(futures).await? {
                self.record_step_value(completed.step, completed.value);
            }
        }
        Ok(())
    }

    fn parallel_step_context(&mut self, step: &exec::ExecStep) -> Result<Self> {
        self.parallel_context(step, step_output_references(step)?)
    }

    fn parallel_context(
        &mut self,
        step: &exec::ExecStep,
        step_output_uses: runtime_context::StepOutputUsePlan,
    ) -> Result<Self> {
        let mut step_outputs = ExecutionValueStore::default();
        for (dependency, consumed) in step_output_uses.iter() {
            let remaining = self.step_output_uses.get_mut(dependency).ok_or_else(|| {
                HelixDbError::InvariantViolation(format!(
                    "parallel step {} references unplanned dependency {}",
                    step.id.get(),
                    dependency.get(),
                ))
            })?;
            if remaining.get() < consumed.get() {
                return Err(HelixDbError::InvariantViolation(format!(
                    "parallel step {} over-consumes dependency {}",
                    step.id.get(),
                    dependency.get(),
                )));
            }
            let final_use = remaining.get() == consumed.get();
            if final_use {
                self.step_output_uses.remove(dependency);
            } else {
                *remaining = NonZeroUsize::new(remaining.get() - consumed.get())
                    .expect("a non-final parallel transfer stays non-zero");
            }
            let value = if final_use {
                self.step_outputs.take_slot(dependency)
            } else {
                self.step_outputs.fork_slot(dependency)
            };
            if let Some(value) = value {
                step_outputs.insert_slot(*dependency, value);
            }
        }
        Ok(Self {
            db: self.db,
            row_memory: self.row_memory.clone(),
            // Isolated native DAG steps cannot own a Cypher mutation boundary.
            row_relationship_types: BTreeMap::new(),
            tenant_scope: self.tenant_scope,
            params: self.params.shallow_snapshot(),
            variables: self.variables.shallow_snapshot(),
            variable_return_shapes: Arc::clone(&self.variable_return_shapes),
            step_outputs,
            step_output_uses,
            request_read_scope: self.clone_parallel_request_read_scope(),
            request_write_scope: runtime_context::RequestWriteScopeState::Disabled,
            pending_catalog_freshness: runtime_context::PendingCatalogFreshness::Consumed,
            row_mode_max_rows: self.row_mode_max_rows,
            execution_control: self.execution_control.clone(),
            // Parallel contexts run only parallel-isolated steps, and only
            // without a write transaction. None of those resolves a membership
            // (membership, count, branch, repeat, and `ForEach` steps run
            // serially), so a shared snapshot of the parent's sets would never
            // be read.
            prepared_memberships: super::stream::PreparedMemberships::default(),
            grep_matchers: Arc::clone(&self.grep_matchers),
            cypher_regexes: Arc::clone(&self.cypher_regexes),
            search_consistency: self.search_consistency,
            commit_durability: self.commit_durability,
            durable_wait_limit: self.durable_wait_limit,
            commit_timings: crate::query_resources::CommitTimings::default(),
            shared_index_reads: Arc::clone(&self.shared_index_reads),
            substring_timings: Arc::clone(&self.substring_timings),
            // Parallel contexts share the parent's immutable reader snapshot.
            pending_sets: Arc::clone(&self.pending_sets),
            statement_time: self.statement_time,
            #[cfg(test)]
            projection_reads: std::sync::Arc::clone(&self.projection_reads),
            #[cfg(test)]
            pull_work: std::sync::Arc::clone(&self.pull_work),
            #[cfg(test)]
            range_reads: std::sync::Arc::clone(&self.range_reads),
            #[cfg(test)]
            deadline_checks_remaining: std::sync::atomic::AtomicUsize::new(usize::MAX),
        })
    }

    fn initialize_step_output_uses(
        &mut self,
        steps: &[exec::ExecStep],
        root: exec::ExecStepId,
    ) -> Result<()> {
        if !self.step_output_uses.is_empty() {
            return Err(HelixDbError::InvariantViolation(
                "step-output use plan was not isolated from its enclosing plan".to_string(),
            ));
        }
        self.step_output_uses = output_uses(steps, root)?;
        Ok(())
    }
}

/// Every use of each step's output in a DAG: each dependency and condition
/// that reads it, and the DAG's own use of its `root`.
pub(in crate::execution::interpreter) fn output_uses(
    steps: &[exec::ExecStep],
    root: exec::ExecStepId,
) -> Result<runtime_context::StepOutputUsePlan> {
    let mut uses = runtime_context::StepOutputUsePlan::default();
    for step in steps {
        for (dependency, count) in step_output_references(step)?.iter() {
            add_output_uses(&mut uses, *dependency, *count)?;
        }
    }
    increment_output_use(&mut uses, root)?;
    Ok(uses)
}

fn step_output_references(step: &exec::ExecStep) -> Result<runtime_context::StepOutputUsePlan> {
    let mut uses = runtime_context::StepOutputUsePlan::default();
    for dependency in &step.dependencies {
        increment_output_use(&mut uses, *dependency)?;
    }
    if let exec::ExecCondition::PreviousStepNotEmpty { dependency } = &step.condition {
        increment_output_use(&mut uses, *dependency)?;
    }
    Ok(uses)
}

fn increment_output_use(
    uses: &mut runtime_context::StepOutputUsePlan,
    step: exec::ExecStepId,
) -> Result<()> {
    add_output_uses(uses, step, NonZeroUsize::MIN)
}

fn add_output_uses(
    uses: &mut runtime_context::StepOutputUsePlan,
    step: exec::ExecStepId,
    added: NonZeroUsize,
) -> Result<()> {
    let count = match uses.get(&step) {
        Some(count) => count.get().checked_add(added.get()).ok_or_else(|| {
            HelixDbError::InvariantViolation(format!(
                "step {} has more consumers than usize can represent",
                step.get()
            ))
        })?,
        None => added.get(),
    };
    uses.insert(
        step,
        NonZeroUsize::new(count).expect("positive consumers remain positive"),
    );
    Ok(())
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum StageExecutionMode {
    Serial,
    ParallelIsolated(exec::ExecParallelStagePolicy),
}

impl StageExecutionMode {
    fn for_stage(
        stage: &exec::ExecExecutionStage,
        by_id: &BTreeMap<exec::ExecStepId, &exec::ExecStep>,
    ) -> Result<Self> {
        match stage {
            exec::ExecExecutionStage::Single(_) => Ok(Self::Serial),
            exec::ExecExecutionStage::Parallel(parallel) => {
                for id in parallel.iter() {
                    if !is_parallel_isolated_step(step_by_id(by_id, id)?) {
                        return Ok(Self::Serial);
                    }
                }
                Ok(Self::ParallelIsolated(parallel.policy()))
            }
        }
    }
}

#[derive(Debug)]
struct CompletedStep<'a> {
    step: &'a exec::ExecStep,
    value: ExecutionValue,
}

impl<'a> CompletedStep<'a> {
    fn new(step: &'a exec::ExecStep, value: ExecutionValue) -> Self {
        Self { step, value }
    }
}

fn step_by_id<'a>(
    by_id: &'a BTreeMap<exec::ExecStepId, &'a exec::ExecStep>,
    id: exec::ExecStepId,
) -> Result<&'a exec::ExecStep> {
    by_id.get(&id).copied().ok_or_else(|| {
        HelixDbError::InvariantViolation(format!(
            "execution order referenced missing step {}",
            id.get()
        ))
    })
}

fn is_parallel_isolated_step(step: &exec::ExecStep) -> bool {
    !matches!(step.schedule, exec::ExecSchedule::Barrier)
        && matches!(
            &step.op,
            exec::ExecOp::Access { .. }
                | exec::ExecOp::KvRead(_)
                | exec::ExecOp::Expand { .. }
                | exec::ExecOp::VectorSearch { .. }
                | exec::ExecOp::TextSearch { .. }
                | exec::ExecOp::Filter { .. }
                | exec::ExecOp::Limit { .. }
                | exec::ExecOp::Skip { .. }
                | exec::ExecOp::Range { .. }
                | exec::ExecOp::Distinct
                | exec::ExecOp::Order { .. }
                | exec::ExecOp::Project { .. }
                | exec::ExecOp::Aggregate { .. }
                | exec::ExecOp::Merge { .. }
                | exec::ExecOp::Reserved { .. }
                | exec::ExecOp::Noop
        )
}

#[cfg(test)]
mod tests;
