//! Executable operation dispatch contracts.
//!
//! The scheduler decides when a step is ready. This module owns the final
//! mapping from one validated executable step to the interpreter contract that
//! implements its operation, including the merge special case that requires
//! dependency provenance.

use super::*;

impl<'db> ExecutionContext<'db> {
    /// Nested plans recurse through each step, so its state is boxed here and
    /// callers hold only a pointer across the await.
    ///
    /// `fused` is the step's part in an index-set vector search the scheduler
    /// runs as one (see [`super::scheduler::fusion`]): its access produces an
    /// empty stream that nothing reads, and its search releases that stream
    /// and ranks the access's ID set itself. Both still log their step event.
    pub(in crate::execution::interpreter) fn execute_step<'a>(
        &'a mut self,
        step: &'a exec::ExecStep,
        fused: Option<super::scheduler::fusion::Role<'a>>,
    ) -> futures::future::BoxFuture<'a, Result<ExecutionValue>> {
        Box::pin(async move {
            self.check_execution_deadline()?;
            let allowed = self.condition_allows(&step.condition)?;
            self.release_condition_reference(&step.condition);
            if !allowed {
                self.release_dependency_references(&step.dependencies);
                return Ok(ExecutionValue::Stream(Vec::new()));
            }
            self.flush_required_mutations(mutation::visibility::required_for(&step.op))
                .await?;
            match fused {
                None => {}
                Some(super::scheduler::fusion::Role::Source) => {
                    self.release_dependency_references(&step.dependencies);
                    let value = ExecutionValue::Stream(Vec::new());
                    trace_step(&step.op, &value, std::time::Instant::now());
                    return Ok(value);
                }
                Some(super::scheduler::fusion::Role::Search(search)) => {
                    self.release_dependency_references(&step.dependencies);
                    let started = std::time::Instant::now();
                    let control = self.execution_control.clone();
                    let value = control.run(self.id_set_vector_search(search)).await?;
                    self.enforce_row_mode_cap(row_mode::op_name(&step.op), &value)?;
                    trace_step(&step.op, &value, started);
                    self.check_execution_deadline()?;
                    return Ok(value);
                }
            }
            if let exec::ExecOp::Merge { mode } = &step.op {
                let dependencies = self.dependency_values(&step.dependencies)?;
                let value = self.merge_values(dependencies, *mode)?;
                self.enforce_row_mode_cap(row_mode::op_name(&step.op), &value)?;
                return Ok(value);
            }
            let input = self.dependency_input(&step.dependencies)?;
            let started = std::time::Instant::now();
            let value = self.execute_op(&step.op, input).await?;
            trace_step(&step.op, &value, started);
            self.check_execution_deadline()?;
            Ok(value)
        })
    }

    /// Run one operation. Nested plans recurse through here, so each
    /// operation kind polls in its own boxed future: a level of recursion
    /// costs this small frame and one kind's frame, never the temporaries of
    /// every operation kind.
    pub(in crate::execution::interpreter) fn execute_op<'a>(
        &'a mut self,
        op: &'a exec::ExecOp,
        input: ExecutionValue,
    ) -> futures::future::BoxFuture<'a, Result<ExecutionValue>> {
        Box::pin(async move {
            // A failed operation may have staged writes it never reported to
            // the membership cache, or, when a deadline dropped a body, left
            // `ForEach` bindings mid-frame.
            let value = self
                .operation(op, input)
                .await
                .inspect_err(|_| self.prepared_memberships.clear())?;
            self.enforce_row_mode_cap(row_mode::op_name(op), &value)?;
            Ok(value)
        })
    }

    /// Never inlined: building an operation's future stages it on the stack
    /// before boxing, and inlined into its caller's poll that stack space
    /// would stay reserved at every level of a nested plan.
    #[inline(never)]
    fn operation<'a>(
        &'a mut self,
        op: &'a exec::ExecOp,
        input: ExecutionValue,
    ) -> futures::future::BoxFuture<'a, Result<ExecutionValue>> {
        let execution_control = self.execution_control.clone();
        match op {
            exec::ExecOp::Access { plan } => {
                Box::pin(async move { execution_control.run(self.execute_access(plan)).await })
            }
            exec::ExecOp::Count { plan } => {
                Box::pin(
                    async move { execution_control.run(self.execute_count(input, plan)).await },
                )
            }
            exec::ExecOp::KvRead(read) => {
                Box::pin(async move { execution_control.run(self.execute_kv_read(read)).await })
            }
            exec::ExecOp::Expand { plan } => {
                Box::pin(async move { execution_control.run(self.expand(input, plan)).await })
            }
            exec::ExecOp::VectorSearch { plan } => Box::pin(async move {
                execution_control
                    .run(self.restricted_vector_search(input, plan))
                    .await
            }),
            exec::ExecOp::TextSearch { plan } => Box::pin(async move {
                execution_control
                    .run(self.restricted_text_search(input, plan))
                    .await
            }),
            exec::ExecOp::Filter { predicate } => {
                Box::pin(async move { execution_control.run(self.filter(input, predicate)).await })
            }
            exec::ExecOp::IndexMembership { plan } => Box::pin(async move {
                execution_control
                    .run(self.index_membership(input, plan))
                    .await
            }),
            exec::ExecOp::Grep { plan } => {
                Box::pin(async move { execution_control.run(self.grep(input, plan)).await })
            }
            exec::ExecOp::Limit { count } => Box::pin(std::future::ready(self.limit(input, count))),
            exec::ExecOp::Skip { count } => Box::pin(std::future::ready(self.skip(input, count))),
            exec::ExecOp::Range { range } => Box::pin(std::future::ready(self.range(input, range))),
            exec::ExecOp::Distinct => Box::pin(std::future::ready(self.distinct(input))),
            exec::ExecOp::Order { plan } => {
                Box::pin(async move { execution_control.run(self.order(input, plan)).await })
            }
            exec::ExecOp::Project { projection } => {
                Box::pin(
                    async move { execution_control.run(self.project(input, projection)).await },
                )
            }
            exec::ExecOp::Aggregate { aggregate } => Box::pin(async move {
                execution_control
                    .run(self.aggregate(input, aggregate))
                    .await
            }),
            exec::ExecOp::Variable { op } => Box::pin(std::future::ready(self.variable(input, op))),
            exec::ExecOp::Branch { plan } => Box::pin(async move {
                execution_control
                    .run(self.execute_branch(input, plan))
                    .await
            }),
            exec::ExecOp::Repeat { plan } => Box::pin(async move {
                execution_control
                    .run(self.execute_repeat(input, plan))
                    .await
            }),
            exec::ExecOp::ShortestPath { plan } => Box::pin(async move {
                execution_control
                    .run(self.execute_shortest_path(plan))
                    .await
            }),
            exec::ExecOp::Merge { .. } => {
                Box::pin(std::future::ready(Err(HelixDbError::InvariantViolation(
                    "merge operations must be executed with dependency provenance".to_string(),
                ))))
            }
            // Mutation futures contain large transaction/index-maintenance state.
            exec::ExecOp::Mutation { plan } => Box::pin(self.execute_mutation(input, plan)),
            exec::ExecOp::IndexDdl { plan } => Box::pin(async move {
                // DDL changes which indexes serve a set and may start a newer
                // request snapshot.
                self.prepared_memberships.clear();
                self.pending_sets = std::sync::Arc::default();
                if !plan.requires_isolated_catalog_transaction() {
                    return self.execute_index_ddl(input, plan).await;
                }
                let resume_request_scope = self.has_active_write_tx();
                self.check_execution_deadline()?;
                self.commit_request_write_scope().await?;
                // The request waits once, at its end, for this DDL to be
                // durable (`Interpreter::run`).
                let result = self.execute_index_ddl(input, plan).await;
                if resume_request_scope && result.is_ok() {
                    self.enable_request_write_scope().await?;
                }
                result
            }),
            exec::ExecOp::Noop | exec::ExecOp::Barrier { .. } => {
                Box::pin(std::future::ready(Ok(input)))
            }
            exec::ExecOp::Reserved { op } => Box::pin(self.reserved(input, op)),
            exec::ExecOp::ForEach { param, body } => Box::pin(self.execute_foreach(param, body)),
        }
    }
}

/// Kept out of a step's async body: unoptimized builds would otherwise hold the
/// event's temporaries on the stack at every level of a nested plan.
fn trace_step(op: &exec::ExecOp, value: &ExecutionValue, started: std::time::Instant) {
    tracing::debug!(
        target: "helix::query::step",
        op = row_mode::op_name(op),
        rows = match value {
            ExecutionValue::Stream(rows) => rows.len(),
            ExecutionValue::FoldedStream(_)
            | ExecutionValue::Count(_)
            | ExecutionValue::Bool(_)
            | ExecutionValue::Scalars(_)
            | ExecutionValue::IndexDdlReceipt(_)
            | ExecutionValue::IndexOperationStatus(_) => 0,
        },
        elapsed_us = started.elapsed().as_micros() as u64,
        "query step"
    );
}

#[cfg(test)]
mod tests;
