use std::time::Instant;

use crate::{context, error, exec};
use helix_ast::batch::{BatchQuery, ReadBatch, WriteBatch};

pub mod control_flow;
mod envelope;
mod executable;
mod index_ddl;
pub mod mutation;
mod output;
pub mod search;
mod selected;
mod unread_variables;

pub use output::PlanningOutput;

/// Plan a read or write batch into the executable DAG contract.
pub fn plan(
    query: &BatchQuery,
    ctx: &context::PlannerContext,
) -> Result<exec::ExecutablePlan, error::PlannerError> {
    plan_with_diagnostics(query, ctx).map(PlanningOutput::into_plan)
}

/// Plan a read or write batch and return stable planner diagnostics alongside
/// the executable DAG.
pub fn plan_with_diagnostics(
    query: &BatchQuery,
    ctx: &context::PlannerContext,
) -> Result<PlanningOutput, error::PlannerError> {
    plan_with_diagnostics_controlled(query, ctx, &context::Unstoppable)
}

/// [`plan_with_diagnostics`] under the caller's `control`, which may stop a
/// request between bounded units of work, such as once its deadline passes
/// (see [`context::PlanningControl`]). A stopped request fails with
/// [`error::PlannerError::PlanningStopped`]; one that runs to completion
/// gets the same plan it would without the control.
///
/// ```
/// use helix_ast::batch::{read_batch, BatchQuery};
/// use helix_ast::traversal::g;
/// use helix_planner::context::PlannerContext;
/// use helix_planner::error::PlannerError;
/// use helix_planner::planning::{plan_with_diagnostics, plan_with_diagnostics_controlled};
///
/// let query = BatchQuery::Read(read_batch().var_as("people", g().n_with_label("Person")));
/// let ctx = PlannerContext::default();
///
/// let planned = plan_with_diagnostics_controlled(&query, &ctx, &|| false).unwrap();
/// let unlimited = plan_with_diagnostics(&query, &ctx).unwrap();
/// assert_eq!(planned.plan().steps(), unlimited.plan().steps());
/// assert_eq!(
///     plan_with_diagnostics_controlled(&query, &ctx, &|| true).err(),
///     Some(PlannerError::PlanningStopped)
/// );
/// ```
pub fn plan_with_diagnostics_controlled(
    query: &BatchQuery,
    ctx: &context::PlannerContext,
    control: &dyn context::PlanningControl,
) -> Result<PlanningOutput, error::PlannerError> {
    executable::executable_from_query(query, ctx, Instant::now(), control)
        .map(|plan| PlanningOutput::new(plan, ctx))
}

/// Plan a read batch into the executable DAG contract.
pub fn plan_read_batch(
    batch: &ReadBatch,
    ctx: &context::PlannerContext,
) -> Result<exec::ExecutablePlan, error::PlannerError> {
    plan_read_batch_with_diagnostics(batch, ctx).map(PlanningOutput::into_plan)
}

/// Plan a read batch and return stable planner diagnostics alongside the
/// executable DAG.
pub fn plan_read_batch_with_diagnostics(
    batch: &ReadBatch,
    ctx: &context::PlannerContext,
) -> Result<PlanningOutput, error::PlannerError> {
    executable::executable_from_read_batch(batch, ctx, Instant::now())
        .map(|plan| PlanningOutput::new(plan, ctx))
}

/// Plan a write batch into the executable DAG contract.
pub fn plan_write_batch(
    batch: &WriteBatch,
    ctx: &context::PlannerContext,
) -> Result<exec::ExecutablePlan, error::PlannerError> {
    plan_write_batch_with_diagnostics(batch, ctx).map(PlanningOutput::into_plan)
}

/// Plan a write batch and return stable planner diagnostics alongside the
/// executable DAG.
pub fn plan_write_batch_with_diagnostics(
    batch: &WriteBatch,
    ctx: &context::PlannerContext,
) -> Result<PlanningOutput, error::PlannerError> {
    executable::executable_from_write_batch(batch, ctx, Instant::now())
        .map(|plan| PlanningOutput::new(plan, ctx))
}

#[cfg(test)]
mod tests;
