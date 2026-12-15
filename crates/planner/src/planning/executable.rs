use std::time::Instant;

use helix_ast::batch::{BatchQuery, ReadBatch, WriteBatch};

use crate::{context, error, exec};

use super::{envelope, selected, unread_variables};

pub(crate) fn executable_from_query(
    query: &BatchQuery,
    ctx: &context::PlannerContext,
    started: Instant,
    control: &dyn context::PlanningControl,
) -> Result<exec::ExecutablePlan, error::PlannerError> {
    let (entries, returns) = match query {
        BatchQuery::Read(batch) => (batch.entries(), batch.returns()),
        BatchQuery::Write(batch) => (batch.entries.as_slice(), batch.returns.as_slice()),
    };
    let planned = unread_variables::streaming_entries(entries, returns, &ctx.limits, control)?;
    let envelope = envelope::PlanEnvelope::from_query(query, &planned)?;
    let entries = selected::cascades_batch_entries_from_ast_entries(
        &planned,
        ctx,
        error::BatchOp::Batch,
        control,
    )?;
    executable_from_selected_entries(envelope, entries, ctx, started, control)
}

pub(crate) fn executable_from_read_batch(
    batch: &ReadBatch,
    ctx: &context::PlannerContext,
    started: Instant,
) -> Result<exec::ExecutablePlan, error::PlannerError> {
    let planned = unread_variables::streaming_entries(
        batch.entries(),
        batch.returns(),
        &ctx.limits,
        &context::Unstoppable,
    )?;
    let envelope = envelope::PlanEnvelope::read(batch, &planned)?;
    let entries = selected::cascades_batch_entries_from_ast_entries(
        &planned,
        ctx,
        error::BatchOp::Batch,
        &context::Unstoppable,
    )?;
    executable_from_selected_entries(envelope, entries, ctx, started, &context::Unstoppable)
}

pub(crate) fn executable_from_write_batch(
    batch: &WriteBatch,
    ctx: &context::PlannerContext,
    started: Instant,
) -> Result<exec::ExecutablePlan, error::PlannerError> {
    let planned = unread_variables::streaming_entries(
        &batch.entries,
        &batch.returns,
        &ctx.limits,
        &context::Unstoppable,
    )?;
    let envelope = envelope::PlanEnvelope::write(batch, &planned)?;
    let entries = selected::cascades_batch_entries_from_ast_entries(
        &planned,
        ctx,
        error::BatchOp::Batch,
        &context::Unstoppable,
    )?;
    executable_from_selected_entries(envelope, entries, ctx, started, &context::Unstoppable)
}

fn executable_from_selected_entries(
    mut envelope: envelope::PlanEnvelope,
    selected: (exec::SelectedExecutableBatchEntries, exec::PlannerMetrics),
    ctx: &context::PlannerContext,
    started: Instant,
    control: &dyn context::PlanningControl,
) -> Result<exec::ExecutablePlan, error::PlannerError> {
    let (entries, mut metrics) = selected;
    metrics.optimization_micros = started.elapsed().as_micros() as u64;
    selected::append_selected_trace(&mut envelope.trace, &entries);

    match exec::ExecutablePlan::from_selected_executable_batch(
        exec::SelectedExecutableBatchPlanRequest {
            kind: envelope.kind,
            returns: envelope.returns,
            trace: envelope.trace,
            metrics,
            entries,
            profile: &ctx.storage,
            control,
        },
    ) {
        Ok(executable) => Ok(executable),
        Err(exec::ExecPlanError::PlanningStopped) => Err(error::PlannerError::PlanningStopped),
        Err(exec::ExecPlanError::UnsupportedSelectedExecutableAlternative { reason }) => {
            Err(error::PlannerError::UnsupportedCascadesPlan {
                reason: reason.to_string(),
            })
        }
        Err(error) => Err(error::PlannerError::InvalidExecutablePlan { error }),
    }
}
