//! Graph expansion in a pull region.
//!
//! Contract:
//!
//! - Rows are emitted in parent order and each parent's neighbour order,
//!   exactly as [`ExecutionContext::expansion_batch`] expands each parent.
//! - Parents are pulled and expanded in batches whose stored rows are read
//!   together. The first batch holds one parent, whose rows are read with
//!   point gets, and each next one twice as many, up to [`BATCH_ROWS`]
//!   (1, 2, 4, ..., 1024). A consumer that stops within the rows of the first
//!   `n` parents therefore pulls fewer than `2n` parents in about `log2 n`
//!   batches, and a long expansion reaches full batches after ten.
//! - A batch whose parents expand to more than [`BATCH_IDS`] IDs halves the
//!   next batch instead, down to one parent, so a run of high-degree parents
//!   holds about as many IDs at once as the largest of them.
//! - Under a row-memory budget every batch holds one parent, so the cursor
//!   holds one parent's rows at a time.
//! - Errors keep their per-parent order: rows of the parents before the first
//!   failing parent of a batch, or before an input error, are emitted first,
//!   and the error is raised only when the consumer asks for the next row. A
//!   storage read error of a batch fails before the batch's rows.
//! - An edge-output label is resolved before the first parent is pulled.
use super::*;
use access::expand::EdgeOutputExpansionLabel;

/// Parents of the largest batch.
const BATCH_ROWS: usize = access::expand::EXPANSION_BATCH_ROWS;

/// IDs one batch expands to above which the next batch halves.
const BATCH_IDS: usize = 64 * 1024;

/// What follows the expanded parents of the last batch.
enum After {
    /// Pull the next batch.
    Pull,
    /// The input is exhausted.
    Done,
    /// The error of the input that ended the batch.
    Fail(HelixDbError),
}

pub(super) struct Expand<'a> {
    plan: &'a ir::ExpandPlan,
    input: Box<Cursor<'a>>,
    /// Resolved before the first parent: `Some(None)` for node output or an
    /// absent edge label.
    label: Option<Option<EdgeOutputExpansionLabel<'a>>>,
    /// The parent being emitted and its remaining IDs.
    current: Option<(ExecutionRow, std::vec::IntoIter<u64>)>,
    /// Expanded parents of the last batch not yet emitted, in order.
    parents: std::vec::IntoIter<(ExecutionRow, Result<Vec<u64>>)>,
    after: After,
    /// Parents the next batch pulls.
    batch_rows: usize,
    /// IDs a batch expands to above which the next one halves:
    /// [`BATCH_IDS`], lower in tests.
    batch_ids: usize,
}

impl<'a> Expand<'a> {
    pub(super) fn new(plan: &'a ir::ExpandPlan, input: Box<Cursor<'a>>) -> Self {
        Self {
            plan,
            input,
            label: None,
            current: None,
            parents: Vec::new().into_iter(),
            after: After::Pull,
            batch_rows: 1,
            batch_ids: BATCH_IDS,
        }
    }

    pub(super) async fn next(
        &mut self,
        ctx: &mut ExecutionContext<'_>,
    ) -> Result<Option<ExecutionValue>> {
        loop {
            if let Some((parent, ids)) = &mut self.current {
                if let Some(id) = ids.next() {
                    let mut row = parent.clone();
                    row.set_current(match self.plan.output {
                        ir::ExpandOutput::Nodes => ElementRef::Node(id),
                        ir::ExpandOutput::Edges => ElementRef::Edge(id),
                    });
                    return Ok(Some(ExecutionValue::Stream(vec![row])));
                }
                self.current = None;
            }
            if let Some((parent, ids)) = self.parents.next() {
                self.current = Some((parent, ids?.into_iter()));
                continue;
            }
            match std::mem::replace(&mut self.after, After::Done) {
                After::Pull => {}
                After::Done => return Ok(None),
                After::Fail(error) => return Err(error),
            }
            if self.label.is_none() {
                self.label = Some(match self.plan.output {
                    ir::ExpandOutput::Nodes => None,
                    ir::ExpandOutput::Edges => {
                        Box::pin(ctx.edge_output_label(&self.plan.label)).await?
                    }
                });
            }
            let mut batch = Vec::with_capacity(self.batch_rows);
            let pulled = self.pull(ctx, &mut batch).await;
            self.after = match pulled {
                Ok(true) => After::Pull,
                Ok(false) => After::Done,
                Err(error) => After::Fail(error),
            };
            if batch.is_empty() {
                continue;
            }
            let expanded = Box::pin(ctx.expansion_batch(
                &batch,
                self.plan,
                self.label.as_ref().and_then(Option::as_ref),
            ))
            .await?;
            let ids = expanded
                .iter()
                .map(|ids| ids.as_ref().map_or(0, Vec::len))
                .sum::<usize>();
            self.parents = batch
                .into_iter()
                .zip(expanded)
                .collect::<Vec<_>>()
                .into_iter();
            self.batch_rows = match ctx.row_memory {
                Some(_) => 1,
                None if ids > self.batch_ids => (self.batch_rows / 2).max(1),
                None => self.batch_rows.saturating_mul(2).min(BATCH_ROWS),
            };
            ctx.check_execution_deadline()?;
        }
    }

    /// Pull up to `batch_rows` parents into `batch`, in order, stopping at the
    /// first input error. Answers whether the input may hold more rows.
    async fn pull(
        &mut self,
        ctx: &mut ExecutionContext<'_>,
        batch: &mut Vec<ExecutionRow>,
    ) -> Result<bool> {
        while batch.len() < self.batch_rows {
            let Some(item) = self.input.next(ctx).await? else {
                return Ok(false);
            };
            batch.extend(ctx.stream_rows(item, "expand")?);
        }
        Ok(true)
    }
}

#[cfg(test)]
#[path = "expand_tests.rs"]
mod tests;
