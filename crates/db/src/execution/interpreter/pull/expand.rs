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
//! - A batch expands its parents in order only while their IDs total at most
//!   [`BATCH_IDS`], and always its first parent: neighbor IDs for node
//!   output, edge IDs for edge output, so parallel edges count each. The
//!   parents past that bound lead the next batch, which holds as many
//!   parents as the cut one expanded. So the cursor holds at most
//!   [`BATCH_IDS`] expanded IDs at once, or one parent's when it alone has
//!   more, whatever the parents' degrees.
//! - A batch reads its parents' neighbor rows (adjacency and label rows,
//!   compressed bitmaps) in key order before their IDs are known, and stops
//!   after the row that takes them past [`BATCH_ROW_BYTES`]: it then expands
//!   only its leading parents whose rows it read, at least the first. So the
//!   raw rows of a batch total about [`BATCH_ROW_BYTES`] plus one row per
//!   direction and concurrent read, not [`BATCH_ROWS`] hubs' rows. Rows are
//!   decoded only up to the first parent past the ID bound. Edge output reads
//!   its pair rows [`BATCH_ROWS`] at a time, in parent order, and stops at
//!   the first parent whose edge IDs pass the bound. The rows of parents past
//!   either bound are read again by the next batch.
//! - Under a row-memory budget that charges memory every batch holds one
//!   parent, so the cursor holds one parent's rows at a time. A
//!   [reads-only](crate::query_resources::Budget::reads_only) budget batches
//!   as no budget does.
//! - The batches share one [`Scans`]: once a batch's scan of nearby rows costs
//!   more than point gets would, the later batches read by point gets.
//! - Errors keep their per-parent order: rows of the parents before the first
//!   failing parent of a batch, or before an input error, are emitted first,
//!   and the error is raised only when the consumer asks for the next row. A
//!   storage read error of a batch fails before the batch's rows.
//! - An edge-output label is resolved before the first parent is pulled.
use super::*;
use access::expand::{Bound, EdgeOutputExpansionLabel, Scans};

/// Parents of the largest batch.
const BATCH_ROWS: usize = access::expand::EXPANSION_BATCH_ROWS;

/// Most IDs one batch expands its parents to, unless its first parent alone
/// has more.
const BATCH_IDS: usize = 64 * 1024;

/// Bytes of neighbor rows past which one batch reads no more: twice the
/// [`BATCH_IDS`] IDs' own 512 KiB. A row holds a few bytes per neighbor, so
/// this cuts a batch only where its rows are large, about where [`BATCH_IDS`]
/// cuts it too, or where they hold far more neighbors than it expands to.
const BATCH_ROW_BYTES: usize = 1024 * 1024;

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
    /// Parents pulled but past the bound of the batch that read them, in
    /// order: the next batches take them before pulling more.
    pending: Vec<ExecutionRow>,
    /// What follows the last pulled parent.
    after: After,
    /// Parents the next batch holds.
    batch_rows: usize,
    /// What a batch holds: [`BATCH_IDS`] and [`BATCH_ROW_BYTES`], lower in
    /// tests.
    bound: Bound,
    /// Whether the batches still read nearby rows by scan.
    scans: Scans,
}

impl<'a> Expand<'a> {
    pub(super) fn new(plan: &'a ir::ExpandPlan, input: Box<Cursor<'a>>) -> Self {
        Self {
            plan,
            input,
            label: None,
            current: None,
            parents: Vec::new().into_iter(),
            pending: Vec::new(),
            after: After::Pull,
            batch_rows: 1,
            bound: Bound {
                ids: BATCH_IDS,
                row_bytes: BATCH_ROW_BYTES,
            },
            scans: Scans::default(),
        }
    }

    pub(super) async fn next(
        &mut self,
        ctx: &mut ExecutionContext<'_>,
    ) -> Result<Option<ExecutionValue>> {
        loop {
            let Some((parent, ids)) = &mut self.current else {
                let Some((parent, ids)) = self.parents.next() else {
                    if !self.expand_batch(ctx).await? {
                        return Ok(None);
                    }
                    continue;
                };
                self.current = Some((parent, ids?.into_iter()));
                continue;
            };
            let Some(id) = ids.next() else {
                self.current = None;
                continue;
            };
            let mut row = parent.clone();
            row.set_current(match self.plan.output {
                ir::ExpandOutput::Nodes => ElementRef::Node(id),
                ir::ExpandOutput::Edges => ElementRef::Edge(id),
            });
            return Ok(Some(ExecutionValue::Stream(vec![row])));
        }
    }

    /// Expand the next batch into `parents`: the pending parents first, else
    /// newly pulled ones. Answers false once the input is exhausted, and
    /// raises the input error that ended the last batch.
    async fn expand_batch(&mut self, ctx: &mut ExecutionContext<'_>) -> Result<bool> {
        let mut batch = if self.pending.is_empty() {
            match std::mem::replace(&mut self.after, After::Done) {
                After::Pull => {}
                After::Done => return Ok(false),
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
            batch
        } else {
            let take = self.pending.len().min(self.batch_rows);
            self.pending.drain(..take).collect()
        };
        if batch.is_empty() {
            return Ok(true);
        }
        let expanded = Box::pin(ctx.expansion_batch(
            &batch,
            self.plan,
            self.label.as_ref().and_then(Option::as_ref),
            Some(self.bound),
            &self.scans,
        ))
        .await?;
        assert!(
            (1..=batch.len()).contains(&expanded.len()),
            "a batch expands its first parent and no parent it does not hold"
        );
        let mut past = batch.split_off(expanded.len());
        // A reads-only budget charges nothing, so it batches as no budget does.
        self.batch_rows = match ctx.row_memory.as_ref().filter(|budget| budget.is_metered()) {
            Some(_) => 1,
            None if past.is_empty() => self.batch_rows.saturating_mul(2).min(BATCH_ROWS),
            None => batch.len(),
        };
        past.append(&mut self.pending);
        self.pending = past;
        self.parents = batch
            .into_iter()
            .zip(expanded)
            .collect::<Vec<_>>()
            .into_iter();
        ctx.check_execution_deadline()?;
        Ok(true)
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
