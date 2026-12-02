//! Row-preserving filters in a pull region: residual predicates and node
//! index membership.
//!
//! Contract:
//!
//! - Rows keep their input order, duplicates, paths, bindings and sacks, and
//!   a row is kept exactly when the dispatch operator would keep it.
//! - Input rows are pulled and decided in batches whose stored records are
//!   read with one multi-get (see [`ExecutionContext::retain_batch`]), never
//!   one point read per row. The first batch holds one row, whose record is
//!   read with a point get, and each next one twice as many, up to
//!   [`RECORD_BATCH_ROWS`] (1, 2, 4, ..., 256). A window that needs the
//!   first `n` input rows therefore pulls fewer than `2n` and reads their
//!   records in about `log2 n` round trips, and a long read reaches full
//!   batches after eight.
//! - Under a row-memory budget every batch holds one row, so the cursor holds
//!   one record at a time, as per-row evaluation does, and never fails a
//!   budget that per-row evaluation fits.
//! - Errors keep their per-row order: rows kept before the first failing row
//!   of a batch, or before an input error, are emitted first, and the error
//!   is raised only when the consumer asks for the next row. A consumer that
//!   stops earlier never sees it, as with per-row evaluation. A row's error
//!   precedes the input error that ended its batch, since per-row evaluation
//!   decides the row before pulling further input. Only a read error of the
//!   batch's multi-get (storage, deadline) fails before the batch's rows.
//! - Index membership resolves its set on the first node row it decides; see
//!   [`stream::MembershipCursor`].
use super::*;

/// Rows of the largest batch, shared with dispatch record batches.
const RECORD_BATCH_ROWS: usize = stream::RECORD_BATCH_ROWS;

/// Which rows a retain cursor keeps.
pub(super) enum Rule<'a> {
    /// Rows satisfying the predicate.
    Filter(&'a ir::PredicatePlan),
    /// Rows the membership plan admits.
    IndexMembership {
        plan: &'a exec::ExecNodeIndexMembershipPlan,
        /// Resolved on the first node row the cursor decides; edge and
        /// element-free rows never resolve it.
        membership: stream::MembershipCursor,
    },
}

/// What follows the kept rows of the last batch.
enum After {
    /// Pull the next batch.
    Pull,
    /// The input is exhausted.
    Done,
    /// The error of the batch's first failing row, or of its input.
    Fail(HelixDbError),
}

pub(super) struct Retain<'a> {
    input: Box<Cursor<'a>>,
    rule: Rule<'a>,
    /// Kept rows of the last batch not yet emitted.
    kept: std::vec::IntoIter<ExecutionRow>,
    after: After,
    /// Input rows the next batch pulls.
    batch_rows: usize,
}

impl<'a> Retain<'a> {
    pub(super) fn new(input: Box<Cursor<'a>>, rule: Rule<'a>) -> Self {
        Self {
            input,
            rule,
            kept: Vec::new().into_iter(),
            after: After::Pull,
            batch_rows: 1,
        }
    }

    pub(super) async fn next(
        &mut self,
        ctx: &mut ExecutionContext<'_>,
    ) -> Result<Option<ExecutionValue>> {
        loop {
            if let Some(row) = self.kept.next() {
                return Ok(Some(ExecutionValue::Stream(vec![row])));
            }
            match std::mem::replace(&mut self.after, After::Done) {
                After::Pull => {}
                After::Done => return Ok(None),
                After::Fail(error) => return Err(error),
            }
            let mut batch = Vec::with_capacity(self.batch_rows);
            let pulled = self.pull(ctx, &mut batch).await;
            let mut kept = Vec::new();
            let retained = Box::pin(ctx.retain_batch(batch, &mut kept)).await;
            self.after = match (retained, pulled) {
                // A row's error precedes the input error that ended its batch.
                (Err(error), _) | (Ok(()), Err(error)) => After::Fail(error),
                (Ok(()), Ok(true)) => After::Pull,
                (Ok(()), Ok(false)) => After::Done,
            };
            self.kept = kept.into_iter();
            self.batch_rows = match ctx.row_memory {
                Some(_) => 1,
                None => self.batch_rows.saturating_mul(2).min(RECORD_BATCH_ROWS),
            };
            ctx.check_execution_deadline()?;
        }
    }

    /// Pull and decide up to `batch_rows` input rows into `batch`, in order,
    /// stopping at the first error. Answers whether the input may hold more
    /// rows.
    async fn pull(
        &mut self,
        ctx: &mut ExecutionContext<'_>,
        batch: &mut Vec<(stream::RowDecision<'a>, ExecutionRow)>,
    ) -> Result<bool> {
        while batch.len() < self.batch_rows {
            let Some(item) = self.input.next(ctx).await? else {
                return Ok(false);
            };
            let operator = match self.rule {
                Rule::Filter(_) => "filter",
                Rule::IndexMembership { .. } => "index membership",
            };
            for row in ctx.stream_rows(item, operator)? {
                let decision = match self.rule {
                    Rule::Filter(predicate) => stream::RowDecision::Evaluate(predicate),
                    Rule::IndexMembership {
                        plan,
                        ref mut membership,
                    } => Box::pin(membership.decide(ctx, plan, &row)).await?,
                };
                batch.push((decision, row));
            }
        }
        Ok(true)
    }
}

#[cfg(test)]
#[path = "retain_tests.rs"]
mod tests;
