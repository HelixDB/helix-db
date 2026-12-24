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
//! - Under a row-memory budget that charges memory every batch holds one row,
//!   so the cursor holds one record at a time, as per-row evaluation does,
//!   and never fails a budget that per-row evaluation fits. A
//!   [reads-only](crate::query_resources::Budget::reads_only) budget batches
//!   as no budget does.
//! - Errors keep their per-row order: rows kept before the first failing row
//!   of a batch, or before an input error, are emitted first, and the error
//!   is raised only when the consumer asks for the next row. A consumer that
//!   stops earlier never sees it, as with per-row evaluation. A row's error
//!   precedes the input error that ended its batch, since per-row evaluation
//!   decides the row before pulling further input. Only a read error of the
//!   batch's multi-get (storage, deadline), or a membership's failure to mark
//!   the batch's decisions (the request budget), fails before the batch's
//!   rows.
//! - Index membership resolves its set on the first node row it decides, and
//!   marks each batch's label decisions with one call before any row of the
//!   batch is emitted; see [`stream::MembershipCursor`].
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
            // A reads-only budget charges nothing, so it batches as no budget
            // does.
            self.batch_rows = match ctx.row_memory.as_ref().filter(|budget| budget.is_metered()) {
                Some(_) => 1,
                None => self.batch_rows.saturating_mul(2).min(RECORD_BATCH_ROWS),
            };
            ctx.check_execution_deadline()?;
        }
    }

    /// Pull up to `batch_rows` input rows, stopping at the first input
    /// error, and decide them into `batch`, in order. Answers whether the
    /// input may hold more rows.
    ///
    /// A membership decides the whole batch at once (see
    /// [`stream::MembershipCursor::decide_batch`]), so it marks the batch's
    /// label decisions with one call. A decision error precedes the input
    /// error that ended the batch.
    async fn pull(
        &mut self,
        ctx: &mut ExecutionContext<'_>,
        batch: &mut Vec<(stream::RowDecision<'a>, ExecutionRow)>,
    ) -> Result<bool> {
        let mut rows = Vec::with_capacity(self.batch_rows);
        let pulled = self.pull_rows(ctx, &mut rows).await;
        match self.rule {
            Rule::Filter(predicate) => batch.extend(
                rows.into_iter()
                    .map(|row| (stream::RowDecision::Evaluate(predicate), row)),
            ),
            Rule::IndexMembership {
                plan,
                ref mut membership,
            } => Box::pin(membership.decide_batch(ctx, plan, rows, batch)).await?,
        }
        pulled
    }

    /// Pull up to `batch_rows` input rows into `rows`, stopping at the first
    /// error. Answers whether the input may hold more rows.
    async fn pull_rows(
        &mut self,
        ctx: &mut ExecutionContext<'_>,
        rows: &mut Vec<ExecutionRow>,
    ) -> Result<bool> {
        let operator = match self.rule {
            Rule::Filter(_) => "filter",
            Rule::IndexMembership { .. } => "index membership",
        };
        while rows.len() < self.batch_rows {
            let Some(item) = self.input.next(ctx).await? else {
                return Ok(false);
            };
            rows.extend(ctx.stream_rows(item, operator)?);
        }
        Ok(true)
    }
}

/// Keeps `rows` through a pull membership cursor over `plan`, as a pull
/// region runs it, until the first error.
#[cfg(test)]
pub(in crate::execution::interpreter) async fn retain_membership(
    ctx: &mut ExecutionContext<'_>,
    plan: &exec::ExecNodeIndexMembershipPlan,
    rows: Vec<ExecutionRow>,
) -> Result<Vec<ExecutionRow>> {
    let mut retain = Retain::new(
        Box::new(Cursor::materialized(ExecutionValue::Stream(rows))?),
        Rule::IndexMembership {
            plan,
            membership: stream::MembershipCursor::default(),
        },
    );
    let mut kept = Vec::new();
    while let Some(item) = retain.next(ctx).await? {
        kept.extend(ctx.stream_rows(item, "index membership")?);
    }
    Ok(kept)
}

#[cfg(test)]
#[path = "retain_tests.rs"]
mod tests;
