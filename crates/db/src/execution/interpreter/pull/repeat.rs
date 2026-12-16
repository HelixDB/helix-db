//! Repeat in a pull region.
//!
//! Contract:
//!
//! - Rows come out exactly as eager execution returns them: the same rows, in
//!   level order, with the same `until`, emit and frontier rules
//!   ([`Frontier`]). Only how much of the body runs before a consumer stops
//!   differs.
//! - A body runs over a level as one cursor over the whole level, unless
//!   [`exec::RepeatBodyShape::of`] finds it row-wise: then a level's output is
//!   the concatenation of its rows' outputs, so the body runs over the level
//!   in consecutive batches of 1, 8, 64, ..., [`BATCH_ROWS`] parents, and a
//!   consumer that stops mid-level skips the parents of later batches.
//! - With `HELIX_ROW_MODE_MAX_ROWS` set, every body runs over whole levels,
//!   each drained before its rows leave, as eager execution does: the cap
//!   counts each body operator's rows over a level, which a batch's cursors,
//!   or a consumer that stops early, would not see.
//! - When a run fails in more than one place, the first failure raised can
//!   differ from eager execution's, as levels and batches run in another
//!   order; the run fails either way.
//! - Level by level (every plan but the next case): each body row leaves as
//!   soon as the body produces it when the plan emits it (`emit` after, all,
//!   or after-if and the row matches) or when it is in the last level the
//!   plan can reach and nothing is emitted. A level is kept whole only when a
//!   later level or the `until` check needs it. With `emit` none or after, no
//!   `until` or emit predicate and a row-wise body, the input is pulled in
//!   batches too instead of being read whole first, when the repeat holds
//!   the request's stream (below).
//! - Depth first: with `emit` none, no `until`, a row-wise body and at most
//!   [`DEPTH_FIRST_LEVELS`] levels, `min(times, max_depth)`, the result is
//!   the last level, and a level's rows are the frontier rule over the
//!   concatenation of the body's output over the previous level's rows. So
//!   the levels are chained instead, when the repeat holds the request's
//!   stream: each pulls its parents in batches from the level before it, the
//!   first from the input, and a consumer that wants `n` rows reads about
//!   `8n` parents per level instead of every level whole. The rows and their
//!   order are those of the level by level run. A chain's levels share
//!   [`BATCH_ROWS`] between them, `BATCH_ROWS / levels` parents each, at
//!   least [`access::expand::EXPANSION_BATCH_ROWS`]. Every level of a chain
//!   keeps its body cursor, which holds its batch, and a row at level `i`
//!   carries an `i`-element path, so a deeper chain would hold live levels
//!   and path lengths that both grow with its depth, and elements that grow
//!   with its square.
//! - One stream per request: a repeat that pulls its input in batches keeps
//!   its input live and buffers up to [`BATCH_ROWS`] parents, and pulled
//!   repeats compose, so chained ones would all stay live, each holding its
//!   batches with the paths of the repeats before it: live rows would grow
//!   with the number of repeats, and path elements with its square. So a
//!   request's live repeats pull their input in batches one at a time: a
//!   repeat claims the request's stream ([`Claim`]) when it is first pulled,
//!   which of chained repeats is the one nearest the consumer, where an early
//!   stop saves the most, and frees it when dropped. A repeat that finds the
//!   stream held runs level by level and drains its input over its first
//!   level, as eager execution does: the repeats before it are done and
//!   dropped before its first level runs, as eager execution's are. A
//!   first-per-element frontier keeps a seen set per level,
//!   dropped once the level is done: at most one key per element of each
//!   level, where eager execution holds a level's rows.
use std::collections::VecDeque;
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::Arc;

use super::*;
use crate::execution::interpreter::control::repeat::Frontier;

/// Parents of the largest body batch: 64 full expansion batches. Each body
/// batch is a new cursor whose expansions ramp up again from one parent, so
/// a batch this large keeps that ramp to a few percent of a drained level's
/// reads, while a level still buffers a bounded number of parents.
const BATCH_ROWS: usize = 64 * access::expand::EXPANSION_BATCH_ROWS;

/// How much each body batch of a level grows over the last. Each batch
/// pays a new cursor's ramp, so a drained level wants few batches, and a
/// consumer that stops early wants small ones: growing eightfold keeps a
/// drained level within a few percent of one cursor over it, and a consumer
/// that wants `n` rows from a level runs its body over at most about `8n`
/// parents.
const BATCH_GROWTH: usize = 8;

/// The most levels a chain holds: each level's batches then grow to at
/// least a full expansion batch, and the chain holds at most this many body
/// batches, whose rows' paths grow by at most this many elements across
/// them.
const DEPTH_FIRST_LEVELS: usize = BATCH_ROWS / access::expand::EXPANSION_BATCH_ROWS;

/// A request's stream, held by the one live repeat that pulls its input in
/// batches ([`ExecutionContext::streaming_repeat`]) until it is dropped.
struct Claim(Arc<AtomicBool>);

impl Claim {
    /// Claims the stream, or nothing when a live repeat holds it.
    fn new(held: &Arc<AtomicBool>) -> Option<Self> {
        held.compare_exchange(false, true, Ordering::Relaxed, Ordering::Relaxed)
            .ok()?;
        Some(Self(Arc::clone(held)))
    }
}

impl Drop for Claim {
    fn drop(&mut self) {
        self.0.store(false, Ordering::Relaxed);
    }
}

/// A pulled repeat: level by level until its first pull, then depth first
/// or still level by level. A level-by-level repeat is boxed, as its
/// frontier state is several times a depth-first one's.
pub(super) enum Repeat<'a> {
    Levels(Box<Levels<'a>>),
    DepthFirst(DepthFirst<'a>),
}

impl<'a> Repeat<'a> {
    pub(super) fn new(
        ctx: &ExecutionContext<'_>,
        plan: &'a exec::ExecRepeatPlan,
        input: Box<Cursor<'a>>,
    ) -> Self {
        let batches = if ctx.row_mode_cap_enabled() {
            Batches::Drained
        } else if exec::RepeatBodyShape::of(&plan.body).row_wise() {
            Batches::growing(BATCH_ROWS)
        } else {
            Batches::Whole
        };
        Self::Levels(Box::new(Levels::new(plan, input, batches)))
    }

    pub(super) async fn next(
        &mut self,
        ctx: &mut ExecutionContext<'_>,
    ) -> Result<Option<ExecutionValue>> {
        // Chained repeats are first pulled from the consumer back, so the
        // nearest one claims the stream.
        if let Self::Levels(levels) = self
            && let Some(chain) = levels.depth_first(ctx)
        {
            *self = Self::DepthFirst(chain);
        }
        match self {
            Self::Levels(levels) => levels.next(ctx).await,
            Self::DepthFirst(chain) => chain.next(ctx).await,
        }
    }
}

/// What a level's body gave.
enum Pulled {
    /// The next rows of the level's output, before the frontier rule.
    Rows(Vec<ExecutionRow>),
    /// Every buffered parent is in a batch the body has finished, and more
    /// may come.
    NeedParents,
    /// Every parent is in a batch the body has finished, and no more come.
    Exhausted,
}

/// How a level gives its parents to the body.
#[derive(Clone, Copy)]
enum Batches {
    /// A row-wise body: consecutive batches of `size` parents, growing by
    /// [`BATCH_GROWTH`] up to `ceiling`, each run once it is full or the
    /// level complete.
    Growing { size: usize, ceiling: usize },
    /// Any other body: one run over the whole level once it is complete,
    /// its rows leaving as the body gives them.
    Whole,
    /// With `HELIX_ROW_MODE_MAX_ROWS` set: one run over the whole level,
    /// drained before any row leaves, as eager execution runs it, so the cap
    /// sees every body operator's rows over the level even when the consumer
    /// stops early.
    Drained,
}

impl Batches {
    fn growing(ceiling: usize) -> Self {
        Self::Growing { size: 1, ceiling }
    }
}

/// The body run over one level's parents.
///
/// The body runs at least once, over an empty level too, as eager execution
/// runs it: a body raises some errors (an invalid runtime grep pattern)
/// before it reads a row.
struct Level<'a> {
    /// Parents not yet given to the body, in order.
    parents: VecDeque<ExecutionRow>,
    /// Whether every parent is buffered or given.
    complete: bool,
    /// The body over the last batch.
    cursor: Option<Box<Cursor<'a>>>,
    batches: Batches,
    /// Whether a batch has started.
    ran: bool,
}

impl<'a> Level<'a> {
    fn new(batches: Batches) -> Self {
        Self {
            parents: VecDeque::new(),
            complete: false,
            cursor: None,
            batches,
            ran: false,
        }
    }

    /// Whether the next batch has every parent it runs over.
    fn batch_full(&self) -> bool {
        match self.batches {
            Batches::Growing { size, .. } => self.parents.len() >= size,
            Batches::Whole | Batches::Drained => !self.ran && self.complete,
        }
    }

    async fn next(
        &mut self,
        ctx: &mut ExecutionContext<'_>,
        body: &'a exec::ExecutableSubplan,
    ) -> Result<Pulled> {
        loop {
            let Some(cursor) = self.cursor.as_mut() else {
                let ready = match self.batches {
                    // A full batch, or the rest of a complete level: none
                    // once every parent ran, unless none has.
                    Batches::Growing { size, .. } => {
                        self.parents.len() >= size
                            || (self.complete && (!self.parents.is_empty() || !self.ran))
                    }
                    Batches::Whole | Batches::Drained => self.complete && !self.ran,
                };
                if !ready {
                    return Ok(if self.complete {
                        Pulled::Exhausted
                    } else {
                        Pulled::NeedParents
                    });
                }
                let take = match &mut self.batches {
                    Batches::Growing { size, ceiling } => {
                        let take = self.parents.len().min(*size);
                        *size = size.saturating_mul(BATCH_GROWTH).min(*ceiling);
                        take
                    }
                    Batches::Whole | Batches::Drained => self.parents.len(),
                };
                self.ran = true;
                let batch = self.parents.drain(..take).collect::<Vec<_>>();
                let cursor = Cursor::scoped_subplan(ctx, body, ExecutionValue::Stream(batch))?;
                cursor.shape.require_rows("repeat")?;
                self.cursor = Some(Box::new(cursor));
                continue;
            };
            let Some(item) = cursor.next(ctx).await? else {
                self.cursor = None;
                continue;
            };
            let mut rows = ctx.stream_rows(item, "repeat")?;
            if matches!(self.batches, Batches::Drained) {
                while let Some(item) = cursor.next(ctx).await? {
                    rows.extend(ctx.stream_rows(item, "repeat")?);
                }
            }
            return Ok(Pulled::Rows(rows));
        }
    }
}

/// Levels chained depth first: `levels[i]` runs the body over level `i`.
pub(super) struct DepthFirst<'a> {
    plan: &'a exec::ExecRepeatPlan,
    input: Box<Cursor<'a>>,
    /// The levels some row has reached: a level starts when the one before
    /// it first gives a row, so `max_depth` allocates nothing up front.
    levels: Vec<Level<'a>>,
    /// Which rows of each level's output the next level keeps: levels
    /// interleave, so each keeps its own, until it is done.
    kept: Vec<Frontier>,
    /// The largest batch of any level.
    ceiling: usize,
    /// The index of the level whose output is the result.
    last: usize,
    /// The level being pulled.
    at: usize,
    /// Rows of the last level not yet returned.
    pending: std::vec::IntoIter<ExecutionRow>,
    /// The request's stream, freed when the chain is dropped.
    _claim: Claim,
}

impl DepthFirst<'_> {
    async fn next(&mut self, ctx: &mut ExecutionContext<'_>) -> Result<Option<ExecutionValue>> {
        let last = self.last;
        loop {
            ctx.check_execution_deadline()?;
            if let Some(row) = self.pending.next() {
                return Ok(Some(ExecutionValue::Stream(vec![row])));
            }
            let at = self.at;
            match self.levels[at].next(ctx, &self.plan.body).await? {
                Pulled::Rows(mut rows) => {
                    let kept = &mut self.kept[at];
                    rows.retain(|row| kept.keep(row));
                    if at == last {
                        self.pending = rows.into_iter();
                    } else if !rows.is_empty() {
                        if self.levels.len() == at + 1 {
                            self.levels.push(Level::new(Batches::growing(self.ceiling)));
                            self.kept.push(Frontier::new(self.plan));
                        }
                        let next = &mut self.levels[at + 1];
                        next.parents.extend(rows);
                        if next.batch_full() {
                            self.at = at + 1;
                        }
                    }
                }
                Pulled::NeedParents if at == 0 => match self.input.next(ctx).await? {
                    Some(item) => self.levels[0]
                        .parents
                        .extend(ctx.stream_rows(item, "repeat")?),
                    None => self.levels[0].complete = true,
                },
                Pulled::NeedParents => self.at = at - 1,
                Pulled::Exhausted => {
                    // The level gives no more rows, so its seen set can go.
                    self.kept[at] = Frontier::Walks;
                    // No row reached the next level, so none reaches the
                    // result either.
                    let Some(next) = self.levels.get_mut(at + 1) else {
                        return Ok(None);
                    };
                    next.complete = true;
                    self.at = at + 1;
                }
            }
        }
    }
}

enum Phase<'a> {
    Initialize,
    Before,
    Body,
    /// Pulling a level's body output; `last` when no later level can run.
    Level {
        level: Box<Level<'a>>,
        last: bool,
    },
    Stop,
    Done,
}

/// Level by level, as eager execution runs a repeat.
pub(super) struct Levels<'a> {
    plan: &'a exec::ExecRepeatPlan,
    /// The input, until the first level has every parent.
    input: Option<Box<Cursor<'a>>>,
    /// The request's stream, held from the first pull when the first level
    /// pulls its parents from the input in batches, until the repeat is
    /// dropped.
    stream: Option<Claim>,
    /// How each level gives its parents to the body; growing batches when
    /// the body maps rows one at a time.
    batches: Batches,
    /// The level the next body run reads.
    frontier: Vec<ExecutionRow>,
    /// The body output kept for the next level.
    next: Vec<ExecutionRow>,
    /// Which body rows the next level keeps, over every level.
    kept: Frontier,
    pending: std::vec::IntoIter<ExecutionRow>,
    phase: Phase<'a>,
    depth: usize,
    maximum: usize,
    /// The level the body reads, for `until` and emit predicates; empty when
    /// the plan has neither.
    frame_context: ExecutionValue,
}

impl<'a> Levels<'a> {
    fn new(plan: &'a exec::ExecRepeatPlan, input: Box<Cursor<'a>>, batches: Batches) -> Self {
        Self {
            plan,
            input: Some(input),
            stream: None,
            batches,
            frontier: Vec::new(),
            next: Vec::new(),
            kept: Frontier::new(plan),
            pending: Vec::new().into_iter(),
            phase: Phase::Initialize,
            depth: 0,
            maximum: plan.stop.max_iterations(plan.max_depth).get(),
            frame_context: ExecutionValue::Stream(Vec::new()),
        }
    }

    /// At the first pull, the repeat's levels chained depth first, when the
    /// plan's result is its last level of at most [`DEPTH_FIRST_LEVELS`],
    /// its body is row-wise and it claims the request's stream.
    fn depth_first(&mut self, ctx: &ExecutionContext<'_>) -> Option<DepthFirst<'a>> {
        let (
            Phase::Initialize,
            ir::RepeatEmitPlan::None,
            ir::RepeatStopPlan::Times { .. } | ir::RepeatStopPlan::MaxDepthOnly,
            Batches::Growing { .. },
        ) = (&self.phase, &self.plan.emit, &self.plan.stop, self.batches)
        else {
            return None;
        };
        if self.maximum > DEPTH_FIRST_LEVELS {
            return None;
        }
        let claim = Claim::new(&ctx.streaming_repeat)?;
        let ceiling = BATCH_ROWS / self.maximum;
        assert!(ceiling >= access::expand::EXPANSION_BATCH_ROWS);
        Some(DepthFirst {
            plan: self.plan,
            input: self.input.take().expect("repeat opens once"),
            levels: vec![Level::new(Batches::growing(ceiling))],
            kept: vec![Frontier::new(self.plan)],
            ceiling,
            last: self.maximum - 1,
            at: 0,
            pending: Vec::new().into_iter(),
            _claim: claim,
        })
    }

    /// Whether `until` or an emit predicate reads the levels.
    fn has_predicates(&self) -> bool {
        let until = match &self.plan.stop {
            ir::RepeatStopPlan::Until { .. } | ir::RepeatStopPlan::TimesOrUntil { .. } => true,
            ir::RepeatStopPlan::MaxDepthOnly | ir::RepeatStopPlan::Times { .. } => false,
        };
        until || matches!(self.plan.emit, ir::RepeatEmitPlan::AfterIf { .. })
    }

    async fn next(&mut self, ctx: &mut ExecutionContext<'_>) -> Result<Option<ExecutionValue>> {
        loop {
            ctx.check_execution_deadline()?;
            if let Some(row) = self.pending.next() {
                return Ok(Some(ExecutionValue::Stream(vec![row])));
            }
            match &mut self.phase {
                Phase::Initialize => match &self.plan.emit {
                    ir::RepeatEmitPlan::Before | ir::RepeatEmitPlan::All => {
                        let item = self
                            .input
                            .as_mut()
                            .expect("repeat opens once")
                            .next(ctx)
                            .await?;
                        let Some(item) = item else {
                            self.input = None;
                            self.phase = Phase::Body;
                            continue;
                        };
                        let rows = ctx.stream_rows(item, "repeat")?;
                        self.frontier.extend(rows.iter().cloned());
                        return Ok(Some(ExecutionValue::Stream(rows)));
                    }
                    ir::RepeatEmitPlan::None
                    | ir::RepeatEmitPlan::After
                    | ir::RepeatEmitPlan::AfterIf { .. } => {
                        // The first level pulls its parents itself when it
                        // reads them in batches, nothing reads the input as
                        // a whole and it claims the request's stream.
                        if matches!(self.batches, Batches::Growing { .. }) && !self.has_predicates()
                        {
                            self.stream = Claim::new(&ctx.streaming_repeat);
                        }
                        if self.stream.is_none() {
                            // Pulled item by item rather than through a
                            // drain, whose frame each repeat of a chain of
                            // draining repeats would add to the stack.
                            let mut input = self.input.take().expect("repeat opens once");
                            while let Some(item) = input.next(ctx).await? {
                                self.frontier.extend(ctx.stream_rows(item, "repeat")?);
                            }
                        }
                        self.phase = Phase::Before;
                    }
                },
                Phase::Before => {
                    if matches!(
                        self.plan.emit,
                        ir::RepeatEmitPlan::Before | ir::RepeatEmitPlan::All
                    ) {
                        self.pending = self.frontier.clone().into_iter();
                    }
                    self.phase = Phase::Body;
                }
                Phase::Body => {
                    let frontier = std::mem::take(&mut self.frontier);
                    if self.has_predicates() {
                        self.frame_context = ExecutionValue::Stream(frontier.clone());
                    }
                    let mut level = Level::new(self.batches);
                    level.complete = self.input.is_none();
                    level.parents = frontier.into();
                    self.phase = Phase::Level {
                        level: Box::new(level),
                        last: self.depth + 1 >= self.maximum,
                    };
                }
                Phase::Level { level, last } => {
                    let last = *last;
                    match level.next(ctx, &self.plan.body).await? {
                        Pulled::Rows(mut rows) => {
                            rows.retain(|row| self.kept.keep(row));
                            // No level follows the last, but eager execution
                            // still checks `until` over it, which raises the
                            // predicate's errors: check each batch of it.
                            if last {
                                let scope = scope::Scope::new(ctx, &mut self.frame_context);
                                Box::pin(scope.context.repeat_should_stop(&rows, &self.plan.stop))
                                    .await?;
                            }
                            let mut emitted = Vec::new();
                            for row in rows {
                                let emit = match &self.plan.emit {
                                    ir::RepeatEmitPlan::After | ir::RepeatEmitPlan::All => true,
                                    ir::RepeatEmitPlan::AfterIf { predicate } => {
                                        let scope = scope::Scope::new(ctx, &mut self.frame_context);
                                        Box::pin(scope.context.eval_predicate_plan(&row, predicate))
                                            .await?
                                    }
                                    ir::RepeatEmitPlan::None => last,
                                    ir::RepeatEmitPlan::Before => false,
                                };
                                match (emit, last) {
                                    (true, true) => emitted.push(row),
                                    (true, false) => {
                                        emitted.push(row.clone());
                                        self.next.push(row);
                                    }
                                    (false, true) => {}
                                    (false, false) => self.next.push(row),
                                }
                            }
                            self.pending = emitted.into_iter();
                        }
                        Pulled::NeedParents => {
                            match self
                                .input
                                .as_mut()
                                .expect("only the first level pulls its parents")
                                .next(ctx)
                                .await?
                            {
                                Some(item) => {
                                    level.parents.extend(ctx.stream_rows(item, "repeat")?)
                                }
                                None => {
                                    self.input = None;
                                    level.complete = true;
                                }
                            }
                        }
                        Pulled::Exhausted => {
                            self.frontier = std::mem::take(&mut self.next);
                            self.kept.next_level();
                            self.depth += 1;
                            self.phase = if last { Phase::Done } else { Phase::Stop };
                        }
                    }
                }
                Phase::Stop => {
                    let stop = {
                        let scope = scope::Scope::new(ctx, &mut self.frame_context);
                        Box::pin(
                            scope
                                .context
                                .repeat_should_stop(&self.frontier, &self.plan.stop),
                        )
                        .await?
                    };
                    if stop || self.frontier.is_empty() {
                        if matches!(self.plan.emit, ir::RepeatEmitPlan::None) {
                            self.pending = std::mem::take(&mut self.frontier).into_iter();
                        }
                        self.phase = Phase::Done;
                    } else {
                        self.phase = Phase::Before;
                    }
                }
                Phase::Done => return Ok(None),
            }
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    /// One live repeat at a time holds a request's stream, and a dropped
    /// one frees it for the next.
    #[test]
    fn one_repeat_holds_the_request_stream() {
        let held = Arc::new(AtomicBool::new(false));
        let first = Claim::new(&held).unwrap();
        assert!(held.load(Ordering::Relaxed));
        assert!(Claim::new(&held).is_none());
        // A failed claim leaves the stream held.
        assert!(held.load(Ordering::Relaxed));
        drop(first);
        assert!(!held.load(Ordering::Relaxed));
        let second = Claim::new(&held).unwrap();
        assert!(Claim::new(&held).is_none());
        drop(second);
        assert!(!held.load(Ordering::Relaxed));
    }
}
