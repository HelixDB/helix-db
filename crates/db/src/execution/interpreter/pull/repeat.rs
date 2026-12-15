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
//!   batches too instead of being read whole first.
//! - Depth first: with `emit` none, no `until` and a row-wise body, the
//!   result is the last level, `min(times, max_depth)`, and a level's rows
//!   are the frontier rule over the concatenation of the body's output over
//!   the previous level's rows. So the levels are chained instead: each pulls
//!   its parents in batches from the level before it, the first from the
//!   input, and a consumer that wants `n` rows reads about `8n` parents per
//!   level instead of every level whole. The rows and their order are those
//!   of the level by level run. A chain's levels share [`BATCH_ROWS`]
//!   between them, `BATCH_ROWS / levels` parents each, at least
//!   [`access::expand::EXPANSION_BATCH_ROWS`]. Every level of a live chain
//!   keeps its body cursor, which holds its batch, and pulled repeats
//!   compose: a chain fed by another chain keeps that chain's levels live
//!   too, and its rows carry that chain's paths. So the live chains of a
//!   request hold at most [`DEPTH_FIRST_LEVELS`] levels together, each
//!   claiming its levels when it is built and freeing them when it is
//!   dropped ([`Claim`]): a repeat that finds too few left, a deeper one
//!   among them, runs level by level, holding one level at a time as eager
//!   execution does, and draining its input over its first level. Without
//!   that bound, live levels and the paths their rows carry would both grow
//!   with the total depth, and the elements held with its square. A
//!   first-per-element frontier keeps a seen set per level, dropped once the
//!   level is done: at most one key per element of each level, where eager
//!   execution holds a level's rows.
use std::collections::VecDeque;
use std::sync::atomic::{AtomicUsize, Ordering};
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

/// The most levels a request's live depth-first chains hold together: each
/// level's batches then grow to at least a full expansion batch, and the
/// chains hold at most this many body batches, whose rows' paths grow by at
/// most this many elements across them.
const DEPTH_FIRST_LEVELS: usize = BATCH_ROWS / access::expand::EXPANSION_BATCH_ROWS;

/// The levels of a live depth-first chain, counted in its request's
/// [`ExecutionContext::depth_first_levels`] until the chain is dropped.
struct Claim {
    levels: usize,
    live: Arc<AtomicUsize>,
}

impl Claim {
    /// Claims `levels` levels, or none when the request's live chains would
    /// then hold more than [`DEPTH_FIRST_LEVELS`].
    fn new(live: &Arc<AtomicUsize>, levels: usize) -> Option<Self> {
        live.fetch_update(Ordering::Relaxed, Ordering::Relaxed, |held| {
            held.checked_add(levels)
                .filter(|&total| total <= DEPTH_FIRST_LEVELS)
        })
        .ok()?;
        Some(Self {
            levels,
            live: Arc::clone(live),
        })
    }
}

impl Drop for Claim {
    fn drop(&mut self) {
        self.live.fetch_sub(self.levels, Ordering::Relaxed);
    }
}

/// A pulled repeat: depth first or level by level. A level-by-level repeat
/// is boxed, as its frontier state is several times a depth-first one's.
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
        let maximum = plan.stop.max_iterations(plan.max_depth).get();
        let claim = match (&plan.emit, &plan.stop, batches) {
            (
                ir::RepeatEmitPlan::None,
                ir::RepeatStopPlan::Times { .. } | ir::RepeatStopPlan::MaxDepthOnly,
                Batches::Growing { .. },
            ) => Claim::new(&ctx.depth_first_levels, maximum),
            _ => None,
        };
        let Some(claim) = claim else {
            return Self::Levels(Box::new(Levels::new(plan, input, batches, maximum)));
        };
        let ceiling = BATCH_ROWS / maximum;
        assert!(ceiling >= access::expand::EXPANSION_BATCH_ROWS);
        Self::DepthFirst(DepthFirst {
            plan,
            input,
            levels: vec![Level::new(Batches::growing(ceiling))],
            kept: vec![Frontier::new(plan)],
            ceiling,
            last: maximum - 1,
            at: 0,
            pending: Vec::new().into_iter(),
            _claim: claim,
        })
    }

    pub(super) async fn next(
        &mut self,
        ctx: &mut ExecutionContext<'_>,
    ) -> Result<Option<ExecutionValue>> {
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

/// Levels chained depth first: `levels[i]` runs the body over level `i`,
/// for the levels its [`Claim`] holds.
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
    /// This chain's levels, freed when it is dropped.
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
    fn new(
        plan: &'a exec::ExecRepeatPlan,
        input: Box<Cursor<'a>>,
        batches: Batches,
        maximum: usize,
    ) -> Self {
        Self {
            plan,
            input: Some(input),
            batches,
            frontier: Vec::new(),
            next: Vec::new(),
            kept: Frontier::new(plan),
            pending: Vec::new().into_iter(),
            phase: Phase::Initialize,
            depth: 0,
            maximum,
            frame_context: ExecutionValue::Stream(Vec::new()),
        }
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
                        // reads them in batches and nothing reads the input
                        // as a whole.
                        if !matches!(self.batches, Batches::Growing { .. }) || self.has_predicates()
                        {
                            let value = self
                                .input
                                .take()
                                .expect("repeat opens once")
                                .drain(ctx)
                                .await?;
                            self.frontier = ctx.stream_rows(value, "repeat")?;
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
                                scope
                                    .context
                                    .repeat_should_stop(&rows, &self.plan.stop)
                                    .await?;
                            }
                            let mut emitted = Vec::new();
                            for row in rows {
                                let emit = match &self.plan.emit {
                                    ir::RepeatEmitPlan::After | ir::RepeatEmitPlan::All => true,
                                    ir::RepeatEmitPlan::AfterIf { predicate } => {
                                        let scope = scope::Scope::new(ctx, &mut self.frame_context);
                                        scope.context.eval_predicate_plan(&row, predicate).await?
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
                        scope
                            .context
                            .repeat_should_stop(&self.frontier, &self.plan.stop)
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

    /// A request's live chains hold at most [`DEPTH_FIRST_LEVELS`] levels
    /// together, and a dropped chain frees its levels for the next.
    #[test]
    fn claims_share_the_request_levels() {
        let live = Arc::new(AtomicUsize::new(0));
        assert!(Claim::new(&live, DEPTH_FIRST_LEVELS + 1).is_none());
        assert!(Claim::new(&live, usize::MAX).is_none());
        assert_eq!(live.load(Ordering::Relaxed), 0);
        let first = Claim::new(&live, DEPTH_FIRST_LEVELS - 1).unwrap();
        let second = Claim::new(&live, 1).unwrap();
        assert_eq!(live.load(Ordering::Relaxed), DEPTH_FIRST_LEVELS);
        assert!(Claim::new(&live, 1).is_none());
        // A sum past `usize::MAX` claims nothing.
        assert!(Claim::new(&live, usize::MAX).is_none());
        assert_eq!(live.load(Ordering::Relaxed), DEPTH_FIRST_LEVELS);
        drop(first);
        assert_eq!(live.load(Ordering::Relaxed), 1);
        let third = Claim::new(&live, DEPTH_FIRST_LEVELS - 1).unwrap();
        drop(second);
        drop(third);
        assert_eq!(live.load(Ordering::Relaxed), 0);
        let whole = Claim::new(&live, DEPTH_FIRST_LEVELS).unwrap();
        drop(whole);
        assert_eq!(live.load(Ordering::Relaxed), 0);
    }
}
