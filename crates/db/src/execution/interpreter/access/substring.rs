//! Substring filters: the rows of a scope that a residual accepts, read
//! through substring-index candidates when that is cheaper than verifying the
//! whole scope.
//!
//! Contract:
//!
//! - The rows are exactly those `ScanThenFilter { scope, residual }` returns,
//!   in ascending ID order: every row is decided by the scan path's
//!   evaluator on its record at the request snapshot. The index only decides
//!   which scope rows are not worth reading.
//! - Candidates of one leaf are every entity some published split document
//!   matches, plus every entity with unpublished work in the generation's
//!   queue (read strongly, unbounded). A document is never checked against
//!   live entity state: a stale document only adds a candidate the residual
//!   rejects. Candidates are intersected with the scope, which holds only
//!   live elements of its label, so deleted and relabelled entities drop out
//!   there.
//! - The index is read only when the [`SubstringCandidateSource`] serves an
//!   Active generation of every leaf it needs with exactly the leaf's
//!   definition. Otherwise, inside a write transaction (whose staged writes
//!   no queue read covers), or when a leaf plans to no grams, the scope is
//!   verified instead: the same rows, read the long way.
//! - Errors are the scan's too. The planner admits only residuals that can
//!   fail only through inputs every row reads alike, a parameter or a
//!   `matches` pattern (`ir::SubstringFilterPlan::derive`). Those are checked
//!   first, through the request's matcher cache. When one fails, the scope
//!   is verified as the scan verifies it, so the same rows reach the failing
//!   input and raise the same error, and a pattern the verifier rejects is
//!   never planned into grams. When none fails, no row can fail.
//! - A request resolves each index's generation and pending entities once,
//!   however many leaves read it, and the leaves of one conjunction or
//!   disjunction that read one index become one gram plan: one term pass and
//!   one postings pass per split. A conjunction's merged plan asks one
//!   document to hold every operand's grams, which the entity's current
//!   document does whenever its record satisfies every operand, or the
//!   entity is pending: an AND of leaf candidates would only admit more.
//! - The cost rule compares verifying every scope row, at [`ROW_COST`], with
//!   reading the index: [`LOOKUP_COST`] per gram per split and [`OPEN_COST`]
//!   per split, spread over as many splits at once as are read together (at
//!   most [`SPLIT_FANOUT`], the CPUs, and the leaf's splits), and verifying
//!   the pending entities of the scope. The constants are warm costs measured
//!   on EC2 (Graviton, S3 with the hybrid cache; 2- and 64-vCPU profiles
//!   agree): a split the cache holds, a record in the block cache. After the
//!   term pass, a plan whose estimated candidates cover [`DENSE_SCOPE`] of the
//!   scope is not worth its postings either, and the rest of the scope is
//!   verified instead.
//! - Demand-driven prefix: when the index wins, the first `index cost /
//!   ROW_COST` scope rows are verified before the index is read, and only
//!   the candidates past them afterwards. A consumer that stops within the
//!   prefix (a small limit over a common pattern) never reads the index; one
//!   that does not pays at most one index read of extra verification.
//! - Failures are errors, never fewer rows: a split whose schema is not the
//!   scheme's, a split document without an entity, or any read error.

mod collect;
mod lifecycle;
#[cfg(test)]
pub(in crate::execution::interpreter) mod memory;
#[cfg(test)]
mod tests;

use std::collections::{BTreeSet, VecDeque};
use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::Arc;
use std::time::{Duration, Instant};

use futures::{FutureExt, StreamExt, TryStreamExt};
use helix_planner::{catalog, exec, ir};
use roaring::RoaringTreemap;

use super::super::{stream, ExecutionContext, ExecutionRow};
use crate::encoding::v2::values::property::property_value::PropertyValue as DbPropertyValue;
use crate::error::{HelixDbError, Result};
use crate::query_resources::bitmap;
use crate::search::substring::split::SubstringSplitFields;
use collect::{GramTree, LeafGrams};

/// Verifying one scope row: reading its record and evaluating the residual.
/// Measured 6.9 us per row scanning a 200K-row scope of 2-31 KB records,
/// and 7.4 us per row verifying scattered candidates.
pub(in crate::execution::interpreter) const ROW_COST: Duration = Duration::from_micros(7);
/// Looking up one gram in one split and reading its postings: measured
/// about 125 us per gram for the warm and the term pass, and 25-125 us for
/// the postings of a rare to a 9% gram.
pub(in crate::execution::interpreter) const LOOKUP_COST: Duration = Duration::from_micros(150);
/// One split's share of resolving the generation (root, pages, pending
/// entities) and opening the split from the split cache's memory tier:
/// measured about 0.5 ms for a two-split index. A split opened from the
/// object store costs far more (25 ms and up); the rule prices the warm
/// steady state, and the cache keeps a split it serves.
pub(in crate::execution::interpreter) const OPEN_COST: Duration = Duration::from_micros(250);
/// Splits one leaf reads at once.
pub(in crate::execution::interpreter) const SPLIT_FANOUT: usize = 8;
/// Share of the scope, as a numerator over 10, that estimated candidates
/// may reach before the postings are not worth reading.
pub(in crate::execution::interpreter) const DENSE_SCOPE: u64 = 9;
/// Most rows one verification batch reads.
const VERIFY_BATCH_ROWS: usize = helix_planner::cost::RECORD_BATCH_ROWS as usize;
/// Factor by which each verification batch grows while demand is unknown.
const VERIFY_BATCH_GROWTH: usize = 8;

/// The request a [`SubstringCandidateSource`] reads for: its snapshot or
/// write transaction, tenant scope and Active catalog.
#[derive(Clone, Copy)]
pub(crate) struct SubstringRequest<'a, 'db> {
    pub(in crate::execution::interpreter) context: &'a ExecutionContext<'db>,
}

/// Where substring candidates come from: the published splits and the
/// queued entities of an Active substring generation.
///
/// [`lifecycle::LifecycleSubstringSource`] implements it over the text
/// physical lifecycle (manifest roots and pages, split blobs through the
/// split cache, the generation's family-`0x03` queue); tests may install an
/// in-memory one.
#[async_trait::async_trait]
pub(crate) trait SubstringCandidateSource: Send + Sync {
    /// The generation of the substring index `key` that is Active at the
    /// request's snapshot, if its Active definition is exactly `index` (index
    /// id, element kind, label, source and gram scheme). `None` makes the
    /// filter verify its scope; it is never an empty candidate set.
    async fn generation(
        &self,
        request: SubstringRequest<'_, '_>,
        key: &catalog::SubstringIndexKey,
        index: &catalog::SubstringIndexMeta,
    ) -> Result<Option<Arc<dyn SubstringGeneration>>>;
}

/// One Active substring generation as one request sees it.
///
/// Every read is at the request's snapshot, the one its scope and records
/// are read at: a manifest root read later could already lack a document
/// compaction dropped for a write the request does not see, and a queue read
/// later could miss an operation published since. Both would lose rows.
#[async_trait::async_trait]
pub(crate) trait SubstringGeneration: Send + Sync {
    /// Published splits, from the generation's manifest root, without
    /// reading any split.
    fn split_count(&self) -> usize;

    /// Entities with unpublished work in the generation's queue at the
    /// request snapshot: unbounded and strong. A queued entity may have no
    /// published document matching its current text.
    async fn pending(&self, request: SubstringRequest<'_, '_>) -> Result<Arc<RoaringTreemap>>;

    /// Every published split, opened.
    async fn open_splits(
        &self,
        request: SubstringRequest<'_, '_>,
    ) -> Result<Vec<Arc<dyn SubstringSplit>>>;
}

/// One opened substring split (stored format S8).
#[async_trait::async_trait]
pub(crate) trait SubstringSplit: Send + Sync {
    /// The split's searcher. Its schema is checked against the generation's
    /// gram scheme before any read.
    fn searcher(&self) -> tantivy::Searcher;

    /// Make the term dictionary entries of `grams`, their postings and the
    /// `entity_id` fast field readable without blocking on storage.
    async fn warm(&self, grams: &BTreeSet<helix_grep::gram::Gram>) -> Result<()>;

    /// Record that the split served a term pass, so a split cache can keep
    /// a split searched again where it reopens cheaply.
    async fn served(&self);
}

/// Server-Timing totals of a request's substring filters (`sub_*`).
#[derive(Debug, Default)]
pub(in crate::execution::interpreter) struct SubstringTimingCells {
    open: AtomicU64,
    terms: AtomicU64,
    postings: AtomicU64,
    verify: AtomicU64,
    index: AtomicU64,
    scan: AtomicU64,
    prefix: AtomicU64,
    candidates: AtomicU64,
    pending: AtomicU64,
}

impl SubstringTimingCells {
    fn add_time(cell: &AtomicU64, started: Instant) {
        let nanos = u64::try_from(started.elapsed().as_nanos()).unwrap_or(u64::MAX);
        cell.fetch_add(nanos, Ordering::Relaxed);
    }

    /// The totals, or `None` when no substring filter ran.
    pub(in crate::execution::interpreter) fn snapshot(
        &self,
    ) -> Option<crate::query_resources::SubstringTimings> {
        let load = |cell: &AtomicU64| cell.load(Ordering::Relaxed);
        let time = |cell: &AtomicU64| Duration::from_nanos(load(cell));
        let timings = crate::query_resources::SubstringTimings {
            open: time(&self.open),
            terms: time(&self.terms),
            postings: time(&self.postings),
            verify: time(&self.verify),
            index: load(&self.index),
            scan: load(&self.scan),
            prefix: load(&self.prefix),
            candidates: load(&self.candidates),
            pending: load(&self.pending),
        };
        (timings.index + timings.scan > 0).then_some(timings)
    }
}

/// How a filter reads its scope.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(in crate::execution::interpreter) enum SubstringChoice {
    /// Verify every scope row.
    Scan,
    /// Verify the first `prefix` scope rows, then the candidates past them.
    Index { prefix: u64 },
}

/// The substring leaves of a filter, resolved for one request.
enum Resolved {
    /// Every scope row is a candidate.
    All,
    Leaf(Box<ResolvedLeaf>),
    And(Vec<Resolved>),
    Or(Vec<Resolved>),
}

struct ResolvedLeaf {
    /// The request's [`Binding`] of the leaf's index.
    binding: usize,
    generation: Arc<dyn SubstringGeneration>,
    scheme: helix_grep::gram::Scheme,
    grams: LeafGrams,
    pending: Arc<RoaringTreemap>,
}

/// One index as one request resolved it: its Active generation and pending
/// entities, or `None` when no generation serves the leaf's definition.
struct Binding {
    key: catalog::SubstringIndexKey,
    index: catalog::SubstringIndexMeta,
    generation: Option<(Arc<dyn SubstringGeneration>, Arc<RoaringTreemap>)>,
}

impl Resolved {
    fn and(operands: Vec<Self>) -> Self {
        let mut operands = merge(operands, LeafGrams::and)
            .into_iter()
            .filter(|operand| !matches!(operand, Self::All))
            .collect::<Vec<_>>();
        match operands.len() {
            0 => Self::All,
            1 => operands.pop().expect("one operand"),
            _ => Self::And(operands),
        }
    }

    fn or(operands: Vec<Self>) -> Self {
        let mut operands = merge(operands, LeafGrams::or);
        if operands.iter().any(|operand| matches!(operand, Self::All)) {
            return Self::All;
        }
        match operands.len() {
            1 => operands.pop().expect("one operand"),
            _ => Self::Or(operands),
        }
    }

    fn leaves(&self) -> Vec<&ResolvedLeaf> {
        match self {
            Self::All => Vec::new(),
            Self::Leaf(leaf) => vec![leaf],
            Self::And(operands) | Self::Or(operands) => {
                operands.iter().flat_map(Self::leaves).collect()
            }
        }
    }

    /// Reading the index, before verifying its candidates: the term and
    /// postings reads and split opens of every leaf, and verifying the
    /// pending entities in the scope.
    fn index_cost(&self, scope: &RoaringTreemap) -> Duration {
        self.leaves()
            .into_iter()
            .map(|leaf| {
                leaf_cost(
                    leaf.generation.split_count(),
                    leaf.grams.lookups(),
                    leaf.pending.intersection_len(scope),
                    available_cpus(),
                )
            })
            .fold(Duration::ZERO, Duration::saturating_add)
    }
}

/// `operands` with the leaves of each index merged into one leaf whose plan
/// `combine` joins from theirs (or [`Resolved::All`] when that plan narrows
/// nothing); other operands are kept as they are.
fn merge(
    operands: impl IntoIterator<Item = Resolved>,
    combine: fn(Vec<LeafGrams>) -> LeafGrams,
) -> Vec<Resolved> {
    let mut groups = Vec::<Vec<ResolvedLeaf>>::new();
    let mut rest = Vec::new();
    for operand in operands {
        match operand {
            Resolved::Leaf(leaf) => {
                match groups
                    .iter_mut()
                    .find(|group| group[0].binding == leaf.binding)
                {
                    Some(group) => group.push(*leaf),
                    None => groups.push(vec![*leaf]),
                }
            }
            operand @ (Resolved::All | Resolved::And(_) | Resolved::Or(_)) => rest.push(operand),
        }
    }
    groups
        .into_iter()
        .map(|group| {
            let mut leaves = group.into_iter();
            let first = leaves.next().expect("a group holds a leaf");
            let grams = combine(
                std::iter::once(first.grams)
                    .chain(leaves.map(|leaf| leaf.grams))
                    .collect(),
            );
            match grams {
                LeafGrams::Everything => Resolved::All,
                grams @ (LeafGrams::Nothing | LeafGrams::Tree(_)) => {
                    Resolved::Leaf(Box::new(ResolvedLeaf { grams, ..first }))
                }
            }
        })
        .chain(rest)
        .collect()
}

fn available_cpus() -> usize {
    std::thread::available_parallelism().map_or(1, std::num::NonZeroUsize::get)
}

/// Reading one leaf of `splits` splits and `lookups` grams on `cpus` CPUs,
/// then verifying its `pending` scope entities. Splits are read
/// [`SPLIT_FANOUT`] at once, so no more of them run in parallel than that,
/// the CPUs, or the leaf has.
pub(in crate::execution::interpreter) fn leaf_cost(
    splits: usize,
    lookups: usize,
    pending: u64,
    cpus: usize,
) -> Duration {
    let parallel = u32::try_from(SPLIT_FANOUT.min(cpus).min(splits).max(1)).unwrap_or(1);
    let splits = u32::try_from(splits).unwrap_or(u32::MAX);
    let lookups = u32::try_from(lookups).unwrap_or(u32::MAX);
    LOOKUP_COST
        .saturating_mul(lookups)
        .saturating_add(OPEN_COST)
        .saturating_mul(splits)
        .checked_div(parallel)
        .unwrap_or(Duration::MAX)
        .saturating_add(ROW_COST.saturating_mul(u32::try_from(pending).unwrap_or(u32::MAX)))
}

/// The choice for `scope_rows` rows given the index cost: the index wins only
/// when verifying the scope costs more, and then verifies a prefix as long as
/// the index read first.
pub(in crate::execution::interpreter) fn choose(
    scope_rows: u64,
    index_cost: Duration,
) -> SubstringChoice {
    let scan_cost = ROW_COST.saturating_mul(u32::try_from(scope_rows).unwrap_or(u32::MAX));
    if scan_cost <= index_cost {
        return SubstringChoice::Scan;
    }
    let prefix = index_cost.as_nanos().div_ceil(ROW_COST.as_nanos());
    SubstringChoice::Index {
        prefix: u64::try_from(prefix).unwrap_or(u64::MAX),
    }
}

/// Rows of one substring filter, produced on demand.
pub(in crate::execution::interpreter) struct SubstringRows {
    keyspace: exec::ElementKeyspace,
    residual: ir::PredicatePlan,
    timings: Arc<SubstringTimingCells>,
    phase: Phase,
    /// Verified rows not yet returned, in order.
    ready: VecDeque<ExecutionRow>,
    /// IDs the next unbounded verification batch reads.
    batch: usize,
    /// The index was chosen and not read yet.
    index_unread: bool,
    /// The request's memory reservation for the scope, held as long as the
    /// scope is.
    _scope_memory: Option<crate::query_resources::Reservation>,
}

enum Phase {
    /// Verify scope IDs in order. With `index`, at most `remaining` more
    /// before the index is read for the IDs past `last`.
    Scope {
        ids: ScopeIds,
        index: Option<Box<Deferred>>,
        remaining: u64,
        last: Option<u64>,
    },
    /// Verify these candidates.
    /// Verify these candidates; their iterator keeps them charged to the
    /// request's memory budget.
    Candidates(Box<bitmap::IntoIter>),
    Done,
}

/// Scope IDs a phase verifies: the whole scope, or the prefix of an index
/// read, copied out so the scope itself stays with the deferred read.
enum ScopeIds {
    All(Box<roaring::treemap::IntoIter>),
    Prefix(std::vec::IntoIter<u64>),
}

impl Iterator for ScopeIds {
    type Item = u64;

    fn next(&mut self) -> Option<u64> {
        match self {
            Self::All(ids) => ids.next(),
            Self::Prefix(ids) => ids.next(),
        }
    }
}

/// The index read a prefix defers.
struct Deferred {
    resolved: Resolved,
    scope: RoaringTreemap,
}

impl SubstringRows {
    /// Resolve `query`'s leaves and the scope, and choose how to read it.
    pub(in crate::execution::interpreter) async fn open(
        ctx: &ExecutionContext<'_>,
        keyspace: exec::ElementKeyspace,
        scope: crate::query_resources::bitmap::Bitmap,
        query: &ir::SubstringQueryPlan,
        residual: &ir::PredicatePlan,
    ) -> Result<SubstringRows> {
        let (scope, scope_memory) = scope.into_parts();
        let timings = Arc::clone(&ctx.substring_timings);
        let resolved = match ctx.active_write_tx() {
            // Staged writes are in no queue a request reads.
            Some(_) => Resolved::All,
            None if scope.is_empty() => Resolved::All,
            // An input fails: verifying the scope as the scan does raises it
            // on the same row, where the index might skip that row.
            None if !shared_inputs_valid(ctx, residual) => Resolved::All,
            None => resolve(ctx, query).await?,
        };
        let choice = match &resolved {
            Resolved::All => SubstringChoice::Scan,
            resolved @ (Resolved::Leaf(_) | Resolved::And(_) | Resolved::Or(_)) => {
                match index_preferred(ctx) {
                    true => SubstringChoice::Index {
                        prefix: scope.len() / 3,
                    },
                    false => choose(scope.len(), resolved.index_cost(&scope)),
                }
            }
        };
        let phase = match choice {
            SubstringChoice::Scan => {
                timings.scan.fetch_add(1, Ordering::Relaxed);
                Phase::Scope {
                    ids: ScopeIds::All(Box::new(scope.into_iter())),
                    index: None,
                    remaining: u64::MAX,
                    last: None,
                }
            }
            SubstringChoice::Index { prefix } => {
                timings.index.fetch_add(1, Ordering::Relaxed);
                Phase::Scope {
                    ids: ScopeIds::Prefix(
                        scope
                            .iter()
                            .take(usize::try_from(prefix).unwrap_or(usize::MAX))
                            .collect::<Vec<_>>()
                            .into_iter(),
                    ),
                    index: Some(Box::new(Deferred { resolved, scope })),
                    remaining: prefix,
                    last: None,
                }
            }
        };
        Ok(Self {
            keyspace,
            residual: residual.clone(),
            timings,
            index_unread: matches!(choice, SubstringChoice::Index { .. }),
            _scope_memory: scope_memory,
            phase,
            ready: VecDeque::new(),
            batch: VERIFY_BATCH_GROWTH,
        })
    }

    /// The next accepted row, verifying at most `demand` more rows' worth
    /// of IDs per batch when the consumer's demand is known.
    pub(in crate::execution::interpreter) async fn next(
        &mut self,
        ctx: &ExecutionContext<'_>,
        demand: Option<usize>,
    ) -> Result<Option<ExecutionRow>> {
        loop {
            if let Some(row) = self.ready.pop_front() {
                return Ok(Some(row));
            }
            ctx.check_execution_deadline()?;
            let wanted = match demand {
                Some(demand) => demand.clamp(1, VERIFY_BATCH_ROWS),
                None => {
                    let wanted = self.batch;
                    self.batch = wanted
                        .saturating_mul(VERIFY_BATCH_GROWTH)
                        .min(VERIFY_BATCH_ROWS);
                    wanted
                }
            };
            let ids = match &mut self.phase {
                Phase::Done => return Ok(None),
                Phase::Candidates(ids) => ids.by_ref().take(wanted).collect::<Vec<_>>(),
                Phase::Scope {
                    ids,
                    index,
                    remaining,
                    last,
                } => {
                    let take = u64::try_from(wanted).unwrap_or(u64::MAX).min(*remaining);
                    let batch = ids
                        .by_ref()
                        .take(usize::try_from(take).unwrap_or(usize::MAX))
                        .collect::<Vec<_>>();
                    let Some(&batch_last) = batch.last() else {
                        // The prefix is verified, or the scope ran out: the
                        // index, if chosen, reads the scope past the prefix.
                        let after = *last;
                        self.phase = match index.take() {
                            Some(deferred) => {
                                self.index_unread = false;
                                Self::past_prefix(ctx, *deferred, after, &self.timings).await?
                            }
                            None => Phase::Done,
                        };
                        continue;
                    };
                    *remaining -= u64::try_from(batch.len()).unwrap_or(u64::MAX);
                    *last = Some(batch_last);
                    batch
                }
            };
            if ids.is_empty() {
                self.phase = Phase::Done;
                continue;
            }
            let started = Instant::now();
            let rows = ids
                .into_iter()
                .map(|id| ExecutionRow::current(super::kv::element_ref(self.keyspace, id)))
                .collect::<Vec<_>>();
            let kept = ctx
                .retain_rows(rows, |_| stream::RowDecision::Evaluate(&self.residual))
                .await?;
            SubstringTimingCells::add_time(&self.timings.verify, started);
            self.ready.extend(kept);
        }
    }

    /// The phase after the prefix: the candidates past `after`, or the rest
    /// of the scope when the plan turns out too dense for its postings.
    async fn past_prefix(
        ctx: &ExecutionContext<'_>,
        deferred: Deferred,
        after: Option<u64>,
        timings: &SubstringTimingCells,
    ) -> Result<Phase> {
        let mut rest = deferred.scope;
        if let Some(after) = after {
            rest.remove_range(..=after);
        }
        if rest.is_empty() {
            return Ok(Phase::Done);
        }
        // Shared with the blocking postings passes, which collect only
        // in-scope entities.
        let rest = Arc::new(rest);
        Ok(
            match candidates(ctx, &deferred.resolved, &rest, timings).await? {
                Some(candidates) => {
                    #[cfg(any(test, feature = "index-lifecycle-testing"))]
                    ctx.db.count_substring_index_read();
                    timings
                        .candidates
                        .fetch_add(candidates.len(), Ordering::Relaxed);
                    Phase::Candidates(Box::new(candidates.into_iter()))
                }
                None => Phase::Scope {
                    ids: ScopeIds::All(Box::new(
                        Arc::try_unwrap(rest)
                            .unwrap_or_else(|rest| rest.as_ref().clone())
                            .into_iter(),
                    )),
                    index: None,
                    remaining: u64::MAX,
                    last: None,
                },
            },
        )
    }
}

impl Drop for SubstringRows {
    /// A filter that chose the index and never read it was served by its
    /// prefix alone.
    fn drop(&mut self) {
        if self.index_unread {
            self.timings.prefix.fetch_add(1, Ordering::Relaxed);
        }
    }
}

/// Whether lifecycle tests made the database read the index whenever it
/// serves a filter.
#[cfg(any(test, feature = "index-lifecycle-testing"))]
fn index_preferred(ctx: &ExecutionContext<'_>) -> bool {
    ctx.db.substring_index_preferred()
}

/// Production always follows the cost rule.
#[cfg(not(any(test, feature = "index-lifecycle-testing")))]
const fn index_preferred(_ctx: &ExecutionContext<'_>) -> bool {
    false
}

/// Whether the inputs `residual` reads alike on every row are valid: every
/// parameter is bound, and every `matches` pattern (a literal or a
/// parameter: the planner derives no filter over another) is text the
/// request's matcher cache compiles, as the evaluator will. The rest of a
/// substring residual cannot fail, so with valid inputs it fails on no row.
fn shared_inputs_valid(ctx: &ExecutionContext<'_>, residual: &ir::PredicatePlan) -> bool {
    use helix_planner::ir::native::{Binary, Expression};
    let param = |name: &String| {
        ir::NonEmptyString::new(name.clone())
            .ok_or(())
            .and_then(|name| ctx.param_value(&name).map_err(drop))
    };
    residual
        .resolved()
        .try_visit(&mut |node| match node {
            Expression::Parameter(name) => param(name).map(drop),
            Expression::Binary(
                Binary::Matches {
                    kind,
                    case_insensitive,
                },
                _,
                pattern,
            ) => {
                let text = match pattern.as_ref() {
                    Expression::Literal(helix_ast::value::PropertyValue::String(text)) => {
                        text.clone()
                    }
                    Expression::Parameter(name) => {
                        let DbPropertyValue::String(text) = param(name)? else {
                            return Err(());
                        };
                        text
                    }
                    // Not text, or not a shared input: the evaluator rejects
                    // the first, and the planner derives no filter over the
                    // rest.
                    Expression::Literal(_)
                    | Expression::Slot(_)
                    | Expression::Property(..)
                    | Expression::Index(..)
                    | Expression::Slice { .. }
                    | Expression::Unary(..)
                    | Expression::Binary(..)
                    | Expression::Connective(..)
                    | Expression::Function(..)
                    | Expression::Aggregate { .. }
                    | Expression::List(_)
                    | Expression::Map(_)
                    | Expression::Case { .. }
                    | Expression::SimpleCase(_)
                    | Expression::HasLabel(..) => return Err(()),
                };
                ctx.grep_matchers
                    .search(helix_grep::Pattern {
                        kind: (*kind).into(),
                        text: &text,
                        case_insensitive: *case_insensitive,
                    })
                    .map(drop)
                    .map_err(drop)
            }
            Expression::Literal(_)
            | Expression::Slot(_)
            | Expression::Property(..)
            | Expression::Index(..)
            | Expression::Slice { .. }
            | Expression::Unary(..)
            | Expression::Binary(..)
            | Expression::Connective(..)
            | Expression::Function(..)
            | Expression::Aggregate { .. }
            | Expression::List(_)
            | Expression::Map(_)
            | Expression::Case { .. }
            | Expression::SimpleCase(_)
            | Expression::HasLabel(..) => Ok(()),
        })
        .is_ok()
}

/// Resolve every leaf of `query` for this request, through the lifecycle
/// unless a test installed another source.
async fn resolve(ctx: &ExecutionContext<'_>, query: &ir::SubstringQueryPlan) -> Result<Resolved> {
    #[cfg(test)]
    let installed = ctx.db.substring_candidate_source();
    #[cfg(not(test))]
    let installed = None::<Arc<dyn SubstringCandidateSource>>;
    let mut bindings = Vec::new();
    match installed {
        Some(source) => resolve_with(ctx, source.as_ref(), query, &mut bindings).await,
        None => {
            resolve_with(
                ctx,
                &lifecycle::LifecycleSubstringSource,
                query,
                &mut bindings,
            )
            .await
        }
    }
}

fn resolve_with<'a>(
    ctx: &'a ExecutionContext<'_>,
    source: &'a dyn SubstringCandidateSource,
    query: &'a ir::SubstringQueryPlan,
    bindings: &'a mut Vec<Binding>,
) -> futures::future::BoxFuture<'a, Result<Resolved>> {
    Box::pin(async move {
        match query {
            ir::SubstringQueryPlan::Leaf(leaf) => resolve_leaf(ctx, source, leaf, bindings).await,
            ir::SubstringQueryPlan::And(operands) => {
                let mut resolved = Vec::new();
                for operand in operands.iter() {
                    resolved.push(resolve_with(ctx, source, operand, bindings).await?);
                }
                Ok(Resolved::and(resolved))
            }
            ir::SubstringQueryPlan::Or(operands) => {
                let mut resolved = Vec::new();
                for operand in operands.iter() {
                    match resolve_with(ctx, source, operand, bindings).await? {
                        Resolved::All => return Ok(Resolved::All),
                        operand @ (Resolved::Leaf(_) | Resolved::And(_) | Resolved::Or(_)) => {
                            resolved.push(operand)
                        }
                    }
                }
                Ok(Resolved::or(resolved))
            }
        }
    })
}

async fn resolve_leaf(
    ctx: &ExecutionContext<'_>,
    source: &dyn SubstringCandidateSource,
    leaf: &ir::SubstringLeafPlan,
    bindings: &mut Vec<Binding>,
) -> Result<Resolved> {
    let text = match &leaf.pattern.text {
        ir::SubstringPatternText::Text(text) => text.clone(),
        ir::SubstringPatternText::Param(name) => match ctx.param_value(name) {
            Ok(DbPropertyValue::String(text)) => text,
            // A missing parameter, or one that is not text, is the
            // evaluator's to report or to reject on every row.
            Ok(_) | Err(_) => return Ok(Resolved::All),
        },
    };
    let Some(query) = leaf.pattern.gram_query(&text) else {
        return Ok(Resolved::All);
    };
    let grams = LeafGrams::new(&query);
    if grams == LeafGrams::Everything {
        return Ok(Resolved::All);
    }
    let binding = match bindings
        .iter()
        .position(|binding| binding.key == leaf.key && binding.index == leaf.index)
    {
        Some(binding) => binding,
        None => {
            let request = SubstringRequest { context: ctx };
            let generation = match source.generation(request, &leaf.key, &leaf.index).await? {
                Some(generation) => {
                    let pending = generation.pending(request).await?;
                    Some((generation, pending))
                }
                None => None,
            };
            bindings.push(Binding {
                key: leaf.key.clone(),
                index: leaf.index.clone(),
                generation,
            });
            bindings.len() - 1
        }
    };
    let Some((generation, pending)) = &bindings[binding].generation else {
        return Ok(Resolved::All);
    };
    Ok(Resolved::Leaf(Box::new(ResolvedLeaf {
        binding,
        generation: Arc::clone(generation),
        scheme: leaf.index.scheme,
        grams,
        pending: Arc::clone(pending),
    })))
}

/// The scope rows that may satisfy `resolved`, or `None` when the estimated
/// candidates are too dense for the postings to pay off.
async fn candidates(
    ctx: &ExecutionContext<'_>,
    resolved: &Resolved,
    scope: &Arc<RoaringTreemap>,
    timings: &SubstringTimingCells,
) -> Result<Option<bitmap::Bitmap>> {
    let mut leaves = Vec::new();
    for leaf in resolved.leaves() {
        leaves.push(read_terms(ctx, leaf, timings).await?);
    }
    let label_docs = leaves
        .iter()
        .map(|leaf| leaf.docs)
        .max()
        .unwrap_or(0)
        .max(scope.len());
    let mut estimates = leaves.iter().map(|leaf| leaf.estimate);
    let estimate = estimate(resolved, &mut estimates);
    // Spread over the label's documents, the scope's share of the estimate.
    let in_scope = u128::from(estimate) * u128::from(scope.len()) / u128::from(label_docs.max(1));
    if !index_preferred(ctx) && in_scope * 10 >= u128::from(scope.len()) * u128::from(DENSE_SCOPE) {
        return Ok(None);
    }
    let mut sets = Vec::new();
    for (leaf, terms) in resolved.leaves().into_iter().zip(leaves) {
        timings
            .pending
            .fetch_add(leaf.pending.intersection_len(scope), Ordering::Relaxed);
        sets.push(read_postings(ctx, terms, &leaf.pending, scope, timings).await?);
    }
    combine(resolved, &mut sets.into_iter()).map(Some)
}

/// The estimate of `resolved` from its leaves' estimates, in leaf order.
fn estimate(resolved: &Resolved, leaves: &mut impl Iterator<Item = u64>) -> u64 {
    match resolved {
        Resolved::All => u64::MAX,
        Resolved::Leaf(_) => leaves.next().expect("one estimate per leaf"),
        Resolved::And(operands) => operands
            .iter()
            .map(|operand| estimate(operand, leaves))
            .collect::<Vec<_>>()
            .into_iter()
            .min()
            .unwrap_or(u64::MAX),
        Resolved::Or(operands) => operands
            .iter()
            .map(|operand| estimate(operand, leaves))
            .collect::<Vec<_>>()
            .into_iter()
            .fold(0, u64::saturating_add),
    }
}

/// The candidates of `resolved` from its leaves' sets, in leaf order. Every
/// intermediate set is admitted under the sets' request budget.
fn combine(
    resolved: &Resolved,
    leaves: &mut impl Iterator<Item = bitmap::Bitmap>,
) -> Result<bitmap::Bitmap> {
    match resolved {
        Resolved::All => unreachable!("an All query is verified by scanning"),
        Resolved::Leaf(_) => Ok(leaves.next().expect("one set per leaf")),
        Resolved::And(operands) | Resolved::Or(operands) => {
            let and = matches!(resolved, Resolved::And(_));
            let sets = operands
                .iter()
                .map(|operand| combine(operand, leaves))
                .collect::<Result<Vec<_>>>()?;
            sets.into_iter()
                .map(Ok)
                .reduce(|left, right| match and {
                    true => left?.intersect(right?),
                    false => left?.union(right?),
                })
                .expect("a conjunction or disjunction has operands")
        }
    }
}

/// One leaf after its term pass: per split, what to read postings for.
struct LeafTerms {
    splits: Vec<(
        Arc<dyn SubstringSplit>,
        SubstringSplitFields,
        Option<GramTree>,
    )>,
    docs: u64,
    estimate: u64,
}

async fn read_terms(
    ctx: &ExecutionContext<'_>,
    leaf: &ResolvedLeaf,
    timings: &SubstringTimingCells,
) -> Result<LeafTerms> {
    let tree = match &leaf.grams {
        LeafGrams::Tree(tree) => tree,
        // A pattern that matches nothing has only its pending candidates.
        LeafGrams::Nothing => {
            return Ok(LeafTerms {
                splits: Vec::new(),
                docs: 0,
                estimate: 0,
            })
        }
        // Resolution scans such a leaf; reading it would lose every row.
        LeafGrams::Everything => {
            return Err(HelixDbError::InvariantViolation(
                "a substring leaf that narrows nothing reached the index".into(),
            ))
        }
    };
    let started = Instant::now();
    let splits = leaf
        .generation
        .open_splits(SubstringRequest { context: ctx })
        .await?;
    SubstringTimingCells::add_time(&timings.open, started);
    let started = Instant::now();
    let scheme = leaf.scheme;
    let reads = splits
        .into_iter()
        .map(|split| {
            let tree = tree.clone();
            let control = ctx.execution_control.clone();
            async move {
                let searcher = split.searcher();
                let fields = SubstringSplitFields::of(searcher.schema(), scheme)?;
                split.warm(&tree.grams().into_iter().collect()).await?;
                let terms = super::run_blocking(&control, move |probe| {
                    probe.check()?;
                    collect::term_pass(&searcher, fields, &tree)
                })
                .await?;
                split.served().await;
                Ok::<_, HelixDbError>((split, fields, terms))
            }
            .boxed()
        })
        .collect::<Vec<_>>();
    let read = futures::stream::iter(reads)
        .buffer_unordered(SPLIT_FANOUT)
        .try_collect::<Vec<_>>()
        .await?;
    SubstringTimingCells::add_time(&timings.terms, started);
    Ok(LeafTerms {
        docs: read.iter().map(|(_, _, terms)| terms.docs).sum(),
        estimate: read
            .iter()
            .map(|(_, _, terms)| terms.estimate)
            .fold(0, u64::saturating_add),
        splits: read
            .into_iter()
            .map(|(split, fields, terms)| (split, fields, terms.cut))
            .collect(),
    })
}

/// The in-`scope` candidates of one leaf: its queued `pending` entities and
/// the entities its postings match in every split, admitted under the
/// request's memory budget as they grow.
async fn read_postings(
    ctx: &ExecutionContext<'_>,
    terms: LeafTerms,
    pending: &RoaringTreemap,
    scope: &Arc<RoaringTreemap>,
    timings: &SubstringTimingCells,
) -> Result<bitmap::Bitmap> {
    let started = Instant::now();
    let mut queued = bitmap::Builder::new(ctx.row_memory.as_ref())?;
    for entity in pending.iter().filter(|entity| scope.contains(*entity)) {
        queued.insert(entity)?;
    }
    let reads = terms
        .splits
        .into_iter()
        .filter_map(|(split, fields, cut)| {
            let cut = cut?;
            let control = ctx.execution_control.clone();
            let scope = Arc::clone(scope);
            let budget = ctx.row_memory.clone();
            Some(
                async move {
                    super::run_blocking(&control, move |probe| {
                        probe.check()?;
                        collect::postings_pass(
                            &split.searcher(),
                            fields,
                            &cut,
                            &scope,
                            budget.as_ref(),
                            || probe.check(),
                        )
                    })
                    .await
                }
                .boxed(),
            )
        })
        .collect::<Vec<_>>();
    // Each split's set is folded in as it arrives, so finished splits do not
    // wait for the slowest one before their sets are released.
    let set = futures::stream::iter(reads)
        .buffer_unordered(SPLIT_FANOUT)
        .try_fold(
            queued.finish(),
            |set, split| async move { set.union(split) },
        )
        .await?;
    SubstringTimingCells::add_time(&timings.postings, started);
    Ok(set)
}

impl ExecutionContext<'_> {
    /// Open the rows of one substring filter.
    pub(in crate::execution::interpreter) async fn open_substring_rows(
        &self,
        plan: &exec::ExecAccessPlan,
    ) -> Result<SubstringRows> {
        let (keyspace, scope, query, residual) = match plan {
            exec::ExecAccessPlan::Node(exec::ExecNodeAccessPlan::Substring {
                scope,
                query,
                residual,
            }) => (
                exec::ElementKeyspace::NodeProperty,
                match scope {
                    exec::ExecNodeSubstringScope::Label(label) => {
                        self.lookup_equality_index_set(
                            "$label",
                            &DbPropertyValue::String(label.to_string()),
                        )
                        .await?
                    }
                    exec::ExecNodeSubstringScope::Set(set) => {
                        self.node_secondary_bitmap(set).await?
                    }
                },
                query,
                residual,
            ),
            exec::ExecAccessPlan::Edge(exec::ExecEdgeAccessPlan::Substring {
                scope,
                query,
                residual,
            }) => (
                exec::ElementKeyspace::EdgeEndpoints,
                match scope {
                    exec::ExecEdgeSubstringScope::Label(label) => {
                        self.lookup_global_edge_label_index(label.as_ref()).await?
                    }
                    exec::ExecEdgeSubstringScope::Set(set) => {
                        self.edge_secondary_bitmap(set).await?
                    }
                },
                query,
                residual,
            ),
            exec::ExecAccessPlan::Node(_)
            | exec::ExecAccessPlan::Edge(_)
            | exec::ExecAccessPlan::Limited(_) => {
                return Err(HelixDbError::InvariantViolation(
                    "substring rows opened for another access".into(),
                ))
            }
        };
        SubstringRows::open(self, keyspace, scope, query, residual).await
    }
}
