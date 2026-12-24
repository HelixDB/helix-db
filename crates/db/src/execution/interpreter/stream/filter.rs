//! Row-preserving residual filter and node index membership contracts.
//!
//! Both operators keep rows in input order with their paths, bindings, and
//! sacks. Rows that need a predicate are evaluated in bounded batches whose
//! stored records are read with one multi-get per batch instead of one serial
//! read per row; dispatch batches [`RECORD_BATCH_ROWS`] rows and a pull
//! cursor grows its batches up to that (see `pull::retain`).
//!
//! Index membership decides nodes from a set read from indexes and evaluates
//! a predicate only for rows the set cannot decide, plus the residual
//! conjuncts of nodes in the set. There is no row-count threshold: the first
//! node row that needs a decision resolves the set, and a resolved set is
//! reused by later executions in the request of any plan with the same set,
//! such as branch and `ForEach` bodies, until something it depends on may
//! have changed (see [`PreparedMemberships`](super::PreparedMemberships)).
//! Streams without node rows never resolve it.
//!
//! Inside a write transaction, the `$label` rows a set reads to decide nodes
//! are read without a conflict dependency on the whole row, and every node a
//! label row decides adds its own node row to the transaction's dependencies
//! instead, for at most [`ExecutionMarks::NODE_ROWS`] decisions per
//! execution and [`MembershipMarks::MAX_NODES`] distinct nodes per
//! transaction; past either bound the label rows themselves carry the
//! dependency (see [`LabelDependency`] and [`ExecutionMarks`]). A concurrent create or delete
//! of an unrelated node of the label therefore no longer aborts a request
//! that decides few nodes, while any change to a decided node's label still
//! does. Such a request also reads a label's row
//! once for all its `Index` sets under the `Evaluate` policy, `ForEach`
//! frames included, until it creates, deletes, or relabels a node of the
//! label (see [`PreparedMemberships`](super::PreparedMemberships)): under
//! constant creates the row carries unresolved merge operands that every
//! read decodes. `Labels` sets read their rows whenever they resolve.

use std::sync::Arc;

use helix_ast::expr::{Expr, Predicate};
use helix_ast::grep::GrepPattern;
use helix_ast::value::PropertyInput;

use super::eval::RowValueResolver;
use super::*;
use crate::index_lifecycle::graph_mutation::GraphEntity;
use crate::index_lifecycle::repository::LayoutView as _;
use crate::query_resources::bitmap;
use crate::transaction::Mutation as _;

/// Decision for one row of a row-preserving filter.
#[derive(Debug, Clone, Copy, PartialEq)]
pub(in crate::execution::interpreter) enum RowDecision<'p> {
    /// Keep the row without evaluating a predicate.
    Keep,
    /// Drop the row without evaluating a predicate.
    Drop,
    /// Keep the row exactly when it satisfies this predicate.
    Evaluate(&'p ir::PredicatePlan),
}

/// Membership state resolved once per operator execution.
#[derive(Debug)]
pub(in crate::execution::interpreter) enum PreparedIndexMembership {
    /// Indexes decide every node of the membership set.
    Indexed {
        /// Nodes satisfying the decided conjuncts.
        matches: roaring::RoaringTreemap,
        /// Decision for nodes outside `matches`.
        outside: OutsideMatches,
        /// What decisions read from `$label` rows depend on.
        label_dependency: LabelDependency,
        /// The request budget's admission of `matches` when it is the
        /// `$label` bitmap of a `Labels` set, released with it. Empty without
        /// a budget, and for `Index` sets.
        _memory: Option<crate::query_resources::Reservation>,
    },
    /// Indexes cannot serve this execution; every row evaluates the predicate.
    PerRow,
}

/// Decision for nodes outside the membership set.
#[derive(Debug, Clone)]
pub(in crate::execution::interpreter) enum OutsideMatches {
    /// Every other node fails the predicate: it requires the set label, or
    /// the set holds every node of the labels the predicate admits.
    Reject,
    /// Label nodes fail; nodes of other labels evaluate the predicate.
    Evaluate {
        /// Every node carrying the membership label, with its budget
        /// reservation, shared in a write transaction by every set of the
        /// label.
        label_nodes: Arc<bitmap::Bitmap>,
    },
}

/// The conflict dependency behind a resolved set's `$label` row reads.
///
/// A `Labels` set decides every node from label rows, and an `Index` set
/// under the `Evaluate` policy decides every node outside `matches` from its
/// label's row. Each such decision depends only on the decided node's label.
/// A node's label lives in its own row, and every commit that adds a node to
/// or removes it from a label row also puts or deletes that node's row (node
/// create, delete, and relabel; see `mutation::topology`). So a write
/// transaction depends on exactly the right rows when it marks each decided
/// node's row instead of the whole label row, which every create or delete of
/// any node of the label rewrites. The node rows of other label members are
/// never read: the filter keeps a subset of its input, so it cannot depend on
/// nodes outside it.
///
/// Enumerating a label (scans, counts, and other label-wide reads) does
/// depend on the absence of other members, and keeps the whole-row read.
///
/// Node labels are mutable (`SetProperty` on `$label` relabels a node and
/// rewrites only its row and both label rows), so a decided node's row is
/// never implied by another row the transaction read, such as the adjacency
/// row a candidate came from: every decided node keeps its own dependency.
///
/// Cost: a node row is a coarser key than its label, so a concurrent write
/// of any property of a decided node also aborts the transaction, as it
/// would had the filter read that node's record. Each marked node also holds
/// one read-set key until commit, so an execution that decides many nodes,
/// or a transaction that marks many across its executions, marks its label
/// rows once instead, which is the whole-row dependency a request snapshot
/// takes (see [`ExecutionMarks`] for the cost model and bounds). Whichever it
/// marks, every node a set decides is covered by its own row or by a label
/// row the transaction marked; never by neither.
#[derive(Debug)]
pub(in crate::execution::interpreter) enum LabelDependency {
    /// Label rows, if any were read, carry their own dependency: a request
    /// snapshot, which never commits, read them, or the set read none.
    Row,
    /// The write transaction read the label rows without a dependency, so
    /// every node they decide must mark its own row, or past a bound these
    /// label rows (see [`ExecutionContext::mark_label_decided`]).
    CandidateRows(CandidateMarks),
}

/// The label rows one write-transaction set read without a dependency.
/// Whether they are marked is kept with the transaction (see
/// [`MembershipMarks`]), since every set of a label reads the same rows.
#[derive(Debug)]
pub(in crate::execution::interpreter) struct CandidateMarks {
    /// Keys of the label rows the set read, where the transaction's layout
    /// files them; a label with no row has no key.
    label_rows: Vec<bytes::Bytes>,
}

impl CandidateMarks {
    pub(in crate::execution::interpreter) fn new(label_rows: Vec<bytes::Bytes>) -> Self {
        Self { label_rows }
    }
}

/// How one execution of a write-transaction set (one eager operator call, or
/// one pull cursor) depends on the nodes it decides from `$label` rows read
/// without a dependency: by each node's own row for its first
/// [`Self::NODE_ROWS`] decisions, and by the set's label rows past that.
///
/// Cost model. A node-row mark costs about a quarter of a microsecond per
/// decided node (an insert into the transaction's [`MembershipMarks`] and one
/// read-set key, admitted against the request budget and held until commit),
/// and conflicts only with commits that change a decided node. A label-row
/// mark costs one key per set whatever the set decides, and conflicts with
/// every create, delete, or relabel of a node of the label, as a tracked
/// read of the row does. Node marks pay off for the short decisions they
/// exist for (existence checks, `limit`s, small neighbourhoods), whose marks
/// cost little beside the rest of the request. Past a few hundred decided
/// nodes they cost in proportion to the stream and dominate a write that
/// expands a large neighbourhood, for a request that already overlaps most
/// concurrent writers of the label. So an execution marks node rows for at
/// most [`RECORD_BATCH_ROWS`] (256) decisions, the batch the planner prices
/// record reads by, which bounds its narrow marks to tens of microseconds.
///
/// An execution that knows its decisions up front, the eager operator over a
/// materialised stream, picks its mode before it marks anything: past the
/// bound it marks only the label rows. A pull cursor (`limit`, `exists`, and
/// counts in a pull region) cannot know how many rows it will pull. It
/// decides the rows it pulls in growing batches (1, 2, 4, ..., 256; see
/// `pull::retain`) and marks each batch's decisions with one call before any
/// of its rows is emitted: node rows while the cursor's decisions stay within
/// [`Self::NODE_ROWS`], and the label rows from the batch that passes it,
/// keeping the node marks earlier batches made. That is sound, since marks
/// only add dependencies; it wastes at most [`Self::NODE_ROWS`] node marks,
/// made in about eight calls, on a cursor that turns out large (255 when
/// every row is a label decision), while a cursor that stops early (an
/// existence check that finds its hit) never takes the label row's
/// conflicts. Deferring a cursor's marks to commit would save that waste, but
/// needs a flush on every commit path and moves budget failures from the
/// decision to the commit.
///
/// Decisions are counted per row, so a node decided twice counts twice: that
/// only ever switches to the label rows earlier, which is sound.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(in crate::execution::interpreter) enum ExecutionMarks {
    /// Every decision so far marked its node's row. `decided` counts them and
    /// never exceeds [`Self::NODE_ROWS`].
    NodeRows { decided: usize },
    /// The execution passed [`Self::NODE_ROWS`] decisions: the set's label
    /// rows cover every node it decides.
    LabelRows,
}

impl Default for ExecutionMarks {
    fn default() -> Self {
        Self::NodeRows { decided: 0 }
    }
}

impl ExecutionMarks {
    /// Label decisions one execution marks by node row.
    pub(in crate::execution::interpreter) const NODE_ROWS: usize = RECORD_BATCH_ROWS;

    /// The marks after `decisions` more label decisions.
    ///
    /// ```text
    /// NodeRows { 0 }.after(256) == NodeRows { 256 }
    /// NodeRows { 0 }.after(257) == LabelRows
    /// NodeRows { 256 }.after(1) == LabelRows
    /// LabelRows.after(0)        == LabelRows
    /// ```
    pub(in crate::execution::interpreter) fn after(self, decisions: usize) -> Self {
        let Self::NodeRows { decided } = self else {
            return Self::LabelRows;
        };
        match decided.saturating_add(decisions) {
            decided if decided <= Self::NODE_ROWS => Self::NodeRows { decided },
            _ => Self::LabelRows,
        }
    }
}

/// The node rows and label rows a write transaction's memberships have
/// marked, kept with the transaction because many sets mark in it:
/// `ForEach` frames, sets forgotten after writes, and cache evictions each
/// resolve a new set, and every execution may mark up to
/// [`ExecutionMarks::NODE_ROWS`] nodes. So the node bound holds across all
/// of them, and a marked label row covers every later set that reads it.
#[derive(Debug, Default)]
pub(in crate::execution::interpreter) struct MembershipMarks(parking_lot::Mutex<MarkedRows>);

#[derive(Debug, Default)]
struct MarkedRows {
    /// Nodes whose own rows are marked.
    nodes: roaring::RoaringTreemap,
    /// Label row keys marked. They cover every node any set decides from
    /// them: a read-set key conflicts with every concurrent commit that
    /// writes it, whichever read of the row it stands for. One key per label
    /// a membership of the transaction reads, so a short list.
    label_rows: Vec<bytes::Bytes>,
}

impl MarkedRows {
    /// Whether the transaction marked every row of `label_rows`. A set that
    /// read no label row is never covered this way.
    fn covers(&self, label_rows: &[bytes::Bytes]) -> bool {
        !label_rows.is_empty() && label_rows.iter().all(|key| self.label_rows.contains(key))
    }
}

impl MembershipMarks {
    /// Distinct node rows one transaction marks before its sets mark their
    /// label rows instead.
    ///
    /// [`ExecutionMarks`] bounds one execution, not a transaction that runs
    /// many. Each tracked key holds roughly 150 to 250 bytes of read-set
    /// ledger until commit, so this bounds the marks to a few hundred KiB.
    /// Existence checks and other short or limited streams decide far fewer
    /// nodes, so they keep the narrow dependency.
    pub(in crate::execution::interpreter) const MAX_NODES: usize = 1024;
}

impl PreparedIndexMembership {
    /// Decide one row of `plan`, the plan this membership was resolved from.
    ///
    /// Nodes in the set evaluate the residual, if any. Edge and element-free
    /// rows, and every row of a per-row membership, evaluate the whole
    /// predicate.
    pub(in crate::execution::interpreter) fn decide<'p>(
        &self,
        plan: &'p exec::ExecNodeIndexMembershipPlan,
        row: &ExecutionRow,
    ) -> RowDecision<'p> {
        let (
            Self::Indexed {
                matches, outside, ..
            },
            Some(ElementRef::Node(id)),
        ) = (self, row.current.as_ref())
        else {
            return RowDecision::Evaluate(&plan.predicate);
        };
        if matches.contains(*id) {
            return plan
                .residual
                .as_ref()
                .map_or(RowDecision::Keep, RowDecision::Evaluate);
        }
        match outside {
            OutsideMatches::Reject => RowDecision::Drop,
            OutsideMatches::Evaluate { label_nodes } if label_nodes.contains(*id) => {
                RowDecision::Drop
            }
            OutsideMatches::Evaluate { .. } => RowDecision::Evaluate(&plan.predicate),
        }
    }

    /// The node of `row` when [`Self::decide`] decides it from `$label` rows
    /// read without a dependency, which its transaction must then mark (see
    /// [`LabelDependency::CandidateRows`]).
    pub(in crate::execution::interpreter) fn label_decided(
        &self,
        plan: &exec::ExecNodeIndexMembershipPlan,
        row: &ExecutionRow,
    ) -> Option<u64> {
        let (
            Self::Indexed {
                matches,
                label_dependency: LabelDependency::CandidateRows(_),
                ..
            },
            Some(ElementRef::Node(id)),
        ) = (self, row.current.as_ref())
        else {
            return None;
        };
        match &plan.set {
            exec::ExecNodeMembershipSet::Labels(_) => Some(*id),
            exec::ExecNodeMembershipSet::Index {
                outside_label: ir::NodeMembershipOutsideLabel::Evaluate,
                ..
            } => (!matches.contains(*id)).then_some(*id),
            exec::ExecNodeMembershipSet::Index {
                outside_label: ir::NodeMembershipOutsideLabel::Reject,
                ..
            } => None,
        }
    }
}

/// Index membership state of one pull cursor.
///
/// The cursor resolves the set, cache first, on the first node row it
/// decides, so short pulls such as an existence check or a small limit
/// resolve it on their first node row. Edge and element-free rows evaluate
/// the predicate and never resolve it. The cursor is one execution of its
/// set: it decides a pulled batch at a time and marks the batch's label
/// decisions with one call, by node row until it passes
/// [`ExecutionMarks::NODE_ROWS`] of them, then by the set's label rows.
/// Decisions are only handed out with their marks made, so no decided row can
/// be emitted without its dependency.
#[derive(Debug, Default)]
pub(in crate::execution::interpreter) enum MembershipCursor {
    /// No node row has been decided yet.
    #[default]
    Unresolved,
    /// Set resolved on the cursor's first node row.
    Resolved {
        prepared: Arc<PreparedIndexMembership>,
        /// How the cursor's label decisions so far depend on their rows.
        marks: ExecutionMarks,
    },
}

impl MembershipCursor {
    /// Decide one pulled batch of `rows`, in order, appending each with its
    /// decision to `batch`, and mark the batch's label decisions with one
    /// call. The set resolves on the first node row.
    ///
    /// Errors: when the set fails to resolve, `batch` keeps the rows before
    /// that node row, none of which was decided from label rows. When the
    /// marks fail (the request budget), `batch` gets none of `rows`: a row
    /// decided without its dependency must never be emitted.
    pub(in crate::execution::interpreter) async fn decide_batch<'p>(
        &mut self,
        ctx: &mut ExecutionContext<'_>,
        plan: &'p exec::ExecNodeIndexMembershipPlan,
        rows: Vec<ExecutionRow>,
        batch: &mut Vec<(RowDecision<'p>, ExecutionRow)>,
    ) -> Result<()> {
        let start = batch.len();
        for row in rows {
            if matches!(
                (&*self, row.current.as_ref()),
                (Self::Unresolved, Some(ElementRef::Node(_)))
            ) {
                *self = Self::Resolved {
                    prepared: ctx.cached_index_membership(plan).await?,
                    marks: ExecutionMarks::default(),
                };
            }
            let decision = match self {
                Self::Resolved { prepared, .. } => prepared.decide(plan, &row),
                Self::Unresolved => RowDecision::Evaluate(&plan.predicate),
            };
            batch.push((decision, row));
        }
        let Self::Resolved { prepared, marks } = self else {
            return Ok(());
        };
        let decided = || {
            batch[start..]
                .iter()
                .filter_map(|(_, row)| prepared.label_decided(plan, row))
        };
        *marks = marks.after(decided().count());
        ctx.mark_label_decided(prepared, *marks, decided())
            .inspect_err(|_| batch.truncate(start))
    }
}

impl<'db> ExecutionContext<'db> {
    pub(in crate::execution::interpreter) async fn filter(
        &self,
        input: ExecutionValue,
        predicate: &ir::PredicatePlan,
    ) -> Result<ExecutionValue> {
        let rows = self.stream_rows(input, "filter")?;
        self.retain_rows(rows, |_| RowDecision::Evaluate(predicate))
            .await
            .map(ExecutionValue::Stream)
    }

    pub(in crate::execution::interpreter) async fn index_membership(
        &mut self,
        input: ExecutionValue,
        plan: &exec::ExecNodeIndexMembershipPlan,
    ) -> Result<ExecutionValue> {
        let rows = self.stream_rows(input, "index membership")?;
        let prepared = if rows
            .iter()
            .any(|row| matches!(row.current, Some(ElementRef::Node(_))))
        {
            self.cached_index_membership(plan).await?
        } else {
            Arc::new(PreparedIndexMembership::PerRow)
        };
        // The stream is materialised, so its decisions are counted, up to one
        // past the bound, before any node is marked.
        let decided = || {
            rows.iter()
                .filter_map(|row| prepared.label_decided(plan, row))
        };
        self.mark_label_decided(
            &prepared,
            ExecutionMarks::default().after(decided().take(ExecutionMarks::NODE_ROWS + 1).count()),
            decided(),
        )?;
        self.retain_rows(rows, |row| prepared.decide(plan, row))
            .await
            .map(ExecutionValue::Stream)
    }

    /// Resolve `plan`, reusing a set resolved earlier in the request.
    ///
    /// See [`PreparedMemberships`](super::PreparedMemberships) for when a
    /// resolved set is reused.
    pub(in crate::execution::interpreter) async fn cached_index_membership(
        &mut self,
        plan: &exec::ExecNodeIndexMembershipPlan,
    ) -> Result<Arc<PreparedIndexMembership>> {
        match self.prepared_memberships.get(&plan.set) {
            Some(prepared) => Ok(prepared),
            None => {
                let prepared = Arc::new(self.prepare_index_membership(plan).await?);
                self.prepared_memberships
                    .insert(&plan.set, Arc::clone(&prepared));
                Ok(prepared)
            }
        }
    }

    /// Resolve the membership set, and the label domain it needs, for this
    /// request.
    ///
    /// Every read goes through the request snapshot or write transaction and
    /// its Active catalog. An index set that needs an authoritative scan, or
    /// an index the catalog no longer serves, falls back to exact per-row
    /// evaluation.
    ///
    /// An index set keeps at most `PARALLEL_INDEX_READS` leaf index reads in
    /// flight, and the label domain of an `Evaluate` policy is read alongside
    /// it, so one resolve keeps at most `PARALLEL_INDEX_READS + 1` reads in
    /// flight. A `$label` set reads at most `PARALLEL_INDEX_READS` label
    /// bitmaps at once and rejects every other node. Reads beyond one per set
    /// also draw on the request's shared budget (see
    /// `shared_reads::SharedIndexReads`), so parallel steps cannot multiply them.
    ///
    /// A write transaction reads label rows without their dependency (see
    /// [`LabelDependency`]), and an `Evaluate` policy there reuses the label
    /// row an earlier set of its label read; every other read keeps its
    /// dependency.
    async fn prepare_index_membership(
        &self,
        plan: &exec::ExecNodeIndexMembershipPlan,
    ) -> Result<PreparedIndexMembership> {
        let label_dependency = |labels: &[&str]| match self.active_write_tx() {
            Some(active) => LabelDependency::CandidateRows(CandidateMarks::new(
                labels
                    .iter()
                    .filter_map(|label| {
                        crate::search::node_label_row_key(
                            active.txn.compatibility().label_rows(),
                            label,
                            self.tenant_scope,
                        )
                    })
                    .collect(),
            )),
            None => LabelDependency::Row,
        };
        let prepared = match &plan.set {
            exec::ExecNodeMembershipSet::Index {
                set,
                label,
                outside_label,
            } => {
                if !self.node_secondary_set_is_index_served(set)? {
                    return Ok(PreparedIndexMembership::PerRow);
                }
                let outside = async {
                    match outside_label {
                        ir::NodeMembershipOutsideLabel::Reject => {
                            Ok((OutsideMatches::Reject, LabelDependency::Row))
                        }
                        ir::NodeMembershipOutsideLabel::Evaluate => {
                            let label_dependency = label_dependency(&[&**label]);
                            let label_nodes = match (
                                &label_dependency,
                                self.prepared_memberships.label_nodes(label),
                            ) {
                                (LabelDependency::CandidateRows(_), Some(label_nodes)) => {
                                    label_nodes
                                }
                                (LabelDependency::CandidateRows(_) | LabelDependency::Row, _) => {
                                    Arc::new(self.label_domain(label).await?)
                                }
                            };
                            Ok((OutsideMatches::Evaluate { label_nodes }, label_dependency))
                        }
                    }
                };
                futures::try_join!(self.node_secondary_set_bitmap(set), outside).map(
                    |(matches, (outside, label_dependency))| PreparedIndexMembership::Indexed {
                        matches,
                        outside,
                        label_dependency,
                        _memory: None,
                    },
                )
            }
            exec::ExecNodeMembershipSet::Labels(labels) => access::union(
                self.read_children(
                    labels.iter().collect(),
                    access::PARALLEL_INDEX_READS,
                    |label, _| self.label_domain(label),
                ),
                self.row_memory.as_ref(),
            )
            .await
            .map(|matches| {
                let (matches, memory) = matches.into_parts();
                PreparedIndexMembership::Indexed {
                    matches,
                    outside: OutsideMatches::Reject,
                    label_dependency: label_dependency(
                        &labels.iter().map(|label| &**label).collect::<Vec<_>>(),
                    ),
                    _memory: memory,
                }
            }),
        };
        match prepared {
            Ok(prepared) => {
                #[cfg(test)]
                self.db
                    .inner
                    .resolved_index_memberships
                    .fetch_add(1, std::sync::atomic::Ordering::Relaxed);
                Ok(prepared)
            }
            Err(HelixDbError::IndexLifecycleUnavailable { .. }) => {
                Ok(PreparedIndexMembership::PerRow)
            }
            Err(error) => Err(error),
        }
    }

    /// Every node of `label`: read with the whole row's dependency from a
    /// request snapshot, and without it through a write transaction (see
    /// [`LabelDependency::CandidateRows`]), in the format its snapshot files
    /// label rows in.
    async fn label_domain(&self, label: &str) -> Result<bitmap::Bitmap> {
        #[cfg(test)]
        self.db
            .inner
            .label_domain_reads
            .fetch_add(1, std::sync::atomic::Ordering::Relaxed);
        let Some(active) = self.active_write_tx() else {
            return self
                .lookup_equality_index_set("$label", &DbPropertyValue::String(label.to_string()))
                .await;
        };
        match crate::search::node_label_row_key(
            active.txn.compatibility().label_rows(),
            label,
            self.tenant_scope,
        ) {
            Some(key) => {
                bitmap::Bitmap::read_without_dependency(&active.txn, key, self.row_memory.as_ref())
                    .await
            }
            None => bitmap::Bitmap::empty(self.row_memory.as_ref()),
        }
    }

    /// Add `nodes`, which one execution of `prepared` decided from `$label`
    /// rows read without a dependency, to the write transaction's
    /// dependencies, as `marks` (the execution's marks with `nodes` counted)
    /// says: their own rows under [`ExecutionMarks::NodeRows`] while the
    /// transaction has marked at most [`MembershipMarks::MAX_NODES`] distinct
    /// nodes, and otherwise, once per transaction, the label rows the set
    /// read. Sets that took the label rows' dependency when they read them
    /// mark nothing, and neither does a set whose label rows the transaction
    /// already marked, whichever set marked them, since they cover every node
    /// decided from them.
    ///
    /// A node row is the key graph writes put and delete, so a concurrent
    /// commit that changes one of these nodes' labels conflicts with this
    /// transaction whether or not the node existed in its snapshot. Marking a
    /// label row registers exactly the dependency reading it would have.
    /// Nodes the transaction already marked are skipped, and at most
    /// `MAX_NODES + 1` new ones are held at once, however long `nodes` is.
    pub(in crate::execution::interpreter) fn mark_label_decided(
        &self,
        prepared: &PreparedIndexMembership,
        marks: ExecutionMarks,
        nodes: impl IntoIterator<Item = u64>,
    ) -> Result<()> {
        let PreparedIndexMembership::Indexed {
            label_dependency: LabelDependency::CandidateRows(candidates),
            ..
        } = prepared
        else {
            return Ok(());
        };
        let mut nodes = nodes.into_iter().peekable();
        if nodes.peek().is_none() {
            return Ok(());
        }
        let Some(active) = self.active_write_tx() else {
            return Err(HelixDbError::InvariantViolation(
                "a membership decided from label rows outlived its write transaction".to_string(),
            ));
        };
        let mut marked = active.membership_marks.0.lock();
        if marked.covers(&candidates.label_rows) {
            return Ok(());
        }
        #[cfg(test)]
        self.db
            .inner
            .membership_mark_calls
            .fetch_add(1, std::sync::atomic::Ordering::Relaxed);
        let mark_label_rows = |marked: &mut MarkedRows| -> Result<()> {
            active.txn.mark_read(&candidates.label_rows)?;
            candidates.label_rows.iter().for_each(|key| {
                if !marked.label_rows.contains(key) {
                    marked.label_rows.push(key.clone());
                }
            });
            Ok(())
        };
        let ExecutionMarks::NodeRows { decided } = marks else {
            return mark_label_rows(&mut marked);
        };
        assert!(
            decided <= ExecutionMarks::NODE_ROWS,
            "an execution marks at most {} node rows, not {decided}",
            ExecutionMarks::NODE_ROWS
        );
        // Nodes are recorded in `marked` as they are seen, so repeats within
        // `nodes` count once without a second bitmap, and `fresh` lists the
        // new ones.
        let mut fresh = Vec::with_capacity(nodes.size_hint().0);
        let bound = nodes.try_for_each(|id| {
            if !marked.nodes.insert(id) {
                return std::ops::ControlFlow::Continue(());
            }
            fresh.push(id);
            if marked.nodes.len() as usize > MembershipMarks::MAX_NODES {
                std::ops::ControlFlow::Break(())
            } else {
                std::ops::ControlFlow::Continue(())
            }
        });
        // `marked.nodes` holds only nodes whose rows the transaction marked:
        // a node another set skips as marked must carry its own row's
        // dependency, not a label row of this set.
        let unmark = |marked: &mut MarkedRows| {
            fresh.iter().for_each(|id| {
                marked.nodes.remove(*id);
            });
        };
        match bound {
            std::ops::ControlFlow::Continue(()) => active
                .txn
                .mark_read(
                    fresh
                        .iter()
                        .map(|id| GraphEntity::node(*id).property_key(self.tenant_scope)),
                )
                .map_err(|error| {
                    unmark(&mut marked);
                    error.into()
                }),
            std::ops::ControlFlow::Break(()) => {
                unmark(&mut marked);
                mark_label_rows(&mut marked)
            }
        }
    }

    /// Keep rows in order, evaluating a predicate only where `decide` asks,
    /// in batches of [`RECORD_BATCH_ROWS`] rows (see [`Self::retain_batch`]).
    pub(in crate::execution::interpreter) async fn retain_rows<'p>(
        &self,
        rows: Vec<ExecutionRow>,
        decide: impl Fn(&ExecutionRow) -> RowDecision<'p>,
    ) -> Result<Vec<ExecutionRow>> {
        let mut kept = Vec::new();
        let mut rows = rows.into_iter().map(|row| (decide(&row), row));
        loop {
            let batch = rows.by_ref().take(RECORD_BATCH_ROWS).collect::<Vec<_>>();
            if batch.is_empty() {
                return Ok(kept);
            }
            self.retain_batch(batch, &mut kept).await?;
        }
    }

    /// Append the rows of one batch whose decision holds to `kept`, in order.
    ///
    /// The batch first prefetches, with one multi-get, the records of rows
    /// whose predicate always reads them, so it reads each record at most
    /// once and never one that per-row evaluation would skip. Whether a
    /// predicate always reads the record is computed once per distinct
    /// predicate reference (a plan's whole predicate and its residual), not
    /// per row. A batch with at most one such record skips the multi-get: its
    /// row reads the record with a point get, which costs less than a one-key
    /// multi-get on cold storage.
    ///
    /// Errors of the multi-get (storage, deadline, row-memory budget) fail
    /// the batch before any of its rows. Every other error keeps its per-row
    /// order: prefetched records are validated at their first lookup, so a
    /// corrupt record fails the first row that reads it, and on an error
    /// `kept` holds exactly the rows kept before the first failing row, so a
    /// lazy caller can emit them before raising it.
    pub(in crate::execution::interpreter) async fn retain_batch<'p>(
        &self,
        batch: Vec<(RowDecision<'p>, ExecutionRow)>,
        kept: &mut Vec<ExecutionRow>,
    ) -> Result<()> {
        let mut always_reads = Vec::<(&'p ir::PredicatePlan, bool)>::new();
        let records = batch
            .iter()
            .filter(|(decision, _)| {
                let RowDecision::Evaluate(predicate) = decision else {
                    return false;
                };
                always_reads
                    .iter()
                    .find(|(known, _)| core::ptr::eq(*known, *predicate))
                    .map(|(_, reads)| *reads)
                    .unwrap_or_else(|| {
                        let reads = always_reads_element_record(predicate.predicate());
                        always_reads.push((predicate, reads));
                        reads
                    })
            })
            .filter_map(|(_, row)| row.current.as_ref())
            .collect::<Vec<_>>();
        let mut resolver = RowValueResolver::new(self);
        if records.len() > 1 {
            resolver
                .prefetch(records, super::eval::Validation::AtFirstLookup)
                .await?;
        }
        self.select_native_rows(batch, resolver, kept).await
    }
}

/// Whether evaluating `predicate` reads the current element's record for
/// every row.
///
/// Only operands that evaluation never short-circuits count: both sides of a
/// comparison, the first child of a conjunction or disjunction, and the
/// value and lower bound of a range. Row-local values (`$id`, search scores
/// and grep annotations) and edge endpoint paths never read the current
/// record. Batching
/// is therefore never allowed to read a record the per-row path would skip.
fn always_reads_element_record(predicate: &Predicate) -> bool {
    match predicate {
        Predicate::Eq { left, right }
        | Predicate::Neq { left, right }
        | Predicate::Gt { left, right }
        | Predicate::Gte { left, right }
        | Predicate::Lt { left, right }
        | Predicate::Lte { left, right }
        | Predicate::Compare { left, right, .. }
        | Predicate::StartsWith {
            value: left,
            prefix: right,
        }
        | Predicate::EndsWith {
            value: left,
            suffix: right,
        }
        | Predicate::Contains {
            value: left,
            substring: right,
        }
        | Predicate::IsIn {
            value: left,
            values: right,
        }
        | Predicate::Between {
            value: left,
            min: right,
            ..
        } => expr_always_reads_element_record(left) || expr_always_reads_element_record(right),
        Predicate::Matches { value, pattern } => {
            expr_always_reads_element_record(value)
                || match pattern {
                    GrepPattern::Literal { text, .. } | GrepPattern::Regex { text, .. } => {
                        match text {
                            PropertyInput::Expr(text) => expr_always_reads_element_record(text),
                            PropertyInput::Value(_) => false,
                        }
                    }
                }
        }
        Predicate::HasKey { property }
        | Predicate::IsNull { property }
        | Predicate::IsNotNull { property } => property_reads_element_record(property),
        Predicate::And { predicates } | Predicate::Or { predicates } => {
            predicates.first().is_some_and(always_reads_element_record)
        }
        Predicate::Not { predicate } => always_reads_element_record(predicate),
    }
}

fn expr_always_reads_element_record(expr: &Expr) -> bool {
    match expr {
        Expr::Property(property) => property_reads_element_record(property),
        Expr::Add { left, right }
        | Expr::Sub { left, right }
        | Expr::Mul { left, right }
        | Expr::Div { left, right }
        | Expr::Mod { left, right } => {
            expr_always_reads_element_record(left) || expr_always_reads_element_record(right)
        }
        Expr::Neg { expr } => expr_always_reads_element_record(expr),
        Expr::Case { .. }
        | Expr::Id
        | Expr::Timestamp
        | Expr::DateTimeNow
        | Expr::Constant(_)
        | Expr::Param(_) => false,
    }
}

fn property_reads_element_record(property: &str) -> bool {
    !matches!(
        property,
        "$id"
            | "$distance"
            | "$score"
            | "$rrf_score"
            | "$match_count"
            | "$matches"
            | "$from"
            | "$to"
    ) && !property.starts_with("$from.")
        && !property.starts_with("$to.")
}
