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
//! instead (see [`LabelDependency`]). A concurrent create or delete of an
//! unrelated node of the label therefore no longer aborts the request, while
//! any change to a decided node's label still does. Such a request also reads
//! a label's row once for all its `Index` sets under the `Evaluate` policy,
//! `ForEach` frames included, until it creates, deletes, or relabels a node
//! of the label (see [`PreparedMemberships`](super::PreparedMemberships)):
//! under constant creates the row carries unresolved merge operands that
//! every read decodes. `Labels` sets read their rows whenever they resolve.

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
#[derive(Debug, Clone, PartialEq)]
pub(in crate::execution::interpreter) enum PreparedIndexMembership {
    /// Indexes decide every node of the membership set.
    Indexed {
        /// Nodes satisfying the decided conjuncts.
        matches: roaring::RoaringTreemap,
        /// Decision for nodes outside `matches`.
        outside: OutsideMatches,
        /// What decisions read from `$label` rows depend on.
        label_dependency: LabelDependency,
    },
    /// Indexes cannot serve this execution; every row evaluates the predicate.
    PerRow,
}

/// Decision for nodes outside the membership set.
#[derive(Debug, Clone, PartialEq)]
pub(in crate::execution::interpreter) enum OutsideMatches {
    /// Every other node fails the predicate: it requires the set label, or
    /// the set holds every node of the labels the predicate admits.
    Reject,
    /// Label nodes fail; nodes of other labels evaluate the predicate.
    Evaluate {
        /// Every node carrying the membership label, shared in a write
        /// transaction by every set of the label.
        label_nodes: Arc<roaring::RoaringTreemap>,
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
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(in crate::execution::interpreter) enum LabelDependency {
    /// Label rows, if any were read, carry their own dependency: a request
    /// snapshot, which never commits, read them, or the set read none.
    Row,
    /// The write transaction read the label rows without a dependency, so
    /// every node they decide must mark its own row
    /// (see [`PreparedIndexMembership::label_decided`]).
    CandidateRows,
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
                label_dependency: LabelDependency::CandidateRows,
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
/// the predicate and never resolve it.
#[derive(Debug, Default)]
pub(in crate::execution::interpreter) enum MembershipCursor {
    /// No node row has been decided yet.
    #[default]
    Unresolved,
    /// Set resolved on the cursor's first node row.
    Resolved(Arc<PreparedIndexMembership>),
}

impl MembershipCursor {
    /// Decide one pulled row, resolving the set on the first node row.
    pub(in crate::execution::interpreter) async fn decide<'p>(
        &mut self,
        ctx: &mut ExecutionContext<'_>,
        plan: &'p exec::ExecNodeIndexMembershipPlan,
        row: &ExecutionRow,
    ) -> Result<RowDecision<'p>> {
        match (&*self, row.current.as_ref()) {
            (Self::Resolved(prepared), _) => {
                ctx.mark_label_decided(prepared.label_decided(plan, row))?;
                Ok(prepared.decide(plan, row))
            }
            (Self::Unresolved, Some(ElementRef::Node(_))) => {
                let prepared = ctx.cached_index_membership(plan).await?;
                ctx.mark_label_decided(prepared.label_decided(plan, row))?;
                let decision = prepared.decide(plan, row);
                *self = Self::Resolved(prepared);
                Ok(decision)
            }
            (Self::Unresolved, Some(ElementRef::Edge(_)) | None) => {
                Ok(RowDecision::Evaluate(&plan.predicate))
            }
        }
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
        self.mark_label_decided(
            rows.iter()
                .filter_map(|row| prepared.label_decided(plan, row)),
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
    /// `access::SharedIndexReads`), so parallel steps cannot multiply them.
    ///
    /// A write transaction reads label rows without their dependency (see
    /// [`LabelDependency`]), and an `Evaluate` policy there reuses the label
    /// row an earlier set of its label read; every other read keeps its
    /// dependency.
    async fn prepare_index_membership(
        &self,
        plan: &exec::ExecNodeIndexMembershipPlan,
    ) -> Result<PreparedIndexMembership> {
        let label_dependency = match self.active_write_tx() {
            Some(_) => LabelDependency::CandidateRows,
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
                            let label_nodes = match (
                                label_dependency,
                                self.prepared_memberships.label_nodes(label),
                            ) {
                                (LabelDependency::CandidateRows, Some(label_nodes)) => label_nodes,
                                (LabelDependency::CandidateRows | LabelDependency::Row, _) => {
                                    Arc::new(
                                        self.label_domain(label, label_dependency)
                                            .await?
                                            .into_unbudgeted(),
                                    )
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
                    },
                )
            }
            exec::ExecNodeMembershipSet::Labels(labels) => access::union(
                self.read_children(
                    labels.iter().collect(),
                    access::PARALLEL_INDEX_READS,
                    |label, _| self.label_domain(label, label_dependency),
                ),
                self.row_memory.as_ref(),
            )
            .await
            .map(|matches| PreparedIndexMembership::Indexed {
                matches: matches.into_unbudgeted(),
                outside: OutsideMatches::Reject,
                label_dependency,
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

    /// Every node of `label`, read with the whole row's dependency or, for
    /// [`LabelDependency::CandidateRows`], without it through the write
    /// transaction, in the format its snapshot files label rows in.
    async fn label_domain(
        &self,
        label: &str,
        dependency: LabelDependency,
    ) -> Result<bitmap::Bitmap> {
        #[cfg(test)]
        self.db
            .inner
            .label_domain_reads
            .fetch_add(1, std::sync::atomic::Ordering::Relaxed);
        match dependency {
            LabelDependency::Row => {
                self.lookup_equality_index_set(
                    "$label",
                    &DbPropertyValue::String(label.to_string()),
                )
                .await
            }
            LabelDependency::CandidateRows => {
                let Some(active) = self.active_write_tx() else {
                    return Err(HelixDbError::InvariantViolation(
                        "a label domain read without dependency needs a write transaction"
                            .to_string(),
                    ));
                };
                match crate::search::node_label_row_key(
                    active.txn.compatibility().label_rows(),
                    label,
                    self.tenant_scope,
                ) {
                    Some(key) => {
                        bitmap::Bitmap::read_without_dependency(
                            &active.txn,
                            key,
                            self.row_memory.as_ref(),
                        )
                        .await
                    }
                    None => bitmap::Bitmap::empty(self.row_memory.as_ref()),
                }
            }
        }
    }

    /// Add the rows of `nodes`, which a membership decided from `$label` rows
    /// read without a dependency, to the write transaction's dependencies.
    ///
    /// The key is the node row graph writes put and delete, so a concurrent
    /// commit that changes one of these nodes' labels conflicts with this
    /// transaction whether or not the node existed in its snapshot.
    pub(in crate::execution::interpreter) fn mark_label_decided(
        &self,
        nodes: impl IntoIterator<Item = u64>,
    ) -> Result<()> {
        let mut keys = nodes
            .into_iter()
            .map(|id| GraphEntity::node(id).property_key(self.tenant_scope))
            .peekable();
        if keys.peek().is_none() {
            return Ok(());
        }
        let Some(active) = self.active_write_tx() else {
            return Err(HelixDbError::InvariantViolation(
                "a membership decided from label rows outlived its write transaction".to_string(),
            ));
        };
        Ok(active.txn.mark_read(keys)?)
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
        "$id" | "$distance" | "$score" | "$match_count" | "$matches" | "$from" | "$to"
    ) && !property.starts_with("$from.")
        && !property.starts_with("$to.")
}
