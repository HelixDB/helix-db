//! Request-scoped, demand-driven execution of planner-validated pure regions.
mod branch;
mod build;
#[path = "count.rs"]
pub(super) mod cardinality;
mod expand;
#[cfg(test)]
pub(super) mod metrics;
mod poll;
mod repeat;
mod retain;
mod scope;
mod source;
mod value;

use super::*;
use futures::future::BoxFuture;
#[cfg(test)]
pub(super) use retain::retain_membership;
use std::collections::{BTreeMap, BTreeSet};
use value::{Items, Shape};

struct Cursor<'a> {
    shape: Shape,
    node: Node<'a>,
    produced_rows: usize,
    row_mode: bool,
    name: &'static str,
}

enum Node<'a> {
    Items(Items),
    StreamCount {
        plan: &'a exec::ExecCountStreamPlan,
        input: Option<Box<Cursor<'a>>>,
    },
    Inject {
        input: Box<Cursor<'a>>,
        variable: &'a ir::NonEmptyString,
        appended: Option<Items>,
        input_done: bool,
    },
    InputCount {
        input: Option<Box<Cursor<'a>>>,
        window: count::EvaluatedCountWindow,
    },
    Membership {
        input: Box<Cursor<'a>>,
        variable: &'a ir::NonEmptyString,
        exclude: bool,
        members: Option<BTreeSet<ElementRef>>,
    },
    Branch(branch::Branch<'a>),
    Repeat(repeat::Repeat<'a>),
    Scoped {
        input: Box<Cursor<'a>>,
        context: ExecutionValue,
    },
    CountLeaf {
        plan: &'a exec::ExecCountCursorPlan,
        dependency: Option<ExecutionValue>,
        pending: Option<Items>,
    },
    OrderedDistinct {
        input: Box<Cursor<'a>>,
        previous: Option<ExecutionRow>,
    },
    CountSet {
        driver: Box<Cursor<'a>>,
        inputs: std::vec::IntoIter<Cursor<'a>>,
        current: Option<Box<Cursor<'a>>>,
        intersect: bool,
        sets: Option<Vec<BTreeSet<ExecutionRow>>>,
        seen: BTreeSet<ExecutionRow>,
        in_driver: bool,
    },
    Concat {
        inputs: std::vec::IntoIter<Cursor<'a>>,
        current: Option<Box<Cursor<'a>>>,
    },
    /// A union emitted in ascending element order. Its inputs need not be
    /// ordered (a range scan delivers value order), so all of them are read
    /// before the first row.
    OrderedUnion {
        inputs: Option<Vec<Cursor<'a>>>,
        rows: std::vec::IntoIter<ExecutionRow>,
    },
    Intersect {
        driver: Box<Cursor<'a>>,
        rest: Option<Vec<Cursor<'a>>>,
        sets: Vec<BTreeSet<ExecutionRow>>,
        emitted: BTreeSet<ExecutionRow>,
    },
    Source {
        source: Box<source::Source<'a>>,
        input: Option<Box<Cursor<'a>>>,
    },
    /// Graph expansion, of parents pulled in growing batches whose stored
    /// rows are read together.
    Expand(Box<expand::Expand<'a>>),
    Map {
        op: &'a exec::ExecOp,
        input: Box<Cursor<'a>>,
        pending: Items,
        distinct: Option<BTreeSet<stream::DistinctKey<ExecutionScalar>>>,
    },
    Window {
        input: Box<Cursor<'a>>,
        skip: usize,
        remaining: Demand,
    },
    Distinct {
        input: Box<Cursor<'a>>,
        rows: BTreeSet<stream::RowDistinctKey>,
        scalars: BTreeSet<stream::DistinctKey<ExecutionScalar>>,
    },
    Exists(Option<Box<Cursor<'a>>>),
    /// A residual filter or node index membership, decided in growing
    /// batches so each batch reads its records with one multi-get.
    Retain(retain::Retain<'a>),
    /// Grep pulls input rows in growing batches so each batch costs one
    /// multi-get, then emits the batch's kept rows one at a time.
    Grep {
        input: Box<Cursor<'a>>,
        batches: stream::GrepBatches<'a>,
        input_done: bool,
    },
    Full {
        op: &'a exec::ExecOp,
        input: Option<Box<Cursor<'a>>>,
    },
}

enum Demand {
    All,
    Take(std::num::NonZeroUsize),
    Done,
}
impl Demand {
    fn take(count: usize) -> Self {
        std::num::NonZeroUsize::new(count).map_or(Self::Done, Self::Take)
    }
    fn consume(&mut self) {
        if let Self::Take(n) = self {
            *self = Self::take(n.get() - 1);
        }
    }
}

impl ExecutionContext<'_> {
    pub(super) async fn execute_access_cursor(
        &mut self,
        plan: &exec::ExecAccessPlan,
    ) -> Result<ExecutionValue> {
        let mut source = source::Source::new(self, source::Plan::Access(plan))?;
        let mut out = ExecutionValue::Stream(Vec::new());
        let mut items = 0_usize;
        while let Some(item) = Box::pin(source.next(self)).await? {
            if items.is_multiple_of(crate::cooperate::ITEMS_PER_UNIT) {
                tokio::task::consume_budget().await;
            }
            items += 1;
            value::append(&mut out, item)?;
        }
        Ok(out)
    }

    /// A region's cursors poll recursively below this frame, so its state is
    /// boxed here rather than held by the scheduler level that runs it.
    pub(super) fn execute_pull_region<'a>(
        &'a mut self,
        region: &'a exec::ExecPullRegion,
        by_id: &'a BTreeMap<exec::ExecStepId, &'a exec::ExecStep>,
    ) -> BoxFuture<'a, Result<ExecutionValue>> {
        Box::pin(async move {
            let terminal = *region.steps().last().expect("region is nonempty");
            tracing::trace!(
                terminal = terminal.get(),
                operators = region.steps().len(),
                "execute pull region"
            );
            let first = by_id[&region.steps()[0]];
            let allowed = self.condition_allows(&first.condition)?;
            for id in region.steps() {
                self.release_condition_reference(&by_id[id].condition);
            }
            if !allowed {
                for id in region.steps() {
                    self.release_dependency_references(&by_id[id].dependencies);
                }
                return Ok(ExecutionValue::Stream(Vec::new()));
            }
            // Resolve deferred writes before any source iterator is opened. No
            // mutation is permitted inside a pull region.
            for id in region.steps() {
                self.flush_required_mutations(mutation::visibility::required_for(&by_id[id].op))
                    .await?;
            }
            let mut cursors = BTreeMap::new();
            for id in region.steps() {
                let step = by_id[id];
                let mut inputs = Vec::new();
                for dependency in &step.dependencies {
                    let input = match cursors.remove(dependency) {
                        Some(cursor) => {
                            self.release_dependency_references(&[*dependency]);
                            cursor
                        }
                        None => Cursor::materialized(self.dependency_input(&[*dependency])?)?,
                    };
                    inputs.push(input);
                }
                let cursor = match &step.op {
                    exec::ExecOp::Merge { mode } => Cursor::merge(inputs, *mode)?,
                    exec::ExecOp::Access { .. }
                    | exec::ExecOp::Count { .. }
                    | exec::ExecOp::KvRead(_)
                    | exec::ExecOp::Expand { .. }
                    | exec::ExecOp::VectorSearch { .. }
                    | exec::ExecOp::TextSearch { .. }
                    | exec::ExecOp::HybridSearch { .. }
                    | exec::ExecOp::Filter { .. }
                    | exec::ExecOp::IndexMembership { .. }
                    | exec::ExecOp::Grep { .. }
                    | exec::ExecOp::Limit { .. }
                    | exec::ExecOp::Skip { .. }
                    | exec::ExecOp::Range { .. }
                    | exec::ExecOp::Distinct
                    | exec::ExecOp::Order { .. }
                    | exec::ExecOp::Project { .. }
                    | exec::ExecOp::Aggregate { .. }
                    | exec::ExecOp::Variable { .. }
                    | exec::ExecOp::Branch { .. }
                    | exec::ExecOp::Repeat { .. }
                    | exec::ExecOp::ShortestPath { .. }
                    | exec::ExecOp::Mutation { .. }
                    | exec::ExecOp::IndexDdl { .. }
                    | exec::ExecOp::Reserved { .. }
                    | exec::ExecOp::ForEach { .. }
                    | exec::ExecOp::Barrier { .. }
                    | exec::ExecOp::Noop => Cursor::concat(inputs)?.wrap(self, &step.op)?,
                };
                cursors.insert(*id, cursor);
            }
            cursors
                .remove(&terminal)
                .expect("region has a terminal cursor")
                .drain(self)
                .await
        })
    }
}
