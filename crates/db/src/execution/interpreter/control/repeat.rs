//! Executable repeat control-flow interpretation.

use std::collections::BTreeSet;

use helix_planner::{exec, ir};

use super::super::stream::RowDistinctKey;
use super::super::{ElementRef, ExecutionContext, ExecutionRow, ExecutionValue};
use super::support::{context_variable, restore_variable};
use crate::error::Result;

impl<'db> ExecutionContext<'db> {
    pub(in crate::execution::interpreter) async fn execute_repeat(
        &mut self,
        input: ExecutionValue,
        plan: &exec::ExecRepeatPlan,
    ) -> Result<ExecutionValue> {
        let context = context_variable();
        let previous_context = self.variables.get(&context).cloned();
        let result = self
            .execute_repeat_with_context(input, plan, &context)
            .await;
        restore_variable(&mut self.variables, context, previous_context);
        result
    }

    async fn execute_repeat_with_context(
        &mut self,
        input: ExecutionValue,
        plan: &exec::ExecRepeatPlan,
        context: &ir::NonEmptyString,
    ) -> Result<ExecutionValue> {
        let mut current_rows = self.stream_rows(input, "repeat")?;
        let mut emitted = Vec::new();
        let mut frontier = Frontier::new(plan);
        for _depth in 0..plan.stop.max_iterations(plan.max_depth).get() {
            self.check_execution_deadline()?;
            if matches!(
                plan.emit,
                ir::RepeatEmitPlan::Before | ir::RepeatEmitPlan::All
            ) {
                emitted.extend(current_rows.iter().cloned());
            }

            self.variables.insert(
                context.clone(),
                ExecutionValue::Stream(current_rows.clone()),
            );
            let next_rows = frontier.keep(self.subplan_stream_rows(&plan.body, "repeat").await?);

            match &plan.emit {
                ir::RepeatEmitPlan::After | ir::RepeatEmitPlan::All => {
                    emitted.extend(next_rows.iter().cloned());
                }
                ir::RepeatEmitPlan::AfterIf { predicate } => {
                    emitted.extend(
                        self.filter_rows(next_rows.clone(), predicate, "repeat.after_if")
                            .await?,
                    );
                }
                ir::RepeatEmitPlan::None | ir::RepeatEmitPlan::Before => {}
            }

            let stop = self.repeat_should_stop(&next_rows, &plan.stop).await?;
            current_rows = next_rows;
            if current_rows.is_empty() || stop {
                break;
            }
        }

        match &plan.emit {
            ir::RepeatEmitPlan::None => Ok(ExecutionValue::Stream(current_rows)),
            ir::RepeatEmitPlan::Before
            | ir::RepeatEmitPlan::After
            | ir::RepeatEmitPlan::AfterIf { .. }
            | ir::RepeatEmitPlan::All => Ok(ExecutionValue::Stream(emitted)),
        }
    }

    pub(in crate::execution::interpreter) async fn repeat_should_stop(
        &mut self,
        rows: &[ExecutionRow],
        stop: &ir::RepeatStopPlan,
    ) -> Result<bool> {
        match stop {
            ir::RepeatStopPlan::MaxDepthOnly | ir::RepeatStopPlan::Times { .. } => Ok(false),
            ir::RepeatStopPlan::Until { predicate }
            | ir::RepeatStopPlan::TimesOrUntil { predicate, .. } => Ok(!self
                .filter_rows(rows.to_vec(), predicate, "repeat.until")
                .await?
                .is_empty()),
        }
    }
}

/// The body rows a repeat keeps, per [`exec::ExecRepeatFrontier`].
pub(in crate::execution::interpreter) enum Frontier {
    /// Every row: one per walk.
    Walks,
    /// The first row of each key in one level: the result is the last
    /// level, so an element must survive in every level it reaches.
    Level,
    /// The first row of each key over every body output so far: the
    /// result is the union of levels, so an element needs one row overall.
    Visited(BTreeSet<FrontierKey>),
}

/// What later steps read of a body row: its element and, for an edge, the
/// node its path arrived from, which a both-direction expansion from the edge
/// reads to leave by the other endpoint ([`ExecutionRow::last_node`]). Rows
/// with one key give the same elements from here on, so the first stands for
/// the rest.
#[derive(Debug, PartialEq, Eq, PartialOrd, Ord)]
pub(in crate::execution::interpreter) struct FrontierKey {
    element: RowDistinctKey,
    arrived_from: Option<u64>,
}

impl From<&ExecutionRow> for FrontierKey {
    fn from(row: &ExecutionRow) -> Self {
        Self {
            element: RowDistinctKey::from(row),
            arrived_from: match row.current {
                Some(ElementRef::Edge(_)) => row.last_node(),
                Some(ElementRef::Node(_)) | None => None,
            },
        }
    }
}

impl Frontier {
    pub(in crate::execution::interpreter) fn new(plan: &exec::ExecRepeatPlan) -> Self {
        match (plan.frontier, &plan.emit) {
            (exec::ExecRepeatFrontier::Walks, _) => Self::Walks,
            (exec::ExecRepeatFrontier::FirstPerElement, ir::RepeatEmitPlan::None) => Self::Level,
            (
                exec::ExecRepeatFrontier::FirstPerElement,
                ir::RepeatEmitPlan::Before
                | ir::RepeatEmitPlan::After
                | ir::RepeatEmitPlan::AfterIf { .. }
                | ir::RepeatEmitPlan::All,
            ) => Self::Visited(BTreeSet::new()),
        }
    }

    /// Keep the rows of one body output, in order.
    pub(in crate::execution::interpreter) fn keep(
        &mut self,
        rows: Vec<ExecutionRow>,
    ) -> Vec<ExecutionRow> {
        match self {
            Self::Walks => rows,
            Self::Level => {
                let mut seen = BTreeSet::new();
                rows.into_iter()
                    .filter(|row| seen.insert(FrontierKey::from(row)))
                    .collect()
            }
            Self::Visited(seen) => rows
                .into_iter()
                .filter(|row| seen.insert(FrontierKey::from(row)))
                .collect(),
        }
    }
}
