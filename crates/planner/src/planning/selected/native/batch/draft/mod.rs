//! Recursive native batch-selection draft.
//!
//! This module separates batch-shape validation from optimizer execution. It
//! walks complete native batch entries, records every query root that needs
//! Cascades selection, and only materializes selected executable batch entries
//! after the caller has optimized the pending roots in one request-scoped memo.

mod entry;

use helix_ast::batch::BatchEntry;

use super::super::super::{cache, metrics, SelectedCascadesPlanner};
use crate::{context, cost, error, exec, ir};

use self::entry::{FollowupEntryDraft, InitialEntryDraft};

pub(super) struct SelectedBatchDraft<'a> {
    first: InitialEntryDraft<'a>,
    rest: Vec<FollowupEntryDraft<'a>>,
}

impl<'a> SelectedBatchDraft<'a> {
    pub(super) fn prepare(
        planner: &SelectedCascadesPlanner<'_>,
        entries: &'a [BatchEntry],
        op: error::BatchOp,
        ctx: &context::PlannerContext,
        pending: &mut cache::PendingSelectedRunRoots,
    ) -> Result<Self, error::PlannerError> {
        let Some((first, rest)) = entries.split_first() else {
            return Err(error::PlannerError::InvalidBatchArity {
                op,
                min: 1,
                actual: 0,
            });
        };
        planner.keep_planning()?;
        let first = InitialEntryDraft::prepare(planner, first, ctx, pending)?;
        let rest = rest
            .iter()
            .map(|entry| {
                planner.keep_planning()?;
                FollowupEntryDraft::prepare(planner, entry, ctx, pending)
            })
            .collect::<Result<Vec<_>, _>>()?;
        Ok(Self { first, rest })
    }

    /// Materialize every entry, asking `control` before each top-level one.
    pub(super) fn materialize(
        self,
        mut optimized: cache::OptimizedSelectedRunRoots,
        profile: &cost::StorageCostProfile,
        control: &dyn context::PlanningControl,
    ) -> Result<(exec::SelectedExecutableBatchEntries, exec::PlannerMetrics), error::PlannerError>
    {
        self.materialize_with_usage(&mut optimized, profile, control)
    }

    fn materialize_with_usage(
        self,
        optimized: &mut cache::OptimizedSelectedRunRoots,
        profile: &cost::StorageCostProfile,
        control: &dyn context::PlanningControl,
    ) -> Result<(exec::SelectedExecutableBatchEntries, exec::PlannerMetrics), error::PlannerError>
    {
        let keep_planning = || match control.should_stop() {
            true => Err(error::PlannerError::PlanningStopped),
            false => Ok(()),
        };
        keep_planning()?;
        let (first, mut total_metrics) = self.first.materialize(optimized, profile)?;
        let mut selected_rest = Vec::with_capacity(self.rest.len());
        for entry in self.rest {
            keep_planning()?;
            let (entry, entry_metrics) = entry.materialize(optimized, profile)?;
            metrics::merge_planner_metrics(&mut total_metrics, entry_metrics);
            selected_rest.push(entry);
        }
        Ok(match ir::AtLeast::<_, 1>::try_from_vec(selected_rest) {
            Some(rest) => (
                exec::SelectedExecutableBatchEntries::WithFollowups { first, rest },
                total_metrics,
            ),
            None => (
                exec::SelectedExecutableBatchEntries::Single(first),
                total_metrics,
            ),
        })
    }
}
