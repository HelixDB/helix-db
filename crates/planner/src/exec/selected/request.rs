//! Requests that cross into selected executable lowering.
//!
//! These request structs keep planner-facing inputs separate from the selected
//! IR ADTs. Lowering consumes these at the interpreter boundary; contract
//! modules below describe the selected roots and batch entries themselves.

use super::super::PlannerMetrics;
use super::batch::SelectedExecutableBatchEntries;
use crate::{context, cost, ir, trace};

/// Request to lower selected executable batch entries into a top-level
/// executable plan.
pub struct SelectedExecutableBatchPlanRequest<'a> {
    /// Plan kind.
    pub kind: ir::PlanKind,
    /// Returned variables.
    pub returns: ir::ReturnPlan,
    /// Planning trace.
    pub trace: trace::PlanningTrace,
    /// Planner metrics.
    pub metrics: PlannerMetrics,
    /// Selected batch entries.
    pub entries: SelectedExecutableBatchEntries,
    /// Storage cost profile.
    pub profile: &'a cost::StorageCostProfile,
    /// Asked before each top-level entry is lowered; a foreach body lowers
    /// with its entry.
    pub control: &'a dyn context::PlanningControl,
}
