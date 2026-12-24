//! Native graph access contracts for executable plans.
//!
//! The public `exec::*` surface still exposes the same access ADTs, while this
//! facade keeps element-specific access payloads and limited-access wrappers in
//! focused modules.

mod edge;
mod limited;
mod node;
mod ordering;
pub(crate) use ordering::{
    access_delivers_order, edge_range_ordering, executable_range_ordering, node_range_ordering,
    range_access_can_push_limit, range_ordering,
};

pub(in crate::exec) use edge::exact_edge_equality;
pub use edge::{
    ExecEdgeAccessPlan, ExecEdgeOrderedRangeScope, ExecEdgeSecondaryRangePlan,
    ExecEdgeSecondarySetPlan, ExecEdgeSubstringScope,
};
pub use limited::{ExecAccessLimit, ExecAccessPlan, ExecAccessReadLimit, ExecLimitedAccessPlan};
pub(in crate::exec) use node::exact_node_equality;
pub use node::{
    ExecNodeAccessPlan, ExecNodeCursor, ExecNodeOrderedRangeScope, ExecNodeSecondaryRangePlan,
    ExecNodeSecondarySetPlan, ExecNodeSubstringScope,
};

/// How an ordered intersection reads one of its range filters; see
/// [`ExecNodeSecondaryRangePlan::read_as_filter`].
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum RangeFilterRead {
    /// Read in full from its own index before the driver scan, as a set every
    /// accepted driver row is in.
    Set,
    /// Checked on the record that verifies each driver entry; its own index
    /// is never read.
    PerDriverRow,
    /// Checked on the record that verifies each driver entry, with its own
    /// index read in step with the driver's until one of them ends. The scan
    /// then verifies the records of the smaller of the two: the driver's
    /// entries read, or the driver entries the filter's index holds.
    Raced,
}

#[cfg(test)]
mod tests;
