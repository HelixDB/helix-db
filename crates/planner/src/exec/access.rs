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
    ExecEdgeAccessPlan, ExecEdgeSecondaryRangePlan, ExecEdgeSecondarySetPlan,
    ExecEdgeSubstringScope,
};
pub use limited::{ExecAccessLimit, ExecAccessPlan, ExecAccessReadLimit, ExecLimitedAccessPlan};
pub(in crate::exec) use node::exact_node_equality;
pub use node::{
    ExecNodeAccessPlan, ExecNodeCursor, ExecNodeSecondaryRangePlan, ExecNodeSecondarySetPlan,
    ExecNodeSubstringScope,
};

#[cfg(test)]
mod tests;
