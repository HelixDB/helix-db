//! Shared residual-free access source contract facade.
//!
//! Residual-free path construction, digest-based dedupe, and set construction
//! are split so access rules can use one stable helper surface without mixing
//! unrelated invariants.

mod dedupe;
mod path;
mod sets;

pub(super) use dedupe::{dedupe_edge_sources, dedupe_node_sources};
pub(super) use path::{edge_access_path_from_plan, node_access_path_from_plan, AccessPathFromPlan};
pub(super) use sets::{
    edge_intersection_from_sources, edge_union_from_sources, node_intersection_from_sources,
    node_union_from_sources,
};

#[cfg(test)]
mod tests;
