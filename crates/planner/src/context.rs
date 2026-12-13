//! Planner input context contracts.
//!
//! Request context, runtime parameters, statistics, and optimizer guardrails
//! live in focused modules behind this stable facade. Keeping these contracts
//! separate makes the planner input surface independently testable without
//! widening call sites beyond `helix_planner::context::*`.

mod control;
mod limits;
mod params;
mod planner;
mod stats;

pub use control::{PlanningControl, Unstoppable};
pub use limits::{
    HardCap, HardLimit, IndexUnionBranchLimit, OptimizerLimits, PlannerLimits, RequestLimits,
};
pub use params::{ParamBindings, SharedParamBindings};
pub use planner::PlannerContext;
pub use stats::StatsSnapshot;
