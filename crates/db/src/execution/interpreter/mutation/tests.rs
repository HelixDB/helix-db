//! Executable mutation interpreter integration contracts.
//!
//! Shared plan builders live in `support`; each sibling module owns one runtime
//! behavior family so mutation coverage can grow without one broad test body.

mod endpoint_conflicts;
mod endpoint_existence;
mod graph_lifecycle;
mod maps;
mod owned_writes;
mod snapshots;
mod support;
