//! Control-flow payload contract facade.
//!
//! Repeat payload validation lives in a focused module so emit, stop, and
//! count invariants stay independently testable while preserving the public
//! `control_flow::*` API.

mod repeat;

pub use repeat::{repeat_emit, repeat_stop};
