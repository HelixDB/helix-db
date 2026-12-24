//! Root control-flow rule facade.
//!
//! Shared delivered-property contracts and branch/repeat implementation rules
//! live in narrower modules behind this stable facade.
//!
//! No rule replaces a branch or repeat by another expression, however little
//! its input holds. A wrapper over control flow names the family of its input
//! and selects that input from its own memo group, so every winner of the group
//! must be that branch or repeat. The rewrite would also change results: over
//! no input the `else` of a `choose` and a `repeat` body still run once, where
//! they can read and capture variables.

mod contracts;
mod implementation;

pub use implementation::{RootBranchImplementationRule, RootRepeatImplementationRule};
