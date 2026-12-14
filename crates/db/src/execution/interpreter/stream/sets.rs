//! Runtime stream set, merge, and variable-set contracts.

mod distinct;
mod merge;
mod variables;

#[cfg(test)]
mod tests;

use super::*;

pub(in crate::execution::interpreter) use self::distinct::RowDistinctKey;
