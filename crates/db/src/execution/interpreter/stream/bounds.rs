//! Runtime stream bound and window execution contracts.

mod dispatch;
mod eval;
mod rows;

#[cfg(test)]
mod tests;

use super::*;

pub(in crate::execution::interpreter) use self::eval::eval_stream_bound;
