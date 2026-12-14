//! Search-backed executable access contracts.
//!
//! This facade keeps search execution split from runtime definition lookup,
//! tenant/index-name resolution, query input evaluation, and storage calls.

mod definitions;
mod dispatch;
mod generation;
mod input;
mod limits;
mod pending;
mod storage;
pub(in crate::execution::interpreter) mod substring;
mod tenant;

use super::super::*;

pub(in crate::execution::interpreter) use self::limits::SearchReadLimit;
pub(in crate::execution::interpreter) use self::pending::PendingSets;
pub(in crate::execution::interpreter::access) use dispatch::{
    RestrictedTextSearchRead, RestrictedVectorSearchRead,
};
