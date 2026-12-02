//! Live Neo4j to HelixDB migration.
//!
//! The pipeline, end to end (see the crate README for operations):
//! 1. Capture the Neo4j CDC cursor *before* reading anything.
//! 2. Create unique `(label, _neo4j_id)` indexes, then copy nodes and then
//!    relationships in parallel id ranges ([`snapshot`]).
//! 3. Replay CDC from the captured cursor until caught up ([`cdc`]), then
//!    mirror Neo4j's own indexes ([`indexes`]) and keep tailing until cutover.
//!
//! All progress lives in the target database ([`state`]), so the process is
//! stateless and can be restarted anywhere.

pub mod cdc;
#[cfg(test)]
mod crash_safety_tests;
pub mod indexes;
pub mod lease;
pub mod migrate;
pub mod model;
pub mod node_ids;
pub mod requests;
pub mod sink;
pub mod snapshot;
pub mod source;
pub mod state;
pub mod stats;
pub mod value;
pub mod verify;
