//! Generation-qualified vector mutation and lifecycle ownership.
//!
//! Ordinary graph mutations load one [`VectorMutationSet`] from canonical V2
//! records in their serializable transaction and enqueue one complete
//! operation per changed entity for every Building or Active generation.
//! Publication ([`publication`]) later plans that work with the build planner
//! into only the physical namespaces an `Active` generation's canonical record
//! and checked tenant mappings authorize, and defers a hidden `Building`
//! generation until activation. Missing tenant mappings are created only with
//! the first admitted work for that partition, never by a read.
//!
//! The same semantic document projection ([`document`]) is used by the queue
//! producer and the outbox builder.
//!
//! ```text
//! document        property-to-vector projection
//! mutation_set    the generations a graph mutation routes its work to
//! driver          the outbox driver: build, validation, activation, cleanup,
//!                 and the planner and planning sessions publication shares
//! publication     queue publication into an Active generation
//! generation      lifecycle-state constructors of the generation handles
//! targets         Active target listing for the vector cache
//! seam            what tests change or watch in the driver
//! ```

mod document;
mod driver;
pub(crate) mod generation;
mod mutation_set;
pub(crate) mod publication;
pub(crate) mod seam;
mod targets;

pub(crate) use document::{stored_vector_document, vector_document, VectorIndexedDocument};
#[cfg(all(test, feature = "index-lifecycle-testing"))]
pub(crate) use driver::planning_cache::build_cache_contract_tests::{
    hold_planning_sessions, planning_session_lock_holders,
};
pub(crate) use driver::planning_cache::{
    OfferedVectorBuild, PublicationBacklog, VectorBuildCache, MAX_RETAINED_PUBLICATIONS,
};
pub(crate) use driver::{
    BulkBuildCommit, PreparedVectorStep, VectorBuildReports, VectorCleanupResume, VectorIndexDriver,
};
pub(crate) use mutation_set::VectorMutationSet;
pub(crate) use targets::{active_vector_targets, hydrate_active_generations};
