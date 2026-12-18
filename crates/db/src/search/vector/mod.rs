//! HNSW (Hierarchical Navigable Small World) vector index
//!
//! This module provides ANN (Approximate Nearest Neighbor) search capabilities
//! for f32 vector properties on graph nodes.
//!
//! # Architecture
//!
//! - Vector indexes are created on specific node properties (e.g., "embedding")
//! - Each index is independent with its own configuration (dimensions, metric, parameters)
//! - Multiple vector indexes can coexist on different properties
//! - Nodes can have multiple vector properties with different dimensions
//!
//! # Storage Layout
//!
//! The key and value layout of every vector row is defined in
//! `crate::encoding::v2::keys::indexes::vector` and
//! `crate::encoding::v2::values::indexes::vector`.
//!
//! ## Metadata Consistency Notes
//! - `entry_point` and `max_layer` in metadata are authoritative for online search behavior.
//! - `count` is advisory and may drift after incremental insert/delete operations.
//! - If an exact count is required, compute it from stored vectors rather than relying on
//!   metadata count.
//! - Monitoring or capacity logic that requires exact cardinality should not read `count`
//!   directly on hot indexes.
//!
//! # Validated public configuration
//!
//! ```
//! use db::config::VectorIndexDefinition;
//! use db::search::vector::{SearchParams, VectorDistanceMetric};
//!
//! let definition = VectorIndexDefinition::new_node(
//!     "Document",
//!     "embedding",
//!     128,
//!     VectorDistanceMetric::Cosine,
//! )?;
//! let params = SearchParams::new(10)?.with_ef(100)?;
//! assert_eq!(definition.dimension(), 128);
//! assert_eq!(params.k(), 10);
//! # Ok::<(), Box<dyn std::error::Error>>(())
//! ```
//!
//! Physical HNSW handles, deployed metadata DTOs, raw physical results, and
//! cache stores are crate-owned implementation details. These compile-fail
//! contracts prevent those lifecycle-bypassing surfaces from becoming public
//! again:
//!
//! ```compile_fail
//! use db::search::vector::VectorIndexConfig;
//! ```
//!
//! ```compile_fail
//! use db::search::vector::SearchResult;
//! ```
//!
//! ```compile_fail
//! use db::search::vector::VectorMemoryStore;
//! ```
//!
//! ```compile_fail
//! use db::search::vector::VectorIndex;
//! ```

mod access;
mod cache;
mod configuration;
pub mod dimension;
pub mod distance;
#[cfg(test)]
#[path = "../../../tests/unit/vector/distance_neighbors.rs"]
mod distance_neighbor_tests;
mod domain;
mod generation;
mod hnsw;
pub mod item;
pub mod kernel;
#[cfg(test)]
#[path = "../../../tests/unit/vector/magnitude_oracle.rs"]
pub(crate) mod magnitude_oracle;
#[cfg(test)]
#[path = "../../../tests/unit/vector/magnitude_regressions.rs"]
mod magnitude_tests;
#[cfg(test)]
#[path = "../../../tests/unit/vector/primitives.rs"]
mod primitive_tests;
#[cfg(test)]
#[path = "../../../tests/unit/vector/read_fault.rs"]
pub(crate) mod read_fault;
mod result;
pub(crate) mod seam;
mod search_params;
pub mod simhash;
mod storage;
#[cfg(test)]
pub(crate) mod test_support;
pub mod unaligned_vector;
#[cfg(test)]
#[path = "../../../tests/unit/vector/validation_error_contracts.rs"]
mod validation_error_contract_tests;

pub(crate) use crate::encoding::v2::values::indexes::vector::metadata::{
    VectorIndexConfig, VectorIndexMetadata,
};
pub use crate::vector_model::parameters::{
    CollisionThreshold, Connections, ConstructionBeamWidth, DistanceScore, FailureProbability,
    LayerMultiplier, ResultCount, SearchBeamWidth, UnitInterval, VectorParameterError,
};
pub use crate::vector_model::{VectorDistanceMetric, VectorItemDecodeError};
pub(crate) use access::read::{ValidatedVectorReadIndex, VectorReadVisibility};
pub(crate) use cache::commit::{VectorCacheFences, VectorCacheWriteSet};
pub(crate) use cache::hydration::{
    hydrate_targets, VectorCacheHydrationBudget, VectorCacheHydrationOutcome,
    VectorCacheSnapshotSource,
};
pub(crate) use cache::part_warm::{warm_object_store_parts, VectorPartWarmSummary};
pub(crate) use cache::registry::VectorCacheRegistry;
#[cfg(test)]
pub(crate) use cache::runtime::StartedTasks;
pub(crate) use cache::runtime::{VectorCacheCatalog, VectorMemoryRuntime};
#[cfg(test)]
pub(crate) use cache::store::VectorMemoryStoreBuilder;
#[cfg(any(test, feature = "bench-internals"))]
pub(crate) use cache::store::{VectorMemoryAdmissionBudget, VectorMemoryStore};
pub use configuration::VectorConfigError;
pub(crate) use configuration::{VectorIndexState, VectorMetadataContractError};
pub use dimension::{VectorDimension, VectorDimensionError, VectorDimensionMismatch, VectorRef};
pub use distance::Distance;
pub(crate) use domain::ValidatedMetricVector;
pub use domain::{VectorMagnitudeDomainError, VectorValidationError};
pub(crate) use generation::ValidatedVectorCleanupAuthority;
pub(crate) use generation::{ValidatedVectorBuildGenerationHandle, VectorGenerationIdentity};
pub(crate) use generation::{
    ValidatedVectorGenerationHandle, VectorGenerationParts, VectorGenerationValidationError,
};
pub(crate) use hnsw::bulk::{BulkConstruction, BulkGraph, BulkParameters, BulkVectors, LinkChange};
pub(crate) use hnsw::index::VectorIndex;
pub(crate) use hnsw::mutation::{
    default_presearch_workers, shrink_off_executor, DistanceMemo, EntityStaging, PresearchJob,
    PresearchRun, VectorBuildSession, VectorBuildSessionStats,
};
pub use hnsw::randomness::select_layer;
#[cfg(any(test, feature = "production-scale"))]
pub(crate) use hnsw::restricted::observe_restricted_search;
#[cfg(any(test, feature = "production-scale"))]
pub use hnsw::restricted::RestrictedSearchStrategy;
pub(crate) use hnsw::restricted::RestrictedVectorCandidates;
#[cfg(feature = "production-scale")]
pub(crate) use hnsw::restricted::{RestrictedSearchTermination, FILTERED_BEAM_PERCENT};
pub(crate) use hnsw::search::score_exact_in_memory;
pub(crate) use item::decode_item;
pub use item::{encode_item, Item};
pub use result::{
    DistanceOutputUnit, DistanceOutputVersion, MaterializedVectorDistance, VectorEntityId,
};
pub(crate) use result::{SearchResult, TypedVectorSearchResult};
pub(crate) use seam::{MeasuredVectorTransaction, VectorWriteRecorder};
pub use search_params::{SearchParams, SimHashMode};
pub use simhash::SimHasher;
pub(crate) use simhash::SimHasherRegistry;
pub(crate) use storage::migration::{
    CanonicalVectorDirectoryBackfillOutcome, LegacyVectorValidationMode,
    LegacyVectorValidationOutcome, SimHashDirectoryValidationMode,
    SimHashDirectoryValidationOutcome,
};
pub(crate) use storage::{
    VectorCleanupFrom, VectorCleanupRow, VectorMetadataEncoding, VectorMetadataOpen,
    VectorRowKeyspace, VectorRows, VectorWriteRows,
};
