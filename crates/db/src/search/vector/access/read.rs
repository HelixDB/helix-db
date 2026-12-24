//! Descriptor-bound vector read-index construction.
//!
//! Production search receives [`ValidatedVectorReadIndex`] instead of choosing
//! an index name, scope, cache, and visibility independently. Managed indexes
//! may attach only a cache read guard for the exact validated generation whose
//! store the registry proves current for the request's SlateDB snapshot
//! sequence. All other states fall back to `DbReadOps` without observing cache
//! contents.

use std::sync::Arc;

use slatedb::DbReadOps;

use crate::error::HelixDbError;
use crate::search::vector::cache::registry::{VectorCacheReadGuard, VectorCacheRegistry};
use crate::search::vector::{
    Distance, ProvenVectorMetadata, RestrictedVectorCandidates, SearchParams, SearchResult,
    SimHasherRegistry, ValidatedVectorGenerationHandle, VectorGenerationValidationError,
    VectorIndex,
};

/// Storage visibility evidence available to a vector read factory.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) enum VectorReadVisibility {
    /// SlateDB supplied an exact comparable snapshot sequence.
    Comparable(u64),
    /// The read source exposes no sequence safe for cache comparison.
    Unavailable,
}

/// Vector search façade bound to one physical identity and cache read guard.
pub(crate) struct ValidatedVectorReadIndex<D: Distance> {
    index: VectorIndex<D>,
    /// Retains active-reader ownership for the lifetime of the bound facade.
    _cache_read_guard: Option<VectorCacheReadGuard>,
}

impl<D: Distance> ValidatedVectorReadIndex<D> {
    /// Constructs a managed reader from one validated descriptor handle.
    ///
    /// A ready resident snapshot is attached when its full identity matches
    /// and the registry's visibility proves it current for the request
    /// sequence. Missing, not-current, vacant, hydrating, retiring, and closed
    /// entries are safe storage fallbacks. The retained guard fences cache
    /// retirement until this façade is dropped.
    pub(crate) fn managed(
        handle: &ValidatedVectorGenerationHandle,
        registry: &VectorCacheRegistry,
        simhasher_registry: Arc<SimHasherRegistry>,
        visibility: VectorReadVisibility,
    ) -> Result<Self, VectorGenerationValidationError> {
        handle.validate_distance::<D>()?;
        let mut index = VectorIndex::from_generation(handle, simhasher_registry);
        let cache_read_guard = match visibility {
            VectorReadVisibility::Comparable(sequence) => {
                registry.read_guard_for(handle, sequence).ok()
            }
            VectorReadVisibility::Unavailable => None,
        };
        if let Some(guard) = &cache_read_guard {
            index = index.with_managed_read_cache(
                Arc::clone(guard.store()),
                Arc::clone(guard.pending_dirty()),
            )?;
        }
        Ok(Self {
            index,
            _cache_read_guard: cache_read_guard,
        })
    }

    /// Selects how searches fetch row batches that miss the resident cache.
    ///
    /// A factory-built reader issues one `multi_get` per batch; the caller
    /// opts into concurrent chunks only when its database has a SlateDB block
    /// cache that deduplicates their SST metadata reads.
    pub(crate) fn with_batch_reads(mut self, batch_reads: crate::batch_reads::BatchReads) -> Self {
        self.index = self.index.with_batch_reads(batch_reads);
        self
    }

    /// Runs HNSW search while retaining any exact-generation cache guard.
    ///
    /// `metadata` is this generation's metadata row as opened through `read`;
    /// the search runs against it and does not read the row again.
    pub(crate) async fn search(
        &self,
        read: &(impl DbReadOps + Send + Sync),
        metadata: &ProvenVectorMetadata,
        query: &[f32],
        params: &SearchParams,
    ) -> Result<Vec<SearchResult>, HelixDbError> {
        self.index
            .search_proven(read, metadata, query, params)
            .await
    }

    /// Ranks only IDs produced by an upstream graph traversal.
    ///
    /// `metadata` is this generation's metadata row as opened through `read`.
    pub(crate) async fn search_restricted(
        &self,
        read: &(impl DbReadOps + Send + Sync),
        metadata: &ProvenVectorMetadata,
        query: &[f32],
        params: &SearchParams,
        candidates: &RestrictedVectorCandidates,
    ) -> Result<Vec<SearchResult>, HelixDbError> {
        self.index
            .search_restricted_proven(read, metadata, query, params, candidates)
            .await
    }

    #[cfg(test)]
    fn has_cache_read_guard(&self) -> bool {
        self._cache_read_guard.is_some()
    }
}

#[cfg(test)]
#[path = "../../../../tests/unit/vector/read_index.rs"]
mod contract_tests;

#[cfg(test)]
mod tests {
    use std::num::NonZeroU64;

    use super::*;
    use crate::encoding::keys::scope::DataScope;
    use crate::search::vector::distance::{Cosine, Euclidean};
    use crate::search::vector::VectorCacheRole;
    use crate::search::vector::{
        VectorDimension, VectorGenerationIdentity, VectorMemoryStoreBuilder,
    };

    /// Builds one complete validated generation for factory boundary tests.
    fn handle() -> ValidatedVectorGenerationHandle {
        ValidatedVectorGenerationHandle::create_current::<Cosine>(
            VectorGenerationIdentity::try_new(
                DataScope::LegacyUnscoped,
                4,
                "managed-read-factory".to_string(),
                40,
                NonZeroU64::MIN,
                1,
                crate::index_lifecycle::IndexElementKind::Node,
                VectorDimension::try_new(3).unwrap(),
            )
            .unwrap(),
        )
        .unwrap()
    }

    #[tokio::test]
    async fn managed_factory_exact_registry_requires_the_hydrated_sequence() {
        let handle = handle();
        let registry = VectorCacheRegistry::default();
        let simhasher_registry = Arc::new(SimHasherRegistry::default());
        assert!(
            registry
                .publish_hydrated(
                    &handle,
                    VectorMemoryStoreBuilder::new(
                        DataScope::LegacyUnscoped,
                        handle.physical_index_id(),
                        9,
                    )
                    .build()
                )
                .await
        );

        let exact = ValidatedVectorReadIndex::<Cosine>::managed(
            &handle,
            &registry,
            Arc::clone(&simhasher_registry),
            VectorReadVisibility::Comparable(9),
        )
        .unwrap();
        assert!(exact.has_cache_read_guard());

        let newer = ValidatedVectorReadIndex::<Cosine>::managed(
            &handle,
            &registry,
            Arc::clone(&simhasher_registry),
            VectorReadVisibility::Comparable(10),
        )
        .unwrap();
        assert!(
            !newer.has_cache_read_guard(),
            "an exact-sequence registry never serves a newer reader snapshot"
        );
        let unavailable = ValidatedVectorReadIndex::<Cosine>::managed(
            &handle,
            &registry,
            Arc::clone(&simhasher_registry),
            VectorReadVisibility::Unavailable,
        )
        .unwrap();
        assert!(!unavailable.has_cache_read_guard());
        assert!(matches!(
            ValidatedVectorReadIndex::<Euclidean>::managed(
                &handle,
                &registry,
                simhasher_registry,
                VectorReadVisibility::Comparable(9),
            ),
            Err(VectorGenerationValidationError::MetricMismatch)
        ));
    }

    #[tokio::test]
    async fn managed_factory_commit_fenced_registry_serves_newer_snapshots_between_commits() {
        let handle = handle();
        let registry = VectorCacheRegistry::new(VectorCacheRole::Writer);
        let simhasher_registry = Arc::new(SimHasherRegistry::default());
        assert!(
            registry
                .publish_hydrated(
                    &handle,
                    VectorMemoryStoreBuilder::new(
                        DataScope::LegacyUnscoped,
                        handle.physical_index_id(),
                        9,
                    )
                    .build()
                )
                .await
        );
        let attached = |sequence| {
            ValidatedVectorReadIndex::<Cosine>::managed(
                &handle,
                &registry,
                Arc::clone(&simhasher_registry),
                VectorReadVisibility::Comparable(sequence),
            )
            .unwrap()
            .has_cache_read_guard()
        };

        assert!(!attached(8), "a store never serves an older snapshot");
        assert!(attached(9));
        assert!(attached(10), "non-vector commits keep the store attached");

        let writes = crate::search::vector::VectorCacheWriteSet::default();
        writes.dirty_rows_for(&handle).mark_node_dirty(7);
        let pending = registry
            .prepare_commit(&writes.entries().pop().unwrap())
            .unwrap();
        assert!(
            !attached(10),
            "an unresolved vector commit detaches the store"
        );
        pending
            .resolve(crate::search::vector::cache::registry::VectorCacheCommitOutcome::MaybeApplied)
            .await;
        assert!(attached(11), "the evicted store is current again");
    }
}
