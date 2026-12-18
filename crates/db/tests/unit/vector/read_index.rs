//! Production contracts for request-scoped vector reads.
//!
//! This child module exercises descriptor-bound reader construction.
//! Cache access is proven by exact generation and snapshot
//! sequence; every mismatch falls back to storage without changing persisted
//! rows or their codecs. No descriptorless reader constructor exists.

use std::num::NonZeroU64;
use std::sync::Arc;

use slatedb::object_store::memory::InMemory;
use slatedb::Db;

use super::*;
use crate::encoding::keys::scope::DataScope;
use crate::search::vector::cache::registry::VectorCacheRole;
use crate::search::vector::distance::{Cosine, Euclidean, Manhattan};
use crate::search::vector::{VectorDimension, VectorGenerationIdentity, VectorMemoryStoreBuilder};

/// Exercises exact-generation cache guards on a snapshot read.
#[tokio::test]
async fn managed_reads_guard_generations() {
    let db = Db::open("production-vector-read-boundary", Arc::new(InMemory::new()))
        .await
        .unwrap();
    let snapshot = db.snapshot().unwrap();
    let read = snapshot.as_ref();

    let handle = ValidatedVectorGenerationHandle::create_current::<Cosine>(
        VectorGenerationIdentity::try_new(
            DataScope::LegacyUnscoped,
            4,
            "production-managed-read".to_string(),
            40,
            NonZeroU64::MIN,
            1,
            crate::index_lifecycle::IndexElementKind::Node,
            VectorDimension::try_new(3).unwrap(),
        )
        .unwrap(),
    )
    .unwrap();
    let registry = VectorCacheRegistry::default();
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

    let simhashers = Arc::new(crate::search::vector::SimHasherRegistry::default());
    let exact = ValidatedVectorReadIndex::<Cosine>::managed(
        &handle,
        &registry,
        Arc::clone(&simhashers),
        VectorReadVisibility::Comparable(9),
    )
    .unwrap();
    assert!(exact._cache_read_guard.is_some());
    // The facade searches only a proven row, so a missing row stops at the
    // handle's open.
    assert!(matches!(
        handle.open(read).await.unwrap(),
        crate::search::vector::VectorMetadataOpen::Missing
    ));

    let stale = ValidatedVectorReadIndex::<Cosine>::managed(
        &handle,
        &registry,
        Arc::clone(&simhashers),
        VectorReadVisibility::Comparable(10),
    )
    .unwrap();
    assert!(stale._cache_read_guard.is_none());
    let unavailable = ValidatedVectorReadIndex::<Cosine>::managed(
        &handle,
        &registry,
        Arc::clone(&simhashers),
        VectorReadVisibility::Unavailable,
    )
    .unwrap();
    assert!(unavailable._cache_read_guard.is_none());
    assert!(matches!(
        ValidatedVectorReadIndex::<Euclidean>::managed(
            &handle,
            &registry,
            Arc::clone(&simhashers),
            VectorReadVisibility::Comparable(9),
        ),
        Err(crate::search::vector::VectorGenerationValidationError::MetricMismatch)
    ));

    let euclidean_handle = ValidatedVectorGenerationHandle::create_current::<Euclidean>(
        VectorGenerationIdentity::try_new(
            DataScope::LegacyUnscoped,
            5,
            "production-euclidean-managed-read".to_string(),
            50,
            NonZeroU64::MIN,
            1,
            crate::index_lifecycle::IndexElementKind::Node,
            VectorDimension::try_new(3).unwrap(),
        )
        .unwrap(),
    )
    .unwrap();
    assert!(ValidatedVectorReadIndex::<Euclidean>::managed(
        &euclidean_handle,
        &registry,
        Arc::clone(&simhashers),
        VectorReadVisibility::Unavailable,
    )
    .unwrap()
    ._cache_read_guard
    .is_none());

    let manhattan_handle = ValidatedVectorGenerationHandle::create_current::<Manhattan>(
        VectorGenerationIdentity::try_new(
            DataScope::LegacyUnscoped,
            6,
            "production-manhattan-managed-read".to_string(),
            60,
            NonZeroU64::MIN,
            1,
            crate::index_lifecycle::IndexElementKind::Node,
            VectorDimension::try_new(3).unwrap(),
        )
        .unwrap(),
    )
    .unwrap();
    assert!(
        registry
            .publish_hydrated(
                &manhattan_handle,
                VectorMemoryStoreBuilder::new(
                    DataScope::LegacyUnscoped,
                    manhattan_handle.physical_index_id(),
                    9,
                )
                .build()
            )
            .await
    );
    assert!(ValidatedVectorReadIndex::<Manhattan>::managed(
        &manhattan_handle,
        &registry,
        simhashers,
        VectorReadVisibility::Comparable(9),
    )
    .unwrap()
    ._cache_read_guard
    .is_some());
}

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
