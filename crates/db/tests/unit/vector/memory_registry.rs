//! Production-codec contracts for the vector memory-registry state machine.
//!
//! This module is attached as a test child of the production registry
//! module, which gives the scenarios access to private state-machine boundaries
//! without widening the default crate API. The contracts exercise the real
//! registry, descriptor identity, memory store, and write-cache types; they
//! create no alternate codec or persistence path.

//! Pins of the vector cache entry lifecycle through the registry's stable surface.
//!
//! Every scenario drives the registry only through hydration passes, held
//! hydration reservations, read guards, commit fences and retirement, and reads
//! the lifecycle back through resident guards. The pins therefore hold however
//! the entry state machine is represented inside the registry.

use std::num::NonZeroU64;
use std::sync::Arc;

use bytes::Bytes;
use slatedb::Db;

use super::*;
use crate::config::VectorIndexDefinition;
use crate::encoding::v2::keys::indexes::vector::{
    VectorKey, VectorMemoryPrefixKey, VectorSimHashKey, VectorUpperVectorKey,
};
use crate::encoding::v2::keys::scope::DataScope;
use crate::encoding::v2::keys::{DataKey, DataKeyKind};
use crate::encoding::v2::values::indexes::vector::simhash::encode_simhash;
use crate::error::Result;
use crate::index_lifecycle::vector::hydrate_active_generations;
use crate::index_lifecycle::{
    ActiveIndexHandle, IndexGenerationId, IndexId, IndexOperationId, IndexRecordV2, IndexRevision,
    IndexStateTransition, PhysicalGeneration, ValidatedDynamicIndexDefinition,
    VectorGenerationDescriptor, VectorPhysicalIndexId, VectorPhysicalLayout,
};
use crate::search::vector::cache::commit::VectorCacheWriteSet;
use crate::search::vector::cache::hydration::{
    VectorCacheHydrationBudget, VectorCacheHydrationOutcome, VectorCacheSnapshotSource,
};
use crate::search::vector::cache::registry::{
    VectorCacheCommitOutcome, VectorCacheLifecycle, VectorCacheReadGuardError, VectorCacheRegistry,
};
use crate::search::vector::cache::store::VectorMemoryAdmissionBudget;
use crate::search::vector::distance::Cosine;
use crate::search::vector::test_support;
use crate::search::vector::{
    ValidatedVectorCleanupAuthority, ValidatedVectorGenerationHandle, VectorDimension,
    VectorDistanceMetric, VectorGenerationIdentity,
};

/// Builds a validated current-format generation for registry contracts.
///
/// Each generation uses the production descriptor validation path so registry
/// identity assertions cover the same values accepted by runtime publication.
fn validated(generation: u64) -> ValidatedVectorGenerationHandle {
    let identity = VectorGenerationIdentity::try_new(
        DataScope::LegacyUnscoped,
        7,
        format!("vector-cache-generation-{generation}"),
        70,
        NonZeroU64::new(generation).unwrap(),
        1,
        crate::index_lifecycle::IndexElementKind::Node,
        VectorDimension::try_new(3).unwrap(),
    )
    .unwrap();
    ValidatedVectorGenerationHandle::create_current::<Cosine>(identity).unwrap()
}

/// Builds an empty store whose identity is derived from the descriptor.
fn store(identity: &VectorCacheIdentity) -> VectorMemoryStore {
    VectorMemoryStoreBuilder::new(identity.scope(), identity.physical_index_id(), 0).build()
}

/// Builds exact abort authority for the same generation as [`validated`].
fn cleanup_authority() -> ValidatedVectorCleanupAuthority {
    let definition = ValidatedDynamicIndexDefinition::try_from(
        VectorIndexDefinition::new_node("Document", "embedding", 3, VectorDistanceMetric::Cosine)
            .unwrap(),
    )
    .unwrap();
    let ValidatedDynamicIndexDefinition::Vector(vector) = &definition else {
        panic!("cleanup fixture constructs a vector definition");
    };
    let descriptor = VectorGenerationDescriptor::for_definition(vector);
    let operation_id = IndexOperationId::new_v4();
    let record = IndexRecordV2::building(
        IndexId::new(7).unwrap(),
        definition,
        IndexRevision::initial(),
        PhysicalGeneration::Vector {
            generation: IndexGenerationId::initial(),
            layout: VectorPhysicalLayout::Unpartitioned {
                physical_index_id: VectorPhysicalIndexId::new(70).unwrap(),
            },
            descriptor,
        },
        operation_id,
    )
    .unwrap()
    .transition(IndexStateTransition::BeginAbort)
    .unwrap();
    ValidatedVectorCleanupAuthority::try_from_cleaning::<Cosine>(
        DataScope::LegacyUnscoped,
        &record,
        operation_id,
    )
    .unwrap()
}

/// Retention must obey the same commit and retirement fences as publication.
#[tokio::test]
async fn retention_contracts() {
    let registry = VectorCacheRegistry::default();
    let handle = validated(1);
    let budget = store::VectorMemoryAdmissionBudget::Bounded(4096);
    let initial = reserve_initial(&registry, &handle, budget);
    assert!(
        initial
            .finish_published(store(&VectorCacheIdentity::from_validated(&handle)))
            .await
    );
    let resident = resident(&registry, &handle);
    let seq = resident.visible_seq();
    for _ in 0..3 {
        let refresh = reserve_refresh(&registry, &handle, budget);
        assert_eq!(
            refresh.retain_if_current(seq).await.ok(),
            Some(resident.estimated_bytes())
        );
        assert!(Arc::ptr_eq(
            &resident,
            registry.resident_guard_for(&handle).unwrap().store()
        ));
    }
    for (requested, sequence) in [
        (budget, seq + 1),
        (store::VectorMemoryAdmissionBudget::Bounded(0), seq),
        (store::VectorMemoryAdmissionBudget::Unbounded, seq),
    ] {
        let refresh = reserve_refresh(&registry, &handle, requested);
        let refresh = refresh
            .retain_if_current(sequence)
            .await
            .expect_err("the store is not retained");
        // Cancellation cannot update the successful hydration metadata.
        drop(refresh);
        let retry = reserve_refresh(&registry, &handle, budget);
        assert!(retry.retain_if_current(seq).await.is_ok());
    }
    let refresh = reserve_refresh(&registry, &handle, budget);
    assert!(matches!(
        registry.prepare_hydration(&handle, budget),
        Err(VectorCacheLifecycle::Ready)
    ));
    refresh.entry.pending_dirty.bump_generation();
    let refresh = refresh
        .retain_if_current(seq)
        .await
        .expect_err("the store is not retained");
    let stale = store(&VectorCacheIdentity::from_validated(&handle));
    assert!(!refresh.finish_published(stale).await);
    let retry = reserve_refresh(&registry, &handle, budget);
    // Even with a matching snapshot and reservation generation, the published
    // store's older dirty generation prevents retention.
    let retry = retry
        .retain_if_current(seq)
        .await
        .expect_err("the store is not retained");
    assert!(
        retry
            .finish_published(store(&VectorCacheIdentity::from_validated(&handle)))
            .await
    );
    let current = reserve_refresh(&registry, &handle, budget);
    assert!(current.retain_if_current(seq).await.is_ok());
    let retiring = reserve_refresh(&registry, &handle, budget);
    let retirement = registry.retire(&handle);
    tokio::pin!(retirement);
    assert!(
        tokio::time::timeout(std::time::Duration::from_millis(10), &mut retirement)
            .await
            .is_err()
    );
    let retiring = retiring
        .retain_if_current(seq)
        .await
        .expect_err("the store is not retained");
    drop(retiring);
    retirement.await;
}

/// Prepares one fenced commit whose write set dirties node 7.
fn prepare_commit_for(
    registry: &VectorCacheRegistry,
    handle: &ValidatedVectorGenerationHandle,
) -> VectorCachePendingCommit {
    let writes = super::super::commit::VectorCacheWriteSet::default();
    writes.dirty_rows_for(handle).mark_node_dirty(7);
    registry
        .prepare_commit(&writes.entries().pop().unwrap())
        .expect("a dirty write set is fenced")
}

/// Commit-fenced visibility, fence ownership, and unresolved-commit invalidation.
#[tokio::test]
async fn commit_fence_contracts() {
    let registry = VectorCacheRegistry::new(VectorCacheRole::Writer);
    let handle = validated(1);
    let identity = VectorCacheIdentity::from_validated(&handle);
    let budget = store::VectorMemoryAdmissionBudget::Unbounded;

    // A commit before admission shares its fence with the entry created later.
    let unadmitted = prepare_commit_for(&registry, &handle);
    let initial = reserve_initial(&registry, &handle, budget);
    assert!(
        initial
            .finish_published(store_at(&handle, 5, 7, b"pre-commit"))
            .await
    );
    assert!(matches!(
        registry.read_guard_for(&handle, 9),
        Err(VectorCacheReadGuardError::NotCurrent(
            VectorCacheStaleness::CommitInFlight
        ))
    ));
    unadmitted
        .resolve(VectorCacheCommitOutcome::MaybeApplied)
        .await;
    assert!(matches!(
        registry.read_guard_for(&handle, 9),
        Err(VectorCacheReadGuardError::NotCurrent(
            VectorCacheStaleness::UnevictedCommit
        ))
    ));

    // A refresh republishes; older snapshots stay rejected.
    let refresh = reserve_refresh(&registry, &handle, budget);
    let refresh = refresh
        .retain_if_current(9)
        .await
        .expect_err("the store is not retained");
    assert!(
        refresh
            .finish_published(store_at(&handle, 9, 7, b"current"))
            .await
    );
    let current = resident(&registry, &handle);
    assert!(matches!(
        registry.read_guard_for(&handle, 8),
        Err(VectorCacheReadGuardError::NotCurrent(
            VectorCacheStaleness::SnapshotSequence
        ))
    ));
    assert!(registry.read_guard_for(&handle, 12).is_ok());
    let refresh = reserve_refresh(&registry, &handle, budget);
    assert!(refresh.retain_if_current(12).await.is_ok());

    // Resolved commits evict and keep the store current; abandoned ones invalidate.
    prepare_commit_for(&registry, &handle)
        .resolve(VectorCacheCommitOutcome::MaybeApplied)
        .await;
    assert!(current.get_upper_vector(7).is_none());
    assert!(registry.read_guard_for(&handle, 12).is_ok());
    drop(prepare_commit_for(&registry, &handle));
    assert!(matches!(
        registry.read_guard_for(&handle, 12),
        Err(VectorCacheReadGuardError::NotCurrent(
            VectorCacheStaleness::UnevictedCommit
        ))
    ));

    // Writer sweeps release orphaned fences only; reader sweeps also release
    // inactive entries. Neither forgets a tombstone.
    let retired = validated(2);
    registry.retire(&retired).await;
    registry.sweep(DataScope::LegacyUnscoped, &std::collections::HashSet::new());
    assert!(registry.resident_guard_for(&handle).is_ok());
    assert!(matches!(
        registry.prepare_hydration(&retired, budget),
        Err(VectorCacheLifecycle::Closed)
    ));
    let reader = VectorCacheRegistry::new(VectorCacheRole::Reader);
    assert!(reader.publish_hydrated(&handle, store(&identity)).await);
    reader.retire(&retired).await;
    reader.sweep(DataScope::LegacyUnscoped, &std::collections::HashSet::new());
    assert!(matches!(
        reader.resident_guard_for(&handle),
        Err(VectorCacheReadGuardError::Absent)
    ));
    assert!(matches!(
        reader.prepare_hydration(&retired, budget),
        Err(VectorCacheLifecycle::Closed)
    ));

    // Vacant entries retire directly and never return to hydration.
    let vacant = validated(3);
    let initial = reserve_initial(&registry, &vacant, budget);
    drop(initial);
    assert!(matches!(
        registry.read_guard_for(&vacant, 0),
        Err(VectorCacheReadGuardError::Unavailable(
            VectorCacheLifecycle::Vacant
        ))
    ));
    registry.retire(&vacant).await;
    assert!(registry.forget_validated_closed(&vacant));
}

/// Storage outcomes resolve fenced commits: rejections release, the rest evict.
///
/// Every commit dirties node 7 of one published store. Pre-apply rejections
/// (an empty batch and a write-write conflict) keep it; a detached commit task
/// stopped by runtime shutdown invalidates without evicting; an error returned
/// after the batch may have applied evicts, yet the store stays unattachable
/// because the stopped commit was never evicted from it.
#[tokio::test]
async fn commit_outcome_contracts() {
    let db = slatedb::Db::open(
        "production-vector-cache-commit-outcomes",
        Arc::new(slatedb::object_store::memory::InMemory::new()),
    )
    .await
    .unwrap();
    let registry = VectorCacheRegistry::new(VectorCacheRole::Writer);
    let handle = validated(1);
    assert!(
        registry
            .publish_hydrated(&handle, store_at(&handle, 0, 7, b"cached"))
            .await
    );
    let resident = resident(&registry, &handle);
    let entry = registry.entry(&handle).unwrap();

    let empty = db.begin(slatedb::IsolationLevel::Snapshot).unwrap();
    assert!(crate::transaction::applied::commit(
        empty,
        super::super::commit::VectorCacheFences::from_iter([prepare_commit_for(
            &registry, &handle,
        )]),
    )
    .await
    .unwrap()
    .is_none());
    assert!(resident.get_upper_vector(7).is_some());
    assert_eq!(entry.pending_dirty.generation(), 0);
    assert!(registry.read_guard_for(&handle, u64::MAX).is_ok());

    let conflicted = db.begin(slatedb::IsolationLevel::Snapshot).unwrap();
    conflicted
        .put(b"fenced-key", Bytes::from_static(b"loser"))
        .unwrap();
    db.put(b"fenced-key", Bytes::from_static(b"winner"))
        .await
        .unwrap();
    let error = crate::transaction::applied::commit(
        conflicted,
        super::super::commit::VectorCacheFences::from_iter([prepare_commit_for(
            &registry, &handle,
        )]),
    )
    .await
    .unwrap_err();
    assert_eq!(error.kind(), slatedb::ErrorKind::Transaction);
    assert!(resident.get_upper_vector(7).is_some());
    assert_eq!(entry.pending_dirty.generation(), 0);

    // The detached task is spawned on a runtime that shuts down before it
    // runs, so the caller observes a stopped task instead of an outcome.
    let stopped = db.begin(slatedb::IsolationLevel::Snapshot).unwrap();
    stopped
        .put(b"fenced-key", Bytes::from_static(b"stopped"))
        .unwrap();
    let fences = super::super::commit::VectorCacheFences::from_iter([prepare_commit_for(
        &registry, &handle,
    )]);
    let commit = std::thread::spawn(move || {
        let runtime = tokio::runtime::Builder::new_current_thread()
            .enable_all()
            .build()
            .unwrap();
        let mut commit = Box::pin(crate::transaction::applied::commit(stopped, fences));
        assert!(runtime
            .block_on(async { futures::poll!(commit.as_mut()) })
            .is_pending());
        drop(runtime);
        commit
    })
    .join()
    .unwrap();
    let error = commit.await.unwrap_err();
    assert!(error
        .to_string()
        .contains("commit task stopped before resolving its participants"));
    assert!(resident.get_upper_vector(7).is_some());
    assert_eq!(entry.pending_dirty.generation(), 1);
    assert!(matches!(
        registry.read_guard_for(&handle, u64::MAX),
        Err(VectorCacheReadGuardError::NotCurrent(
            VectorCacheStaleness::UnevictedCommit
        ))
    ));

    let after_close = db.begin(slatedb::IsolationLevel::Snapshot).unwrap();
    after_close
        .put(b"fenced-key", Bytes::from_static(b"after-close"))
        .unwrap();
    db.close().await.unwrap();
    let error = crate::transaction::applied::commit(
        after_close,
        super::super::commit::VectorCacheFences::from_iter([prepare_commit_for(
            &registry, &handle,
        )]),
    )
    .await
    .unwrap_err();
    assert_ne!(error.kind(), slatedb::ErrorKind::Transaction);
    assert!(resident.get_upper_vector(7).is_none());
    assert_eq!(entry.pending_dirty.generation(), 2);
    assert!(matches!(
        registry.read_guard_for(&handle, u64::MAX),
        Err(VectorCacheReadGuardError::NotCurrent(
            VectorCacheStaleness::UnevictedCommit
        ))
    ));
}

/// Exercises cache identity, hydration, refresh, read-guard, and retirement arms.
#[tokio::test]
async fn identity_hydration_and_read_guard_contracts() {
    // A registry that never saw the identity's scope has nothing to forget.
    assert!(
        !VectorCacheRegistry::new(VectorCacheRole::Writer).forget_validated_closed(&validated(1))
    );
    let first = VectorCacheIdentity::from_validated(&validated(1));
    let same = VectorCacheIdentity::from_validated(&validated(1));
    let successor = VectorCacheIdentity::from_validated(&validated(2));
    assert_eq!(first, same);
    assert_ne!(first, successor);
    assert_eq!(
        first.generation(),
        crate::index_lifecycle::IndexGenerationId::initial()
    );
    assert_eq!(
        first.index_id(),
        crate::index_lifecycle::IndexId::new(7).unwrap()
    );
    assert_eq!(first.physical_index_id(), 70);
    assert_eq!(
        first.record_revision(),
        crate::index_lifecycle::IndexRevision::initial()
    );

    {
        let registry = Arc::new(VectorCacheRegistry::new(VectorCacheRole::Writer));
        let handle = validated(1);
        let identity = VectorCacheIdentity::from_validated(&handle);
        assert!(registry.publish_hydrated(&handle, store(&identity)).await);
        let entry = registry.entry(&handle).unwrap();
        let guard = registry.resident_guard_for(&handle).unwrap();
        assert_eq!(guard.identity(), entry.identity());
        let retirement_registry = Arc::clone(&registry);
        let retirement_handle = handle.clone();
        let retirement =
            tokio::spawn(async move { retirement_registry.retire(&retirement_handle).await });
        tokio::task::yield_now().await;
        assert_eq!(entry.lifecycle(), VectorCacheLifecycle::Retiring);
        assert!(matches!(
            registry.resident_guard_for(&handle),
            Err(VectorCacheReadGuardError::Unavailable(
                VectorCacheLifecycle::Retiring
            ))
        ));
        assert!(!retirement.is_finished());
        drop(guard);
        retirement.await.unwrap();
        assert_eq!(entry.lifecycle(), VectorCacheLifecycle::Closed);
        assert!(registry.resident_guard_for(&handle).is_err());
        registry.retire(&handle).await;
    }

    {
        let registry = Arc::new(VectorCacheRegistry::new(VectorCacheRole::Writer));
        let handle = validated(1);
        let identity = VectorCacheIdentity::from_validated(&handle);
        let initial = reserve_initial(
            &registry,
            &handle,
            store::VectorMemoryAdmissionBudget::Unbounded,
        );
        let entry = Arc::clone(&initial.entry);
        let retirement_registry = Arc::clone(&registry);
        let retirement_handle = handle.clone();
        let retirement =
            tokio::spawn(async move { retirement_registry.retire(&retirement_handle).await });
        tokio::task::yield_now().await;
        assert_eq!(entry.lifecycle(), VectorCacheLifecycle::Retiring);
        assert!(
            !initial
                .finish_published(store_at(&handle, 0, 9, b"stale"))
                .await
        );
        retirement.await.unwrap();
        assert!(Arc::ptr_eq(&entry, &registry.entry(&handle).unwrap()));
        assert!(matches!(
            registry.prepare_hydration(&handle, store::VectorMemoryAdmissionBudget::Unbounded),
            Err(VectorCacheLifecycle::Closed)
        ));
        assert!(registry.forget_closed(&identity));
        let replacement = reserve_initial(
            &registry,
            &handle,
            store::VectorMemoryAdmissionBudget::Unbounded,
        );
        assert!(!Arc::ptr_eq(&entry, &replacement.entry));
    }

    {
        let registry = VectorCacheRegistry::new(VectorCacheRole::Writer);
        let first = validated(1);
        let successor = validated(2);
        assert!(
            registry
                .publish_hydrated(&first, store(&VectorCacheIdentity::from_validated(&first)))
                .await
        );
        let first_entry = registry.entry(&first).unwrap();
        registry.retire(&first).await;
        let successor = reserve_initial(
            &registry,
            &successor,
            store::VectorMemoryAdmissionBudget::Unbounded,
        );
        assert_ne!(first_entry.identity(), successor.entry.identity());
        assert_eq!(first_entry.lifecycle(), VectorCacheLifecycle::Closed);
    }

    {
        let registry = VectorCacheRegistry::new(VectorCacheRole::Writer);
        let handle = validated(1);
        registry.retire(&handle).await;
        assert!(matches!(
            registry.prepare_hydration(&handle, store::VectorMemoryAdmissionBudget::Unbounded),
            Err(VectorCacheLifecycle::Closed)
        ));
        assert!(registry.forget_validated_closed(&handle));
    }

    {
        let registry = VectorCacheRegistry::new(VectorCacheRole::Writer);
        let handle = validated(1);
        let identity = VectorCacheIdentity::from_validated(&handle);
        let mut builder =
            VectorMemoryStoreBuilder::new(identity.scope(), identity.physical_index_id(), 0);
        builder.insert_simhash(7, crate::search::vector::simhash::SimHash::from_bits(11));
        builder.insert_upper_vector(7, Bytes::from_static(b"vector"));
        assert!(registry.publish_hydrated(&handle, builder.build()).await);
        let store = resident(&registry, &handle);
        let entry = registry.entry(&handle).unwrap();
        let writes = super::super::commit::VectorCacheWriteSet::default();
        writes.dirty_rows_for(&handle).mark_node_dirty(7);
        let write = writes.entries().pop().unwrap();
        let aborted = registry.prepare_commit(&write).unwrap();
        assert!(entry.pending_dirty.is_node_dirty(7));
        aborted.resolve(VectorCacheCommitOutcome::Rejected).await;
        assert!(!entry.pending_dirty.is_node_dirty(7));
        assert!(store.get_upper_vector(7).is_some());
        assert_eq!(entry.pending_dirty.generation(), 0);
        let committed = registry.prepare_commit(&write).unwrap();
        assert!(entry.pending_dirty.is_node_dirty(7));
        committed
            .resolve(VectorCacheCommitOutcome::MaybeApplied)
            .await;
        assert!(!entry.pending_dirty.is_node_dirty(7));
        assert!(store.get_simhash(7).is_none());
        assert!(store.get_upper_vector(7).is_none());
        assert_eq!(entry.pending_dirty.generation(), 1);
    }

    {
        let registry = VectorCacheRegistry::new(VectorCacheRole::Writer);
        let handle = validated(1);
        let identity = VectorCacheIdentity::from_validated(&handle);
        let mut builder =
            VectorMemoryStoreBuilder::new(identity.scope(), identity.physical_index_id(), 0);
        builder.insert_simhash(7, crate::search::vector::simhash::SimHash::from_bits(11));
        builder.insert_upper_vector(7, Bytes::from_static(b"vector"));
        builder.insert_upper_neighbors(2, 9, &[7]).unwrap();
        assert!(registry.publish_hydrated(&handle, builder.build()).await);
        let resident = resident(&registry, &handle);
        let entry = registry.entry(&handle).unwrap();
        let guard = registry.resident_guard_for(&handle).unwrap();

        let writes = super::super::commit::VectorCacheWriteSet::default();
        let dirty_rows = writes.dirty_rows_for(&handle);
        dirty_rows.mark_node_dirty(7);
        dirty_rows.mark_upper_neighbors_dirty(2, 9);
        let pending = registry
            .prepare_commit(&writes.entries().pop().unwrap())
            .unwrap();

        let retirement = registry.retire(&handle);
        tokio::pin!(retirement);
        assert!(
            tokio::time::timeout(std::time::Duration::from_millis(10), &mut retirement)
                .await
                .is_err()
        );
        assert_eq!(entry.lifecycle(), VectorCacheLifecycle::Retiring);
        pending
            .resolve(VectorCacheCommitOutcome::MaybeApplied)
            .await;
        assert!(resident.get_simhash(7).is_none());
        assert!(resident.get_upper_vector(7).is_none());
        assert!(resident.get_upper_neighbors_bytes(2, 9).is_none());
        drop(guard);
        retirement.await;
    }

    {
        let registry = VectorCacheRegistry::new(VectorCacheRole::Writer);
        let handle = validated(1);
        let initial = reserve_initial(
            &registry,
            &handle,
            store::VectorMemoryAdmissionBudget::Unbounded,
        );
        let writes = super::super::commit::VectorCacheWriteSet::default();
        writes.dirty_rows_for(&handle).mark_node_dirty(7);
        let pending = registry
            .prepare_commit(&writes.entries().pop().unwrap())
            .unwrap();

        let retirement = registry.retire(&handle);
        tokio::pin!(retirement);
        assert!(
            tokio::time::timeout(std::time::Duration::from_millis(10), &mut retirement)
                .await
                .is_err()
        );
        pending
            .resolve(VectorCacheCommitOutcome::MaybeApplied)
            .await;
        drop(initial);
        retirement.await;
    }

    {
        let registry = VectorCacheRegistry::new(VectorCacheRole::Writer);
        let handle = validated(1);
        assert!(
            registry
                .publish_hydrated(
                    &handle,
                    store(&VectorCacheIdentity::from_validated(&handle))
                )
                .await
        );
        let guard = registry.resident_guard_for(&handle).unwrap();

        let first_retirement = registry.retire(&handle);
        tokio::pin!(first_retirement);
        assert!(
            tokio::time::timeout(std::time::Duration::from_millis(10), &mut first_retirement,)
                .await
                .is_err()
        );
        let second_retirement = registry.retire(&handle);
        tokio::pin!(second_retirement);
        assert!(
            tokio::time::timeout(std::time::Duration::from_millis(10), &mut second_retirement,)
                .await
                .is_err()
        );
        drop(guard);
        first_retirement.await;
        second_retirement.await;
    }

    {
        let registry = VectorCacheRegistry::new(VectorCacheRole::Writer);
        let handle = validated(1);
        assert!(matches!(
            registry.resident_guard_for(&handle),
            Err(VectorCacheReadGuardError::Absent)
        ));
        let empty_writes = super::super::commit::VectorCacheWriteSet::default();
        let empty_write = empty_writes.dirty_rows_for(&handle);
        assert!(registry
            .prepare_commit(&empty_writes.entries().pop().unwrap())
            .is_none());
        empty_write.mark_node_dirty(7);
        let unadmitted = registry
            .prepare_commit(&empty_writes.entries().pop().unwrap())
            .expect("a commit before cache admission is still fenced");
        assert!(matches!(
            registry.read_guard_for(&handle, 0),
            Err(VectorCacheReadGuardError::Absent)
        ));
        unadmitted.resolve(VectorCacheCommitOutcome::Rejected).await;
        let identity = VectorCacheIdentity::from_validated(&handle);
        assert!(!registry.forget_closed(&identity));

        let initial = reserve_initial(
            &registry,
            &handle,
            store::VectorMemoryAdmissionBudget::Unbounded,
        );
        assert!(
            initial
                .finish_published(store_at(&handle, 1, 7, b"first"))
                .await
        );
        assert!(!registry.forget_closed(&identity));
        let old_guard = registry.resident_guard_for(&handle).unwrap();
        let refresh = reserve_refresh(
            &registry,
            &handle,
            store::VectorMemoryAdmissionBudget::Unbounded,
        );
        assert!(matches!(
            registry.prepare_hydration(&handle, store::VectorMemoryAdmissionBudget::Unbounded),
            Err(VectorCacheLifecycle::Ready)
        ));
        assert!(
            refresh
                .finish_published(store_at(&handle, 2, 7, b"second"))
                .await
        );
        assert_eq!(old_guard.store().visible_seq(), 1);
        assert_eq!(
            old_guard.store().get_upper_vector(7).unwrap().as_ref(),
            b"first"
        );
        let new_guard = registry.resident_guard_for(&handle).unwrap();
        assert_eq!(new_guard.store().visible_seq(), 2);
        assert_eq!(
            new_guard.store().get_upper_vector(7).unwrap().as_ref(),
            b"second"
        );

        let cancelled_refresh = reserve_refresh(
            &registry,
            &handle,
            store::VectorMemoryAdmissionBudget::Unbounded,
        );
        drop(cancelled_refresh);
        let stale_refresh = reserve_refresh(
            &registry,
            &handle,
            store::VectorMemoryAdmissionBudget::Unbounded,
        );
        assert!(
            !stale_refresh
                .finish_published(store_at(&handle, 1, 7, b"stale"))
                .await
        );

        let equal_refresh = reserve_refresh(
            &registry,
            &handle,
            store::VectorMemoryAdmissionBudget::Unbounded,
        );
        let equal =
            VectorMemoryStoreBuilder::new(DataScope::LegacyUnscoped, handle.physical_index_id(), 2)
                .build();
        assert!(equal_refresh.finish_published(equal).await);
        assert!(registry
            .resident_guard_for(&handle)
            .unwrap()
            .store()
            .get_upper_vector(7)
            .is_none());
        assert_eq!(
            new_guard.store().get_upper_vector(7).unwrap().as_ref(),
            b"second"
        );

        let dirty_refresh = reserve_refresh(
            &registry,
            &handle,
            store::VectorMemoryAdmissionBudget::Unbounded,
        );
        dirty_refresh.entry.pending_dirty.bump_generation();
        assert!(
            !dirty_refresh
                .finish_published(store_at(&handle, 3, 7, b"dirty"))
                .await
        );
    }

    {
        let registry = VectorCacheRegistry::new(VectorCacheRole::Writer);
        let handle = validated(1);
        let initial = reserve_initial(
            &registry,
            &handle,
            store::VectorMemoryAdmissionBudget::Unbounded,
        );
        drop(initial);
        assert!(!registry.forget_validated_closed(&handle));
        drop(reserve_initial(
            &registry,
            &handle,
            store::VectorMemoryAdmissionBudget::Unbounded,
        ));
    }

    {
        let registry = VectorCacheRegistry::new(VectorCacheRole::Writer);
        let handle = validated(1);
        let initial = reserve_initial(
            &registry,
            &handle,
            store::VectorMemoryAdmissionBudget::Unbounded,
        );
        initial.entry.pending_dirty.bump_generation();
        assert!(
            !initial
                .finish_published(store_at(&handle, 1, 7, b"stale"))
                .await
        );
        assert!(!registry.forget_validated_closed(&handle));
        drop(reserve_initial(
            &registry,
            &handle,
            store::VectorMemoryAdmissionBudget::Unbounded,
        ));
    }

    {
        let registry = VectorCacheRegistry::new(VectorCacheRole::Writer);
        let handle = validated(1);
        let initial = reserve_initial(
            &registry,
            &handle,
            store::VectorMemoryAdmissionBudget::Unbounded,
        );
        let retirement = registry.retire(&handle);
        tokio::pin!(retirement);
        assert!(
            tokio::time::timeout(std::time::Duration::from_millis(10), &mut retirement)
                .await
                .is_err()
        );
        drop(initial);
        retirement.await;
    }

    {
        let registry = VectorCacheRegistry::new(VectorCacheRole::Writer);
        let handle = validated(1);
        let initial = reserve_initial(
            &registry,
            &handle,
            store::VectorMemoryAdmissionBudget::Unbounded,
        );
        assert!(
            initial
                .finish_published(store(&VectorCacheIdentity::from_validated(&handle)))
                .await
        );
        let refresh = reserve_refresh(
            &registry,
            &handle,
            store::VectorMemoryAdmissionBudget::Unbounded,
        );
        let replacement = store_at(&handle, 2, 7, b"unpublished");
        let retirement = registry.retire(&handle);
        tokio::pin!(retirement);
        assert!(
            tokio::time::timeout(std::time::Duration::from_millis(10), &mut retirement)
                .await
                .is_err()
        );
        assert!(!refresh.finish_published(replacement).await);
        retirement.await;
        assert!(matches!(
            registry.resident_guard_for(&handle),
            Err(VectorCacheReadGuardError::Unavailable(
                VectorCacheLifecycle::Closed
            ))
        ));
    }

    {
        let registry = VectorCacheRegistry::new(VectorCacheRole::Writer);
        let handle = validated(1);
        let initial = reserve_initial(
            &registry,
            &handle,
            store::VectorMemoryAdmissionBudget::Unbounded,
        );
        assert!(
            initial
                .finish_published(store(&VectorCacheIdentity::from_validated(&handle)))
                .await
        );
        let refresh = reserve_refresh(
            &registry,
            &handle,
            store::VectorMemoryAdmissionBudget::Unbounded,
        );
        let retirement = registry.retire(&handle);
        tokio::pin!(retirement);
        assert!(
            tokio::time::timeout(std::time::Duration::from_millis(10), &mut retirement)
                .await
                .is_err()
        );
        drop(refresh);
        retirement.await;
    }

    {
        let registry = VectorCacheRegistry::new(VectorCacheRole::Writer);
        let handle = validated(1);
        let authority = cleanup_authority();
        assert!(
            registry
                .publish_hydrated(
                    &handle,
                    store(&VectorCacheIdentity::from_validated(&handle))
                )
                .await
        );
        assert!(!registry.forget_cleanup_generation(&authority));
        registry.retire_cleanup_generation(&authority).await;
        assert!(registry.forget_cleanup_generation(&authority));

        registry.retire_cleanup_generation(&authority).await;
        assert!(matches!(
            registry.prepare_hydration(&handle, store::VectorMemoryAdmissionBudget::Unbounded),
            Err(VectorCacheLifecycle::Closed)
        ));
        assert!(registry.forget_cleanup_generation(&authority));
    }
}

const SCOPE: DataScope = DataScope::LegacyUnscoped;

/// Matching Active and physical handles of one unpartitioned generation.
fn active_vector(
    index_id: u64,
    physical_index_id: u64,
) -> (ActiveIndexHandle, ValidatedVectorGenerationHandle) {
    let definition = ValidatedDynamicIndexDefinition::try_from(
        VectorIndexDefinition::new_node(
            "Document",
            "embedding",
            3,
            VectorDistanceMetric::Euclidean,
        )
        .expect("pin definition validates"),
    )
    .expect("pin definition converts to V2");
    let ValidatedDynamicIndexDefinition::Vector(vector) = &definition else {
        panic!("pin fixture constructs a vector definition");
    };
    let physical_index_id =
        VectorPhysicalIndexId::new(physical_index_id).expect("pin physical ID is non-zero");
    let descriptor = VectorGenerationDescriptor::for_definition(vector);
    let record = IndexRecordV2::building(
        IndexId::new(index_id).expect("pin index ID is non-zero"),
        definition,
        IndexRevision::initial(),
        PhysicalGeneration::Vector {
            generation: IndexGenerationId::initial(),
            layout: VectorPhysicalLayout::Unpartitioned { physical_index_id },
            descriptor,
        },
        IndexOperationId::new_v4(),
    )
    .expect("pin building record validates")
    .transition(IndexStateTransition::Activate)
    .expect("pin record activates");
    let active = ActiveIndexHandle::try_from_record(SCOPE, &record).expect("pin handle validates");
    let physical =
        ValidatedVectorGenerationHandle::try_from_active_current(&active, physical_index_id)
            .expect("pin physical handle matches its Active descriptor");
    (active, physical)
}

async fn put_upper_vector(db: &Db, physical_index_id: u64, node_id: u64, value: &'static [u8]) {
    let key = DataKey::Data {
        scope: SCOPE,
        kind: DataKeyKind::Vector(VectorKey::UpperVector(VectorUpperVectorKey::new(
            physical_index_id,
            node_id,
        ))),
    }
    .to_bytes();
    db.put(key, Bytes::from_static(value))
        .await
        .expect("pin row writes");
}

async fn hydrate(
    db: &Db,
    registry: &VectorCacheRegistry,
    active: Vec<ActiveIndexHandle>,
) -> Result<VectorCacheHydrationOutcome> {
    hydrate_active_generations(
        VectorCacheSnapshotSource::Writer(db),
        SCOPE,
        active,
        registry,
        VectorCacheHydrationBudget::Unbounded,
        None,
    )
    .await
}

/// The identity's lifecycle as a resident guard reports it; `None` is absent.
fn lifecycle(
    registry: &VectorCacheRegistry,
    handle: &ValidatedVectorGenerationHandle,
) -> Option<VectorCacheLifecycle> {
    match registry.resident_guard_for(handle) {
        Ok(_) => Some(VectorCacheLifecycle::Ready),
        Err(VectorCacheReadGuardError::Absent) => None,
        Err(VectorCacheReadGuardError::Unavailable(lifecycle)) => Some(lifecycle),
        Err(error) => panic!("a resident guard skips currency checks: {error}"),
    }
}

fn reserve(registry: &VectorCacheRegistry, handle: &ValidatedVectorGenerationHandle) -> impl Sized {
    registry.prepare_hydration(handle, VectorMemoryAdmissionBudget::Unbounded)
}

#[tokio::test]
async fn a_held_reservation_makes_passes_skip_its_identity() {
    let db = test_support::memory_db("cache-entry-pins-reservations").await;
    let registry = VectorCacheRegistry::default();
    let (active, handle) = active_vector(1, 11);
    put_upper_vector(&db, 11, 1, b"first").await;
    assert_eq!(lifecycle(&registry, &handle), None);
    assert_eq!(registry.estimated_bytes(), 0);

    let initial = reserve(&registry, &handle);
    assert_eq!(
        lifecycle(&registry, &handle),
        Some(VectorCacheLifecycle::Hydrating)
    );
    let duplicate = reserve(&registry, &handle);
    assert_eq!(
        hydrate(&db, &registry, vec![active.clone()]).await.unwrap(),
        VectorCacheHydrationOutcome::Settled
    );
    assert_eq!(
        lifecycle(&registry, &handle),
        Some(VectorCacheLifecycle::Hydrating),
        "a pass never hydrates an identity another owner reserved"
    );
    assert_eq!(registry.estimated_bytes(), 0);
    drop(duplicate);
    assert_eq!(
        lifecycle(&registry, &handle),
        Some(VectorCacheLifecycle::Hydrating),
        "a refused reservation releases nothing"
    );
    drop(initial);
    assert_eq!(
        lifecycle(&registry, &handle),
        Some(VectorCacheLifecycle::Vacant)
    );

    assert_eq!(
        hydrate(&db, &registry, vec![active.clone()]).await.unwrap(),
        VectorCacheHydrationOutcome::Settled
    );
    let first = registry.resident_guard_for(&handle).unwrap();
    assert_eq!(
        first.store().get_upper_vector(1).as_deref(),
        Some(b"first".as_slice())
    );
    assert!(first.store().estimated_bytes() > 0);
    assert_eq!(registry.estimated_bytes(), first.store().estimated_bytes());

    put_upper_vector(&db, 11, 2, b"second").await;
    let refresh = reserve(&registry, &handle);
    assert_eq!(
        lifecycle(&registry, &handle),
        Some(VectorCacheLifecycle::Ready),
        "a reserved refresh keeps the published store readable"
    );
    hydrate(&db, &registry, vec![active.clone()]).await.unwrap();
    assert!(
        Arc::ptr_eq(
            first.store(),
            registry.resident_guard_for(&handle).unwrap().store()
        ),
        "a pass skips an identity whose refresh is reserved elsewhere"
    );
    drop(refresh);
    hydrate(&db, &registry, vec![active]).await.unwrap();
    let second = registry.resident_guard_for(&handle).unwrap();
    assert!(!Arc::ptr_eq(first.store(), second.store()));
    assert!(second.store().get_upper_vector(2).is_some());
    assert!(
        first.store().get_upper_vector(2).is_none(),
        "a retained guard keeps its immutable store"
    );
}

#[tokio::test]
async fn retirement_drains_the_reservation_and_every_reader_then_tombstones() {
    let db = test_support::memory_db("cache-entry-pins-retirement").await;
    let registry = VectorCacheRegistry::default();
    let (active, handle) = active_vector(2, 21);
    put_upper_vector(&db, 21, 1, b"cached").await;
    hydrate(&db, &registry, vec![active.clone()]).await.unwrap();
    let reader = registry.resident_guard_for(&handle).unwrap();
    let store = Arc::clone(reader.store());
    let refresh = reserve(&registry, &handle);

    let mut retirement = Box::pin(registry.retire(&handle));
    assert!(futures::poll!(&mut retirement).is_pending());
    assert_eq!(
        lifecycle(&registry, &handle),
        Some(VectorCacheLifecycle::Retiring)
    );
    assert!(matches!(
        registry.read_guard_for(&handle, u64::MAX),
        Err(VectorCacheReadGuardError::Unavailable(
            VectorCacheLifecycle::Retiring
        ))
    ));
    assert_eq!(
        registry.estimated_bytes(),
        0,
        "a retiring store no longer counts as resident"
    );
    assert!(reader.store().get_upper_vector(1).is_some());
    hydrate(&db, &registry, vec![active.clone()]).await.unwrap();
    assert_eq!(
        lifecycle(&registry, &handle),
        Some(VectorCacheLifecycle::Retiring),
        "retirement refuses new reservations"
    );

    drop(reader);
    assert!(
        futures::poll!(&mut retirement).is_pending(),
        "retirement still waits for the reserved refresh"
    );
    drop(refresh);
    retirement.await;
    assert_eq!(
        lifecycle(&registry, &handle),
        Some(VectorCacheLifecycle::Closed)
    );
    assert_eq!(
        Arc::strong_count(&store),
        1,
        "closing releases the registry's store"
    );

    hydrate(&db, &registry, vec![active.clone()]).await.unwrap();
    assert_eq!(
        lifecycle(&registry, &handle),
        Some(VectorCacheLifecycle::Closed),
        "the tombstone blocks hydration until it is forgotten"
    );
    registry.retire(&handle).await;
    assert!(registry.forget_validated_closed(&handle));
    assert_eq!(lifecycle(&registry, &handle), None);
    hydrate(&db, &registry, vec![active]).await.unwrap();
    assert_eq!(
        lifecycle(&registry, &handle),
        Some(VectorCacheLifecycle::Ready)
    );
}

#[tokio::test]
async fn retirement_waits_for_readers_after_the_reservation_drains() {
    let db = test_support::memory_db("cache-entry-pins-retirement-order").await;
    let registry = VectorCacheRegistry::default();
    let (active, handle) = active_vector(3, 31);
    put_upper_vector(&db, 31, 1, b"cached").await;
    hydrate(&db, &registry, vec![active]).await.unwrap();
    let reader = registry.resident_guard_for(&handle).unwrap();
    let refresh = reserve(&registry, &handle);

    let mut retirement = Box::pin(registry.retire(&handle));
    assert!(futures::poll!(&mut retirement).is_pending());
    drop(refresh);
    assert!(
        futures::poll!(&mut retirement).is_pending(),
        "retirement still waits for the reader"
    );
    drop(reader);
    retirement.await;
    assert_eq!(
        lifecycle(&registry, &handle),
        Some(VectorCacheLifecycle::Closed)
    );
}

#[tokio::test]
async fn a_cancelled_retirement_stays_retiring_and_a_retry_closes() {
    let db = test_support::memory_db("cache-entry-pins-cancelled-retirement").await;
    let registry = VectorCacheRegistry::default();
    let (active, handle) = active_vector(4, 41);
    put_upper_vector(&db, 41, 1, b"cached").await;
    hydrate(&db, &registry, vec![active.clone()]).await.unwrap();
    let reader = registry.resident_guard_for(&handle).unwrap();

    let mut retirement = Box::pin(registry.retire(&handle));
    assert!(futures::poll!(&mut retirement).is_pending());
    drop(retirement);
    assert_eq!(
        lifecycle(&registry, &handle),
        Some(VectorCacheLifecycle::Retiring),
        "cancellation never reopens the entry"
    );
    hydrate(&db, &registry, vec![active]).await.unwrap();
    assert_eq!(
        lifecycle(&registry, &handle),
        Some(VectorCacheLifecycle::Retiring)
    );
    assert!(reader.store().get_upper_vector(1).is_some());

    drop(reader);
    registry.retire(&handle).await;
    assert_eq!(
        lifecycle(&registry, &handle),
        Some(VectorCacheLifecycle::Closed)
    );
}

#[tokio::test]
async fn concurrent_retirements_both_close_once_the_reader_drains() {
    let db = test_support::memory_db("cache-entry-pins-concurrent-retirement").await;
    let registry = VectorCacheRegistry::default();
    let (active, handle) = active_vector(5, 51);
    put_upper_vector(&db, 51, 1, b"cached").await;
    hydrate(&db, &registry, vec![active]).await.unwrap();
    let reader = registry.resident_guard_for(&handle).unwrap();

    let mut first = Box::pin(registry.retire(&handle));
    let mut second = Box::pin(registry.retire(&handle));
    assert!(futures::poll!(&mut first).is_pending());
    assert!(futures::poll!(&mut second).is_pending());
    drop(reader);
    tokio::join!(first, second);
    assert_eq!(
        lifecycle(&registry, &handle),
        Some(VectorCacheLifecycle::Closed)
    );
}

#[tokio::test]
async fn a_retiring_store_still_evicts_resolved_commits() {
    let db = test_support::memory_db("cache-entry-pins-retiring-eviction").await;
    let registry = VectorCacheRegistry::default();
    let (active, handle) = active_vector(6, 61);
    put_upper_vector(&db, 61, 7, b"dirty").await;
    put_upper_vector(&db, 61, 8, b"clean").await;
    hydrate(&db, &registry, vec![active]).await.unwrap();
    let reader = registry.resident_guard_for(&handle).unwrap();
    let writes = VectorCacheWriteSet::default();
    writes.dirty_rows_for(&handle).mark_node_dirty(7);
    let pending = registry
        .prepare_commit(&writes.entries().pop().unwrap())
        .expect("a dirty write set is fenced");

    let mut retirement = Box::pin(registry.retire(&handle));
    assert!(futures::poll!(&mut retirement).is_pending());
    pending
        .resolve(VectorCacheCommitOutcome::MaybeApplied)
        .await;
    assert!(reader.store().get_upper_vector(7).is_none());
    assert!(reader.store().get_upper_vector(8).is_some());
    let store = Arc::clone(reader.store());
    drop(reader);
    retirement.await;
    assert_eq!(Arc::strong_count(&store), 1);
}

#[tokio::test]
async fn vacant_hydrating_and_unseen_identities_retire() {
    let registry = VectorCacheRegistry::default();

    let (_, hydrating) = active_vector(7, 71);
    let initial = reserve(&registry, &hydrating);
    let mut retirement = Box::pin(registry.retire(&hydrating));
    assert!(futures::poll!(&mut retirement).is_pending());
    assert_eq!(
        lifecycle(&registry, &hydrating),
        Some(VectorCacheLifecycle::Retiring)
    );
    drop(initial);
    retirement.await;
    assert_eq!(
        lifecycle(&registry, &hydrating),
        Some(VectorCacheLifecycle::Closed)
    );

    let (_, vacant) = active_vector(8, 81);
    drop(reserve(&registry, &vacant));
    assert_eq!(
        lifecycle(&registry, &vacant),
        Some(VectorCacheLifecycle::Vacant)
    );
    registry.retire(&vacant).await;
    assert_eq!(
        lifecycle(&registry, &vacant),
        Some(VectorCacheLifecycle::Closed)
    );

    let (_, unseen) = active_vector(9, 91);
    registry.retire(&unseen).await;
    assert_eq!(
        lifecycle(&registry, &unseen),
        Some(VectorCacheLifecycle::Closed)
    );
}

/// A load charges each row's bytes, an index entry per node and SimHash, and a
/// handle per slab chunk it opens: rows sharing a chunk, a row longer than a
/// chunk, an empty row that occupies none, and a row after a full chunk. A
/// bounded pass admits the longest scan prefix (SimHashes first) that fits.
#[tokio::test]
async fn a_load_charges_rows_index_entries_and_opened_chunks() {
    let db = test_support::memory_db("cache-entry-pins-charges").await;
    let (active, handle) = active_vector(12, 121);
    let simhash = DataKey::Data {
        scope: SCOPE,
        kind: DataKeyKind::Vector(VectorKey::SimHash(VectorSimHashKey::new(121, 1))),
    }
    .to_bytes();
    db.put(simhash, Bytes::copy_from_slice(&encode_simhash(0x5EED)))
        .await
        .unwrap();
    put_upper_vector(&db, 121, 1, &[1; 10]).await;
    put_upper_vector(&db, 121, 2, &[2; 20_000]).await;
    put_upper_vector(&db, 121, 3, b"").await;
    put_upper_vector(&db, 121, 4, &[4; 5]).await;

    let registry = VectorCacheRegistry::new(VectorCacheRole::Writer);
    hydrate(&db, &registry, vec![active.clone()]).await.unwrap();
    assert_eq!(registry.estimated_bytes(), 20_838);
    let guard = registry.resident_guard_for(&handle).unwrap();
    let store = guard.store();
    assert_eq!(store.estimated_bytes(), 20_838);
    assert_eq!(store.get_simhash(1).map(|hash| hash.bits()), Some(0x5EED));
    assert_eq!(store.get_upper_vector(1).as_deref(), Some(&[1; 10][..]));
    assert_eq!(store.get_upper_vector(2).as_deref(), Some(&[2; 20_000][..]));
    assert_eq!(store.get_upper_vector(3).as_deref(), Some(&[][..]));
    assert_eq!(store.get_upper_vector(4).as_deref(), Some(&[4; 5][..]));
    assert_eq!(store.get_upper_vector(5), None);

    let bounded = VectorCacheRegistry::new(VectorCacheRole::Writer);
    hydrate_active_generations(
        VectorCacheSnapshotSource::Writer(&db),
        SCOPE,
        vec![active],
        &bounded,
        VectorCacheHydrationBudget::Bounded(20_608),
        None,
    )
    .await
    .unwrap();
    assert_eq!(bounded.estimated_bytes(), 20_497);
    let guard = bounded.resident_guard_for(&handle).unwrap();
    assert!(guard.store().get_upper_vector(2).is_some());
    assert_eq!(
        guard.store().get_upper_vector(3),
        None,
        "the next row's index entry no longer fits"
    );
    assert_eq!(guard.store().get_upper_vector(4), None);
}

/// The registry keeps no reference to a store it replaced or retired, so the
/// last outside holder frees it.
#[tokio::test]
async fn replaced_and_retired_stores_are_released_by_the_registry() {
    let db = test_support::memory_db("cache-entry-pins-release").await;
    let registry = VectorCacheRegistry::default();
    let (active, handle) = active_vector(13, 131);
    put_upper_vector(&db, 131, 1, b"first").await;
    hydrate(&db, &registry, vec![active.clone()]).await.unwrap();
    let replaced = Arc::clone(registry.resident_guard_for(&handle).unwrap().store());

    put_upper_vector(&db, 131, 2, b"second").await;
    hydrate(&db, &registry, vec![active]).await.unwrap();
    let current = Arc::clone(registry.resident_guard_for(&handle).unwrap().store());
    assert!(!Arc::ptr_eq(&replaced, &current));
    assert_eq!(Arc::strong_count(&replaced), 1);
    assert!(
        replaced.get_upper_vector(1).is_some(),
        "a replaced store is never emptied in place"
    );

    registry.retire(&handle).await;
    assert_eq!(Arc::strong_count(&current), 1);
}

/// Kept as found: one target's load error ends the whole pass, so targets
/// sorted after it are not hydrated in that pass.
#[tokio::test]
async fn a_load_error_ends_the_pass_before_later_targets() {
    let db = test_support::memory_db("cache-entry-pins-load-error").await;
    let registry = VectorCacheRegistry::default();
    let (corrupt_active, corrupt) = active_vector(10, 101);
    let (later_active, later) = active_vector(11, 111);
    let mut malformed = DataKey::Data {
        scope: SCOPE,
        kind: DataKeyKind::Vector(VectorKey::MemoryPrefix(VectorMemoryPrefixKey::new(101))),
    }
    .to_bytes()
    .to_vec();
    malformed.push(0xFE);
    db.put(malformed, Bytes::from_static(b"malformed"))
        .await
        .unwrap();
    put_upper_vector(&db, 111, 1, b"valid").await;

    assert!(hydrate(
        &db,
        &registry,
        vec![later_active.clone(), corrupt_active.clone()]
    )
    .await
    .is_err());
    assert_eq!(
        lifecycle(&registry, &corrupt),
        Some(VectorCacheLifecycle::Vacant),
        "the failed load releases its reservation unpublished"
    );
    assert_eq!(
        lifecycle(&registry, &later),
        None,
        "the pass ends before the later target"
    );
}

fn validated_exact(
    scope: DataScope,
    index_id: u64,
    generation: u64,
    physical_index_id: u64,
    record_revision: u64,
) -> ValidatedVectorGenerationHandle {
    let identity = VectorGenerationIdentity::try_new(
        scope,
        index_id,
        format!("vector-cache-generation-{generation}"),
        physical_index_id,
        NonZeroU64::new(generation).unwrap(),
        record_revision,
        crate::index_lifecycle::IndexElementKind::Node,
        VectorDimension::try_new(3).unwrap(),
    )
    .unwrap();
    ValidatedVectorGenerationHandle::create_current::<Cosine>(identity).unwrap()
}

fn cleaning_authority() -> (
    ValidatedVectorCleanupAuthority,
    ValidatedVectorGenerationHandle,
) {
    let definition = crate::config::VectorIndexDefinition::new_node(
        "Document",
        "embedding",
        3,
        crate::search::vector::VectorDistanceMetric::Cosine,
    )
    .unwrap();
    let definition =
        crate::index_lifecycle::ValidatedVectorIndexDefinition::try_from_runtime(&definition)
            .unwrap();
    let build_operation = crate::index_lifecycle::IndexOperationId::new_v4();
    let active = crate::index_lifecycle::IndexRecordV2::building(
        crate::index_lifecycle::IndexId::new(7).unwrap(),
        crate::index_lifecycle::ValidatedDynamicIndexDefinition::Vector(definition.clone()),
        crate::index_lifecycle::IndexRevision::initial(),
        crate::index_lifecycle::PhysicalGeneration::Vector {
            generation: crate::index_lifecycle::IndexGenerationId::initial(),
            layout: crate::index_lifecycle::VectorPhysicalLayout::Unpartitioned {
                physical_index_id: crate::index_lifecycle::VectorPhysicalIndexId::new(70).unwrap(),
            },
            descriptor: crate::index_lifecycle::VectorGenerationDescriptor::for_definition(
                &definition,
            ),
        },
        build_operation,
    )
    .unwrap()
    .transition(crate::index_lifecycle::IndexStateTransition::Activate)
    .unwrap();
    let active_handle = crate::index_lifecycle::ActiveIndexHandle::try_from_record(
        DataScope::LegacyUnscoped,
        &active,
    )
    .unwrap();
    let generation = ValidatedVectorGenerationHandle::try_from_active::<Cosine>(
        &active_handle,
        crate::index_lifecycle::VectorPhysicalIndexId::new(70).unwrap(),
    )
    .unwrap();
    let drop_operation = crate::index_lifecycle::IndexOperationId::new_v4();
    let dropping = active
        .transition(crate::index_lifecycle::IndexStateTransition::BeginDrop {
            drop_operation_id: drop_operation,
        })
        .unwrap();
    let authority = ValidatedVectorCleanupAuthority::try_from_cleaning::<Cosine>(
        DataScope::LegacyUnscoped,
        &dropping,
        drop_operation,
    )
    .unwrap();
    (authority, generation)
}

/// Builds a store hydrated at `visible_seq` that caches `node_id` as `value`.
pub(super) fn store_at(
    handle: &ValidatedVectorGenerationHandle,
    visible_seq: u64,
    node_id: u64,
    value: &'static [u8],
) -> VectorMemoryStore {
    let mut store =
        VectorMemoryStoreBuilder::new(handle.scope(), handle.physical_index_id(), visible_seq);
    store.insert_upper_vector(node_id, Bytes::from_static(value));
    store.build()
}

/// The store `handle` publishes now, held outside any read guard.
pub(super) fn resident(
    registry: &VectorCacheRegistry,
    handle: &ValidatedVectorGenerationHandle,
) -> Arc<VectorMemoryStore> {
    Arc::clone(registry.resident_guard_for(handle).unwrap().store())
}

/// Prepares one commit whose write set dirties `node_id`.
fn prepare_dirty_commit(
    registry: &VectorCacheRegistry,
    handle: &ValidatedVectorGenerationHandle,
    node_id: u64,
) -> VectorCachePendingCommit {
    let writes = super::super::commit::VectorCacheWriteSet::default();
    writes.dirty_rows_for(handle).mark_node_dirty(node_id);
    registry
        .prepare_commit(&writes.entries().pop().unwrap())
        .expect("a non-empty write set is fenced")
}

/// Reserves the first hydration of an identity with no published store.
pub(super) fn reserve_initial(
    registry: &VectorCacheRegistry,
    handle: &ValidatedVectorGenerationHandle,
    admission: store::VectorMemoryAdmissionBudget,
) -> VectorCacheReservation {
    let Ok(initial) = registry.prepare_hydration(handle, admission) else {
        panic!("the identity must grant initial hydration");
    };
    assert_eq!(initial.entry.lifecycle(), VectorCacheLifecycle::Hydrating);
    initial
}

/// Reserves the single refresh of a ready identity.
pub(super) fn reserve_refresh(
    registry: &VectorCacheRegistry,
    handle: &ValidatedVectorGenerationHandle,
    admission: store::VectorMemoryAdmissionBudget,
) -> VectorCacheReservation {
    let Ok(refresh) = registry.prepare_hydration(handle, admission) else {
        panic!("a ready identity must grant one refresh");
    };
    assert_eq!(refresh.entry.lifecycle(), VectorCacheLifecycle::Ready);
    refresh
}

/// Publishes `store` through the production initial-hydration reservation.
async fn publish_initial(
    registry: &VectorCacheRegistry,
    handle: &ValidatedVectorGenerationHandle,
    store: VectorMemoryStore,
) -> bool {
    reserve_initial(
        registry,
        handle,
        store::VectorMemoryAdmissionBudget::Unbounded,
    )
    .finish_published(store)
    .await
}

/// Returns every identity whose commit fence the registry still holds.
fn fenced_identities(registry: &VectorCacheRegistry) -> HashSet<VectorCacheIdentity> {
    registry
        .state
        .read()
        .scopes
        .values()
        .flat_map(|scope| scope.fences.keys().cloned())
        .collect()
}

/// Returns the staleness that rejects a guard for `snapshot_seq`, if any.
fn staleness(
    registry: &VectorCacheRegistry,
    handle: &ValidatedVectorGenerationHandle,
    snapshot_seq: u64,
) -> Option<VectorCacheStaleness> {
    match registry.read_guard_for(handle, snapshot_seq) {
        Ok(_) => None,
        Err(VectorCacheReadGuardError::NotCurrent(staleness)) => Some(staleness),
        Err(error) => panic!("a ready store must be readable or not current: {error}"),
    }
}

#[test]
fn identity_is_full_descriptor_and_generation_specific() {
    let first = VectorCacheIdentity::from_validated(&validated(1));
    let same = VectorCacheIdentity::from_validated(&validated(1));
    let successor = VectorCacheIdentity::from_validated(&validated(2));
    let another_scope = VectorCacheIdentity::from_validated(&validated_exact(
        DataScope::Tenant(crate::encoding::keys::scope::TenantId::from_u128(1)),
        7,
        1,
        70,
        1,
    ));
    let another_index = VectorCacheIdentity::from_validated(&validated_exact(
        DataScope::LegacyUnscoped,
        8,
        1,
        70,
        1,
    ));
    let another_physical = VectorCacheIdentity::from_validated(&validated_exact(
        DataScope::LegacyUnscoped,
        7,
        1,
        71,
        1,
    ));
    let another_revision = VectorCacheIdentity::from_validated(&validated_exact(
        DataScope::LegacyUnscoped,
        7,
        1,
        70,
        2,
    ));

    assert_eq!(first, same);
    assert_ne!(first, successor);
    assert_ne!(first, another_scope);
    assert_ne!(first, another_index);
    assert_ne!(first, another_physical);
    assert_ne!(first, another_revision);
    assert_eq!(
        first.generation(),
        crate::index_lifecycle::IndexGenerationId::initial()
    );
    assert_eq!(
        first.index_id(),
        crate::index_lifecycle::IndexId::new(7).unwrap()
    );
    assert_eq!(first.physical_index_id(), 70);
    assert_eq!(
        first.record_revision(),
        crate::index_lifecycle::IndexRevision::initial()
    );
}

#[tokio::test]
async fn retirement_rejects_new_guards_and_waits_for_active_reader() {
    let registry = Arc::new(VectorCacheRegistry::default());
    let handle = validated(1);
    assert!(
        publish_initial(
            &registry,
            &handle,
            store(&VectorCacheIdentity::from_validated(&handle))
        )
        .await
    );
    let entry = registry.entry(&handle).unwrap();
    let guard = registry.resident_guard_for(&handle).unwrap();
    let retirement_registry = Arc::clone(&registry);
    let retirement_handle = handle.clone();
    let retirement =
        tokio::spawn(async move { retirement_registry.retire(&retirement_handle).await });

    tokio::task::yield_now().await;
    assert_eq!(entry.lifecycle(), VectorCacheLifecycle::Retiring);
    assert!(matches!(
        registry.resident_guard_for(&handle),
        Err(VectorCacheReadGuardError::Unavailable(
            VectorCacheLifecycle::Retiring
        ))
    ));
    assert!(!retirement.is_finished());
    drop(guard);

    retirement.await.unwrap();
    assert_eq!(entry.lifecycle(), VectorCacheLifecycle::Closed);
    assert!(registry.resident_guard_for(&handle).is_err());
}

#[tokio::test]
async fn generation_cleanup_fence_closes_late_hydration_until_post_commit_forget() {
    let registry = VectorCacheRegistry::default();
    let (authority, stale_active_generation) = cleaning_authority();

    registry.retire_cleanup_generation(&authority).await;
    assert_eq!(
        registry
            .prepare_hydration(
                &stale_active_generation,
                store::VectorMemoryAdmissionBudget::Unbounded
            )
            .err(),
        Some(VectorCacheLifecycle::Closed)
    );
    assert!(registry.forget_cleanup_generation(&authority));

    let reopened = reserve_initial(
        &registry,
        &stale_active_generation,
        store::VectorMemoryAdmissionBudget::Unbounded,
    );
    assert_eq!(reopened.entry.lifecycle(), VectorCacheLifecycle::Hydrating);
}

#[tokio::test]
async fn retiring_hydration_discards_store_and_closed_tombstone_blocks_reopen() {
    let registry = Arc::new(VectorCacheRegistry::default());
    let handle = validated(1);
    let identity = VectorCacheIdentity::from_validated(&handle);
    let initial = reserve_initial(
        &registry,
        &handle,
        store::VectorMemoryAdmissionBudget::Unbounded,
    );
    let entry = Arc::clone(&initial.entry);
    let retirement_registry = Arc::clone(&registry);
    let retirement_handle = handle.clone();
    let retirement =
        tokio::spawn(async move { retirement_registry.retire(&retirement_handle).await });

    tokio::task::yield_now().await;
    assert_eq!(entry.lifecycle(), VectorCacheLifecycle::Retiring);
    assert!(
        !initial
            .finish_published(store_at(&handle, 0, 9, b"stale"))
            .await
    );
    retirement.await.unwrap();

    assert_eq!(
        registry
            .prepare_hydration(&handle, store::VectorMemoryAdmissionBudget::Unbounded)
            .err(),
        Some(VectorCacheLifecycle::Closed)
    );
    assert!(Arc::ptr_eq(&entry, &registry.entry(&handle).unwrap()));
    assert!(registry.forget_closed(&identity));
    let replacement = reserve_initial(
        &registry,
        &handle,
        store::VectorMemoryAdmissionBudget::Unbounded,
    );
    assert!(!Arc::ptr_eq(&entry, &replacement.entry));
}

#[tokio::test]
async fn successor_generation_never_reuses_closed_predecessor_entry() {
    let registry = VectorCacheRegistry::default();
    let first = validated(1);
    let successor = validated(2);
    assert!(
        publish_initial(
            &registry,
            &first,
            store(&VectorCacheIdentity::from_validated(&first))
        )
        .await
    );
    let first_entry = registry.entry(&first).unwrap();
    registry.retire(&first).await;

    let successor_reservation = reserve_initial(
        &registry,
        &successor,
        store::VectorMemoryAdmissionBudget::Unbounded,
    );
    assert_ne!(
        first_entry.identity(),
        successor_reservation.entry.identity()
    );
    assert_eq!(first_entry.lifecycle(), VectorCacheLifecycle::Closed);
}

#[tokio::test]
async fn inactive_sweep_releases_entries_but_keeps_retirement_tombstones() {
    let registry = VectorCacheRegistry::default();
    let kept = validated(1);
    let released = validated(2);
    let retired = validated(3);
    let other_scope = validated_exact(
        DataScope::Tenant(crate::encoding::keys::scope::TenantId::from_u128(1)),
        7,
        1,
        70,
        1,
    );
    for handle in [&kept, &released, &other_scope] {
        assert!(
            publish_initial(
                &registry,
                handle,
                store(&VectorCacheIdentity::from_validated(handle))
            )
            .await
        );
    }
    registry.retire(&retired).await;
    let released_guard = registry.resident_guard_for(&released).unwrap();

    registry.sweep(
        DataScope::LegacyUnscoped,
        &HashSet::from([VectorCacheIdentity::from_validated(&kept)]),
    );

    assert!(registry.resident_guard_for(&kept).is_ok());
    assert!(matches!(
        registry.resident_guard_for(&released),
        Err(VectorCacheReadGuardError::Absent)
    ));
    assert!(
        registry.resident_guard_for(&other_scope).is_ok(),
        "the sweep is bounded to its own scope"
    );
    assert_eq!(
        registry
            .entry(&retired)
            .map(|tombstone| tombstone.lifecycle()),
        Some(VectorCacheLifecycle::Closed),
        "retirement tombstones survive the sweep"
    );
    assert_eq!(
        released_guard.store().visible_seq(),
        0,
        "a retained guard keeps its released store usable"
    );
    drop(released_guard);
}

#[tokio::test]
async fn sweeps_visit_only_their_own_scope_and_drop_emptied_scopes() {
    let registry = VectorCacheRegistry::new(VectorCacheRole::Writer);
    let tenant = DataScope::Tenant(crate::encoding::keys::scope::TenantId::from_u128(1));
    let unscoped = validated(1);
    let scoped = validated_exact(tenant, 7, 1, 70, 1);
    for handle in [&unscoped, &scoped] {
        prepare_dirty_commit(&registry, handle, 7)
            .resolve(VectorCacheCommitOutcome::Rejected)
            .await;
    }
    assert_eq!(
        fenced_identities(&registry).len(),
        2,
        "resolved commits leave one orphaned fence per scope"
    );

    registry.sweep(DataScope::LegacyUnscoped, &HashSet::new());
    assert_eq!(
        fenced_identities(&registry),
        HashSet::from([VectorCacheIdentity::from_validated(&scoped)]),
        "a sweep never visits another scope's fences"
    );
    assert!(
        !registry
            .state
            .read()
            .scopes
            .contains_key(&DataScope::LegacyUnscoped),
        "a scope left without entries or fences is dropped"
    );

    registry.sweep(tenant, &HashSet::new());
    assert!(registry.state.read().scopes.is_empty());
}

#[tokio::test]
async fn drop_before_admission_installs_closed_tombstone() {
    let registry = VectorCacheRegistry::default();
    let handle = validated(1);

    registry.retire(&handle).await;
    assert_eq!(
        registry
            .prepare_hydration(&handle, store::VectorMemoryAdmissionBudget::Unbounded)
            .err(),
        Some(VectorCacheLifecycle::Closed)
    );
    assert!(registry.forget_validated_closed(&handle));
}

#[tokio::test]
async fn pending_commit_fences_then_evicts_while_abort_publishes_nothing() {
    let registry = VectorCacheRegistry::default();
    let handle = validated(1);
    let identity = VectorCacheIdentity::from_validated(&handle);
    let mut builder =
        VectorMemoryStoreBuilder::new(identity.scope(), identity.physical_index_id(), 0);
    builder.insert_simhash(7, crate::search::vector::simhash::SimHash::from_bits(11));
    builder.insert_upper_vector(7, Bytes::from_static(b"vector"));
    assert!(publish_initial(&registry, &handle, builder.build()).await);
    let store = resident(&registry, &handle);
    let entry = registry.entry(&handle).unwrap();

    let writes = super::super::commit::VectorCacheWriteSet::default();
    writes.dirty_rows_for(&handle).mark_node_dirty(7);
    let write = writes.entries().pop().unwrap();
    let aborted = registry.prepare_commit(&write).unwrap();
    assert!(entry.pending_dirty.is_node_dirty(7));
    assert!(entry.pending_dirty.has_pending_commits());
    aborted.resolve(VectorCacheCommitOutcome::Rejected).await;
    assert!(!entry.pending_dirty.is_node_dirty(7));
    assert!(!entry.pending_dirty.has_pending_commits());
    assert!(store.get_upper_vector(7).is_some());
    assert_eq!(entry.pending_dirty.generation(), 0);

    let committed = registry.prepare_commit(&write).unwrap();
    assert!(entry.pending_dirty.is_node_dirty(7));
    committed
        .resolve(VectorCacheCommitOutcome::MaybeApplied)
        .await;
    assert!(!entry.pending_dirty.is_node_dirty(7));
    assert!(store.get_simhash(7).is_none());
    assert!(store.get_upper_vector(7).is_none());
    assert_eq!(entry.pending_dirty.generation(), 1);
}

#[tokio::test]
async fn hydration_reservations_publish_immutable_newer_stores_single_flight() {
    let registry = VectorCacheRegistry::default();
    let handle = validated(1);
    let initial = reserve_initial(
        &registry,
        &handle,
        store::VectorMemoryAdmissionBudget::Unbounded,
    );
    assert!(
        initial
            .finish_published(store_at(&handle, 1, 7, b"first"))
            .await
    );
    let old_guard = registry.resident_guard_for(&handle).unwrap();

    let refresh = reserve_refresh(
        &registry,
        &handle,
        store::VectorMemoryAdmissionBudget::Unbounded,
    );
    assert!(matches!(
        registry.prepare_hydration(&handle, store::VectorMemoryAdmissionBudget::Unbounded),
        Err(VectorCacheLifecycle::Ready)
    ));
    assert!(
        refresh
            .finish_published(store_at(&handle, 2, 7, b"second"))
            .await
    );

    assert_eq!(old_guard.store().visible_seq(), 1);
    assert_eq!(
        old_guard.store().get_upper_vector(7).unwrap().as_ref(),
        b"first"
    );
    let new_guard = registry.resident_guard_for(&handle).unwrap();
    assert_eq!(new_guard.store().visible_seq(), 2);
    assert_eq!(
        new_guard.store().get_upper_vector(7).unwrap().as_ref(),
        b"second"
    );
    let equal_refresh = reserve_refresh(
        &registry,
        &handle,
        store::VectorMemoryAdmissionBudget::Unbounded,
    );
    let equal =
        VectorMemoryStoreBuilder::new(DataScope::LegacyUnscoped, handle.physical_index_id(), 2)
            .build();
    assert!(equal_refresh.finish_published(equal).await);
    assert!(registry
        .resident_guard_for(&handle)
        .unwrap()
        .store()
        .get_upper_vector(7)
        .is_none());
    assert_eq!(
        new_guard.store().get_upper_vector(7).unwrap().as_ref(),
        b"second"
    );
}

#[tokio::test]
async fn commit_generation_changes_discard_initial_and_refresh_hydration() {
    let registry = VectorCacheRegistry::default();
    let handle = validated(1);
    let initial = reserve_initial(
        &registry,
        &handle,
        store::VectorMemoryAdmissionBudget::Unbounded,
    );
    initial.entry.pending_dirty.bump_generation();
    assert!(
        !initial
            .finish_published(store_at(&handle, 1, 7, b"stale"))
            .await
    );
    assert_eq!(
        registry
            .entry(&handle)
            .map(|discarded| discarded.lifecycle()),
        Some(VectorCacheLifecycle::Vacant)
    );
    assert!(
        !registry.forget_validated_closed(&handle),
        "a discarded hydration is not a retirement tombstone"
    );

    let initial = reserve_initial(
        &registry,
        &handle,
        store::VectorMemoryAdmissionBudget::Unbounded,
    );
    assert!(
        initial
            .finish_published(store_at(&handle, 2, 7, b"resident"))
            .await
    );
    let published = resident(&registry, &handle);
    let refresh = reserve_refresh(
        &registry,
        &handle,
        store::VectorMemoryAdmissionBudget::Unbounded,
    );
    refresh.entry.pending_dirty.bump_generation();
    assert!(
        !refresh
            .finish_published(store_at(&handle, 3, 7, b"stale-refresh"))
            .await
    );
    assert!(Arc::ptr_eq(
        registry.resident_guard_for(&handle).unwrap().store(),
        &published
    ));
}

#[test]
fn dropped_initial_hydration_returns_the_entry_to_vacant() {
    let registry = VectorCacheRegistry::default();
    let handle = validated(1);
    let initial = reserve_initial(
        &registry,
        &handle,
        store::VectorMemoryAdmissionBudget::Unbounded,
    );
    let entry = Arc::clone(&initial.entry);
    drop(initial);

    assert_eq!(entry.lifecycle(), VectorCacheLifecycle::Vacant);
    assert!(matches!(
        registry.resident_guard_for(&handle),
        Err(VectorCacheReadGuardError::Unavailable(
            VectorCacheLifecycle::Vacant
        ))
    ));
    assert_eq!(entry.estimated_bytes(), 0);
    assert!(!registry.forget_validated_closed(&handle));
    let retry = reserve_initial(
        &registry,
        &handle,
        store::VectorMemoryAdmissionBudget::Unbounded,
    );
    assert!(matches!(
        registry.prepare_hydration(&handle, store::VectorMemoryAdmissionBudget::Unbounded),
        Err(VectorCacheLifecycle::Hydrating)
    ));
    drop(retry);
}

#[tokio::test]
async fn retirement_waits_for_refresh_and_discards_its_unpublished_store() {
    let registry = VectorCacheRegistry::default();
    let handle = validated(1);
    let initial = reserve_initial(
        &registry,
        &handle,
        store::VectorMemoryAdmissionBudget::Unbounded,
    );
    let first =
        VectorMemoryStoreBuilder::new(DataScope::LegacyUnscoped, handle.physical_index_id(), 1)
            .build();
    assert!(initial.finish_published(first).await);
    let refresh = reserve_refresh(
        &registry,
        &handle,
        store::VectorMemoryAdmissionBudget::Unbounded,
    );
    let replacement = store_at(&handle, 2, 7, b"unpublished");
    let retirement = registry.retire(&handle);
    tokio::pin!(retirement);
    assert!(
        tokio::time::timeout(std::time::Duration::from_millis(10), &mut retirement)
            .await
            .is_err()
    );

    assert!(!refresh.finish_published(replacement).await);
    retirement.await;
    assert!(matches!(
        registry.resident_guard_for(&handle),
        Err(VectorCacheReadGuardError::Unavailable(
            VectorCacheLifecycle::Closed
        ))
    ));
}

#[tokio::test]
async fn exact_sequence_visibility_attaches_only_the_hydrated_sequence() {
    let registry = VectorCacheRegistry::default();
    let handle = validated(1);
    assert!(publish_initial(&registry, &handle, store_at(&handle, 5, 7, b"cached")).await);

    assert_eq!(staleness(&registry, &handle, 5), None);
    assert_eq!(
        staleness(&registry, &handle, 4),
        Some(VectorCacheStaleness::SnapshotSequence)
    );
    assert_eq!(
        staleness(&registry, &handle, 6),
        Some(VectorCacheStaleness::SnapshotSequence),
        "without commit fences a newer snapshot may see rows the store lacks"
    );
    let refresh = reserve_refresh(
        &registry,
        &handle,
        store::VectorMemoryAdmissionBudget::Unbounded,
    );
    assert!(refresh.retain_if_current(5).await.is_ok());
    let refresh = reserve_refresh(
        &registry,
        &handle,
        store::VectorMemoryAdmissionBudget::Unbounded,
    );
    assert!(
        refresh.retain_if_current(6).await.is_err(),
        "a newer exact sequence always rehydrates"
    );
}

#[tokio::test]
async fn commit_fenced_visibility_requires_an_older_store_and_a_quiet_evicted_fence() {
    let registry = VectorCacheRegistry::new(VectorCacheRole::Writer);
    let handle = validated(1);
    let mut builder = VectorMemoryStoreBuilder::new(handle.scope(), handle.physical_index_id(), 5);
    builder.insert_upper_vector(7, Bytes::from_static(b"stale"));
    builder.insert_upper_vector(8, Bytes::from_static(b"untouched"));
    assert!(publish_initial(&registry, &handle, builder.build()).await);
    let resident = resident(&registry, &handle);

    assert_eq!(
        staleness(&registry, &handle, 4),
        Some(VectorCacheStaleness::SnapshotSequence)
    );
    assert_eq!(staleness(&registry, &handle, 5), None);
    assert_eq!(
        staleness(&registry, &handle, 9),
        None,
        "writes that pass no vector fence keep an older store current"
    );

    let rejected = prepare_dirty_commit(&registry, &handle, 7);
    assert_eq!(
        staleness(&registry, &handle, 9),
        Some(VectorCacheStaleness::CommitInFlight)
    );
    rejected.resolve(VectorCacheCommitOutcome::Rejected).await;
    assert_eq!(staleness(&registry, &handle, 9), None);
    assert!(resident.get_upper_vector(7).is_some());

    let applied = prepare_dirty_commit(&registry, &handle, 7);
    assert_eq!(
        staleness(&registry, &handle, 9),
        Some(VectorCacheStaleness::CommitInFlight)
    );
    applied
        .resolve(VectorCacheCommitOutcome::MaybeApplied)
        .await;
    let guard = registry
        .read_guard_for(&handle, 9)
        .expect("an evicted store stays current for newer snapshots");
    assert!(guard.store().get_upper_vector(7).is_none());
    assert!(guard.store().get_upper_vector(8).is_some());
    drop(guard);

    let second = prepare_dirty_commit(&registry, &handle, 8);
    second.resolve(VectorCacheCommitOutcome::MaybeApplied).await;
    assert_eq!(
        staleness(&registry, &handle, 9),
        None,
        "consecutive evictions keep advancing the store's evicted generation"
    );
    assert!(resident.get_upper_vector(8).is_none());
}

#[tokio::test]
async fn unresolved_commit_drop_invalidates_until_a_refresh_rehydrates() {
    let registry = VectorCacheRegistry::new(VectorCacheRole::Writer);
    let handle = validated(1);
    assert!(publish_initial(&registry, &handle, store_at(&handle, 5, 7, b"maybe-stale")).await);
    let resident = resident(&registry, &handle);

    let abandoned = prepare_dirty_commit(&registry, &handle, 7);
    drop(abandoned);

    assert_eq!(
        staleness(&registry, &handle, 9),
        Some(VectorCacheStaleness::UnevictedCommit),
        "an unobserved outcome may have changed rows the store still holds"
    );
    let refresh = reserve_refresh(
        &registry,
        &handle,
        store::VectorMemoryAdmissionBudget::Unbounded,
    );
    let refresh = refresh
        .retain_if_current(9)
        .await
        .expect_err("the store is not retained");
    assert!(
        refresh
            .finish_published(store_at(&handle, 9, 7, b"fresh"))
            .await
    );
    let guard = registry.read_guard_for(&handle, 9).unwrap();
    assert_eq!(
        guard.store().get_upper_vector(7).as_deref(),
        Some(b"fresh".as_slice())
    );
    assert_eq!(
        staleness(&registry, &handle, 8),
        Some(VectorCacheStaleness::SnapshotSequence)
    );
    assert_eq!(
        resident.get_upper_vector(7).as_deref(),
        Some(b"maybe-stale".as_slice()),
        "the superseded store is never attached again"
    );
}

#[tokio::test]
async fn resolve_cancelled_before_the_publication_lock_invalidates_conservatively() {
    use futures::FutureExt;

    let registry = VectorCacheRegistry::new(VectorCacheRole::Writer);
    let handle = validated(1);
    assert!(publish_initial(&registry, &handle, store_at(&handle, 5, 7, b"pre-commit")).await);
    let resident = resident(&registry, &handle);
    let applied = prepare_dirty_commit(&registry, &handle, 7);
    let fence = Arc::clone(&applied.fence);

    let publication = fence.lock_publish().await;
    assert!(
        applied
            .resolve(VectorCacheCommitOutcome::MaybeApplied)
            .now_or_never()
            .is_none(),
        "resolution waits for the held publication lock and is then dropped"
    );
    drop(publication);

    assert!(!fence.has_pending_commits());
    assert_eq!(
        resident.get_upper_vector(7).as_deref(),
        Some(b"pre-commit".as_slice()),
        "the cancelled resolution evicted nothing"
    );
    assert_eq!(
        staleness(&registry, &handle, 9),
        Some(VectorCacheStaleness::UnevictedCommit),
        "an applied commit whose eviction never ran must not expose its stale rows"
    );
}

#[tokio::test]
async fn commit_fenced_refresh_retains_across_sequences_until_a_commit_resolves() {
    let registry = VectorCacheRegistry::new(VectorCacheRole::Writer);
    let handle = validated(1);
    assert!(publish_initial(&registry, &handle, store_at(&handle, 3, 7, b"resident")).await);
    let resident = resident(&registry, &handle);

    let refresh = reserve_refresh(
        &registry,
        &handle,
        store::VectorMemoryAdmissionBudget::Unbounded,
    );
    assert_eq!(
        refresh.retain_if_current(10).await.ok(),
        Some(resident.estimated_bytes()),
        "non-vector commits advance the snapshot without forcing a rescan"
    );
    assert!(Arc::ptr_eq(
        registry.read_guard_for(&handle, 10).unwrap().store(),
        &resident
    ));

    prepare_dirty_commit(&registry, &handle, 9)
        .resolve(VectorCacheCommitOutcome::MaybeApplied)
        .await;
    let refresh = reserve_refresh(
        &registry,
        &handle,
        store::VectorMemoryAdmissionBudget::Unbounded,
    );
    let refresh = refresh
        .retain_if_current(10)
        .await
        .expect_err("a resolved vector commit may have added rows, so the store is rescanned");
    assert!(
        refresh
            .finish_published(store_at(&handle, 10, 9, b"added"))
            .await
    );
    let refresh = reserve_refresh(
        &registry,
        &handle,
        store::VectorMemoryAdmissionBudget::Unbounded,
    );
    assert!(refresh.retain_if_current(12).await.is_ok());
}

#[tokio::test]
async fn commit_prepared_before_admission_discards_a_crossing_initial_hydration() {
    let registry = VectorCacheRegistry::new(VectorCacheRole::Writer);
    let handle = validated(1);
    let pending = prepare_dirty_commit(&registry, &handle, 7);
    assert!(matches!(
        registry.resident_guard_for(&handle),
        Err(VectorCacheReadGuardError::Absent)
    ));

    let initial = reserve_initial(
        &registry,
        &handle,
        store::VectorMemoryAdmissionBudget::Unbounded,
    );
    assert!(
        Arc::ptr_eq(&initial.entry.pending_dirty, &pending.fence),
        "an entry created after the commit adopts the commit's fence"
    );
    let crossed = store_at(&handle, 1, 7, b"pre-commit");
    pending
        .resolve(VectorCacheCommitOutcome::MaybeApplied)
        .await;

    assert!(!initial.finish_published(crossed).await);
    assert!(publish_initial(&registry, &handle, store_at(&handle, 2, 7, b"post-commit")).await);
    let guard = registry.read_guard_for(&handle, 2).unwrap();
    assert_eq!(
        guard.store().get_upper_vector(7).as_deref(),
        Some(b"post-commit".as_slice())
    );
}

#[tokio::test]
async fn store_published_during_an_unadmitted_commit_waits_for_a_refresh() {
    let registry = VectorCacheRegistry::new(VectorCacheRole::Writer);
    let handle = validated(1);
    let pending = prepare_dirty_commit(&registry, &handle, 7);
    assert!(
        publish_initial(&registry, &handle, store_at(&handle, 1, 7, b"pre-commit")).await,
        "publication before the commit resolves observes an unchanged generation"
    );
    assert_eq!(
        staleness(&registry, &handle, 5),
        Some(VectorCacheStaleness::CommitInFlight)
    );

    pending
        .resolve(VectorCacheCommitOutcome::MaybeApplied)
        .await;

    assert_eq!(
        staleness(&registry, &handle, 5),
        Some(VectorCacheStaleness::UnevictedCommit),
        "the commit had no entry to evict from, so the store is never proven current"
    );
    let refresh = reserve_refresh(
        &registry,
        &handle,
        store::VectorMemoryAdmissionBudget::Unbounded,
    );
    let refresh = refresh
        .retain_if_current(5)
        .await
        .expect_err("the store is not retained");
    assert!(
        refresh
            .finish_published(store_at(&handle, 5, 7, b"post-commit"))
            .await
    );
    assert_eq!(staleness(&registry, &handle, 5), None);
}

#[tokio::test]
async fn store_superseded_while_a_commit_is_pending_is_never_attached_again() {
    let registry = VectorCacheRegistry::new(VectorCacheRole::Writer);
    let handle = validated(1);
    assert!(publish_initial(&registry, &handle, store_at(&handle, 1, 7, b"old")).await);
    let superseded = resident(&registry, &handle);
    let earlier_reader = registry.read_guard_for(&handle, 1).unwrap();

    let pending = prepare_dirty_commit(&registry, &handle, 7);
    let refresh = reserve_refresh(
        &registry,
        &handle,
        store::VectorMemoryAdmissionBudget::Unbounded,
    );
    assert!(
        refresh
            .finish_published(store_at(&handle, 3, 7, b"new"))
            .await,
        "a refresh finishing before the commit resolves may publish"
    );
    let replacement = resident(&registry, &handle);
    assert_eq!(
        staleness(&registry, &handle, 3),
        Some(VectorCacheStaleness::CommitInFlight),
        "no reader may attach either store while the commit is unresolved"
    );
    pending
        .resolve(VectorCacheCommitOutcome::MaybeApplied)
        .await;

    let later_reader = registry.read_guard_for(&handle, 3).unwrap();
    assert!(Arc::ptr_eq(later_reader.store(), &replacement));
    assert!(
        replacement.get_upper_vector(7).is_none(),
        "the commit evicts from the store that is resident when it resolves"
    );
    assert!(
        Arc::ptr_eq(earlier_reader.store(), &superseded),
        "a reader whose snapshot precedes the commit keeps its immutable store"
    );
    assert_eq!(
        staleness(&registry, &handle, 2),
        Some(VectorCacheStaleness::SnapshotSequence),
        "the superseded store can no longer be granted to any snapshot"
    );
}

#[tokio::test]
async fn refresh_reserved_before_a_commit_resolves_is_discarded() {
    let registry = VectorCacheRegistry::new(VectorCacheRole::Writer);
    let handle = validated(1);
    assert!(publish_initial(&registry, &handle, store_at(&handle, 1, 7, b"old")).await);
    let resident = resident(&registry, &handle);
    let pending = prepare_dirty_commit(&registry, &handle, 7);
    let refresh = reserve_refresh(
        &registry,
        &handle,
        store::VectorMemoryAdmissionBudget::Unbounded,
    );
    let crossed = store_at(&handle, 2, 7, b"crossed");

    pending
        .resolve(VectorCacheCommitOutcome::MaybeApplied)
        .await;

    assert!(!refresh.finish_published(crossed).await);
    assert!(Arc::ptr_eq(
        registry.read_guard_for(&handle, 2).unwrap().store(),
        &resident
    ));
    assert!(resident.get_upper_vector(7).is_none());
}

#[tokio::test]
async fn commit_fences_outlive_replaced_entries_and_are_pruned_once_orphaned() {
    let registry = VectorCacheRegistry::new(VectorCacheRole::Reader);
    let handle = validated(1);
    let identity = VectorCacheIdentity::from_validated(&handle);
    assert!(publish_initial(&registry, &handle, store_at(&handle, 1, 7, b"old")).await);
    let pending = prepare_dirty_commit(&registry, &handle, 7);

    registry.sweep(DataScope::LegacyUnscoped, &HashSet::new());
    assert!(matches!(
        registry.resident_guard_for(&handle),
        Err(VectorCacheReadGuardError::Absent)
    ));
    assert!(
        fenced_identities(&registry).contains(&identity),
        "an unresolved commit keeps its fence after the entry is released"
    );
    let initial = reserve_initial(
        &registry,
        &handle,
        store::VectorMemoryAdmissionBudget::Unbounded,
    );
    assert!(Arc::ptr_eq(&initial.entry.pending_dirty, &pending.fence));
    pending
        .resolve(VectorCacheCommitOutcome::MaybeApplied)
        .await;
    assert!(
        !initial
            .finish_published(store_at(&handle, 1, 7, b"crossed"))
            .await,
        "the replacement entry observes the commit through the shared fence"
    );

    registry.sweep(DataScope::LegacyUnscoped, &HashSet::new());
    assert!(fenced_identities(&registry).is_empty());

    let registry = VectorCacheRegistry::new(VectorCacheRole::Writer);
    let kept = validated(2);
    assert!(publish_initial(&registry, &kept, store_at(&kept, 1, 7, b"kept")).await);
    let unadmitted = validated(3);
    let pending = prepare_dirty_commit(&registry, &unadmitted, 7);
    registry.sweep(DataScope::LegacyUnscoped, &HashSet::new());
    assert_eq!(fenced_identities(&registry).len(), 2);
    pending.resolve(VectorCacheCommitOutcome::Rejected).await;
    registry.sweep(DataScope::LegacyUnscoped, &HashSet::new());
    assert!(
        registry.resident_guard_for(&kept).is_ok(),
        "writer sweeps never release entries"
    );
    assert_eq!(
        fenced_identities(&registry),
        HashSet::from([VectorCacheIdentity::from_validated(&kept)])
    );
}

#[tokio::test]
async fn forgetting_tombstones_releases_fences_not_held_by_unresolved_commits() {
    let registry = VectorCacheRegistry::new(VectorCacheRole::Writer);
    let handle = validated(1);
    let identity = VectorCacheIdentity::from_validated(&handle);
    let pending = prepare_dirty_commit(&registry, &handle, 7);
    registry.retire(&handle).await;
    assert!(registry.forget_closed(&identity));
    assert!(fenced_identities(&registry).contains(&identity));
    pending.resolve(VectorCacheCommitOutcome::Rejected).await;

    registry.retire(&handle).await;
    assert!(registry.forget_closed(&identity));
    assert!(fenced_identities(&registry).is_empty());

    let (authority, generation) = cleaning_authority();
    assert!(publish_initial(&registry, &generation, store_at(&generation, 1, 7, b"x")).await);
    registry.retire_cleanup_generation(&authority).await;
    assert!(registry.forget_cleanup_generation(&authority));
    assert!(fenced_identities(&registry).is_empty());
}

#[tokio::test]
async fn vacant_entries_retire_directly_to_closed() {
    let registry = VectorCacheRegistry::default();
    let handle = validated(1);
    let initial = reserve_initial(
        &registry,
        &handle,
        store::VectorMemoryAdmissionBudget::Unbounded,
    );
    let entry = Arc::clone(&initial.entry);
    drop(initial);
    assert_eq!(entry.lifecycle(), VectorCacheLifecycle::Vacant);

    registry.retire(&handle).await;
    assert_eq!(entry.lifecycle(), VectorCacheLifecycle::Closed);
    assert!(matches!(
        registry.prepare_hydration(&handle, store::VectorMemoryAdmissionBudget::Unbounded),
        Err(VectorCacheLifecycle::Closed)
    ));
    assert!(registry.forget_validated_closed(&handle));
}
