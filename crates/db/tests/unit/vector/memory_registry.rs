//! Production-codec contracts for the vector memory-registry state machine.
//!
//! This module is attached as a test child of the production registry
//! module, which gives the scenarios access to private state-machine boundaries
//! without widening the default crate API. The contracts exercise the real
//! registry, descriptor identity, memory store, and write-cache types; they
//! create no alternate codec or persistence path.

use std::num::NonZeroU64;

use bytes::Bytes;

use crate::config::VectorIndexDefinition;
use crate::index_lifecycle::{
    IndexGenerationId, IndexId, IndexOperationId, IndexRecordV2, IndexRevision,
    IndexStateTransition, PhysicalGeneration, ValidatedDynamicIndexDefinition,
    VectorGenerationDescriptor, VectorPhysicalIndexId, VectorPhysicalLayout,
};
use crate::search::vector::distance::Cosine;
use crate::search::vector::{
    ValidatedVectorCleanupAuthority, VectorDimension, VectorDistanceMetric,
    VectorGenerationIdentity,
};

use super::tests::{reserve_initial, reserve_refresh};
use super::*;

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

/// Builds an unpublished store whose identity is derived from the descriptor.
///
/// Callers must publish it through a hydration or refresh guard; dropping or
/// rejecting that guard verifies that unpublished cache contents are cleared.
fn store(identity: &VectorCacheIdentity) -> Arc<VectorMemoryStore> {
    Arc::new(VectorMemoryStore::new(
        identity.scope(),
        identity.physical_index_id(),
        0,
    ))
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
    let resident = store(&VectorCacheIdentity::from_validated(&handle));
    let seq = resident.visible_seq();
    assert!(initial.finish(resident.clone()).await);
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
    assert!(!refresh.finish(stale).await);
    let retry = reserve_refresh(&registry, &handle, budget);
    // Even with a matching snapshot and reservation generation, the published
    // store's older dirty generation prevents retention.
    let retry = retry
        .retain_if_current(seq)
        .await
        .expect_err("the store is not retained");
    assert!(
        retry
            .finish(store(&VectorCacheIdentity::from_validated(&handle)))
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
    assert_eq!(retirement.await, VectorCacheRetirement::ClosedResident);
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
    let published = Arc::new(VectorMemoryStore::new(
        identity.scope(),
        identity.physical_index_id(),
        5,
    ));
    published.insert_upper_vector(7, Bytes::from_static(b"pre-commit"));
    assert!(initial.finish(Arc::clone(&published)).await);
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
    let current = Arc::new(VectorMemoryStore::new(
        identity.scope(),
        identity.physical_index_id(),
        9,
    ));
    current.insert_upper_vector(7, Bytes::from_static(b"current"));
    assert!(refresh.finish(Arc::clone(&current)).await);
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
    assert_eq!(
        registry.retire(&retired).await,
        VectorCacheRetirement::ClosedEmpty
    );
    registry.sweep(DataScope::LegacyUnscoped, &std::collections::HashSet::new());
    assert!(registry.resident_guard_for(&handle).is_ok());
    assert!(matches!(
        registry.prepare_hydration(&retired, budget),
        Err(VectorCacheLifecycle::Closed)
    ));
    let reader = VectorCacheRegistry::new(VectorCacheRole::Reader);
    assert!(reader.publish_hydrated(&handle, store(&identity)).await);
    assert_eq!(
        reader.retire(&retired).await,
        VectorCacheRetirement::ClosedEmpty
    );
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
    assert_eq!(
        registry.retire(&vacant).await,
        VectorCacheRetirement::ClosedResident
    );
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
    let resident = store(&VectorCacheIdentity::from_validated(&handle));
    resident.insert_upper_vector(7, Bytes::from_static(b"cached"));
    assert!(
        registry
            .publish_hydrated(&handle, Arc::clone(&resident))
            .await
    );
    let entry = registry.entry(&handle).unwrap();

    let empty = db.begin(slatedb::IsolationLevel::Snapshot).unwrap();
    assert!(super::super::commit::commit_fenced(
        empty,
        vec![prepare_commit_for(&registry, &handle)],
        |_| {}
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
    let error = super::super::commit::commit_fenced(
        conflicted,
        vec![prepare_commit_for(&registry, &handle)],
        |_| {},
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
    let fences = vec![prepare_commit_for(&registry, &handle)];
    let commit = std::thread::spawn(move || {
        let runtime = tokio::runtime::Builder::new_current_thread()
            .enable_all()
            .build()
            .unwrap();
        let mut commit = Box::pin(super::super::commit::commit_fenced(stopped, fences, |_| {}));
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
        .contains("vector cache commit task stopped before resolving its fences"));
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
    let error = super::super::commit::commit_fenced(
        after_close,
        vec![prepare_commit_for(&registry, &handle)],
        |_| {},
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
    assert!(!VectorCacheRegistry::default().forget_validated_closed(&validated(1)));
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
        let registry = Arc::new(VectorCacheRegistry::default());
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
        assert_eq!(
            retirement.await.unwrap(),
            VectorCacheRetirement::ClosedResident
        );
        assert_eq!(entry.lifecycle(), VectorCacheLifecycle::Closed);
        assert!(registry.resident_guard_for(&handle).is_err());
        assert_eq!(
            registry.retire(&handle).await,
            VectorCacheRetirement::ClosedResident
        );
    }

    {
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
        let unpublished = store(&identity);
        unpublished.insert_upper_vector(9, Bytes::from_static(b"stale"));
        assert!(!initial.finish(Arc::clone(&unpublished)).await);
        assert!(unpublished.get_upper_vector(9).is_none());
        assert_eq!(
            retirement.await.unwrap(),
            VectorCacheRetirement::ClosedResident
        );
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
        let registry = VectorCacheRegistry::default();
        let first = validated(1);
        let successor = validated(2);
        assert!(
            registry
                .publish_hydrated(&first, store(&VectorCacheIdentity::from_validated(&first)))
                .await
        );
        let first_entry = registry.entry(&first).unwrap();
        assert_eq!(
            registry.retire(&first).await,
            VectorCacheRetirement::ClosedResident
        );
        let successor = reserve_initial(
            &registry,
            &successor,
            store::VectorMemoryAdmissionBudget::Unbounded,
        );
        assert_ne!(first_entry.identity(), successor.entry.identity());
        assert_eq!(first_entry.lifecycle(), VectorCacheLifecycle::Closed);
    }

    {
        let registry = VectorCacheRegistry::default();
        let handle = validated(1);
        assert_eq!(
            registry.retire(&handle).await,
            VectorCacheRetirement::ClosedEmpty
        );
        assert!(matches!(
            registry.prepare_hydration(&handle, store::VectorMemoryAdmissionBudget::Unbounded),
            Err(VectorCacheLifecycle::Closed)
        ));
        assert!(registry.forget_validated_closed(&handle));
    }

    {
        let registry = VectorCacheRegistry::default();
        let handle = validated(1);
        let identity = VectorCacheIdentity::from_validated(&handle);
        let store = store(&identity);
        store.insert_simhash(7, crate::search::vector::SimHash::from_bits(11));
        store.insert_upper_vector(7, Bytes::from_static(b"vector"));
        assert!(registry.publish_hydrated(&handle, Arc::clone(&store)).await);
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
        let registry = VectorCacheRegistry::default();
        let handle = validated(1);
        let identity = VectorCacheIdentity::from_validated(&handle);
        let resident = store(&identity);
        resident.insert_simhash(7, crate::search::vector::SimHash::from_bits(11));
        resident.insert_upper_vector(7, Bytes::from_static(b"vector"));
        resident.insert_upper_neighbors(2, 9, &[7]).unwrap();
        assert!(
            registry
                .publish_hydrated(&handle, Arc::clone(&resident))
                .await
        );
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
        assert_eq!(retirement.await, VectorCacheRetirement::ClosedResident);
    }

    {
        let registry = VectorCacheRegistry::default();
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
        assert_eq!(retirement.await, VectorCacheRetirement::ClosedResident);
    }

    {
        let registry = VectorCacheRegistry::default();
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
        assert_eq!(
            first_retirement.await,
            VectorCacheRetirement::ClosedResident
        );
        assert_eq!(
            second_retirement.await,
            VectorCacheRetirement::ClosedResident
        );
    }

    {
        let registry = VectorCacheRegistry::default();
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
        let first = Arc::new(VectorMemoryStore::new(
            DataScope::LegacyUnscoped,
            handle.physical_index_id(),
            1,
        ));
        first.insert_upper_vector(7, Bytes::from_static(b"first"));
        assert!(initial.finish(Arc::clone(&first)).await);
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
        let second = Arc::new(VectorMemoryStore::new(
            DataScope::LegacyUnscoped,
            handle.physical_index_id(),
            2,
        ));
        second.insert_upper_vector(7, Bytes::from_static(b"second"));
        assert!(refresh.finish(Arc::clone(&second)).await);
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
        let stale = Arc::new(VectorMemoryStore::new(
            DataScope::LegacyUnscoped,
            handle.physical_index_id(),
            1,
        ));
        stale.insert_upper_vector(7, Bytes::from_static(b"stale"));
        assert!(!stale_refresh.finish(Arc::clone(&stale)).await);
        assert!(stale.get_upper_vector(7).is_none());

        let equal_refresh = reserve_refresh(
            &registry,
            &handle,
            store::VectorMemoryAdmissionBudget::Unbounded,
        );
        let equal = Arc::new(VectorMemoryStore::new(
            DataScope::LegacyUnscoped,
            handle.physical_index_id(),
            2,
        ));
        assert!(equal_refresh.finish(Arc::clone(&equal)).await);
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
        let dirty = Arc::new(VectorMemoryStore::new(
            DataScope::LegacyUnscoped,
            handle.physical_index_id(),
            3,
        ));
        dirty.insert_upper_vector(7, Bytes::from_static(b"dirty"));
        assert!(!dirty_refresh.finish(Arc::clone(&dirty)).await);
        assert!(dirty.get_upper_vector(7).is_none());
    }

    {
        let registry = VectorCacheRegistry::default();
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
        let registry = VectorCacheRegistry::default();
        let handle = validated(1);
        let initial = reserve_initial(
            &registry,
            &handle,
            store::VectorMemoryAdmissionBudget::Unbounded,
        );
        initial.entry.pending_dirty.bump_generation();
        let stale = Arc::new(VectorMemoryStore::new(
            DataScope::LegacyUnscoped,
            handle.physical_index_id(),
            1,
        ));
        stale.insert_upper_vector(7, Bytes::from_static(b"stale"));
        assert!(!initial.finish(Arc::clone(&stale)).await);
        assert!(stale.get_upper_vector(7).is_none());
        assert!(!registry.forget_validated_closed(&handle));
        drop(reserve_initial(
            &registry,
            &handle,
            store::VectorMemoryAdmissionBudget::Unbounded,
        ));
    }

    {
        let registry = VectorCacheRegistry::default();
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
        assert_eq!(retirement.await, VectorCacheRetirement::ClosedResident);
    }

    {
        let registry = VectorCacheRegistry::default();
        let handle = validated(1);
        let initial = reserve_initial(
            &registry,
            &handle,
            store::VectorMemoryAdmissionBudget::Unbounded,
        );
        let first = Arc::new(VectorMemoryStore::new(
            DataScope::LegacyUnscoped,
            handle.physical_index_id(),
            1,
        ));
        assert!(initial.finish(first).await);
        let refresh = reserve_refresh(
            &registry,
            &handle,
            store::VectorMemoryAdmissionBudget::Unbounded,
        );
        let replacement = Arc::new(VectorMemoryStore::new(
            DataScope::LegacyUnscoped,
            handle.physical_index_id(),
            2,
        ));
        replacement.insert_upper_vector(7, Bytes::from_static(b"unpublished"));
        let retirement = registry.retire(&handle);
        tokio::pin!(retirement);
        assert!(
            tokio::time::timeout(std::time::Duration::from_millis(10), &mut retirement)
                .await
                .is_err()
        );
        assert!(!refresh.finish(Arc::clone(&replacement)).await);
        assert_eq!(retirement.await, VectorCacheRetirement::ClosedResident);
        assert!(replacement.get_upper_vector(7).is_none());
        assert!(matches!(
            registry.resident_guard_for(&handle),
            Err(VectorCacheReadGuardError::Unavailable(
                VectorCacheLifecycle::Closed
            ))
        ));
    }

    {
        let registry = VectorCacheRegistry::default();
        let handle = validated(1);
        let initial = reserve_initial(
            &registry,
            &handle,
            store::VectorMemoryAdmissionBudget::Unbounded,
        );
        let first = Arc::new(VectorMemoryStore::new(
            DataScope::LegacyUnscoped,
            handle.physical_index_id(),
            1,
        ));
        assert!(initial.finish(first).await);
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
        assert_eq!(retirement.await, VectorCacheRetirement::ClosedResident);
    }

    {
        let registry = VectorCacheRegistry::default();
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
        assert_eq!(registry.retire_cleanup_generation(&authority).await, 1);
        assert!(registry.forget_cleanup_generation(&authority));

        assert_eq!(registry.retire_cleanup_generation(&authority).await, 0);
        assert!(matches!(
            registry.prepare_hydration(&handle, store::VectorMemoryAdmissionBudget::Unbounded),
            Err(VectorCacheLifecycle::Closed)
        ));
        assert!(registry.forget_cleanup_generation(&authority));
    }
}
