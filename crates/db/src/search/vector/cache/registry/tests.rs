use std::num::NonZeroU64;

use super::*;
use crate::search::vector::distance::Cosine;
use crate::search::vector::{VectorDimension, VectorGenerationIdentity};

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

fn validated(generation: u64) -> ValidatedVectorGenerationHandle {
    validated_exact(DataScope::LegacyUnscoped, 7, generation, 70, 1)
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

fn store(identity: &VectorCacheIdentity) -> Arc<VectorMemoryStore> {
    Arc::new(VectorMemoryStore::new(
        identity.scope(),
        identity.physical_index_id(),
        0,
    ))
}

/// Builds a store hydrated at `visible_seq` that caches `node_id` as `value`.
fn store_at(
    handle: &ValidatedVectorGenerationHandle,
    visible_seq: u64,
    node_id: u64,
    value: &'static [u8],
) -> Arc<VectorMemoryStore> {
    let store = Arc::new(VectorMemoryStore::new(
        handle.scope(),
        handle.physical_index_id(),
        visible_seq,
    ));
    store.insert_upper_vector(node_id, Bytes::from_static(value));
    store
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

/// Publishes `store` through the production initial-hydration reservation.
async fn publish_initial(
    registry: &VectorCacheRegistry,
    handle: &ValidatedVectorGenerationHandle,
    store: Arc<VectorMemoryStore>,
) -> bool {
    let VectorCacheHydration::Initial(initial) =
        registry.prepare_hydration(handle, store::VectorMemoryAdmissionBudget::Unbounded)
    else {
        panic!("the identity must grant initial hydration");
    };
    initial.finish(store).await
}

/// Reserves the single refresh of a ready identity.
fn reserve_refresh(
    registry: &VectorCacheRegistry,
    handle: &ValidatedVectorGenerationHandle,
) -> VectorCacheRefresh {
    let VectorCacheHydration::Refresh(refresh) =
        registry.prepare_hydration(handle, store::VectorMemoryAdmissionBudget::Unbounded)
    else {
        panic!("a ready identity must grant one refresh");
    };
    refresh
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
    let (entry, owns_hydration) = registry.entry_for(&handle);
    assert!(owns_hydration);
    assert!(entry.finish_hydration(store(entry.identity())));
    let guard = entry.acquire_resident_guard().unwrap();
    let retirement_registry = Arc::clone(&registry);
    let retirement_handle = handle.clone();
    let retirement =
        tokio::spawn(async move { retirement_registry.retire(&retirement_handle).await });

    tokio::task::yield_now().await;
    assert_eq!(entry.lifecycle(), VectorCacheLifecycle::Retiring);
    assert!(matches!(
        entry.acquire_resident_guard(),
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
    assert!(entry.acquire_resident_guard().is_err());
}

#[tokio::test]
async fn generation_cleanup_fence_closes_late_hydration_until_post_commit_forget() {
    let registry = VectorCacheRegistry::default();
    let (authority, stale_active_generation) = cleaning_authority();

    assert_eq!(registry.retire_cleanup_generation(&authority).await, 0);
    let (closed, owns_hydration) = registry.entry_for(&stale_active_generation);
    assert!(!owns_hydration);
    assert_eq!(closed.lifecycle(), VectorCacheLifecycle::Closed);
    assert!(registry.forget_cleanup_generation(&authority));

    let (reopened, owns_hydration) = registry.entry_for(&stale_active_generation);
    assert!(owns_hydration);
    assert_eq!(reopened.lifecycle(), VectorCacheLifecycle::Hydrating);
}

#[tokio::test]
async fn retiring_hydration_discards_store_and_closed_tombstone_blocks_reopen() {
    let registry = Arc::new(VectorCacheRegistry::default());
    let handle = validated(1);
    let identity = VectorCacheIdentity::from_validated(&handle);
    let (entry, owns_hydration) = registry.entry_for(&handle);
    assert!(owns_hydration);
    let retirement_registry = Arc::clone(&registry);
    let retirement_handle = handle.clone();
    let retirement =
        tokio::spawn(async move { retirement_registry.retire(&retirement_handle).await });

    tokio::task::yield_now().await;
    assert_eq!(entry.lifecycle(), VectorCacheLifecycle::Retiring);
    let unpublished = store(&identity);
    unpublished.insert_upper_vector(9, Bytes::from_static(b"stale"));
    assert!(!entry.finish_hydration(Arc::clone(&unpublished)));
    assert!(unpublished.get_upper_vector(9).is_none());
    assert_eq!(
        retirement.await.unwrap(),
        VectorCacheRetirement::ClosedResident
    );

    let (same_entry, owns_hydration) = registry.entry_for(&handle);
    assert!(!owns_hydration);
    assert!(Arc::ptr_eq(&entry, &same_entry));
    assert_eq!(same_entry.lifecycle(), VectorCacheLifecycle::Closed);
    assert!(registry.forget_closed(&identity));
    let (replacement, owns_hydration) = registry.entry_for(&handle);
    assert!(owns_hydration);
    assert!(!Arc::ptr_eq(&entry, &replacement));
}

#[tokio::test]
async fn successor_generation_never_reuses_closed_predecessor_entry() {
    let registry = VectorCacheRegistry::default();
    let first = validated(1);
    let successor = validated(2);
    let (first_entry, _) = registry.entry_for(&first);
    assert!(first_entry.finish_hydration(store(first_entry.identity())));
    assert_eq!(
        registry.retire(&first).await,
        VectorCacheRetirement::ClosedResident
    );

    let (successor_entry, owns_hydration) = registry.entry_for(&successor);
    assert!(owns_hydration);
    assert_ne!(first_entry.identity(), successor_entry.identity());
    assert_eq!(first_entry.lifecycle(), VectorCacheLifecycle::Closed);
    assert_eq!(successor_entry.lifecycle(), VectorCacheLifecycle::Hydrating);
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
        let (entry, owns_hydration) = registry.entry_for(handle);
        assert!(owns_hydration);
        assert!(entry.finish_hydration(store(entry.identity())));
    }
    assert_eq!(
        registry.retire(&retired).await,
        VectorCacheRetirement::ClosedEmpty
    );
    let released_guard = registry.resident_guard_for(&released).unwrap();

    registry.sweep(
        DataScope::LegacyUnscoped,
        &HashSet::from([VectorCacheIdentity::from_validated(&kept)]),
        VectorCacheSweep::InactiveEntries,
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
    let (tombstone, owns_hydration) = registry.entry_for(&retired);
    assert!(!owns_hydration, "retirement tombstones survive the sweep");
    assert_eq!(tombstone.lifecycle(), VectorCacheLifecycle::Closed);
    assert_eq!(
        released_guard.store().visible_seq(),
        0,
        "a retained guard keeps its released store usable"
    );
    drop(released_guard);
}

#[tokio::test]
async fn sweeps_visit_only_their_own_scope_and_drop_emptied_scopes() {
    let registry = VectorCacheRegistry::new(VectorCacheVisibility::CommitFenced);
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

    registry.sweep(
        DataScope::LegacyUnscoped,
        &HashSet::new(),
        VectorCacheSweep::InactiveEntries,
    );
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

    registry.sweep(tenant, &HashSet::new(), VectorCacheSweep::OrphanFences);
    assert!(registry.state.read().scopes.is_empty());
}

#[tokio::test]
async fn drop_before_admission_installs_closed_tombstone() {
    let registry = VectorCacheRegistry::default();
    let handle = validated(1);

    assert_eq!(
        registry.retire(&handle).await,
        VectorCacheRetirement::ClosedEmpty
    );
    let (entry, owns_hydration) = registry.entry_for(&handle);
    assert!(!owns_hydration);
    assert_eq!(entry.lifecycle(), VectorCacheLifecycle::Closed);
    assert!(registry.forget_validated_closed(&handle));
}

#[tokio::test]
async fn pending_commit_fences_then_evicts_while_abort_publishes_nothing() {
    let registry = VectorCacheRegistry::default();
    let handle = validated(1);
    let identity = VectorCacheIdentity::from_validated(&handle);
    let store = store(&identity);
    store.insert_simhash(7, crate::search::vector::SimHash::from_bits(11));
    store.insert_upper_vector(7, Bytes::from_static(b"vector"));
    let (entry, owns_hydration) = registry.entry_for(&handle);
    assert!(owns_hydration);
    assert!(entry.finish_hydration(Arc::clone(&store)));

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
    let initial =
        match registry.prepare_hydration(&handle, store::VectorMemoryAdmissionBudget::Unbounded) {
            VectorCacheHydration::Initial(initial) => initial,
            VectorCacheHydration::Refresh(_) | VectorCacheHydration::Unavailable(_) => {
                panic!("absent identity must grant initial hydration")
            }
        };
    let first = Arc::new(VectorMemoryStore::new(
        DataScope::LegacyUnscoped,
        handle.physical_index_id(),
        1,
    ));
    first.insert_upper_vector(7, Bytes::from_static(b"first"));
    assert!(initial.finish(Arc::clone(&first)).await);
    let old_guard = registry.resident_guard_for(&handle).unwrap();

    let refresh =
        match registry.prepare_hydration(&handle, store::VectorMemoryAdmissionBudget::Unbounded) {
            VectorCacheHydration::Refresh(refresh) => refresh,
            VectorCacheHydration::Initial(_) | VectorCacheHydration::Unavailable(_) => {
                panic!("ready identity must grant one refresh")
            }
        };
    assert!(matches!(
        registry.prepare_hydration(&handle, store::VectorMemoryAdmissionBudget::Unbounded),
        VectorCacheHydration::Unavailable(VectorCacheLifecycle::Ready)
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
    let equal_refresh =
        match registry.prepare_hydration(&handle, store::VectorMemoryAdmissionBudget::Unbounded) {
            VectorCacheHydration::Refresh(refresh) => refresh,
            VectorCacheHydration::Initial(_) | VectorCacheHydration::Unavailable(_) => {
                panic!("ready identity must allow an equal-snapshot budget refresh")
            }
        };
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
}

#[tokio::test]
async fn commit_generation_changes_discard_initial_and_refresh_hydration() {
    let registry = VectorCacheRegistry::default();
    let handle = validated(1);
    let initial =
        match registry.prepare_hydration(&handle, store::VectorMemoryAdmissionBudget::Unbounded) {
            VectorCacheHydration::Initial(initial) => initial,
            VectorCacheHydration::Refresh(_) | VectorCacheHydration::Unavailable(_) => {
                panic!("absent identity must grant initial hydration")
            }
        };
    initial.entry.pending_dirty.bump_generation();
    let unpublished = Arc::new(VectorMemoryStore::new(
        DataScope::LegacyUnscoped,
        handle.physical_index_id(),
        1,
    ));
    unpublished.insert_upper_vector(7, Bytes::from_static(b"stale"));
    assert!(!initial.finish(Arc::clone(&unpublished)).await);
    assert!(unpublished.get_upper_vector(7).is_none());
    let (discarded, owns_hydration) = registry.entry_for(&handle);
    assert!(!owns_hydration);
    assert_eq!(discarded.lifecycle(), VectorCacheLifecycle::Vacant);
    assert!(
        !registry.forget_validated_closed(&handle),
        "a discarded hydration is not a retirement tombstone"
    );

    let initial =
        match registry.prepare_hydration(&handle, store::VectorMemoryAdmissionBudget::Unbounded) {
            VectorCacheHydration::Initial(initial) => initial,
            VectorCacheHydration::Refresh(_) | VectorCacheHydration::Unavailable(_) => {
                panic!("a vacant entry must grant a new initial hydration")
            }
        };
    let resident = Arc::new(VectorMemoryStore::new(
        DataScope::LegacyUnscoped,
        handle.physical_index_id(),
        2,
    ));
    resident.insert_upper_vector(7, Bytes::from_static(b"resident"));
    assert!(initial.finish(Arc::clone(&resident)).await);
    let refresh =
        match registry.prepare_hydration(&handle, store::VectorMemoryAdmissionBudget::Unbounded) {
            VectorCacheHydration::Refresh(refresh) => refresh,
            VectorCacheHydration::Initial(_) | VectorCacheHydration::Unavailable(_) => {
                panic!("resident identity must grant refresh")
            }
        };
    refresh.entry.pending_dirty.bump_generation();
    let replacement = Arc::new(VectorMemoryStore::new(
        DataScope::LegacyUnscoped,
        handle.physical_index_id(),
        3,
    ));
    replacement.insert_upper_vector(7, Bytes::from_static(b"stale-refresh"));
    assert!(!refresh.finish(Arc::clone(&replacement)).await);
    assert!(replacement.get_upper_vector(7).is_none());
    assert!(Arc::ptr_eq(
        registry.resident_guard_for(&handle).unwrap().store(),
        &resident
    ));
}

#[test]
fn dropped_initial_hydration_returns_the_entry_to_vacant() {
    let registry = VectorCacheRegistry::default();
    let handle = validated(1);
    let initial =
        match registry.prepare_hydration(&handle, store::VectorMemoryAdmissionBudget::Unbounded) {
            VectorCacheHydration::Initial(initial) => initial,
            VectorCacheHydration::Refresh(_) | VectorCacheHydration::Unavailable(_) => {
                panic!("absent identity must grant initial hydration")
            }
        };
    let entry = Arc::clone(&initial.entry);
    drop(initial);

    assert_eq!(entry.lifecycle(), VectorCacheLifecycle::Vacant);
    assert!(matches!(
        entry.acquire_resident_guard(),
        Err(VectorCacheReadGuardError::Unavailable(
            VectorCacheLifecycle::Vacant
        ))
    ));
    assert_eq!(entry.estimated_bytes(), 0);
    assert!(!registry.forget_validated_closed(&handle));
    let VectorCacheHydration::Initial(retry) =
        registry.prepare_hydration(&handle, store::VectorMemoryAdmissionBudget::Unbounded)
    else {
        panic!("a vacant entry grants a new initial hydration");
    };
    assert!(matches!(
        registry.prepare_hydration(&handle, store::VectorMemoryAdmissionBudget::Unbounded),
        VectorCacheHydration::Unavailable(VectorCacheLifecycle::Hydrating)
    ));
    drop(retry);
}

#[tokio::test]
async fn retirement_waits_for_refresh_and_discards_its_unpublished_store() {
    let registry = VectorCacheRegistry::default();
    let handle = validated(1);
    let initial =
        match registry.prepare_hydration(&handle, store::VectorMemoryAdmissionBudget::Unbounded) {
            VectorCacheHydration::Initial(initial) => initial,
            VectorCacheHydration::Refresh(_) | VectorCacheHydration::Unavailable(_) => {
                panic!("absent identity must grant initial hydration")
            }
        };
    let first = Arc::new(VectorMemoryStore::new(
        DataScope::LegacyUnscoped,
        handle.physical_index_id(),
        1,
    ));
    assert!(initial.finish(first).await);
    let refresh =
        match registry.prepare_hydration(&handle, store::VectorMemoryAdmissionBudget::Unbounded) {
            VectorCacheHydration::Refresh(refresh) => refresh,
            VectorCacheHydration::Initial(_) | VectorCacheHydration::Unavailable(_) => {
                panic!("ready identity must grant refresh")
            }
        };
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
    let mut refresh = reserve_refresh(&registry, &handle);
    assert!(refresh.retain_if_current(5).await.is_some());
    let mut refresh = reserve_refresh(&registry, &handle);
    assert_eq!(
        refresh.retain_if_current(6).await,
        None,
        "a newer exact sequence always rehydrates"
    );
}

#[tokio::test]
async fn commit_fenced_visibility_requires_an_older_store_and_a_quiet_evicted_fence() {
    let registry = VectorCacheRegistry::new(VectorCacheVisibility::CommitFenced);
    let handle = validated(1);
    let resident = store_at(&handle, 5, 7, b"stale");
    resident.insert_upper_vector(8, Bytes::from_static(b"untouched"));
    assert!(publish_initial(&registry, &handle, Arc::clone(&resident)).await);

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
    let registry = VectorCacheRegistry::new(VectorCacheVisibility::CommitFenced);
    let handle = validated(1);
    let resident = store_at(&handle, 5, 7, b"maybe-stale");
    assert!(publish_initial(&registry, &handle, Arc::clone(&resident)).await);

    let abandoned = prepare_dirty_commit(&registry, &handle, 7);
    drop(abandoned);

    assert_eq!(
        staleness(&registry, &handle, 9),
        Some(VectorCacheStaleness::UnevictedCommit),
        "an unobserved outcome may have changed rows the store still holds"
    );
    let mut refresh = reserve_refresh(&registry, &handle);
    assert_eq!(refresh.retain_if_current(9).await, None);
    assert!(refresh.finish(store_at(&handle, 9, 7, b"fresh")).await);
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

    let registry = VectorCacheRegistry::new(VectorCacheVisibility::CommitFenced);
    let handle = validated(1);
    let resident = store_at(&handle, 5, 7, b"pre-commit");
    assert!(publish_initial(&registry, &handle, Arc::clone(&resident)).await);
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
    let registry = VectorCacheRegistry::new(VectorCacheVisibility::CommitFenced);
    let handle = validated(1);
    let resident = store_at(&handle, 3, 7, b"resident");
    assert!(publish_initial(&registry, &handle, Arc::clone(&resident)).await);

    let mut refresh = reserve_refresh(&registry, &handle);
    assert_eq!(
        refresh.retain_if_current(10).await,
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
    let mut refresh = reserve_refresh(&registry, &handle);
    assert_eq!(
        refresh.retain_if_current(10).await,
        None,
        "a resolved vector commit may have added rows, so the store is rescanned"
    );
    assert!(refresh.finish(store_at(&handle, 10, 9, b"added")).await);
    let mut refresh = reserve_refresh(&registry, &handle);
    assert!(refresh.retain_if_current(12).await.is_some());
}

#[tokio::test]
async fn commit_prepared_before_admission_discards_a_crossing_initial_hydration() {
    let registry = VectorCacheRegistry::new(VectorCacheVisibility::CommitFenced);
    let handle = validated(1);
    let pending = prepare_dirty_commit(&registry, &handle, 7);
    assert!(matches!(
        registry.resident_guard_for(&handle),
        Err(VectorCacheReadGuardError::Absent)
    ));

    let VectorCacheHydration::Initial(initial) =
        registry.prepare_hydration(&handle, store::VectorMemoryAdmissionBudget::Unbounded)
    else {
        panic!("the first hydration owns the new entry");
    };
    assert!(
        Arc::ptr_eq(&initial.entry.pending_dirty, &pending.fence),
        "an entry created after the commit adopts the commit's fence"
    );
    let crossed = store_at(&handle, 1, 7, b"pre-commit");
    pending
        .resolve(VectorCacheCommitOutcome::MaybeApplied)
        .await;

    assert!(!initial.finish(Arc::clone(&crossed)).await);
    assert!(crossed.get_upper_vector(7).is_none());
    assert!(publish_initial(&registry, &handle, store_at(&handle, 2, 7, b"post-commit")).await);
    let guard = registry.read_guard_for(&handle, 2).unwrap();
    assert_eq!(
        guard.store().get_upper_vector(7).as_deref(),
        Some(b"post-commit".as_slice())
    );
}

#[tokio::test]
async fn store_published_during_an_unadmitted_commit_waits_for_a_refresh() {
    let registry = VectorCacheRegistry::new(VectorCacheVisibility::CommitFenced);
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
    let mut refresh = reserve_refresh(&registry, &handle);
    assert_eq!(refresh.retain_if_current(5).await, None);
    assert!(
        refresh
            .finish(store_at(&handle, 5, 7, b"post-commit"))
            .await
    );
    assert_eq!(staleness(&registry, &handle, 5), None);
}

#[tokio::test]
async fn store_superseded_while_a_commit_is_pending_is_never_attached_again() {
    let registry = VectorCacheRegistry::new(VectorCacheVisibility::CommitFenced);
    let handle = validated(1);
    let superseded = store_at(&handle, 1, 7, b"old");
    assert!(publish_initial(&registry, &handle, Arc::clone(&superseded)).await);
    let earlier_reader = registry.read_guard_for(&handle, 1).unwrap();

    let pending = prepare_dirty_commit(&registry, &handle, 7);
    let refresh = reserve_refresh(&registry, &handle);
    let replacement = store_at(&handle, 3, 7, b"new");
    assert!(
        refresh.finish(Arc::clone(&replacement)).await,
        "a refresh finishing before the commit resolves may publish"
    );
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
    let registry = VectorCacheRegistry::new(VectorCacheVisibility::CommitFenced);
    let handle = validated(1);
    let resident = store_at(&handle, 1, 7, b"old");
    assert!(publish_initial(&registry, &handle, Arc::clone(&resident)).await);
    let pending = prepare_dirty_commit(&registry, &handle, 7);
    let refresh = reserve_refresh(&registry, &handle);
    let crossed = store_at(&handle, 2, 7, b"crossed");

    pending
        .resolve(VectorCacheCommitOutcome::MaybeApplied)
        .await;

    assert!(!refresh.finish(Arc::clone(&crossed)).await);
    assert!(crossed.get_upper_vector(7).is_none());
    assert!(Arc::ptr_eq(
        registry.read_guard_for(&handle, 2).unwrap().store(),
        &resident
    ));
    assert!(resident.get_upper_vector(7).is_none());
}

#[tokio::test]
async fn commit_fences_outlive_replaced_entries_and_are_pruned_once_orphaned() {
    let registry = VectorCacheRegistry::new(VectorCacheVisibility::CommitFenced);
    let handle = validated(1);
    let identity = VectorCacheIdentity::from_validated(&handle);
    assert!(publish_initial(&registry, &handle, store_at(&handle, 1, 7, b"old")).await);
    let pending = prepare_dirty_commit(&registry, &handle, 7);

    registry.sweep(
        DataScope::LegacyUnscoped,
        &HashSet::new(),
        VectorCacheSweep::InactiveEntries,
    );
    assert!(matches!(
        registry.resident_guard_for(&handle),
        Err(VectorCacheReadGuardError::Absent)
    ));
    assert!(
        fenced_identities(&registry).contains(&identity),
        "an unresolved commit keeps its fence after the entry is released"
    );
    let VectorCacheHydration::Initial(initial) =
        registry.prepare_hydration(&handle, store::VectorMemoryAdmissionBudget::Unbounded)
    else {
        panic!("a released identity hydrates again");
    };
    assert!(Arc::ptr_eq(&initial.entry.pending_dirty, &pending.fence));
    pending
        .resolve(VectorCacheCommitOutcome::MaybeApplied)
        .await;
    assert!(
        !initial.finish(store_at(&handle, 1, 7, b"crossed")).await,
        "the replacement entry observes the commit through the shared fence"
    );

    registry.sweep(
        DataScope::LegacyUnscoped,
        &HashSet::new(),
        VectorCacheSweep::InactiveEntries,
    );
    assert!(fenced_identities(&registry).is_empty());

    let kept = validated(2);
    assert!(publish_initial(&registry, &kept, store_at(&kept, 1, 7, b"kept")).await);
    let unadmitted = validated(3);
    let pending = prepare_dirty_commit(&registry, &unadmitted, 7);
    registry.sweep(
        DataScope::LegacyUnscoped,
        &HashSet::new(),
        VectorCacheSweep::OrphanFences,
    );
    assert_eq!(fenced_identities(&registry).len(), 2);
    pending.resolve(VectorCacheCommitOutcome::Rejected).await;
    registry.sweep(
        DataScope::LegacyUnscoped,
        &HashSet::new(),
        VectorCacheSweep::OrphanFences,
    );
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
    let registry = VectorCacheRegistry::new(VectorCacheVisibility::CommitFenced);
    let handle = validated(1);
    let identity = VectorCacheIdentity::from_validated(&handle);
    let pending = prepare_dirty_commit(&registry, &handle, 7);
    assert_eq!(
        registry.retire(&handle).await,
        VectorCacheRetirement::ClosedEmpty
    );
    assert!(registry.forget_closed(&identity));
    assert!(fenced_identities(&registry).contains(&identity));
    pending.resolve(VectorCacheCommitOutcome::Rejected).await;

    assert_eq!(
        registry.retire(&handle).await,
        VectorCacheRetirement::ClosedEmpty
    );
    assert!(registry.forget_closed(&identity));
    assert!(fenced_identities(&registry).is_empty());

    let (authority, generation) = cleaning_authority();
    assert!(publish_initial(&registry, &generation, store_at(&generation, 1, 7, b"x")).await);
    assert_eq!(registry.retire_cleanup_generation(&authority).await, 1);
    assert!(registry.forget_cleanup_generation(&authority));
    assert!(fenced_identities(&registry).is_empty());
}

#[tokio::test]
async fn vacant_entries_retire_directly_to_closed() {
    let registry = VectorCacheRegistry::default();
    let handle = validated(1);
    let VectorCacheHydration::Initial(initial) =
        registry.prepare_hydration(&handle, store::VectorMemoryAdmissionBudget::Unbounded)
    else {
        panic!("absent identity must grant initial hydration");
    };
    let entry = Arc::clone(&initial.entry);
    drop(initial);
    assert_eq!(entry.lifecycle(), VectorCacheLifecycle::Vacant);

    assert_eq!(
        registry.retire(&handle).await,
        VectorCacheRetirement::ClosedResident
    );
    assert_eq!(entry.lifecycle(), VectorCacheLifecycle::Closed);
    assert!(matches!(
        registry.prepare_hydration(&handle, store::VectorMemoryAdmissionBudget::Unbounded),
        VectorCacheHydration::Unavailable(VectorCacheLifecycle::Closed)
    ));
    assert!(registry.forget_validated_closed(&handle));
}
