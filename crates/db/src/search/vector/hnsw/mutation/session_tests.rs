use proptest::prelude::*;
use slatedb::IsolationLevel;

use super::super::cache::{CachedItem, CachedSimHash};
use super::super::neighbor_row::NeighborRowValue;
use super::super::test_fixtures::{
    assert_recency_is_consistent, cached_current_neighbors, cached_original_neighbors,
    canonical_neighbor_set, install_dirty_test_neighbors, neighbors, session_identity,
    session_test_db,
};
use super::*;
use crate::search::vector::distance::Cosine;
use crate::search::vector::item::Item;
use crate::search::vector::storage::VectorRows;
use crate::search::vector::test_support;
use crate::search::vector::test_support::test_inner_db;

#[test]
fn build_session_namespaces_positive_and_negative_state_by_complete_identity() {
    use crate::encoding::v2::keys::scope::{DataScope, TenantId};

    let first = session_identity(DataScope::Tenant(TenantId::from_u128(1)), 31);
    let second = session_identity(DataScope::Tenant(TenantId::from_u128(2)), 31);
    let mut session = VectorBuildSession::<crate::search::vector::distance::Cosine>::new(
        NonZeroU64::new(1024).unwrap(),
    );

    let mut first_cache = session.take_cache(&first, 8, 4).unwrap();
    first_cache.put_item(0, 9, None, 0);
    first_cache.put_simhash(9, None);
    first_cache.install_loaded_neighbor(
        MutationOpCache::<crate::search::vector::distance::Cosine>::node_row_id(0, 9),
        NeighborRowValue::KnownAbsent,
    );
    session.restore_cache(first.clone(), first_cache);

    let mut second_cache = session.take_cache(&second, 8, 4).unwrap();
    assert!(second_cache.item(0, 9).is_none());
    assert_eq!(second_cache.simhash(9), None);
    assert!(!second_cache.contains_neighbor(MutationOpCache::<
        crate::search::vector::distance::Cosine,
    >::node_row_id(0, 9)));
    second_cache.put_item(0, 9, None, 0);
    session.restore_cache(second, second_cache);

    let mut first_cache = session.take_cache(&first, 8, 4).unwrap();
    assert!(matches!(first_cache.item(0, 9), Some(None)));
    assert!(matches!(first_cache.simhash(9), Some(None)));
    session.restore_cache(first, first_cache);
    assert_eq!(session.item_count(), 2);
    assert_eq!(session.stats().item_hits(), 1);
    assert_eq!(session.stats().simhash_hits(), 1);
}

#[tokio::test]
async fn build_session_enforces_every_class_limit_and_payload_ceiling() {
    use crate::encoding::v2::keys::scope::DataScope;

    let identity = session_identity(DataScope::LegacyUnscoped, 41);
    let mut session =
        VectorBuildSession::<crate::search::vector::distance::Cosine>::with_test_limits(
            NonZeroU64::new(1).unwrap(),
            1,
            1,
            1,
        );
    let mut cache = session.take_cache(&identity, 8, 4).unwrap();
    cache.put_item(0, 1, None, 8);
    cache.put_item(0, 2, None, 8);
    cache.put_simhash(1, None);
    cache.put_simhash(2, None);
    for node_id in [1, 2] {
        cache.install_loaded_neighbor(
            MutationOpCache::<crate::search::vector::distance::Cosine>::node_row_id(0, node_id),
            NeighborRowValue::KnownAbsent,
        );
    }
    session.restore_cache(identity, cache);

    let db = session_test_db("vector-build-session-limits").await;
    let transaction = db.begin(IsolationLevel::Snapshot).unwrap();
    let measured = MeasuredVectorTransaction::new(&transaction);
    session.enforce_limits(&measured).unwrap();

    assert!(session.item_count() <= 1);
    assert!(session.neighbor_count() <= 1);
    assert!(session.simhash_count() <= 1);
    assert!(session.retained_payload_bytes().unwrap() <= session.max_payload_bytes());
    let stats = session.stats();
    assert!(stats.item_evictions() >= 1);
    assert!(stats.neighbor_evictions() >= 1);
    assert!(stats.simhash_evictions() >= 1);
    assert!(stats.max_retained_payload_bytes() <= 1);
}

#[tokio::test]
async fn failed_session_neighbor_flush_preserves_dirty_state() {
    use crate::encoding::v2::keys::scope::DataScope;

    let identity = session_identity(DataScope::LegacyUnscoped, 51);
    let row = MutationOpCache::<crate::search::vector::distance::Cosine>::node_row_id(0, 1);
    let mut session = VectorBuildSession::<crate::search::vector::distance::Cosine>::new(
        NonZeroU64::new(1024).unwrap(),
    );
    let mut cache = session.take_cache(&identity, 8, 4).unwrap();
    cache.install_loaded_neighbor(row, NeighborRowValue::KnownAbsent);
    cache
        .stage_loaded_neighbor(row, neighbors(1, vec![2]))
        .unwrap();
    session.restore_cache(identity.clone(), cache);

    let db = session_test_db("vector-build-session-flush-failure").await;
    let transaction = db.begin(IsolationLevel::Snapshot).unwrap();
    let measured = MeasuredVectorTransaction::with_hooks(
        &transaction,
        crate::search::vector::seam::VectorSeam::armed(),
    );
    measured.fail_next_write();
    assert!(session.flush_all(&measured).is_err());
    assert!(session
        .caches
        .get(&identity)
        .unwrap()
        .neighbor(row)
        .unwrap()
        .is_dirty());

    session.flush_all(&measured).unwrap();
    assert!(!session
        .caches
        .get(&identity)
        .unwrap()
        .neighbor(row)
        .unwrap()
        .is_dirty());
    assert_eq!(session.stats().dirty_neighbor_flushes(), 1);
    assert!(measured.measurement().unwrap().operations() > 0);
}

#[tokio::test]
async fn build_session_reuses_upper_beam_neighbor_item_and_simhash_state() {
    use crate::encoding::v2::keys::scope::DataScope;

    let identity = session_identity(DataScope::LegacyUnscoped, 61);
    let handle = crate::search::vector::ValidatedVectorGenerationHandle::create_current::<
        crate::search::vector::distance::Cosine,
    >(identity)
    .unwrap();
    let index = VectorIndex::<crate::search::vector::distance::Cosine>::from_generation(
        &handle,
        Arc::default(),
    );
    let db = session_test_db("vector-build-session-traversal-reuse").await;
    let transaction = db.begin(IsolationLevel::Snapshot).unwrap();
    let measured = MeasuredVectorTransaction::new(&transaction);
    index
        .stage_create(
            &measured,
            crate::search::vector::VectorIndexConfig::new(handle.physical_name(), "embedding", 2),
        )
        .await
        .unwrap();
    let mut session = VectorBuildSession::new(NonZeroU64::new(64 * 1024).unwrap());

    index
        .stage_known_fresh_at_layer_with_session(
            &measured,
            1,
            &[1.0, 0.0],
            2,
            FreshVectorBuildProof::for_test(),
            &mut session,
        )
        .await
        .unwrap();
    session.flush_all(&measured).unwrap();
    index
        .stage_known_fresh_at_layer_with_session(
            &measured,
            2,
            &[0.0, 1.0],
            0,
            FreshVectorBuildProof::for_test(),
            &mut session,
        )
        .await
        .unwrap();
    session.flush_all(&measured).unwrap();
    index
        .stage_upsert_at_layer_with_session(&measured, 2, &[0.2, 0.8], 0, &mut session)
        .await
        .unwrap();
    session.flush_all(&measured).unwrap();

    let stats = session.stats();
    assert!(stats.item_hits() > 0);
    assert!(stats.neighbor_hits() > 0);
    assert!(stats.simhash_hits() > 0);
}

#[tokio::test]
async fn build_session_discard_removes_only_the_unadmitted_entity() {
    use crate::encoding::v2::keys::scope::DataScope;
    use crate::search::vector::distance::Cosine;
    type Cache = MutationOpCache<Cosine>;

    let existing = session_identity(DataScope::LegacyUnscoped, 71);
    let created = session_identity(DataScope::LegacyUnscoped, 72);
    let mut session = VectorBuildSession::<Cosine>::new(NonZeroU64::new(1 << 20).unwrap());

    // An admitted entity leaves clean state for nodes 1 and 2.
    let mut cache = session.take_cache(&existing, 8, 4).unwrap();
    cache.put_item(0, 1, None, 8);
    cache.put_simhash(1, None);
    cache.install_loaded_neighbor(Cache::node_row_id(0, 1), neighbors(1, vec![2]));
    cache.install_loaded_neighbor(Cache::node_row_id(0, 2), neighbors(2, vec![1]));
    session.restore_cache(existing.clone(), cache);
    session.record_entity_changes(&existing, 1, []);
    session.admit_entity();

    // The unadmitted entity inserts node 3, relinks node 2, and creates a namespace.
    let row_2 = Cache::node_row_id(0, 2);
    let row_3 = Cache::node_row_id(0, 3);
    let mut cache = session.take_cache(&existing, 8, 4).unwrap();
    cache.begin_entity();
    cache.put_item(0, 3, None, 8);
    cache.put_item(1, 3, None, 8);
    cache.put_simhash(3, None);
    let proof = cache.prove_new_neighbor_row(row_3).unwrap();
    cache.stage_new_neighbor(proof, neighbors(3, vec![2]));
    cache
        .stage_loaded_neighbor(row_2, neighbors(2, vec![1, 3]))
        .unwrap();
    cache.mark_neighbor_flushed(row_3);
    cache.mark_neighbor_flushed(row_2);
    let changed = cache.finish_entity_changes();
    session.restore_cache(existing.clone(), cache);
    session.record_entity_changes(&existing, 3, changed);
    let mut created_cache = session.take_cache(&created, 8, 4).unwrap();
    created_cache.put_item(0, 3, None, 8);
    session.restore_cache(created.clone(), created_cache);
    session.record_entity_changes(&created, 3, []);
    assert!(!session.has_dirty_neighbors());

    session.discard_entity();

    assert!(!session.caches.contains_key(&created));
    let cache = session.caches.get(&existing).unwrap();
    assert!(!cache.items.contains_key(&(0, 3)));
    assert!(!cache.items.contains_key(&(1, 3)));
    assert!(!cache.simhashes.contains_key(&3));
    assert!(!cache.contains_neighbor(row_3));
    assert!(!cache.contains_neighbor(row_2));
    assert!(cache.item_is_known_absent(0, 1));
    assert!(cache.simhashes.contains_key(&1));
    assert_eq!(
        cache
            .neighbor(Cache::node_row_id(0, 1))
            .map(CachedNeighbor::current),
        Some(&neighbors(1, vec![2]))
    );

    // An empty journal discards nothing.
    let retained = session.retained_bytes().unwrap();
    session.discard_entity();
    assert_eq!(session.retained_bytes().unwrap(), retained);
}

#[tokio::test]
async fn build_session_budget_charges_entry_overhead_and_evicts_least_recent() {
    use crate::encoding::v2::keys::scope::DataScope;
    use crate::search::vector::distance::Cosine;

    let identity = session_identity(DataScope::LegacyUnscoped, 81);
    let per_simhash = VECTOR_BUILD_SESSION_SIMHASH_OVERHEAD_BYTES + core::mem::size_of::<u64>();
    let namespace = VECTOR_BUILD_SESSION_NAMESPACE_OVERHEAD_BYTES;
    let mut session = VectorBuildSession::<Cosine>::new(
        NonZeroU64::new(u64::try_from(namespace + per_simhash * 3).unwrap()).unwrap(),
    );
    let mut cache = session.take_cache(&identity, 8, 4).unwrap();
    for node_id in 1..=5 {
        cache.put_simhash(
            node_id,
            Some(crate::search::vector::simhash::SimHash::from_bits(node_id)),
        );
    }
    // Touching node 1 leaves nodes 2 and 3 as the least recently used.
    assert!(cache.simhash(1).is_some());
    session.restore_cache(identity.clone(), cache);
    assert_eq!(
        session.retained_bytes().unwrap(),
        namespace + per_simhash * 5
    );
    assert_eq!(
        session.retained_payload_bytes().unwrap(),
        5 * core::mem::size_of::<u64>()
    );

    let db = session_test_db("vector-build-session-byte-budget").await;
    let transaction = db.begin(IsolationLevel::Snapshot).unwrap();
    session
        .enforce_limits(&MeasuredVectorTransaction::new(&transaction))
        .unwrap();

    assert_eq!(
        session.retained_bytes().unwrap(),
        namespace + per_simhash * 3
    );
    let cache = session.caches.get(&identity).unwrap();
    for evicted in [2, 3] {
        assert!(!cache.simhashes.contains_key(&evicted));
    }
    for kept in [1, 4, 5] {
        assert!(cache.simhashes.contains_key(&kept));
    }
    assert_eq!(session.stats().simhash_evictions(), 2);
}

#[tokio::test]
async fn build_session_class_counts_scale_with_the_budget() {
    use crate::encoding::v2::keys::scope::DataScope;
    use crate::search::vector::distance::Cosine;

    let db = session_test_db("vector-build-session-class-counts").await;
    let transaction = db.begin(IsolationLevel::Snapshot).unwrap();
    let measured = MeasuredVectorTransaction::new(&transaction);
    let identity = session_identity(DataScope::LegacyUnscoped, 82);
    let entries = 8_192;
    // 16 MiB keeps every SimHash. 1 MiB holds their bytes too, but caps
    // the class at one entry per KiB.
    for (budget, kept) in [(16 << 20, entries), (1 << 20, 1 << 10)] {
        let mut session = VectorBuildSession::<Cosine>::new(NonZeroU64::new(budget).unwrap());
        let mut cache = session.take_cache(&identity, 8, 4).unwrap();
        for node_id in 0..u64::try_from(entries).unwrap() {
            cache.put_simhash(
                node_id,
                Some(crate::search::vector::simhash::SimHash::from_bits(node_id)),
            );
        }
        session.restore_cache(identity.clone(), cache);
        assert!(session.retained_bytes().unwrap() <= usize::try_from(budget).unwrap());

        session.enforce_limits(&measured).unwrap();

        assert_eq!(session.simhash_count(), kept);
        assert_eq!(
            session.stats().simhash_evictions(),
            u64::try_from(entries - kept).unwrap()
        );
        let cache = session.caches.get(&identity).unwrap();
        assert!(cache
            .simhashes
            .contains_key(&u64::try_from(entries - 1).unwrap()));
        assert_eq!(
            cache.simhashes.contains_key(&0),
            kept == entries,
            "the least recently used SimHashes go first"
        );
    }
}

#[test]
fn build_session_rebinds_its_budget_without_evicting() {
    use crate::search::vector::distance::Cosine;

    let per_simhash = VECTOR_BUILD_SESSION_SIMHASH_OVERHEAD_BYTES + core::mem::size_of::<u64>();
    let full = VECTOR_BUILD_SESSION_NAMESPACE_OVERHEAD_BYTES + 10 * per_simhash;
    let mut session =
        VectorBuildSession::<Cosine>::with_test_simhashes(NonZeroU64::new(1 << 20).unwrap(), 10);
    let share = full - per_simhash;
    assert!(!session.exceeds_limits());
    session.set_max_retained_bytes(NonZeroU64::new(u64::try_from(share).unwrap()).unwrap());
    assert_eq!(session.max_payload_bytes(), share);
    assert_eq!(
        session.max_simhashes,
        share / VECTOR_BUILD_SESSION_BUDGET_BYTES_PER_ENTRY,
        "class caps scale with the rebound budget"
    );
    assert_eq!(session.simhash_count(), 10, "rebinding evicts nothing");
    assert_eq!(session.retained_bytes().unwrap(), full);
    assert!(session.exceeds_limits());

    // The next eviction honours the rebound byte budget and class caps.
    session.shrink_to(usize::MAX).unwrap();
    assert_eq!(session.simhash_count(), session.max_simhashes);
    assert!(session.retained_bytes().unwrap() <= share);
    assert!(!session.exceeds_limits());
    assert_session_bookkeeping(&session);

    // A budget whose bytes still fit can lower a class cap below the count.
    let mut session =
        VectorBuildSession::<Cosine>::with_test_simhashes(NonZeroU64::new(1 << 20).unwrap(), 10);
    let dense = 8 * VECTOR_BUILD_SESSION_BUDGET_BYTES_PER_ENTRY;
    assert!(full <= dense);
    session.set_max_retained_bytes(NonZeroU64::new(u64::try_from(dense).unwrap()).unwrap());
    assert!(
        session.exceeds_limits(),
        "10 SimHashes exceed a cap of 8 within the byte budget"
    );
    session.shrink_to(usize::MAX).unwrap();
    assert_eq!(session.simhash_count(), 8);
    assert_eq!(session.stats().simhash_evictions(), 2);
    assert!(!session.exceeds_limits());
    session.set_max_retained_bytes(NonZeroU64::new(1 << 20).unwrap());
    assert!(
        !session.exceeds_limits(),
        "a larger budget only loosens limits"
    );
}

#[test]
fn build_session_reports_each_exceeded_limit() {
    use crate::encoding::v2::keys::scope::DataScope;
    use crate::search::vector::distance::Cosine;

    let identity = session_identity(DataScope::LegacyUnscoped, 87);
    let session = |max_bytes: usize, max_items, max_neighbors, max_simhashes| {
        let mut session = VectorBuildSession::<Cosine>::with_test_limits(
            NonZeroU64::new(u64::try_from(max_bytes).unwrap()).unwrap(),
            max_items,
            max_neighbors,
            max_simhashes,
        );
        let mut cache = session.take_cache(&identity, 8, 4).unwrap();
        for node_id in [1, 2] {
            cache.put_item(0, node_id, None, 8);
            cache.put_simhash(node_id, None);
            cache.install_loaded_neighbor(
                MutationOpCache::<Cosine>::node_row_id(0, node_id),
                NeighborRowValue::KnownAbsent,
            );
        }
        session.restore_cache(identity.clone(), cache);
        session
    };
    let charged = session(1 << 20, 2, 2, 2).retained_bytes().unwrap();

    for (max_bytes, max_items, max_neighbors, max_simhashes, exceeds) in [
        (charged, 2, 2, 2, false),
        (charged - 1, 2, 2, 2, true),
        (charged, 1, 2, 2, true),
        (charged, 2, 1, 2, true),
        (charged, 2, 2, 1, true),
    ] {
        let mut session = session(max_bytes, max_items, max_neighbors, max_simhashes);
        assert_eq!(
            session.exceeds_limits(),
            exceeds,
            "{max_bytes} bytes, caps {max_items}/{max_neighbors}/{max_simhashes}"
        );
        // Exactly an exceeded limit makes the next eviction pass evict.
        session.shrink_to(usize::MAX).unwrap();
        let stats = session.stats();
        assert_eq!(
            stats.item_evictions() + stats.neighbor_evictions() + stats.simhash_evictions() > 0,
            exceeds
        );
        assert!(!session.exceeds_limits());
    }
}

#[test]
fn build_session_shrinks_clean_state_without_a_transaction() {
    use crate::encoding::v2::keys::scope::DataScope;
    use crate::search::vector::distance::Cosine;

    let per_simhash = VECTOR_BUILD_SESSION_SIMHASH_OVERHEAD_BYTES + core::mem::size_of::<u64>();
    let full = VECTOR_BUILD_SESSION_NAMESPACE_OVERHEAD_BYTES + 10 * per_simhash;
    let mut session =
        VectorBuildSession::<Cosine>::with_test_simhashes(NonZeroU64::new(1 << 20).unwrap(), 10);
    assert_eq!(session.retained_bytes().unwrap(), full);

    session.shrink_to(full - per_simhash).unwrap();
    assert_eq!(session.simhash_count(), 9);
    assert!(
        session
            .caches
            .values()
            .all(|cache| !cache.simhashes.contains_key(&0)),
        "the least recently used SimHash goes first"
    );
    session.shrink_to(0).unwrap();
    assert!(session.caches.is_empty());
    assert_eq!(session.retained_bytes().unwrap(), 0);
    assert_eq!(session.stats().simhash_evictions(), 10);

    // A dirty row cannot be evicted without a transaction to flush it.
    let identity = session_identity(DataScope::LegacyUnscoped, 85);
    let row = MutationOpCache::<Cosine>::node_row_id(0, 1);
    let mut dirty = VectorBuildSession::<Cosine>::new(NonZeroU64::new(1 << 20).unwrap());
    let mut cache = dirty.take_cache(&identity, 8, 4).unwrap();
    cache.install_loaded_neighbor(row, NeighborRowValue::KnownAbsent);
    cache
        .stage_loaded_neighbor(row, neighbors(1, vec![2]))
        .unwrap();
    dirty.restore_cache(identity.clone(), cache);
    assert!(matches!(
        dirty.shrink_to(0),
        Err(HelixDbError::InvariantViolation(_))
    ));
    assert!(
        dirty
            .caches
            .get(&identity)
            .unwrap()
            .neighbor(row)
            .unwrap()
            .is_dirty(),
        "a refused eviction keeps the dirty row"
    );
    assert_session_bookkeeping(&dirty);
}

#[test]
fn large_build_sessions_free_their_entries_off_the_dropping_thread() {
    use crate::encoding::v2::keys::scope::DataScope;
    use crate::search::vector::distance::Cosine;

    const NAMESPACES: u64 = 64;
    let item = Arc::new(Item::<Cosine>::new(vec![1.0, 0.0]));
    let session = |payload_bytes| {
        let mut session = VectorBuildSession::<Cosine>::new(NonZeroU64::new(1 << 40).unwrap());
        for physical_index_id in 0..NAMESPACES {
            let identity = session_identity(DataScope::LegacyUnscoped, 86 + physical_index_id);
            let mut cache = session.take_cache(&identity, 8, 4).unwrap();
            cache.put_item(0, 1, Some(Arc::clone(&item)), payload_bytes);
            cache.put_simhash(1, None);
            session.restore_cache(identity, cache);
        }
        session.admit_entity();
        // One unflushed row and one unadmitted entity in the first namespace.
        let identity = session_identity(DataScope::LegacyUnscoped, 86);
        let row = MutationOpCache::<Cosine>::node_row_id(0, 1);
        let mut cache = session.take_cache(&identity, 8, 4).unwrap();
        cache.install_loaded_neighbor(row, NeighborRowValue::KnownAbsent);
        cache
            .stage_loaded_neighbor(row, neighbors(1, vec![2]))
            .unwrap();
        session.restore_cache(identity.clone(), cache);
        session.record_entity_changes(&identity, 1, [row]);
        assert!(session.has_dirty_neighbors());
        assert_eq!(
            session.victims.items.len(),
            usize::try_from(NAMESPACES).unwrap()
        );
        assert_session_bookkeeping(&session);
        session
    };

    // A small session keeps its state and frees it inline, before `drop` returns.
    let mut small = session(8);
    assert!(small.free_state_in_background().is_none());
    assert_eq!(small.caches.len(), usize::try_from(NAMESPACES).unwrap());
    drop(small);
    assert_eq!(Arc::strong_count(&item), 1);

    // A large one hands its entries, eviction index, dirty set, and entity
    // journal to another thread, which frees them while the session lives.
    let mut large = session(VECTOR_BUILD_SESSION_BACKGROUND_DROP_BYTES);
    assert!(large.retained_bytes().unwrap() >= VECTOR_BUILD_SESSION_BACKGROUND_DROP_BYTES);
    let freeing = large
        .free_state_in_background()
        .expect("a large session frees on another thread");
    assert_ne!(freeing.thread().id(), std::thread::current().id());
    assert!(large.caches.is_empty());
    assert!(large.victims.items.is_empty());
    assert!(large.victims.neighbors.is_empty());
    assert!(large.victims.simhashes.is_empty());
    assert!(large.dirty.is_empty());
    assert!(large.entity_changes.is_empty());
    assert_eq!(large.retained_bytes().unwrap(), 0);
    assert_session_bookkeeping(&large);
    freeing.join().unwrap();
    assert_eq!(
        Arc::strong_count(&item),
        1,
        "the freeing thread dropped every entry"
    );
    drop(large);

    // Dropping a large session hands its state off the same way.
    drop(session(VECTOR_BUILD_SESSION_BACKGROUND_DROP_BYTES));
    let deadline = std::time::Instant::now() + std::time::Duration::from_secs(30);
    while Arc::strong_count(&item) > 1 {
        assert!(
            std::time::Instant::now() < deadline,
            "a background drop frees the session's entries"
        );
        std::thread::sleep(std::time::Duration::from_millis(1));
    }
}

#[test]
fn build_session_stats_reset_without_dropping_state() {
    use crate::encoding::v2::keys::scope::DataScope;
    use crate::search::vector::distance::Cosine;

    let identity = session_identity(DataScope::LegacyUnscoped, 83);
    let mut session = VectorBuildSession::<Cosine>::new(NonZeroU64::new(1 << 20).unwrap());
    let mut cache = session.take_cache(&identity, 8, 4).unwrap();
    cache.put_item(0, 1, None, 8);
    assert!(cache.item(0, 1).is_some());
    assert!(cache.item(0, 2).is_none());
    session.restore_cache(identity, cache);
    assert_eq!(session.stats().item_hits(), 1);
    assert_eq!(session.stats().item_misses(), 1);

    session.reset_stats();

    assert_eq!(session.stats(), VectorBuildSessionStats::default());
    assert_eq!(session.item_count(), 1);
}

/// Recomputes every session-level index by scanning namespaces.
///
/// Attached namespaces must be non-empty and hold no unfolded telemetry, and
/// the running totals, victim index, and dirty set must equal the scan.
fn assert_session_bookkeeping<D: Distance>(session: &VectorBuildSession<D>) {
    let mut footprint = SessionFootprint::default();
    let mut victims = SessionVictims::default();
    let mut dirty = BTreeSet::new();
    for (identity, cache) in &session.caches {
        assert!(
            cache.item_count() + cache.neighbor_count() + cache.simhash_count() > 0,
            "an attached namespace retains an entry"
        );
        assert_eq!(cache.stats, VectorBuildSessionStats::default());
        footprint.items += cache.item_count();
        footprint.neighbors += cache.neighbor_count();
        footprint.simhashes += cache.simhash_count();
        footprint.payload_bytes += cache.retained_payload_bytes as u128;
        for victim in VectorBuildSession::<D>::namespace_victims(identity, cache) {
            assert!(victims.of_kind(victim.kind).insert(victim));
        }
        if cache.oldest_dirty_neighbor().is_some() {
            dirty.insert(identity.clone());
        }
    }
    assert_eq!(session.footprint, footprint);
    assert_eq!(session.victims.items, victims.items);
    assert_eq!(session.victims.neighbors, victims.neighbors);
    assert_eq!(session.victims.simhashes, victims.simhashes);
    assert_eq!(session.dirty, dirty);
}

/// Returns the recency of every attached entry, asserting each is unique.
fn entry_touches<D: Distance>(session: &VectorBuildSession<D>) -> BTreeSet<CacheSequence> {
    let touches = session
        .caches
        .values()
        .flat_map(|cache| {
            assert_recency_is_consistent(cache);
            cache
                .items
                .iter()
                .map(|(_, cached)| cached.last_touch)
                .chain(
                    cache
                        .neighbor_rows
                        .iter()
                        .map(|(_, cached)| cached.last_touch()),
                )
                .chain(cache.simhashes.iter().map(|(_, cached)| cached.last_touch))
        })
        .collect::<BTreeSet<_>>();
    assert_eq!(
        touches.len(),
        session.item_count() + session.neighbor_count() + session.simhash_count()
    );
    touches
}

#[test]
fn build_session_entry_overheads_cover_their_structures() {
    use crate::search::vector::distance::Cosine;
    use core::mem::size_of;

    // A hash-map slot holds its key, its value, and one control byte, and a
    // table is at most seven-eighths full. A recency order allocates at
    // most four entries per value. Every heap allocation carries at least
    // a 16-byte allocator header.
    const ALLOCATION_HEADER: usize = 16;
    let slot = |key: usize, value: usize| (key + value + 1) * 8 / 7;
    // An item shares one reference-counted decoded value and its vector buffer.
    let item = slot(size_of::<(u16, NodeId)>(), size_of::<CachedItem<Cosine>>())
        + 4 * size_of::<(CacheSequence, (u16, NodeId))>()
        + 2 * size_of::<usize>()
        + size_of::<Item<'static, Cosine>>()
        + 2 * ALLOCATION_HEADER;
    // A dirty neighbor row holds its original and current neighbor lists
    // and a dirty-set entry.
    let neighbor = slot(size_of::<NeighborRowId>(), size_of::<CachedNeighbor>())
        + 5 * size_of::<(CacheSequence, NeighborRowId)>()
        + 2 * ALLOCATION_HEADER;
    let simhash = slot(size_of::<NodeId>(), size_of::<CachedSimHash>())
        + 4 * size_of::<(CacheSequence, NodeId)>();
    for (kind, needed, charged) in [
        ("item", item, VECTOR_BUILD_SESSION_ITEM_OVERHEAD_BYTES),
        (
            "neighbor",
            neighbor,
            VECTOR_BUILD_SESSION_NEIGHBOR_OVERHEAD_BYTES,
        ),
        (
            "SimHash",
            simhash,
            VECTOR_BUILD_SESSION_SIMHASH_OVERHEAD_BYTES,
        ),
    ] {
        assert!(
            needed <= charged,
            "a {kind} entry needs {needed} bookkeeping bytes but is charged {charged}"
        );
    }
}

#[test]
fn build_session_namespace_overhead_covers_its_structures() {
    use crate::encoding::v2::keys::scope::DataScope;
    use crate::search::vector::distance::Cosine;
    use core::mem::size_of;

    // A hash-map slot holds its key, its value, and one control byte, and a
    // table is at most seven-eighths full. The smallest table has four
    // buckets plus a control group, the smallest recency order four
    // entries, and the smallest B-tree set one leaf.
    let slot = |key: usize, value: usize| (key + value + 1) * 8 / 7;
    let table = |key: usize, value: usize| 4 * (key + value) + 4 + 16;
    let order = |entry: usize| 4 * entry;
    let leaf = |key: usize| 16 + 11 * key;
    let identity = session_identity(DataScope::LegacyUnscoped, 1);
    let name = identity.physical_name().len();
    let namespace = slot(
        size_of::<VectorGenerationIdentity>(),
        size_of::<MutationOpCache<Cosine>>(),
    ) + name
        + 3 * (size_of::<SessionEvictionOrder>() + name)
        + size_of::<VectorGenerationIdentity>()
        + name
        + table(size_of::<(u16, NodeId)>(), size_of::<CachedItem<Cosine>>())
        + table(size_of::<NeighborRowId>(), size_of::<CachedNeighbor>())
        + table(size_of::<NodeId>(), size_of::<CachedSimHash>())
        + order(size_of::<(CacheSequence, (u16, NodeId))>())
        + order(size_of::<(CacheSequence, NeighborRowId)>())
        + leaf(size_of::<(CacheSequence, NeighborRowId)>())
        + order(size_of::<(CacheSequence, NodeId)>());
    assert!(
        namespace <= VECTOR_BUILD_SESSION_NAMESPACE_OVERHEAD_BYTES,
        "a namespace needs {namespace} bookkeeping bytes"
    );
}

#[tokio::test]
async fn build_session_evicts_global_lru_across_namespaces_and_drops_emptied_ones() {
    use crate::encoding::v2::keys::scope::DataScope;
    use crate::search::vector::distance::Cosine;

    let identities = [91, 92, 93].map(|id| session_identity(DataScope::LegacyUnscoped, id));
    let mut session = VectorBuildSession::<Cosine>::new(NonZeroU64::new(1 << 20).unwrap());
    // Namespace 91 holds the two oldest entries; the others interleave.
    for (namespace, node_id) in [(0, 1), (0, 2), (1, 1), (2, 1), (1, 2), (2, 2)] {
        let identity = &identities[namespace];
        let mut cache = session.take_cache(identity, 8, 4).unwrap();
        cache.put_simhash(
            node_id,
            Some(crate::search::vector::simhash::SimHash::from_bits(node_id)),
        );
        session.restore_cache(identity.clone(), cache);
    }
    assert_eq!(session.caches.len(), 3);
    assert_session_bookkeeping(&session);

    let per_simhash = VECTOR_BUILD_SESSION_SIMHASH_OVERHEAD_BYTES + core::mem::size_of::<u64>();
    let budget = 2 * VECTOR_BUILD_SESSION_NAMESPACE_OVERHEAD_BYTES + 4 * per_simhash;
    session.max_payload_bytes = budget;
    let db = session_test_db("vector-build-session-global-lru").await;
    let transaction = db.begin(IsolationLevel::Snapshot).unwrap();
    session
        .enforce_limits(&MeasuredVectorTransaction::new(&transaction))
        .unwrap();

    assert!(
        !session.caches.contains_key(&identities[0]),
        "a namespace emptied by eviction is dropped and uncharged"
    );
    assert_eq!(session.caches.len(), 2);
    assert_eq!(session.simhash_count(), 4);
    assert_eq!(session.retained_bytes().unwrap(), budget);
    assert_eq!(session.stats().simhash_evictions(), 2);
    assert_session_bookkeeping(&session);
}

#[tokio::test]
async fn build_session_keeps_only_budgeted_namespaces_of_many_partitions() {
    use crate::encoding::v2::keys::scope::{DataScope, TenantId};
    use crate::search::vector::distance::Cosine;

    const TENANTS: u64 = 2_000;
    const KEPT: u64 = 64;
    let per_namespace = VECTOR_BUILD_SESSION_NAMESPACE_OVERHEAD_BYTES
        + VECTOR_BUILD_SESSION_SIMHASH_OVERHEAD_BYTES
        + core::mem::size_of::<u64>();
    let kept_bytes = usize::try_from(KEPT).unwrap() * per_namespace;
    let mut session = VectorBuildSession::<Cosine>::new(
        NonZeroU64::new(u64::try_from(kept_bytes).unwrap()).unwrap(),
    );
    let db = session_test_db("vector-build-session-many-partitions").await;
    let transaction = db.begin(IsolationLevel::Snapshot).unwrap();
    let measured = MeasuredVectorTransaction::new(&transaction);
    let tenant = |tenant: u64| {
        session_identity(
            DataScope::Tenant(TenantId::from_u128(u128::from(tenant))),
            1,
        )
    };
    for id in 0..TENANTS {
        let identity = tenant(id);
        let mut cache = session.take_cache(&identity, 8, 4).unwrap();
        cache.put_simhash(
            1,
            Some(crate::search::vector::simhash::SimHash::from_bits(1)),
        );
        session.restore_cache(identity, cache);
        session.enforce_limits(&measured).unwrap();
    }

    assert_eq!(session.caches.len(), usize::try_from(KEPT).unwrap());
    assert_eq!(session.retained_bytes().unwrap(), kept_bytes);
    assert!((TENANTS - KEPT..TENANTS).all(|id| session.caches.contains_key(&tenant(id))));
    assert_eq!(session.stats().simhash_evictions(), TENANTS - KEPT);
    assert_session_bookkeeping(&session);
}

/// One random transition of a build session for the bookkeeping model.
#[derive(Debug, Clone)]
enum SessionOp {
    Item { namespace: u64, node_id: NodeId },
    SimHash { namespace: u64, node_id: NodeId },
    Neighbor { namespace: u64, node_id: NodeId },
    Stage { namespace: u64, node_id: NodeId },
    Enforce { budget: usize },
    Flush,
    Admit,
    Discard,
}

fn session_op() -> impl Strategy<Value = SessionOp> {
    let target = || (0_u64..4, 1_u64..8);
    prop_oneof![
        target().prop_map(|(namespace, node_id)| SessionOp::Item { namespace, node_id }),
        target().prop_map(|(namespace, node_id)| SessionOp::SimHash { namespace, node_id }),
        target().prop_map(|(namespace, node_id)| SessionOp::Neighbor { namespace, node_id }),
        target().prop_map(|(namespace, node_id)| SessionOp::Stage { namespace, node_id }),
        (0_usize..4 * VECTOR_BUILD_SESSION_NAMESPACE_OVERHEAD_BYTES)
            .prop_map(|budget| SessionOp::Enforce { budget }),
        Just(SessionOp::Flush),
        Just(SessionOp::Admit),
        Just(SessionOp::Discard),
    ]
}

/// Applies one entity mutation to a namespace the way planning does.
fn mutate_session_namespace<D: Distance>(
    session: &mut VectorBuildSession<D>,
    namespace: u64,
    node_id: NodeId,
    mutate: impl FnOnce(&mut MutationOpCache<D>),
) {
    use crate::encoding::v2::keys::scope::DataScope;

    let identity = session_identity(DataScope::LegacyUnscoped, 200 + namespace);
    let mut cache = session.take_cache(&identity, 8, 4).unwrap();
    cache.begin_entity();
    mutate(&mut cache);
    let changed = cache.finish_entity_changes();
    session.restore_cache(identity.clone(), cache);
    session.record_entity_changes(&identity, node_id, changed);
}

proptest! {
    #[test]
    fn build_session_bookkeeping_matches_a_namespace_scan(
        ops in prop::collection::vec(session_op(), 1..48),
    ) {
        use crate::search::vector::distance::Cosine;
        type Cache = MutationOpCache<Cosine>;
        const UNBOUNDED: usize = 1 << 20;

        tokio::runtime::Builder::new_current_thread()
            .enable_all()
            .build()
            .unwrap()
            .block_on(async {
                let db = session_test_db("vector-build-session-bookkeeping").await;
                let transaction = db.begin(IsolationLevel::Snapshot).unwrap();
                let measured = MeasuredVectorTransaction::new(&transaction);
                let mut session = VectorBuildSession::<Cosine>::new(
                    NonZeroU64::new(u64::try_from(UNBOUNDED).unwrap()).unwrap(),
                );
                for op in ops {
                    match op {
                        SessionOp::Item { namespace, node_id } => {
                            mutate_session_namespace(&mut session, namespace, node_id, |cache| {
                                cache.put_item(0, node_id, None, 8);
                            });
                        }
                        SessionOp::SimHash { namespace, node_id } => {
                            mutate_session_namespace(&mut session, namespace, node_id, |cache| {
                                cache.put_simhash(
                                    node_id,
                                    Some(crate::search::vector::simhash::SimHash::from_bits(node_id)),
                                );
                            });
                        }
                        SessionOp::Neighbor { namespace, node_id } => {
                            mutate_session_namespace(&mut session, namespace, node_id, |cache| {
                                cache.install_loaded_neighbor(
                                    Cache::node_row_id(0, node_id),
                                    neighbors(node_id, vec![node_id + 8]),
                                );
                            });
                        }
                        SessionOp::Stage { namespace, node_id } => {
                            mutate_session_namespace(&mut session, namespace, node_id, |cache| {
                                let row = Cache::node_row_id(0, node_id);
                                if cache.contains_neighbor(row) {
                                    cache
                                        .stage_loaded_neighbor(
                                            row,
                                            neighbors(node_id, vec![node_id + 9]),
                                        )
                                        .unwrap();
                                }
                            });
                        }
                        SessionOp::Enforce { budget } => {
                            session.max_payload_bytes = budget;
                            let before = entry_touches(&session);
                            session.enforce_limits(&measured).unwrap();
                            let after = entry_touches(&session);
                            session.max_payload_bytes = UNBOUNDED;
                            assert!(session.retained_bytes().unwrap() <= budget);
                            assert!(after.is_subset(&before));
                            let newest_evicted = before.difference(&after).last();
                            assert!(
                                newest_evicted
                                    .zip(after.first())
                                    .is_none_or(|(evicted, kept)| evicted < kept),
                                "eviction removes the globally least recent entries"
                            );
                        }
                        SessionOp::Flush => {
                            session.flush_all(&measured).unwrap();
                            assert!(!session.has_dirty_neighbors());
                        }
                        SessionOp::Admit => session.admit_entity(),
                        SessionOp::Discard => {
                            session.flush_all(&measured).unwrap();
                            session.discard_entity();
                        }
                    }
                    assert_session_bookkeeping(&session);
                }
            });
    }
}

/// Hits, inserts, and staged rows across namespaces keep every entry
/// within the budget after each eviction, and every recency order within
/// its bound, while eviction flushes dirty rows it takes.
#[tokio::test]
async fn build_session_budget_holds_under_hit_and_insert_churn() {
    use crate::encoding::v2::keys::scope::DataScope;
    use crate::search::vector::distance::Cosine;
    type Cache = MutationOpCache<Cosine>;

    let db = session_test_db("vector-build-session-churn").await;
    let transaction = db.begin(IsolationLevel::Snapshot).unwrap();
    let measured = MeasuredVectorTransaction::new(&transaction);
    let item = Arc::new(Item::<Cosine>::new(vec![1.0, 0.0]));
    let budget = 3 * VECTOR_BUILD_SESSION_NAMESPACE_OVERHEAD_BYTES
        + 48 * (VECTOR_BUILD_SESSION_ITEM_OVERHEAD_BYTES + 16);
    let mut session =
        VectorBuildSession::<Cosine>::new(NonZeroU64::new(u64::try_from(budget).unwrap()).unwrap());
    let mut random = 0x9E37_79B9_7F4A_7C15_u64;
    for round in 0..300_u64 {
        let identity = session_identity(DataScope::LegacyUnscoped, 300 + round % 3);
        let mut cache = session.take_cache(&identity, 8, 4).unwrap();
        for _ in 0..64 {
            random = random
                .wrapping_mul(6_364_136_223_846_793_005)
                .wrapping_add(1_442_695_040_888_963_407);
            let node_id = (random >> 33) % 96;
            let row = Cache::node_row_id(0, node_id);
            match random >> 60 {
                0..=8 => {
                    if cache.item(0, node_id).is_none() {
                        cache.put_item(0, node_id, Some(Arc::clone(&item)), 16);
                    }
                }
                9..=11 => {
                    if cache.simhash(node_id).is_none() {
                        cache.put_simhash(node_id, None);
                    }
                }
                12..=13 => {
                    if cache.touched_neighbor(row).is_none() {
                        cache.install_loaded_neighbor(row, NeighborRowValue::KnownAbsent);
                    }
                }
                _ => {
                    if cache.contains_neighbor(row) {
                        cache
                            .stage_loaded_neighbor(
                                row,
                                neighbors(node_id, vec![node_id + 100 + round]),
                            )
                            .unwrap();
                    }
                }
            }
        }
        assert_recency_is_consistent(&cache);
        session.restore_cache(identity, cache);
        session.admit_entity();
        session.enforce_limits(&measured).unwrap();
        assert!(session.retained_bytes().unwrap() <= budget);
        assert_session_bookkeeping(&session);
    }
    let stats = session.stats();
    assert!(stats.item_hits() > 0 && stats.neighbor_hits() > 0 && stats.simhash_hits() > 0);
    assert!(stats.item_evictions() > 0);
    assert!(stats.neighbor_evictions() > 0);
    assert!(stats.simhash_evictions() > 0);
    assert!(stats.dirty_neighbor_flushes() > 0);
}

/// Eviction under pressure never drops a staged row: without a
/// transaction it refuses, and with one every evicted dirty row is
/// written before it leaves the cache.
#[tokio::test]
async fn dirty_rows_survive_eviction_pressure() {
    use crate::encoding::v2::keys::scope::DataScope;
    use crate::search::vector::distance::Cosine;
    type Cache = MutationOpCache<Cosine>;

    let identity = session_identity(DataScope::LegacyUnscoped, 310);
    let staged = |node_id: NodeId| vec![node_id + 1_000, node_id + 2_000];
    let mut session = VectorBuildSession::<Cosine>::new(NonZeroU64::new(1 << 20).unwrap());
    let mut cache = session.take_cache(&identity, 8, 4).unwrap();
    for node_id in 0..64 {
        let row = Cache::node_row_id(0, node_id);
        let proof = cache.prove_new_neighbor_row(row).unwrap();
        cache.stage_new_neighbor(proof, neighbors(node_id, staged(node_id)));
        // Clean rows and hits interleave with the dirty rows' recency.
        cache.install_loaded_neighbor(
            Cache::node_row_id(0, node_id + 500),
            NeighborRowValue::KnownAbsent,
        );
        if node_id % 3 == 0 {
            assert!(cache
                .touched_neighbor(Cache::node_row_id(0, node_id / 2))
                .is_some());
        }
        cache.put_simhash(node_id, None);
    }
    session.restore_cache(identity.clone(), cache);
    session.admit_entity();
    let dirty_rows = |session: &VectorBuildSession<Cosine>| {
        (0..64)
            .filter(|node_id| {
                session
                    .caches
                    .get(&identity)
                    .and_then(|cache| cache.neighbor(Cache::node_row_id(0, *node_id)))
                    .is_some_and(CachedNeighbor::is_dirty)
            })
            .count()
    };

    assert!(matches!(
        session.shrink_to(0),
        Err(HelixDbError::InvariantViolation(_))
    ));
    assert_eq!(
        dirty_rows(&session),
        64,
        "a refused eviction keeps every dirty row"
    );
    assert_session_bookkeeping(&session);

    let db = session_test_db("vector-build-session-dirty-pressure").await;
    let transaction = db.begin(IsolationLevel::Snapshot).unwrap();
    let measured = MeasuredVectorTransaction::new(&transaction);
    let budget = VECTOR_BUILD_SESSION_NAMESPACE_OVERHEAD_BYTES
        + 8 * (VECTOR_BUILD_SESSION_NEIGHBOR_OVERHEAD_BYTES + 64);
    session.max_payload_bytes = budget;
    session.enforce_limits(&measured).unwrap();
    assert!(session.retained_bytes().unwrap() <= budget);
    let kept = dirty_rows(&session);
    assert!(kept < 64, "the budget evicted dirty rows");
    assert_eq!(
        session.stats().dirty_neighbor_flushes(),
        u64::try_from(64 - kept).unwrap(),
        "each evicted dirty row was flushed once"
    );
    assert_session_bookkeeping(&session);

    let keyspace = VectorRowKeyspace::from_allocated(
        identity.physical_name().to_string(),
        identity.physical_index_id(),
        identity.scope(),
    );
    let node_ids = (0..64).collect::<Vec<_>>();
    let read_rows = || async {
        VectorRows::new(&transaction, &keyspace)
            .layer0_neighbor_rows(&node_ids)
            .await
            .unwrap()
    };
    for (node_id, written) in node_ids.iter().zip(read_rows().await) {
        let row = Cache::node_row_id(0, *node_id);
        match session
            .caches
            .get(&identity)
            .and_then(|cache| cache.neighbor(row))
        {
            Some(cached) => {
                assert!(cached.is_dirty());
                assert_eq!(cached.current(), &neighbors(*node_id, staged(*node_id)));
                assert_eq!(written, None);
            }
            None => assert_eq!(written, Some(staged(*node_id))),
        }
    }

    session.flush_all(&measured).unwrap();
    assert_eq!(dirty_rows(&session), 0);
    assert!(read_rows()
        .await
        .into_iter()
        .zip(&node_ids)
        .all(|(written, node_id)| written == Some(staged(*node_id))));
}

#[tokio::test]
async fn unchanged_canonical_neighbors_flush_without_row_or_reverse_writes() {
    let db = test_inner_db("unchanged_neighbors_have_no_writes").await;
    let txn = db.begin(IsolationLevel::Snapshot).unwrap();
    let measured = MeasuredVectorTransaction::new(&txn);
    let identity = test_support::index::<Cosine>("embeddings", 3)
        .build_session_identity()
        .clone();
    let key = (0, 99);
    let neighbors = canonical_neighbor_set(key.1, vec![2, 4, 8]);
    let mut session = VectorBuildSession::<Cosine>::new(NonZeroU64::new(1 << 20).unwrap());
    let mut mutation_cache = session
        .take_cache(&identity, usize::MAX, usize::MAX)
        .unwrap();
    let row = MutationOpCache::<Cosine>::node_row_id(key.0, key.1);
    mutation_cache.install_loaded_neighbor(row, NeighborRowValue::Present(neighbors.clone()));
    mutation_cache
        .stage_loaded_neighbor(row, NeighborRowValue::Present(neighbors))
        .unwrap();
    session.restore_cache(identity, mutation_cache);
    assert!(session.has_dirty_neighbors());

    let _ = session.begin_entity(None).flush(&measured).unwrap();

    assert!(!session.has_dirty_neighbors());
    assert_eq!(measured.measurement().unwrap().operations(), 0);
    assert_eq!(measured.measurement().unwrap().encoded_bytes(), 0);
}

#[tokio::test]
async fn failed_neighbor_flush_retains_dirty_state_for_exact_retry() {
    let db = test_inner_db("failed_neighbor_flush_retries_exactly").await;
    let txn = db.begin(IsolationLevel::Snapshot).unwrap();
    let measured = MeasuredVectorTransaction::with_hooks(
        &txn,
        crate::search::vector::seam::VectorSeam::armed(),
    );
    let identity = test_support::index::<Cosine>("embeddings", 3)
        .build_session_identity()
        .clone();
    let row = MutationOpCache::<Cosine>::node_row_id(0, 99);
    let mut session = VectorBuildSession::<Cosine>::new(NonZeroU64::new(1 << 20).unwrap());
    let mut mutation_cache = session
        .take_cache(&identity, usize::MAX, usize::MAX)
        .unwrap();
    install_dirty_test_neighbors(&mut mutation_cache, 0, 99, vec![2], vec![3]);
    session.restore_cache(identity.clone(), mutation_cache);

    measured.fail_next_write();
    assert!(session.begin_entity(None).flush(&measured).is_err());
    let mutation_cache = session
        .take_cache(&identity, usize::MAX, usize::MAX)
        .unwrap();
    assert_eq!(
        cached_original_neighbors(&mutation_cache, 0, 99),
        Some(&[2][..])
    );
    assert_eq!(
        cached_current_neighbors(&mutation_cache, 0, 99),
        Some(&[3][..])
    );
    assert_eq!(mutation_cache.oldest_dirty_neighbor(), Some(row));
    assert_eq!(measured.measurement().unwrap().operations(), 0);
    session.restore_cache(identity, mutation_cache);

    let _ = session.begin_entity(None).flush(&measured).unwrap();
    assert!(!session.has_dirty_neighbors());
    assert_eq!(measured.measurement().unwrap().operations(), 3);

    let _ = session.begin_entity(None).flush(&measured).unwrap();
    assert_eq!(measured.measurement().unwrap().operations(), 3);
}
