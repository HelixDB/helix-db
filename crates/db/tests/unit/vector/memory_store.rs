//! Production contracts for the resident vector-memory boundary.
//!
//! This child module verifies that cache capability variants,
//! transaction-local and commit-window fences, managed lookup, bounded
//! hydration, shutdown, and corruption handling use the real production key
//! and value codecs. It writes only isolated in-memory databases and does not
//! add or alter any persisted vector format.

//! Behavioural oracle for [`VectorMemoryStore`].
//!
//! These tests pin what callers observe through the store boundary: lookup
//! bytes for every row kind and layer, upsert and removal semantics, hydration
//! admission order, and safety of concurrent lookups during removal. They use
//! only the public store surface so they hold for any resident layout.

use std::collections::{BTreeMap, HashMap};
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::Arc;

use bytes::Bytes;
use proptest::prelude::*;
use slatedb::config::DbReaderOptions;
use slatedb::object_store::memory::InMemory;
use slatedb::object_store::ObjectStore;
use slatedb::{Db, DbReader, IsolationLevel};
use tokio::sync::watch;

use super::*;
use crate::encoding::v2::keys::indexes::vector::{
    VectorLayer0NeighborsKey, VectorMemoryPrefixKey, VectorSimHashKey, VectorUpperNeighborsKey,
    VectorUpperVectorKey,
};
use crate::encoding::v2::keys::scope::TenantId;
use crate::encoding::v2::values::indexes::vector::neighbors::encode_upper_neighbors;
use crate::encoding::v2::values::indexes::vector::simhash::encode_simhash;
use crate::search::vector::storage::VectorRowKeyspace;
use crate::search::vector::test_support::read_fault::{FaultingRead, ReadFault};

/// Opens an isolated in-memory SlateDB for cache and hydration contracts.
async fn test_db(name: &str) -> Arc<Db> {
    Arc::new(
        Db::open(name, Arc::new(InMemory::new()))
            .await
            .expect("vector-memory contract database opens"),
    )
}

/// Writes one current-format row through a keyspace-bound production key.
fn put_row(
    txn: &slatedb::DbTransaction,
    keyspace: &VectorRowKeyspace,
    key: VectorKey,
    value: Bytes,
) {
    txn.put(keyspace.key(key), value)
        .expect("vector-memory contract row stages");
}

/// Verifies every valid cache capability and dirty-row ownership transition.
#[tokio::test]
async fn capability_and_fence_contracts() {
    let mut builder = VectorMemoryStoreBuilder::new(DataScope::LegacyUnscoped, 42, 10);
    builder.insert_simhash(7, SimHash::from_bits(7));
    builder.insert_upper_vector(7, Bytes::from_static(b"vector"));
    builder
        .insert_upper_neighbors(2, 7, &[8, 9])
        .expect("upper neighbors encode");
    builder.insert_upper_neighbors_bytes(3, 7, Bytes::from_static(b"raw"));
    builder.insert_upper_neighbors_bytes(4, 7, Bytes::from_static(b"raw-occupied"));
    builder
        .insert_upper_neighbors(5, 9, &[10])
        .expect("upper-neighbor-only eviction row encodes");
    builder.insert_simhash(8, SimHash::from_bits(8));
    builder.insert_upper_vector(8, Bytes::from_static(b"other"));
    let store = Arc::new(builder.build());
    assert_eq!(store.scope(), DataScope::LegacyUnscoped);
    assert_eq!(store.index_id(), 42);
    assert_eq!(store.visible_seq(), 10);
    assert!(store.is_visible_to_snapshot(10));
    assert!(!store.is_visible_to_snapshot(9));
    assert!(store.is_usable_for_writer_snapshot(10));
    assert!(store.is_usable_for_writer_snapshot(11));
    assert!(!store.is_usable_for_writer_snapshot(9));

    let uncached = VectorMemoryAccess::uncached();
    assert!(uncached.store().is_none());
    assert!(!uncached.is_node_dirty(1));
    assert!(!uncached.is_upper_neighbors_dirty(1, 1));

    let dirty = Arc::new(VectorMemoryDirtyRows::default());
    assert!(dirty.is_empty());
    dirty.mark_node_dirty(7);
    dirty.mark_upper_neighbors_dirty(2, 9);
    assert_eq!(dirty.dirty_nodes(), vec![7]);
    assert_eq!(dirty.dirty_upper_neighbors(), vec![(2, 9)]);

    let pending = Arc::new(VectorMemoryPendingDirtyRows::default());
    assert_eq!(pending.generation(), 0);
    pending.bump_generation();
    assert_eq!(pending.generation(), 1);
    drop(pending.lock_publish().await);

    let first = pending.acquire(&dirty);
    let second = pending.acquire(&dirty);
    let pending_access =
        VectorMemoryAccess::read_snapshot(Arc::clone(&store), Arc::clone(&pending));
    assert!(pending_access.store().is_some());
    assert!(pending_access.is_node_dirty(7));
    assert!(pending_access.is_upper_neighbors_dirty(2, 9));
    drop(first);
    assert!(pending.is_node_dirty(7));
    drop(second);
    assert!(!pending.is_node_dirty(7));
    VectorMemoryPendingDirtyRows::decrement(&pending.dirty_nodes, 999);

    assert_eq!(store.get_simhash(7), Some(SimHash::from_bits(7)));
    assert_eq!(
        store.get_upper_vector(7).unwrap(),
        Bytes::from_static(b"vector")
    );
    assert!(store.get_upper_neighbors_bytes(2, 7).is_some());
    store.remove_upper_neighbors(9, 999);
    store.remove_upper_neighbors(2, 7);
    assert!(store.get_upper_neighbors_bytes(2, 7).is_none());
    store.remove_upper_neighbors(3, 7);
    assert!(store.get_upper_neighbors_bytes(4, 7).is_some());
    assert!(store.get_upper_neighbors_bytes(5, 9).is_some());
    assert_eq!(store.get_simhash(8), Some(SimHash::from_bits(8)));

    let first_all = pending.acquire_all();
    let second_all = pending.acquire_all();
    assert!(pending.is_all_dirty());
    drop(first_all);
    assert!(pending.is_all_dirty());
    drop(second_all);
    assert!(!pending.is_all_dirty());
}

/// Verifies managed cache hits, misses, dirty bypass, and corrupt SimHash rows.
#[tokio::test]
async fn managed_lookup_contracts() {
    let db = test_db("production_vector_memory_managed_lookup").await;
    let keyspace = VectorRowKeyspace::new(
        "vector:memory:resident-snapshot".to_string(),
        DataScope::Tenant(TenantId::from_u128(7)),
    );
    let txn = db.begin(IsolationLevel::Snapshot).unwrap();
    put_row(
        &txn,
        &keyspace,
        VectorKey::UpperVector(VectorUpperVectorKey::new(keyspace.index_id(), 1)),
        Bytes::from_static(b"durable-vector"),
    );
    put_row(
        &txn,
        &keyspace,
        VectorKey::UpperNeighbors(VectorUpperNeighborsKey::new(keyspace.index_id(), 2, 1)),
        encode_upper_neighbors(&[2, 3]).unwrap(),
    );
    put_row(
        &txn,
        &keyspace,
        VectorKey::SimHash(VectorSimHashKey::new(keyspace.index_id(), 1)),
        Bytes::copy_from_slice(&encode_simhash(0x1234)),
    );
    put_row(
        &txn,
        &keyspace,
        VectorKey::SimHash(VectorSimHashKey::new(keyspace.index_id(), 9)),
        Bytes::from_static(b"corrupt"),
    );
    txn.commit().await.unwrap();

    let mut builder = VectorMemoryStoreBuilder::new(keyspace.scope(), keyspace.index_id(), 1);
    builder.insert_upper_vector(1, Bytes::from_static(b"stale"));
    builder.insert_upper_vector(3, Bytes::from_static(b"resident-vector"));
    builder.insert_upper_neighbors_bytes(4, 4, Bytes::from_static(b"corrupt-cache"));
    builder
        .insert_upper_neighbors(5, 5, &[6])
        .expect("stale missing-neighbor row encodes");
    let store = Arc::new(builder.build());
    let pending = Arc::new(VectorMemoryPendingDirtyRows::default());
    let dirty = VectorMemoryDirtyRows::default();
    dirty.mark_node_dirty(1);
    let _guard = pending.acquire(&dirty);
    let bypass = VectorMemoryAccess::read_snapshot(Arc::clone(&store), Arc::clone(&pending));
    assert_eq!(
        bypass
            .read_upper_vector_row(db.as_ref(), &keyspace, 1)
            .await
            .unwrap(),
        Some(Bytes::from_static(b"durable-vector"))
    );
    assert_eq!(
        store.get_upper_vector(1),
        Some(Bytes::from_static(b"stale"))
    );

    let managed = VectorMemoryAccess::read_snapshot(
        Arc::clone(&store),
        Arc::new(VectorMemoryPendingDirtyRows::default()),
    );
    assert_eq!(
        managed
            .read_upper_vector_rows(db.as_ref(), &keyspace, &[3])
            .await
            .unwrap(),
        vec![Some(Bytes::from_static(b"resident-vector"))]
    );
    store.remove_upper_vector(1);
    assert_eq!(
        managed
            .read_upper_vector_rows(db.as_ref(), &keyspace, &[1, 2])
            .await
            .unwrap(),
        vec![Some(Bytes::from_static(b"durable-vector")), None]
    );
    assert_eq!(
        managed
            .read_upper_vector_row(db.as_ref(), &keyspace, 1)
            .await
            .unwrap(),
        Some(Bytes::from_static(b"durable-vector"))
    );
    assert_eq!(
        managed
            .read_upper_vector_rows(db.as_ref(), &keyspace, &[1])
            .await
            .unwrap(),
        vec![Some(Bytes::from_static(b"durable-vector"))]
    );
    assert_eq!(
        managed
            .read_upper_vector_row(db.as_ref(), &keyspace, 2)
            .await
            .unwrap(),
        None
    );
    assert!(store.get_upper_vector(2).is_none());
    assert_eq!(
        managed
            .read_upper_neighbors(db.as_ref(), &keyspace, 2, 1)
            .await
            .unwrap(),
        Some(vec![2, 3])
    );
    assert_eq!(
        managed
            .read_upper_neighbors(db.as_ref(), &keyspace, 2, 2)
            .await
            .unwrap(),
        None
    );
    assert_eq!(
        managed
            .read_upper_neighbors(db.as_ref(), &keyspace, 2, 1)
            .await
            .unwrap(),
        Some(vec![2, 3])
    );
    assert!(managed
        .read_upper_neighbors(db.as_ref(), &keyspace, 4, 4)
        .await
        .is_err());
    assert_eq!(
        managed
            .read_upper_neighbors(db.as_ref(), &keyspace, 5, 5)
            .await
            .unwrap(),
        Some(vec![6])
    );
    store.remove_upper_neighbors(5, 5);
    assert_eq!(
        managed
            .read_upper_neighbors(db.as_ref(), &keyspace, 5, 5)
            .await
            .unwrap(),
        None
    );

    let mut local_cache = HashMap::new();
    let stats = managed
        .fill_simhash_cache::<true, _>(
            db.as_ref(),
            &keyspace,
            &[1, 2],
            &mut local_cache,
            "contract",
        )
        .await
        .unwrap();
    assert_eq!(stats.reads, 2);
    assert_eq!(stats.multi_get_calls, 1);
    assert!(stats.fetch_ns > 0);
    assert_eq!(local_cache.get(&1), Some(&Some(SimHash::from_bits(0x1234))));
    assert_eq!(local_cache.get(&2), Some(&None));
    let cached = managed
        .fill_simhash_cache::<true, _>(
            db.as_ref(),
            &keyspace,
            &[1, 2],
            &mut local_cache,
            "contract",
        )
        .await
        .unwrap();
    assert_eq!(cached.reads, 0);
    assert_eq!(cached.multi_get_calls, 0);

    // A store that caches SimHash 2 serves it and falls back to storage once
    // it is evicted.
    let mut builder = VectorMemoryStoreBuilder::new(keyspace.scope(), keyspace.index_id(), 1);
    builder.insert_simhash(2, SimHash::from_bits(99));
    let simhash_store = Arc::new(builder.build());
    let simhash_managed = VectorMemoryAccess::read_snapshot(
        Arc::clone(&simhash_store),
        Arc::new(VectorMemoryPendingDirtyRows::default()),
    );
    let (ordered, ordered_stats) = simhash_managed
        .read_simhash_rows_counted::<true, _>(
            db.as_ref(),
            &keyspace,
            &[2, 1],
            "ordered resident and storage rows",
        )
        .await
        .unwrap();
    assert_eq!(
        ordered,
        vec![
            Some(SimHash::from_bits(99)),
            Some(SimHash::from_bits(0x1234))
        ]
    );
    assert_eq!(ordered_stats.reads, 1);
    assert_eq!(ordered_stats.multi_get_calls, 1);
    assert!(ordered_stats.fetch_ns > 0);
    let resident_hit = simhash_managed
        .fill_simhash_cache::<true, _>(
            db.as_ref(),
            &keyspace,
            &[2],
            &mut HashMap::new(),
            "contract",
        )
        .await
        .unwrap();
    assert_eq!(resident_hit.reads, 0);
    simhash_store.remove_simhash(2);
    let storage_fallback = simhash_managed
        .fill_simhash_cache::<true, _>(
            db.as_ref(),
            &keyspace,
            &[2],
            &mut HashMap::new(),
            "contract",
        )
        .await
        .unwrap();
    assert_eq!(storage_fallback.reads, 1);
    assert!(simhash_store.get_simhash(2).is_none());

    assert!(managed
        .fill_simhash_cache::<true, _>(
            db.as_ref(),
            &keyspace,
            &[9],
            &mut HashMap::new(),
            "contract",
        )
        .await
        .is_err());
    assert!(managed
        .read_simhash_rows_counted::<true, _>(db.as_ref(), &keyspace, &[9], "corrupt ordered row",)
        .await
        .is_err());

    let point = FaultingRead::new(db.as_ref(), ReadFault::Point);
    assert!(managed
        .read_upper_neighbors(&point, &keyspace, 2, 777)
        .await
        .is_err());

    let multi_get = FaultingRead::new(db.as_ref(), ReadFault::MultiGet);
    assert!(managed
        .read_upper_vector_rows(&multi_get, &keyspace, &[777])
        .await
        .is_err());
    assert!(managed
        .read_upper_vector_row(&multi_get, &keyspace, 778)
        .await
        .is_err());
    assert!(managed
        .fill_simhash_cache::<true, _>(
            &multi_get,
            &keyspace,
            &[777],
            &mut HashMap::new(),
            "injected read failure",
        )
        .await
        .is_err());
}

/// Verifies strict, bounded, and shutdown hydration outcomes.
#[tokio::test]
async fn hydration_contracts() {
    let db = test_db("production_vector_memory_hydration").await;
    let keyspace = VectorRowKeyspace::new(
        "vector:memory:hydration".to_string(),
        DataScope::LegacyUnscoped,
    );
    let txn = db.begin(IsolationLevel::Snapshot).unwrap();
    put_row(
        &txn,
        &keyspace,
        VectorKey::UpperNeighbors(VectorUpperNeighborsKey::new(keyspace.index_id(), 2, 1)),
        Bytes::from_static(b"neighbors"),
    );
    put_row(
        &txn,
        &keyspace,
        VectorKey::SimHash(VectorSimHashKey::new(keyspace.index_id(), 1)),
        Bytes::copy_from_slice(&encode_simhash(0x55)),
    );
    put_row(
        &txn,
        &keyspace,
        VectorKey::UpperVector(VectorUpperVectorKey::new(keyspace.index_id(), 1)),
        Bytes::from_static(b"vector"),
    );
    txn.commit().await.unwrap();

    let (descriptor_bound, summary) = VectorMemoryStore::load(
        db.as_ref(),
        keyspace.scope(),
        keyspace.index_id(),
        1,
        VectorMemoryAdmissionBudget::Unbounded,
        None,
    )
    .await
    .unwrap();
    assert_eq!(summary.loaded_entries, 3);
    assert_eq!(
        summary.completion,
        VectorMemoryStoreLoadCompletion::Complete
    );
    assert_eq!(descriptor_bound.estimated_bytes(), summary.estimated_bytes);
    assert!(descriptor_bound.get_upper_neighbors_bytes(2, 1).is_some());
    assert_eq!(
        descriptor_bound.get_simhash(1),
        Some(SimHash::from_bits(0x55))
    );
    assert_eq!(
        descriptor_bound.get_upper_vector(1),
        Some(Bytes::from_static(b"vector"))
    );

    let txn = db.begin(IsolationLevel::Snapshot).unwrap();
    put_row(
        &txn,
        &keyspace,
        VectorKey::SimHash(VectorSimHashKey::new(keyspace.index_id(), 99)),
        Bytes::from_static(b"bad"),
    );
    txn.commit().await.unwrap();
    assert!(VectorMemoryStore::load(
        db.as_ref(),
        keyspace.scope(),
        keyspace.index_id(),
        1,
        VectorMemoryAdmissionBudget::Unbounded,
        None
    )
    .await
    .is_err());

    let bounded_db = test_db("production_vector_memory_bounded").await;
    let bounded_keyspace = VectorRowKeyspace::new(
        "vector:memory:bounded".to_string(),
        DataScope::LegacyUnscoped,
    );
    let txn = bounded_db.begin(IsolationLevel::Snapshot).unwrap();
    put_row(
        &txn,
        &bounded_keyspace,
        VectorKey::UpperNeighbors(VectorUpperNeighborsKey::new(
            bounded_keyspace.index_id(),
            1,
            7,
        )),
        Bytes::from_static(b"first"),
    );
    put_row(
        &txn,
        &bounded_keyspace,
        VectorKey::UpperNeighbors(VectorUpperNeighborsKey::new(
            bounded_keyspace.index_id(),
            1,
            8,
        )),
        Bytes::from_static(b"second"),
    );
    txn.commit().await.unwrap();
    let first_row_bytes = isolated_upper_row_admission_bytes(b"first".len() as u64);
    let (_, summary) = VectorMemoryStore::load(
        bounded_db.as_ref(),
        bounded_keyspace.scope(),
        bounded_keyspace.index_id(),
        1,
        VectorMemoryAdmissionBudget::Bounded(first_row_bytes),
        None,
    )
    .await
    .unwrap();
    assert_eq!(summary.loaded_entries, 1);
    assert_eq!(
        summary.completion,
        VectorMemoryStoreLoadCompletion::BudgetExhausted
    );

    let snapshot = bounded_db.snapshot().unwrap();
    let (_, snapshot_summary) = VectorMemoryStore::load(
        snapshot.as_ref(),
        bounded_keyspace.scope(),
        bounded_keyspace.index_id(),
        1,
        VectorMemoryAdmissionBudget::Unbounded,
        None,
    )
    .await
    .unwrap();
    assert_eq!(snapshot_summary.loaded_entries, 2);

    // Reader-mode hydration is a distinct production monomorphization used by
    // read-only HelixDB instances. Build its fixture inline so the reader sees
    // the same committed manifest without widening the general test helper.
    let reader_object_store: Arc<dyn ObjectStore> = Arc::new(InMemory::new());
    let reader_path = "production-vector-memory-reader";
    let reader_writer = Db::open(reader_path, Arc::clone(&reader_object_store))
        .await
        .unwrap();
    let reader_keyspace = VectorRowKeyspace::new(
        "vector:memory:reader".to_string(),
        DataScope::LegacyUnscoped,
    );
    let txn = reader_writer.begin(IsolationLevel::Snapshot).unwrap();
    put_row(
        &txn,
        &reader_keyspace,
        VectorKey::SimHash(VectorSimHashKey::new(reader_keyspace.index_id(), 1)),
        Bytes::copy_from_slice(&encode_simhash(0x66)),
    );
    txn.commit().await.unwrap();
    reader_writer.close().await.unwrap();
    let reader = DbReader::open(
        reader_path,
        reader_object_store,
        slatedb::DbReaderMode::ManagedCheckpoint,
        DbReaderOptions::default(),
    )
    .await
    .unwrap();
    let (_, reader_summary) = VectorMemoryStore::load(
        &reader,
        reader_keyspace.scope(),
        reader_keyspace.index_id(),
        1,
        VectorMemoryAdmissionBudget::Unbounded,
        None,
    )
    .await
    .unwrap();
    assert_eq!(reader_summary.loaded_entries, 1);
    let (_reader_shutdown_tx, mut reader_shutdown_rx) = watch::channel(false);
    let (_, reader_summary) = VectorMemoryStore::load(
        &reader,
        reader_keyspace.scope(),
        reader_keyspace.index_id(),
        1,
        VectorMemoryAdmissionBudget::Unbounded,
        Some(&mut reader_shutdown_rx),
    )
    .await
    .unwrap();
    assert_eq!(reader_summary.loaded_entries, 1);

    let (shutdown_tx, mut shutdown_rx) = watch::channel(false);
    shutdown_tx.send(true).unwrap();
    let (_, summary) = VectorMemoryStore::load(
        bounded_db.as_ref(),
        bounded_keyspace.scope(),
        bounded_keyspace.index_id(),
        1,
        VectorMemoryAdmissionBudget::Unbounded,
        Some(&mut shutdown_rx),
    )
    .await
    .unwrap();
    assert_eq!(summary.loaded_entries, 0);
    assert_eq!(
        summary.completion,
        VectorMemoryStoreLoadCompletion::Shutdown
    );

    let (_open_tx, mut open_rx) = watch::channel(false);
    let (_, summary) = VectorMemoryStore::load(
        bounded_db.as_ref(),
        bounded_keyspace.scope(),
        bounded_keyspace.index_id(),
        1,
        VectorMemoryAdmissionBudget::Unbounded,
        Some(&mut open_rx),
    )
    .await
    .unwrap();
    assert_eq!(summary.loaded_entries, 2);
    assert_eq!(
        summary.completion,
        VectorMemoryStoreLoadCompletion::Complete
    );

    let (unchanged_tx, mut unchanged_rx) = watch::channel(false);
    unchanged_tx.send(false).unwrap();
    let (_, summary) = VectorMemoryStore::load(
        bounded_db.as_ref(),
        bounded_keyspace.scope(),
        bounded_keyspace.index_id(),
        1,
        VectorMemoryAdmissionBudget::Unbounded,
        Some(&mut unchanged_rx),
    )
    .await
    .unwrap();
    assert_eq!(summary.loaded_entries, 2);
    assert_eq!(
        summary.completion,
        VectorMemoryStoreLoadCompletion::Complete
    );

    let (closed_tx, mut closed_rx) = watch::channel(false);
    drop(closed_tx);
    let (_, summary) = VectorMemoryStore::load(
        bounded_db.as_ref(),
        bounded_keyspace.scope(),
        bounded_keyspace.index_id(),
        1,
        VectorMemoryAdmissionBudget::Unbounded,
        Some(&mut closed_rx),
    )
    .await
    .unwrap();
    assert_eq!(summary.loaded_entries, 0);
    assert_eq!(
        summary.completion,
        VectorMemoryStoreLoadCompletion::Shutdown
    );

    let (_, summary) = VectorMemoryStore::load(
        bounded_db.as_ref(),
        bounded_keyspace.scope(),
        bounded_keyspace.index_id(),
        1,
        VectorMemoryAdmissionBudget::Bounded(0),
        None,
    )
    .await
    .unwrap();
    assert_eq!(summary.loaded_entries, 0);
    assert_eq!(
        summary.completion,
        VectorMemoryStoreLoadCompletion::BudgetExhausted
    );

    let scan = FaultingRead::new(bounded_db.as_ref(), ReadFault::Scan);
    assert!(VectorMemoryStore::load(
        &scan,
        bounded_keyspace.scope(),
        bounded_keyspace.index_id(),
        1,
        VectorMemoryAdmissionBudget::Unbounded,
        None
    )
    .await
    .is_err());

    let malformed_db = test_db("production_vector_memory_malformed_key").await;
    let malformed_keyspace = VectorRowKeyspace::new(
        "vector:memory:malformed-key".to_string(),
        DataScope::LegacyUnscoped,
    );
    let mut malformed_key = malformed_keyspace
        .key(VectorKey::MemoryPrefix(VectorMemoryPrefixKey::new(
            malformed_keyspace.index_id(),
        )))
        .to_vec();
    malformed_key.push(0xFE);
    let txn = malformed_db.begin(IsolationLevel::Snapshot).unwrap();
    txn.put(malformed_key, Bytes::from_static(b"invalid-hot-row"))
        .unwrap();
    txn.commit().await.unwrap();
    assert!(VectorMemoryStore::load(
        malformed_db.as_ref(),
        malformed_keyspace.scope(),
        malformed_keyspace.index_id(),
        1,
        VectorMemoryAdmissionBudget::Unbounded,
        None
    )
    .await
    .is_err());
}

/// Verifies the slab layout: inline and spilled neighbor layers, sealed
/// chunk reads, bounded chunk sizing, and exact charges.
#[tokio::test]
async fn slab_layout_contracts() {
    let row = |chunk| SlabRow {
        chunk,
        offset: 0,
        len: 1,
    };
    let mut layers = UpperNeighborRows::Empty;
    assert_eq!(layers.get(1), None);
    assert_eq!(layers.growth_bytes(1), 0);
    layers.remove(1);
    layers.upsert(3, row(3));
    assert_eq!(layers.growth_bytes(3), 0);
    assert_eq!(layers.growth_bytes(1), 2 * UPPER_LAYER_SLOT_BYTES);
    layers.upsert(3, row(30));
    layers.remove(1);
    assert_eq!(layers.get(3), Some(row(30)));
    layers.upsert(1, row(1));
    layers.upsert(5, row(5));
    layers.upsert(5, row(50));
    assert_eq!(layers.growth_bytes(5), 0);
    assert_eq!(layers.growth_bytes(2), UPPER_LAYER_SLOT_BYTES);
    assert_eq!(layers.get(5), Some(row(50)));
    assert_eq!(layers.get(2), None);
    layers.remove(2);
    layers.remove(5);
    assert!(matches!(layers, UpperNeighborRows::Many(ref rows) if rows.len() == 2));
    layers.remove(3);
    assert!(matches!(layers, UpperNeighborRows::One(1, _)));
    layers.remove(1);
    assert!(layers.is_empty());
    let node = UpperNodeRows {
        vector: None,
        neighbors: UpperNeighborRows::One(1, row(1)),
    };
    assert_eq!(node.index_growth_bytes(UpperRowKind::Vector), 0);
    assert_eq!(
        node.index_growth_bytes(UpperRowKind::Neighbors(2)),
        2 * UPPER_LAYER_SLOT_BYTES
    );

    let mut slab = VectorMemorySlab::default();
    slab.seal();
    let empty = slab
        .append(&[], VectorMemoryAdmissionBudget::Bounded(0))
        .unwrap();
    assert_eq!(empty.charged, 0);
    let handle = SLAB_CHUNK_HANDLE_BYTES;
    assert_eq!(
        slab.append(b"row", VectorMemoryAdmissionBudget::Bounded(handle + 2)),
        None
    );
    let first = slab
        .append(b"row", VectorMemoryAdmissionBudget::Bounded(handle + 3))
        .unwrap();
    assert_eq!(first.charged, handle + 3);
    assert_eq!(
        slab.append(b"fits", VectorMemoryAdmissionBudget::Bounded(3)),
        None
    );
    let fits = slab
        .append(b"fits", VectorMemoryAdmissionBudget::Bounded(4))
        .unwrap();
    assert_eq!(fits.charged, 4);
    let fill = vec![5; VECTOR_MEMORY_SLAB_CHUNK_BYTES - 7];
    let filled = slab
        .append(&fill, VectorMemoryAdmissionBudget::Unbounded)
        .unwrap();
    assert_eq!(filled.row.chunk, first.row.chunk);
    // A full chunk seals without a copy; the partly filled ones are copied.
    let open = slab
        .append(b"open", VectorMemoryAdmissionBudget::Unbounded)
        .unwrap();
    assert_eq!(open.charged, handle + 4);
    assert_eq!(open.row.chunk, first.row.chunk + 1);
    slab.seal();
    let last = slab
        .append(b"last", VectorMemoryAdmissionBudget::Unbounded)
        .unwrap();
    assert_eq!(last.row.chunk, open.row.chunk + 1);
    let chunks = slab.seal_all();
    assert_eq!(chunks.read(empty.row), Some(Bytes::new()));
    assert_eq!(chunks.read(first.row), Some(Bytes::from_static(b"row")));
    assert_eq!(chunks.read(fits.row), Some(Bytes::from_static(b"fits")));
    assert_eq!(chunks.read(filled.row), Some(Bytes::from(fill)));
    assert_eq!(chunks.read(open.row), Some(Bytes::from_static(b"open")));
    assert_eq!(chunks.read(last.row), Some(Bytes::from_static(b"last")));
    let past_last = SlabRow {
        chunk: last.row.chunk + 1,
        ..last.row
    };
    assert_eq!(chunks.read(past_last), None);

    // The index-entry charges are compile-time constants, so evaluate their
    // formula at run time too: a `(u8, ())` bucket and its control byte take
    // two bytes, and 16/7 of that rounds up to five.
    assert_eq!(hash_index_entry_bytes::<u8, ()>(), 5);
    assert_eq!(
        hash_index_entry_bytes::<NodeId, SimHash>(),
        SIMHASH_INDEX_ENTRY_BYTES
    );

    // Exact load charges, including budgets that refuse an index entry or a
    // SimHash.
    let db = test_db("production_vector_memory_slab_charges").await;
    let keyspace = VectorRowKeyspace::new(
        "vector:memory:slab-charges".to_string(),
        DataScope::LegacyUnscoped,
    );
    let index_id = keyspace.index_id();
    let txn = db.begin(IsolationLevel::Snapshot).unwrap();
    put_row(
        &txn,
        &keyspace,
        VectorKey::UpperNeighbors(VectorUpperNeighborsKey::new(index_id, 1, 5)),
        Bytes::from_static(&[1; 10]),
    );
    put_row(
        &txn,
        &keyspace,
        VectorKey::UpperNeighbors(VectorUpperNeighborsKey::new(index_id, 2, 5)),
        Bytes::from_static(&[2; 20]),
    );
    put_row(
        &txn,
        &keyspace,
        VectorKey::SimHash(VectorSimHashKey::new(index_id, 5)),
        Bytes::copy_from_slice(&encode_simhash(5)),
    );
    put_row(
        &txn,
        &keyspace,
        VectorKey::UpperVector(VectorUpperVectorKey::new(index_id, 5)),
        Bytes::from_static(&[3; 30]),
    );
    txn.commit().await.unwrap();

    let (unbounded, summary) = VectorMemoryStore::load(
        db.as_ref(),
        keyspace.scope(),
        index_id,
        1,
        VectorMemoryAdmissionBudget::Unbounded,
        None,
    )
    .await
    .unwrap();
    let full_charge = UPPER_NODE_INDEX_ENTRY_BYTES
        + 2 * UPPER_LAYER_SLOT_BYTES
        + SIMHASH_INDEX_ENTRY_BYTES
        + handle
        + 60;
    assert_eq!(summary.estimated_bytes, full_charge);

    assert_eq!(unbounded.estimated_bytes(), full_charge);
    assert_eq!(unbounded.get_simhash(5), Some(SimHash::from_bits(5)));
    assert_eq!(
        unbounded.get_upper_neighbors_bytes(2, 5),
        Some(Bytes::from_static(&[2; 20]))
    );

    // Each budget admits the longest prefix whose charge fits: the first
    // neighbor row opens the chunk, the second layer spills the inline row.
    let first_row = UPPER_NODE_INDEX_ENTRY_BYTES + handle + 10;
    let second_row = first_row + 2 * UPPER_LAYER_SLOT_BYTES + 20;
    let third_row = second_row + SIMHASH_INDEX_ENTRY_BYTES;
    for (budget, loaded, charged) in [
        (UPPER_NODE_INDEX_ENTRY_BYTES - 1, 0, 0),
        (first_row - 1, 0, 0),
        (first_row, 1, first_row),
        (second_row - 1, 1, first_row),
        (second_row, 2, second_row),
        (third_row, 3, third_row),
        (full_charge - 1, 3, third_row),
        (full_charge, 4, full_charge),
    ] {
        let (_, summary) = VectorMemoryStore::load(
            db.as_ref(),
            keyspace.scope(),
            index_id,
            1,
            VectorMemoryAdmissionBudget::Bounded(budget),
            None,
        )
        .await
        .unwrap();
        assert_eq!(summary.loaded_entries, loaded, "budget {budget}");
        assert_eq!(summary.estimated_bytes, charged, "budget {budget}");
    }
}

/// Highest layer the generated fixtures use; lookups probe one layer above it.
const MAX_LAYER: u16 = 4;

/// One supported cache row together with the exact persisted key it came from.
#[derive(Debug, Clone, PartialEq, Eq)]
enum ExpectedRow {
    Neighbors {
        layer: u16,
        node_id: NodeId,
        value: Bytes,
    },
    SimHash {
        node_id: NodeId,
        bits: u64,
    },
    Vector {
        node_id: NodeId,
        value: Bytes,
    },
}

/// Deterministic SplitMix64 stream so fixtures are reproducible without seeds.
struct SplitMix(u64);

impl SplitMix {
    fn next(&mut self) -> u64 {
        self.0 = self.0.wrapping_add(0x9E37_79B9_7F4A_7C15);
        let mut z = self.0;
        z = (z ^ (z >> 30)).wrapping_mul(0xBF58_476D_1CE4_E5B9);
        z = (z ^ (z >> 27)).wrapping_mul(0x94D0_49BB_1331_11EB);
        z ^ (z >> 31)
    }

    fn bytes(&mut self, len: usize) -> Bytes {
        (0..len)
            .map(|_| self.next().to_le_bytes()[0])
            .collect::<Vec<u8>>()
            .into()
    }
}

/// Reference model of every row a store should currently return.
#[derive(Debug, Default)]
struct Model {
    vectors: HashMap<NodeId, Bytes>,
    neighbors: HashMap<(u16, NodeId), Bytes>,
    simhashes: HashMap<NodeId, u64>,
}

impl Model {
    fn admit(&mut self, row: &ExpectedRow) {
        match row {
            ExpectedRow::Neighbors {
                layer,
                node_id,
                value,
            } => {
                self.neighbors.insert((*layer, *node_id), value.clone());
            }
            ExpectedRow::SimHash { node_id, bits } => {
                self.simhashes.insert(*node_id, *bits);
            }
            ExpectedRow::Vector { node_id, value } => {
                self.vectors.insert(*node_id, value.clone());
            }
        }
    }

    fn remove_node(&mut self, node_id: NodeId) {
        self.vectors.remove(&node_id);
        self.simhashes.remove(&node_id);
        self.neighbors.retain(|(_, node), _| *node != node_id);
    }

    /// Asserts every lookup for `nodes` and layers `0..=MAX_LAYER + 1`.
    fn assert_matches(&self, store: &VectorMemoryStore, nodes: impl IntoIterator<Item = NodeId>) {
        for node_id in nodes {
            assert_eq!(
                store.get_upper_vector(node_id),
                self.vectors.get(&node_id).cloned(),
                "upper vector for node {node_id}"
            );
            assert_eq!(
                store.get_simhash(node_id).map(|hash| hash.bits()),
                self.simhashes.get(&node_id).copied(),
                "simhash for node {node_id}"
            );
            for layer in 0..=MAX_LAYER + 1 {
                assert_eq!(
                    store.get_upper_neighbors_bytes(layer, node_id),
                    self.neighbors.get(&(layer, node_id)).cloned(),
                    "upper neighbors for node {node_id} layer {layer}"
                );
            }
        }
    }
}

/// Builds the persisted key bytes for one expected row in `scope`.
fn row_key(scope: DataScope, index_id: u64, row: &ExpectedRow) -> Bytes {
    let key = match row {
        ExpectedRow::Neighbors { layer, node_id, .. } => {
            VectorKey::UpperNeighbors(VectorUpperNeighborsKey::new(index_id, *layer, *node_id))
        }
        ExpectedRow::SimHash { node_id, .. } => {
            VectorKey::SimHash(VectorSimHashKey::new(index_id, *node_id))
        }
        ExpectedRow::Vector { node_id, .. } => {
            VectorKey::UpperVector(VectorUpperVectorKey::new(index_id, *node_id))
        }
    };
    DataKey::Data {
        scope,
        kind: DataKeyKind::Vector(key),
    }
    .to_bytes()
}

/// Persisted value bytes for one expected row.
fn row_value(row: &ExpectedRow) -> Bytes {
    match row {
        ExpectedRow::Neighbors { value, .. } | ExpectedRow::Vector { value, .. } => value.clone(),
        ExpectedRow::SimHash { bits, .. } => Bytes::copy_from_slice(&encode_simhash(*bits)),
    }
}

/// An HNSW-shaped fixture: every node has a SimHash, roughly one in eight
/// nodes has upper layers, and upper rows vary from empty to multi-MiB.
struct HydrationFixture {
    db: Db,
    scope: DataScope,
    index_id: u64,
    node_count: NodeId,
    /// Supported rows in physical scan (key) order.
    rows: Vec<ExpectedRow>,
}

impl HydrationFixture {
    async fn build(name: &str, node_count: NodeId) -> Self {
        let scope = DataScope::Tenant(TenantId::from_u128(0xC0FFEE));
        let index_id = crate::encoding::v2::keys::indexes::vector::names::index_id_from_name(name);
        let db = Db::builder(name, Arc::new(InMemory::new()))
            .build()
            .await
            .expect("fixture db opens");
        let mut random = SplitMix(index_id);
        let mut rows = Vec::new();
        for node_id in 0..node_count {
            rows.push(ExpectedRow::SimHash {
                node_id,
                bits: random.next(),
            });
            let level = match node_id {
                id if id % 512 == 0 => MAX_LAYER,
                id if id % 64 == 0 => 2,
                id if id % 8 == 0 => 1,
                _ => 0,
            };
            for layer in 1..=level {
                let len = usize::try_from(random.next() % 200).unwrap();
                rows.push(ExpectedRow::Neighbors {
                    layer,
                    node_id,
                    value: random.bytes(len),
                });
            }
            if level > 0 {
                // Node 8 carries a row larger than any plausible chunk, node
                // 16 an empty row; the rest are vector-sized.
                let len = match node_id {
                    8 => 3 * 1024 * 1024 + 7,
                    16 => 0,
                    _ => 64 + usize::try_from(random.next() % 1200).unwrap(),
                };
                rows.push(ExpectedRow::Vector {
                    node_id,
                    value: random.bytes(len),
                });
            }
        }
        rows.sort_by_key(|row| row_key(scope, index_id, row));

        let transaction = db.begin(IsolationLevel::Snapshot).unwrap();
        for row in &rows {
            transaction
                .put(row_key(scope, index_id, row), row_value(row))
                .unwrap();
        }
        // Rows hydration must skip: layer-0 neighbors in the same prefix, a
        // different index, and the same index in a different scope.
        for node_id in 0..node_count {
            transaction
                .put(
                    DataKey::Data {
                        scope,
                        kind: DataKeyKind::Vector(VectorKey::Layer0Neighbors(
                            VectorLayer0NeighborsKey::new(index_id, node_id),
                        )),
                    }
                    .to_bytes(),
                    random.bytes(48),
                )
                .unwrap();
        }
        let foreign_vector = ExpectedRow::Vector {
            node_id: 8,
            value: Bytes::from_static(b"foreign"),
        };
        transaction
            .put(
                row_key(scope, index_id.wrapping_add(1), &foreign_vector),
                row_value(&foreign_vector),
            )
            .unwrap();
        transaction
            .put(
                row_key(
                    DataScope::Tenant(TenantId::from_u128(0xBEEF)),
                    index_id,
                    &foreign_vector,
                ),
                row_value(&foreign_vector),
            )
            .unwrap();
        transaction.commit().await.unwrap();

        Self {
            db,
            scope,
            index_id,
            node_count,
            rows,
        }
    }

    async fn load(
        &self,
        budget: VectorMemoryAdmissionBudget,
    ) -> (VectorMemoryStore, VectorMemoryStoreLoadSummary) {
        VectorMemoryStore::load(&self.db, self.scope, self.index_id, u64::MAX, budget, None)
            .await
            .expect("fixture hydration succeeds")
    }

    /// Model containing exactly the first `admitted` rows in scan order.
    fn prefix_model(&self, admitted: usize) -> Model {
        let mut model = Model::default();
        for row in &self.rows[..admitted] {
            model.admit(row);
        }
        model
    }
}

/// Unbounded hydration returns byte-identical rows for every kind and layer,
/// skips foreign and layer-0 rows, and charges what it reports.
#[tokio::test]
async fn unbounded_hydration_returns_every_row_byte_for_byte() {
    let fixture = HydrationFixture::build("store_oracle_unbounded", 2_048).await;
    let (store, summary) = fixture.load(VectorMemoryAdmissionBudget::Unbounded).await;

    assert_eq!(summary.loaded_entries, fixture.rows.len());
    assert_eq!(
        summary.completion,
        VectorMemoryStoreLoadCompletion::Complete
    );
    assert_eq!(store.estimated_bytes(), summary.estimated_bytes);
    let total_value_bytes: usize = fixture.rows.iter().map(|row| row_value(row).len()).sum();
    assert!(
        summary.estimated_bytes >= u64::try_from(total_value_bytes).unwrap(),
        "the charge covers at least every admitted value byte"
    );
    fixture
        .prefix_model(fixture.rows.len())
        .assert_matches(&store, 0..fixture.node_count + 1);
}

/// Every bounded hydration admits an exact scan-order prefix and never charges
/// more than its budget; a budget of the unbounded charge admits every row.
#[tokio::test]
async fn bounded_hydration_admits_an_exact_scan_prefix_within_budget() {
    let fixture = HydrationFixture::build("store_oracle_bounded", 1_024).await;
    let (_, full) = fixture.load(VectorMemoryAdmissionBudget::Unbounded).await;

    let generous = full.estimated_bytes * 4 + 8 * 1024 * 1024;
    let budgets = [
        0,
        1,
        63,
        64,
        4_096,
        65_536,
        full.estimated_bytes / 3,
        full.estimated_bytes / 2,
        full.estimated_bytes - 1,
        full.estimated_bytes,
        generous,
    ];
    for budget in budgets {
        let (store, summary) = fixture
            .load(VectorMemoryAdmissionBudget::Bounded(budget))
            .await;
        assert!(
            summary.estimated_bytes <= budget,
            "budget {budget} charged {}",
            summary.estimated_bytes
        );
        assert_eq!(store.estimated_bytes(), summary.estimated_bytes);
        let expected_completion = if summary.loaded_entries == fixture.rows.len() {
            VectorMemoryStoreLoadCompletion::Complete
        } else {
            VectorMemoryStoreLoadCompletion::BudgetExhausted
        };
        assert_eq!(summary.completion, expected_completion, "budget {budget}");
        if budget == 0 {
            assert_eq!(summary.loaded_entries, 0);
        }
        if budget >= full.estimated_bytes {
            assert_eq!(
                summary.loaded_entries,
                fixture.rows.len(),
                "budget {budget}"
            );
            assert_eq!(summary.estimated_bytes, full.estimated_bytes);
        }
        fixture
            .prefix_model(summary.loaded_entries)
            .assert_matches(&store, 0..fixture.node_count);
    }
}

/// Commit eviction after hydration removes exactly the named rows.
#[tokio::test]
async fn removal_after_hydration_matches_the_model() {
    let fixture = HydrationFixture::build("store_oracle_removal", 1_024).await;
    let (store, _) = fixture.load(VectorMemoryAdmissionBudget::Unbounded).await;
    let mut model = fixture.prefix_model(fixture.rows.len());
    let estimated = store.estimated_bytes();

    for node_id in (0..fixture.node_count).step_by(24) {
        store.remove_node(node_id);
        model.remove_node(node_id);
    }
    for node_id in (0..fixture.node_count).step_by(40) {
        store.remove_upper_neighbors(1, node_id);
        model.neighbors.remove(&(1, node_id));
    }
    // Removing the lowest layer of a multi-layer node keeps the others.
    store.remove_upper_neighbors(2, 512);
    model.neighbors.remove(&(2, 512));
    store.remove_upper_vector(64);
    model.vectors.remove(&64);
    store.remove_simhash(3);
    model.simhashes.remove(&3);
    // Removing every neighbor layer keeps the node's vector.
    for layer in 0..=MAX_LAYER {
        store.remove_upper_neighbors(layer, 1_000);
    }
    model.neighbors.retain(|(_, node), _| *node != 1_000);
    model.assert_matches(&store, 0..fixture.node_count);

    assert_eq!(
        store.estimated_bytes(),
        estimated,
        "evicted rows stay charged until the store is replaced"
    );
}

/// Returned rows stay valid after removal and dropping the store.
#[tokio::test]
async fn returned_rows_outlive_removal_and_the_store() {
    let fixture = HydrationFixture::build("store_oracle_lifetime", 256).await;
    let (store, _) = fixture.load(VectorMemoryAdmissionBudget::Unbounded).await;
    let model = fixture.prefix_model(fixture.rows.len());

    let vector = store.get_upper_vector(8).expect("large vector cached");
    let neighbors = store
        .get_upper_neighbors_bytes(1, 64)
        .expect("neighbors cached");
    store.remove_node(8);
    drop(store);

    assert_eq!(Some(&vector), model.vectors.get(&8));
    assert_eq!(Some(&neighbors), model.neighbors.get(&(1, 64)));
}

/// Concurrent lookups during removal only ever see the hydrated
/// bytes or a miss, and a removed row never reappears.
#[test]
fn concurrent_lookups_during_removal_see_hydrated_bytes_or_miss() {
    let runtime = tokio::runtime::Builder::new_current_thread()
        .enable_all()
        .build()
        .unwrap();
    let fixture = runtime.block_on(HydrationFixture::build("store_oracle_concurrent", 2_048));
    let (store, _) = runtime.block_on(fixture.load(VectorMemoryAdmissionBudget::Unbounded));
    let store = Arc::new(store);
    let model = Arc::new(fixture.prefix_model(fixture.rows.len()));
    let node_count = fixture.node_count;
    let done = Arc::new(AtomicBool::new(false));

    std::thread::scope(|scope| {
        for reader in 0..6u64 {
            let store = Arc::clone(&store);
            let model = Arc::clone(&model);
            let done = Arc::clone(&done);
            scope.spawn(move || {
                let mut evicted = BTreeMap::<(u8, u16, NodeId), ()>::new();
                let mut check = |kind: u8,
                                 layer: u16,
                                 node_id: NodeId,
                                 got: Option<Bytes>,
                                 expected: Option<&Bytes>| {
                    match got {
                        Some(bytes) => {
                            assert_eq!(
                                Some(&bytes),
                                expected,
                                "node {node_id} kind {kind} layer {layer}"
                            );
                            assert!(
                                !evicted.contains_key(&(kind, layer, node_id)),
                                "removed row reappeared for node {node_id}"
                            );
                        }
                        None => {
                            if expected.is_some() {
                                evicted.insert((kind, layer, node_id), ());
                            }
                        }
                    }
                };
                while !done.load(Ordering::Acquire) {
                    for offset in 0..node_count {
                        let node_id = (offset + reader * 97) % node_count;
                        check(
                            0,
                            0,
                            node_id,
                            store.get_upper_vector(node_id),
                            model.vectors.get(&node_id),
                        );
                        for layer in 1..=MAX_LAYER {
                            check(
                                1,
                                layer,
                                node_id,
                                store.get_upper_neighbors_bytes(layer, node_id),
                                model.neighbors.get(&(layer, node_id)),
                            );
                        }
                    }
                }
            });
        }
        for node_id in (0..node_count).rev() {
            store.remove_node(node_id);
            if node_id % 256 == 0 {
                std::thread::yield_now();
            }
        }
        done.store(true, Ordering::Release);
    });
    Model::default().assert_matches(&store, 0..node_count);
}

/// One fixture row a builder inserts, applied to both the store and the model.
#[derive(Debug, Clone)]
enum Insertion {
    Vector(NodeId, Vec<u8>),
    Neighbors(u16, NodeId, Vec<u8>),
    SimHash(NodeId, u64),
}

/// One eviction applied to both the built store and the model.
#[derive(Debug, Clone)]
enum Removal {
    Vector(NodeId),
    Neighbors(u16, NodeId),
    NodeNeighbors(NodeId),
    SimHash(NodeId),
    Node(NodeId),
}

fn insertion() -> impl Strategy<Value = Insertion> {
    let node = 0..6u64;
    let value = prop_oneof![
        8 => proptest::collection::vec(any::<u8>(), 0..48),
        1 => proptest::collection::vec(any::<u8>(), 4_000..9_000),
    ];
    prop_oneof![
        2 => (node.clone(), value.clone()).prop_map(|(n, v)| Insertion::Vector(n, v)),
        2 => (0..=MAX_LAYER, node.clone(), value).prop_map(|(l, n, v)| Insertion::Neighbors(l, n, v)),
        1 => (node, any::<u64>()).prop_map(|(n, b)| Insertion::SimHash(n, b)),
    ]
}

fn removal() -> impl Strategy<Value = Removal> {
    let node = 0..6u64;
    prop_oneof![
        1 => node.clone().prop_map(Removal::Vector),
        2 => (0..=MAX_LAYER, node.clone()).prop_map(|(l, n)| Removal::Neighbors(l, n)),
        1 => node.clone().prop_map(Removal::NodeNeighbors),
        1 => node.clone().prop_map(Removal::SimHash),
        1 => node.prop_map(Removal::Node),
    ]
}

proptest! {
    #![proptest_config(ProptestConfig::with_cases(512))]

    /// Any built set of upserts, then any sequence of removals, matches a
    /// plain map model.
    #[test]
    fn built_stores_and_removals_match_the_model(
        insertions in proptest::collection::vec(insertion(), 0..60),
        removals in proptest::collection::vec(removal(), 0..40),
    ) {
        let mut builder = VectorMemoryStoreBuilder::new(DataScope::LegacyUnscoped, 7, u64::MAX);
        let mut model = Model::default();
        for insertion in insertions {
            match insertion {
                Insertion::Vector(node_id, value) => {
                    let value = Bytes::from(value);
                    builder.insert_upper_vector(node_id, value.clone());
                    model.vectors.insert(node_id, value);
                }
                Insertion::Neighbors(layer, node_id, value) => {
                    let value = Bytes::from(value);
                    builder.insert_upper_neighbors_bytes(layer, node_id, value.clone());
                    model.neighbors.insert((layer, node_id), value);
                }
                Insertion::SimHash(node_id, bits) => {
                    builder.insert_simhash(node_id, SimHash::from_bits(bits));
                    model.simhashes.insert(node_id, bits);
                }
            }
        }
        let store = builder.build();
        model.assert_matches(&store, 0..7);
        for removal in removals {
            match removal {
                Removal::Vector(node_id) => {
                    store.remove_upper_vector(node_id);
                    model.vectors.remove(&node_id);
                }
                Removal::Neighbors(layer, node_id) => {
                    store.remove_upper_neighbors(layer, node_id);
                    model.neighbors.remove(&(layer, node_id));
                }
                Removal::NodeNeighbors(node_id) => {
                    for layer in 0..=MAX_LAYER {
                        store.remove_upper_neighbors(layer, node_id);
                    }
                    model.neighbors.retain(|(_, node), _| *node != node_id);
                }
                Removal::SimHash(node_id) => {
                    store.remove_simhash(node_id);
                    model.simhashes.remove(&node_id);
                }
                Removal::Node(node_id) => {
                    store.remove_node(node_id);
                    model.remove_node(node_id);
                }
            }
            model.assert_matches(&store, 0..7);
        }
    }
}

/// Proves the uncached capability cannot accidentally read or mutate cache state.
#[test]
fn memory_access_uncached_has_no_cache_capability() {
    let access = VectorMemoryAccess::uncached();

    assert!(access.store().is_none());
    assert!(!access.is_node_dirty(7));
    assert!(!access.is_upper_neighbors_dirty(2, 7));
}

/// Proves managed reads carry their pending commit fences.
#[test]
fn memory_access_reads_pending_dirty_rows() {
    let store = Arc::new(VectorMemoryStoreBuilder::new(DataScope::LegacyUnscoped, 42, 10).build());
    let pending = Arc::new(VectorMemoryPendingDirtyRows::new());
    let pending_source = VectorMemoryDirtyRows::default();
    pending_source.mark_upper_neighbors_dirty(3, 11);
    let _pending_guard = pending.acquire(&pending_source);

    let pending_access = VectorMemoryAccess::read_snapshot(Arc::clone(&store), pending);
    assert!(pending_access
        .store()
        .is_some_and(|attached| Arc::ptr_eq(attached, &store)));
    assert!(pending_access.is_upper_neighbors_dirty(3, 11));
}

#[tokio::test]
async fn descriptor_bound_load_hydrates_supported_rows() {
    let db = test_db("memory_store_hydrates_rows").await;
    let index_id = crate::encoding::v2::keys::indexes::vector::names::index_id_from_name(
        "memory_store_hydrates_rows_idx",
    );
    let other_index_id = index_id.wrapping_add(1);

    let upper_neighbors_key =
        VectorKey::UpperNeighbors(VectorUpperNeighborsKey::new(index_id, 3, 101)).to_bytes();
    let simhash_key = VectorKey::SimHash(VectorSimHashKey::new(index_id, 101)).to_bytes();
    let upper_vector_key =
        VectorKey::UpperVector(VectorUpperVectorKey::new(index_id, 101)).to_bytes();

    let foreign_simhash_key =
        VectorKey::SimHash(VectorSimHashKey::new(other_index_id, 101)).to_bytes();

    let raw = db
        .begin(IsolationLevel::Snapshot)
        .expect("raw tx should open");
    raw.put(&upper_neighbors_key, Bytes::from_static(&[0, 1, 2]))
        .expect("put upper neighbors");
    raw.put(
        &simhash_key,
        Bytes::copy_from_slice(&encode_simhash(0x0123_4567_89AB_CDEF)),
    )
    .expect("put simhash");
    raw.put(&upper_vector_key, Bytes::from_static(&[9, 8, 7, 6]))
        .expect("put upper vector");
    raw.put(
        &foreign_simhash_key,
        Bytes::copy_from_slice(&encode_simhash(0xFFFF)),
    )
    .expect("put foreign simhash");
    raw.commit().await.expect("raw tx commit");

    let (store, summary) = VectorMemoryStore::load(
        db.as_ref(),
        DataScope::LegacyUnscoped,
        index_id,
        u64::MAX,
        VectorMemoryAdmissionBudget::Unbounded,
        None,
    )
    .await
    .expect("load should succeed");

    assert_eq!(
        summary.loaded_entries, 3,
        "only same-index supported rows should hydrate"
    );
    assert_eq!(
        summary.completion,
        VectorMemoryStoreLoadCompletion::Complete
    );
    assert!(summary.estimated_bytes > 0);
    assert_eq!(store.estimated_bytes(), summary.estimated_bytes);
    assert_eq!(
        store
            .get_upper_neighbors_bytes(3, 101)
            .expect("upper neighbors cached")
            .as_ref(),
        &[0, 1, 2]
    );
    assert_eq!(
        store.get_simhash(101).expect("simhash cached").bits(),
        0x0123_4567_89AB_CDEF
    );
    assert_eq!(
        store
            .get_upper_vector(101)
            .expect("upper vector cached")
            .as_ref(),
        &[9, 8, 7, 6]
    );
}

#[tokio::test]
async fn descriptor_bound_load_rejects_malformed_rows() {
    let db = test_db("memory_store_skips_invalid_rows").await;
    let index_id = crate::encoding::v2::keys::indexes::vector::names::index_id_from_name(
        "memory_store_skips_invalid_rows_idx",
    );

    let valid_upper_neighbors_key =
        VectorKey::UpperNeighbors(VectorUpperNeighborsKey::new(index_id, 2, 55)).to_bytes();
    let valid_simhash_key = VectorKey::SimHash(VectorSimHashKey::new(index_id, 55)).to_bytes();
    let valid_upper_vector_key =
        VectorKey::UpperVector(VectorUpperVectorKey::new(index_id, 55)).to_bytes();

    let mut invalid_upper_neighbors_key = valid_upper_neighbors_key.to_vec();
    invalid_upper_neighbors_key.pop();
    let mut invalid_upper_vector_key = valid_upper_vector_key.to_vec();
    invalid_upper_vector_key.pop();
    let mut unknown_kind_key = VectorKey::SimHash(VectorSimHashKey::new(index_id, 55))
        .to_bytes()
        .to_vec();
    unknown_kind_key[9] = 0x7F;

    let raw = db
        .begin(IsolationLevel::Snapshot)
        .expect("raw tx should open");
    raw.put(&valid_upper_neighbors_key, Bytes::from_static(&[1, 2, 3]))
        .expect("put valid upper neighbors");
    raw.put(
        &valid_simhash_key,
        Bytes::copy_from_slice(&encode_simhash(123)),
    )
    .expect("put valid simhash");
    raw.put(&valid_upper_vector_key, Bytes::from_static(&[4, 5, 6]))
        .expect("put valid upper vector");

    raw.put(&invalid_upper_neighbors_key, Bytes::from_static(&[9]))
        .expect("put invalid upper neighbors");
    raw.put(&invalid_upper_vector_key, Bytes::from_static(&[8]))
        .expect("put invalid upper vector");
    raw.put(&valid_simhash_key[..17], Bytes::from_static(&[1, 2, 3]))
        .expect("put malformed simhash key");
    raw.put(&unknown_kind_key, Bytes::from_static(&[7, 7, 7]))
        .expect("put unknown kind");
    raw.put(
        VectorKey::SimHash(VectorSimHashKey::new(index_id, 999)).to_bytes(),
        Bytes::from_static(&[0xAA]),
    )
    .expect("put invalid simhash payload");
    raw.commit().await.expect("raw tx commit");

    assert!(
        VectorMemoryStore::load(
            db.as_ref(),
            DataScope::LegacyUnscoped,
            index_id,
            u64::MAX,
            VectorMemoryAdmissionBudget::Unbounded,
            None
        )
        .await
        .is_err(),
        "descriptor-bound hydration must reject the same malformed prefix"
    );
}

#[tokio::test]
async fn descriptor_bound_load_exits_before_scan_when_shutdown_is_signaled() {
    let db = test_db("memory_store_shutdown_short_circuit").await;
    let index_id = crate::encoding::v2::keys::indexes::vector::names::index_id_from_name(
        "memory_store_shutdown_short_circuit_idx",
    );

    let simhash_key = VectorKey::SimHash(VectorSimHashKey::new(index_id, 77)).to_bytes();
    let raw = db
        .begin(IsolationLevel::Snapshot)
        .expect("raw tx should open");
    raw.put(
        &simhash_key,
        Bytes::copy_from_slice(&encode_simhash(0xABCD)),
    )
    .expect("put simhash");
    raw.commit().await.expect("raw tx commit");

    let (shutdown_tx, mut shutdown_rx) = watch::channel(false);
    let _ = shutdown_tx.send(true);

    let (store, summary) = VectorMemoryStore::load(
        db.as_ref(),
        DataScope::LegacyUnscoped,
        index_id,
        u64::MAX,
        VectorMemoryAdmissionBudget::Unbounded,
        Some(&mut shutdown_rx),
    )
    .await
    .expect("load should short-circuit cleanly");

    assert_eq!(summary.loaded_entries, 0);
    assert_eq!(summary.estimated_bytes, 0);
    assert_eq!(
        summary.completion,
        VectorMemoryStoreLoadCompletion::Shutdown
    );
    assert!(store.get_simhash(77).is_none());
}

#[tokio::test]
async fn bounded_load_stops_before_the_first_row_that_exceeds_admission() {
    let db = test_db("memory_store_incremental_admission").await;
    let index_id = crate::encoding::v2::keys::indexes::vector::names::index_id_from_name(
        "memory_store_incremental_admission_idx",
    );
    let first_key =
        VectorKey::UpperNeighbors(VectorUpperNeighborsKey::new(index_id, 1, 7)).to_bytes();
    let second_key =
        VectorKey::UpperNeighbors(VectorUpperNeighborsKey::new(index_id, 1, 8)).to_bytes();
    let first_value = Bytes::from_static(&[1, 2, 3]);
    let second_value = Bytes::from_static(&[4, 5, 6]);
    let tx = db.begin(IsolationLevel::Snapshot).unwrap();
    tx.put(&first_key, first_value.clone()).unwrap();
    tx.put(&second_key, second_value).unwrap();
    tx.commit().await.unwrap();

    let first_row_bytes =
        isolated_upper_row_admission_bytes(u64::try_from(first_value.len()).unwrap());
    let (store, summary) = VectorMemoryStore::load(
        db.as_ref(),
        DataScope::LegacyUnscoped,
        index_id,
        u64::MAX,
        VectorMemoryAdmissionBudget::Bounded(first_row_bytes),
        None,
    )
    .await
    .unwrap();

    assert_eq!(summary.loaded_entries, 1);
    assert_eq!(summary.estimated_bytes, first_row_bytes);
    assert_eq!(
        summary.completion,
        VectorMemoryStoreLoadCompletion::BudgetExhausted
    );
    assert!(store.get_upper_neighbors_bytes(1, 7).is_some());
    assert!(store.get_upper_neighbors_bytes(1, 8).is_none());

    let (_, summary) = VectorMemoryStore::load(
        db.as_ref(),
        DataScope::LegacyUnscoped,
        index_id,
        u64::MAX,
        VectorMemoryAdmissionBudget::Bounded(first_row_bytes - 1),
        None,
    )
    .await
    .unwrap();
    assert_eq!(summary.loaded_entries, 0);
    assert_eq!(summary.estimated_bytes, 0);
    assert_eq!(
        summary.completion,
        VectorMemoryStoreLoadCompletion::BudgetExhausted
    );
}

#[test]
fn test_visible_seq_gates_snapshot_eligibility() {
    let store = VectorMemoryStoreBuilder::new(DataScope::LegacyUnscoped, 42, 10).build();

    assert_eq!(store.visible_seq(), 10);
    assert!(store.is_visible_to_snapshot(10));
    assert!(!store.is_visible_to_snapshot(11));
    assert!(!store.is_visible_to_snapshot(9));

    assert!(store.is_usable_for_writer_snapshot(10));
    assert!(store.is_usable_for_writer_snapshot(11));
    assert!(!store.is_usable_for_writer_snapshot(9));
}

#[test]
fn test_remove_node_clears_all_row_types_for_node() {
    let mut builder = VectorMemoryStoreBuilder::new(DataScope::LegacyUnscoped, 42, u64::MAX);
    builder.insert_simhash(7, SimHash::from_bits(7));
    builder.insert_upper_vector(7, Bytes::from_static(&[1, 1, 1]));
    builder.insert_upper_neighbors_bytes(1, 7, Bytes::from_static(&[2, 2]));
    builder.insert_upper_neighbors_bytes(2, 7, Bytes::from_static(&[3, 3]));

    builder.insert_upper_neighbors_bytes(2, 99, Bytes::from_static(&[9]));
    let store = builder.build();

    store.remove_node(7);

    assert!(store.get_simhash(7).is_none());
    assert!(store.get_upper_vector(7).is_none());
    assert!(store.get_upper_neighbors_bytes(1, 7).is_none());
    assert!(store.get_upper_neighbors_bytes(2, 7).is_none());
    assert!(
        store.get_upper_neighbors_bytes(2, 99).is_some(),
        "removal should not affect other nodes"
    );
}

#[test]
fn node_primary_removal_does_not_scan_100_000_unrelated_neighbor_rows() {
    let mut builder = VectorMemoryStoreBuilder::new(DataScope::LegacyUnscoped, 42, u64::MAX);
    for node_id in 0..100_000 {
        builder.insert_upper_neighbors_bytes(1, node_id, Bytes::from_static(&[1]));
    }
    builder.insert_upper_neighbors_bytes(2, 50_000, Bytes::from_static(&[2]));
    let store = builder.build();
    assert_eq!(store.upper_nodes.len(), 100_000);

    store.remove_node(50_000);

    assert_eq!(store.upper_nodes.len(), 99_999);
    assert!(store.get_upper_neighbors_bytes(1, 49_999).is_some());
    assert!(store.get_upper_neighbors_bytes(1, 50_000).is_none());
    assert!(store.get_upper_neighbors_bytes(2, 50_000).is_none());
    assert!(store.get_upper_neighbors_bytes(1, 50_001).is_some());
}

/// Pins the compact per-node index layout the accounting relies on.
#[test]
fn index_entries_stay_compact() {
    assert_eq!(core::mem::size_of::<SlabRow>(), 12);
    assert_eq!(core::mem::size_of::<UpperNodeRows>(), 40);
    assert_eq!(UPPER_NODE_INDEX_ENTRY_BYTES, 112);
    assert_eq!(SIMHASH_INDEX_ENTRY_BYTES, 39);
    assert_eq!(UPPER_LAYER_SLOT_BYTES, 16);
    assert_eq!(hash_index_entry_bytes::<u8, ()>(), 5);
}

/// Layers stay sorted, collapse back to inline storage, and report the
/// heap growth each upsert causes.
#[test]
fn upper_neighbor_rows_keep_layers_sorted_and_report_growth() {
    let row = |chunk| SlabRow {
        chunk,
        offset: 0,
        len: 1,
    };
    let mut rows = UpperNeighborRows::Empty;
    assert!(rows.is_empty());
    assert_eq!(rows.get(1), None);
    assert_eq!(rows.growth_bytes(3), 0);
    rows.remove(3);
    assert!(rows.is_empty());

    rows.upsert(3, row(3));
    assert!(matches!(rows, UpperNeighborRows::One(3, _)));
    assert_eq!(rows.growth_bytes(3), 0);
    rows.upsert(3, row(30));
    assert_eq!(rows.get(3), Some(row(30)));
    assert_eq!(rows.get(1), None);
    rows.remove(1);
    assert_eq!(rows.get(3), Some(row(30)));

    assert_eq!(rows.growth_bytes(1), 2 * UPPER_LAYER_SLOT_BYTES);
    rows.upsert(1, row(1));
    assert_eq!(rows.growth_bytes(2), UPPER_LAYER_SLOT_BYTES);
    rows.upsert(2, row(2));
    assert_eq!(rows.growth_bytes(2), 0);
    rows.upsert(2, row(20));
    rows.upsert(5, row(5));
    let UpperNeighborRows::Many(layers) = &rows else {
        panic!("four layers spill to the heap");
    };
    assert_eq!(
        layers.iter().map(|(layer, _)| *layer).collect::<Vec<_>>(),
        [1, 2, 3, 5]
    );
    assert_eq!(rows.get(2), Some(row(20)));
    assert_eq!(rows.get(4), None);

    rows.remove(4);
    rows.remove(2);
    rows.remove(5);
    assert!(matches!(rows, UpperNeighborRows::Many(ref layers) if layers.len() == 2));
    rows.remove(1);
    assert!(matches!(rows, UpperNeighborRows::One(3, _)));
    rows.remove(3);
    assert!(rows.is_empty());
}

/// Rows read back from the built chunks, rows share a chunk until it is
/// sealed, empty rows never occupy a chunk, and an unknown chunk misses.
#[test]
fn slab_rows_read_back_from_their_sealed_chunks() {
    let mut slab = VectorMemorySlab::default();
    slab.seal();
    assert!(
        slab.sealed.is_empty(),
        "sealing without an open chunk is a no-op"
    );
    let empty = slab
        .append(&[], VectorMemoryAdmissionBudget::Bounded(0))
        .unwrap();
    assert_eq!(empty.row, SlabRow::EMPTY);
    assert_eq!(empty.charged, 0);

    let first = slab
        .append(b"first", VectorMemoryAdmissionBudget::Unbounded)
        .unwrap();
    assert_eq!(first.charged, 5 + SLAB_CHUNK_HANDLE_BYTES);
    let second = slab
        .append(b"second", VectorMemoryAdmissionBudget::Bounded(6))
        .unwrap();
    assert_eq!(
        second.charged, 6,
        "a row that fits the open chunk opens none"
    );
    assert_eq!(second.row.chunk, first.row.chunk);
    assert_eq!(second.row.offset, 5);

    slab.seal();
    assert_eq!(
        slab.sealed.get(first.row.chunk as usize).map(Bytes::len),
        Some(11)
    );
    let last = slab
        .append(b"last", VectorMemoryAdmissionBudget::Unbounded)
        .unwrap();
    assert_eq!(last.row.chunk, first.row.chunk + 1);

    let chunks = slab.seal_all();
    assert_eq!(chunks.read(empty.row).as_deref(), Some(&[][..]));
    assert_eq!(chunks.read(first.row).as_deref(), Some(&b"first"[..]));
    assert_eq!(chunks.read(second.row).as_deref(), Some(&b"second"[..]));
    assert_eq!(
        chunks.read(last.row).as_deref(),
        Some(&b"last"[..]),
        "building seals the open chunk"
    );
    assert_eq!(
        chunks.read(SlabRow {
            chunk: last.row.chunk + 1,
            offset: 0,
            len: 1,
        }),
        None,
        "an id past the last chunk is a miss"
    );
}

/// Appends charge the row plus a handle for each chunk they open, refuse
/// a row whose charge exceeds the budget without changing the slab, and
/// give a row longer than the chunk size a chunk of its own.
#[test]
fn slab_appends_charge_rows_and_opened_chunks() {
    let chunk = VECTOR_MEMORY_SLAB_CHUNK_BYTES;
    let handle = SLAB_CHUNK_HANDLE_BYTES;
    let mut slab = VectorMemorySlab::default();
    assert_eq!(
        slab.append(b"four", VectorMemoryAdmissionBudget::Bounded(handle + 3)),
        None
    );
    assert_eq!(
        slab.append(b"four", VectorMemoryAdmissionBudget::Bounded(3)),
        None,
        "a budget below the handle refuses every new chunk"
    );
    assert!(slab.open.is_none());

    let exact = slab
        .append(b"four", VectorMemoryAdmissionBudget::Bounded(handle + 4))
        .unwrap();
    assert_eq!(exact.charged, handle + 4);
    assert_eq!(slab.open.as_ref().map(Vec::capacity), Some(chunk));
    assert_eq!(
        slab.append(b"next", VectorMemoryAdmissionBudget::Bounded(3)),
        None,
        "a row that fits the open chunk still needs its length"
    );
    let next = slab
        .append(b"next", VectorMemoryAdmissionBudget::Bounded(4))
        .unwrap();
    assert_eq!(
        (next.row.chunk, next.row.offset, next.charged),
        (exact.row.chunk, 4, 4)
    );

    let tail = vec![7; chunk - 8];
    let filled = slab
        .append(
            &tail,
            VectorMemoryAdmissionBudget::Bounded(tail.len() as u64),
        )
        .unwrap();
    assert_eq!(
        filled.row.chunk, exact.row.chunk,
        "the row fills the chunk exactly"
    );
    let opener = slab
        .append(b"x", VectorMemoryAdmissionBudget::Unbounded)
        .unwrap();
    assert_eq!(opener.row.chunk, exact.row.chunk + 1);
    assert_eq!(opener.charged, handle + 1);

    let oversized = vec![9; chunk + 1];
    let large = slab
        .append(
            &oversized,
            VectorMemoryAdmissionBudget::Bounded(handle + chunk as u64 + 1),
        )
        .unwrap();
    assert_eq!(large.row.chunk, opener.row.chunk + 1);
    assert_eq!(large.charged, handle + chunk as u64 + 1);
    assert_eq!(
        slab.open.as_ref().map(Vec::capacity),
        Some(chunk + 1),
        "a long row gets a chunk of its own length"
    );
    let chunks = slab.seal_all();
    assert_eq!(chunks.read(large.row).as_deref(), Some(&oversized[..]));
    assert_eq!(chunks.read(filled.row).as_deref(), Some(&tail[..]));
    assert_eq!(chunks.read(opener.row).as_deref(), Some(&b"x"[..]));
    assert_eq!(chunks.read(exact.row).as_deref(), Some(&b"four"[..]));
    assert_eq!(chunks.read(next.row).as_deref(), Some(&b"next"[..]));
}

/// Sealing trims a partly filled chunk by copying it into an exact-size
/// allocation, so its spare capacity is freed under any allocator, and
/// publishes a full chunk without copying.
#[test]
fn sealing_copies_partly_filled_chunks_into_exact_allocations() {
    let mut slab = VectorMemorySlab::default();
    let partial = slab
        .append(b"partial", VectorMemoryAdmissionBudget::Unbounded)
        .unwrap();
    let partial_buffer = slab.open.as_ref().map(|chunk| chunk.as_ptr());
    slab.seal();
    let sealed = &slab.sealed[partial.row.chunk as usize];
    assert_eq!(sealed.len(), 7);
    assert_ne!(
        Some(sealed.as_ptr()),
        partial_buffer,
        "a partly filled chunk is copied"
    );

    let full = vec![3; VECTOR_MEMORY_SLAB_CHUNK_BYTES + 5];
    let whole = slab
        .append(&full, VectorMemoryAdmissionBudget::Unbounded)
        .unwrap();
    let whole_buffer = slab.open.as_ref().map(|chunk| chunk.as_ptr());
    slab.seal();
    let sealed = &slab.sealed[whole.row.chunk as usize];
    assert_eq!(
        Some(sealed.as_ptr()),
        whole_buffer,
        "a full chunk is moved, not copied"
    );
    assert_eq!(&sealed[..], &full[..]);
}

/// A load charges every row byte, each opened chunk's handle, and each
/// index entry; a budget equal to that charge admits every row.
#[tokio::test]
async fn load_charges_exact_slab_and_index_bytes() {
    let db = test_db("memory_store_exact_charge").await;
    let index_id = crate::encoding::v2::keys::indexes::vector::names::index_id_from_name(
        "memory_store_exact_charge_idx",
    );
    let rows = [
        (
            VectorKey::UpperNeighbors(VectorUpperNeighborsKey::new(index_id, 1, 5)).to_bytes(),
            Bytes::from_static(&[1; 10]),
        ),
        (
            VectorKey::UpperNeighbors(VectorUpperNeighborsKey::new(index_id, 1, 6)).to_bytes(),
            Bytes::from_static(&[2; 20]),
        ),
        (
            VectorKey::UpperNeighbors(VectorUpperNeighborsKey::new(index_id, 2, 5)).to_bytes(),
            Bytes::from_static(&[3; 30]),
        ),
        (
            VectorKey::SimHash(VectorSimHashKey::new(index_id, 5)).to_bytes(),
            Bytes::copy_from_slice(&encode_simhash(5)),
        ),
        (
            VectorKey::UpperVector(VectorUpperVectorKey::new(index_id, 5)).to_bytes(),
            Bytes::from_static(&[4; 40]),
        ),
        (
            VectorKey::UpperVector(VectorUpperVectorKey::new(index_id, 7)).to_bytes(),
            Bytes::new(),
        ),
    ];
    let tx = db.begin(IsolationLevel::Snapshot).unwrap();
    for (key, value) in &rows {
        tx.put(key, value.clone()).unwrap();
    }
    tx.commit().await.unwrap();

    let (store, summary) = VectorMemoryStore::load(
        db.as_ref(),
        DataScope::LegacyUnscoped,
        index_id,
        u64::MAX,
        VectorMemoryAdmissionBudget::Unbounded,
        None,
    )
    .await
    .unwrap();
    let expected = 3 * UPPER_NODE_INDEX_ENTRY_BYTES
        + 2 * UPPER_LAYER_SLOT_BYTES
        + SIMHASH_INDEX_ENTRY_BYTES
        + SLAB_CHUNK_HANDLE_BYTES
        + 10
        + 20
        + 30
        + 40;
    assert_eq!(summary.loaded_entries, rows.len());
    assert_eq!(summary.estimated_bytes, expected);
    assert_eq!(store.estimated_bytes(), expected);
    assert_eq!(
        [0, 1].map(|id| store.chunks.0.get(id).map(Bytes::len)),
        [Some(100), None],
        "the load's one chunk is shrunk to its rows"
    );
    assert_eq!(store.get_upper_vector(7).as_deref(), Some(&[][..]));

    let (_, summary) = VectorMemoryStore::load(
        db.as_ref(),
        DataScope::LegacyUnscoped,
        index_id,
        u64::MAX,
        VectorMemoryAdmissionBudget::Bounded(expected),
        None,
    )
    .await
    .unwrap();
    assert_eq!(summary.loaded_entries, rows.len());
    assert_eq!(summary.estimated_bytes, expected);
    assert_eq!(
        summary.completion,
        VectorMemoryStoreLoadCompletion::Complete
    );
}

/// A bounded load admits exactly the longest scan prefix whose charge,
/// modelled row by row, fits its budget, and charges that prefix exactly.
#[tokio::test]
async fn bounded_loads_admit_the_longest_prefix_whose_charge_fits() {
    let db = test_db("memory_store_prefix_charges").await;
    let index_id = crate::encoding::v2::keys::indexes::vector::names::index_id_from_name(
        "memory_store_prefix_charges_idx",
    );
    let chunk = VECTOR_MEMORY_SLAB_CHUNK_BYTES;
    // Lengths cross chunk boundaries, fill a chunk exactly, exceed the
    // chunk size, and include empty rows.
    let lens = [
        0,
        1,
        700,
        chunk - 701,
        6_000,
        6_000,
        6_000,
        chunk + 3,
        64,
        0,
        9_000,
        512,
    ];
    // Persisted key, value, and the upper row it fills (none for SimHashes).
    type ScanRow = (Bytes, Bytes, Option<(NodeId, UpperRowKind)>);
    let mut rows: Vec<ScanRow> = Vec::new();
    for (node_id, len) in (0u64..).zip(lens) {
        for layer in 1..=u16::try_from(node_id % 3).unwrap() + 1 {
            let key = VectorUpperNeighborsKey::new(index_id, layer, node_id);
            rows.push((
                VectorKey::UpperNeighbors(key).to_bytes(),
                Bytes::from(vec![
                    u8::try_from(layer).unwrap();
                    len / 4 + usize::from(layer)
                ]),
                Some((node_id, UpperRowKind::Neighbors(layer))),
            ));
        }
        rows.push((
            VectorKey::SimHash(VectorSimHashKey::new(index_id, node_id)).to_bytes(),
            Bytes::copy_from_slice(&encode_simhash(node_id)),
            None,
        ));
        rows.push((
            VectorKey::UpperVector(VectorUpperVectorKey::new(index_id, node_id)).to_bytes(),
            Bytes::from(vec![node_id.to_le_bytes()[0]; len]),
            Some((node_id, UpperRowKind::Vector)),
        ));
    }
    rows.sort_by(|left, right| left.0.cmp(&right.0));
    let tx = db.begin(IsolationLevel::Snapshot).unwrap();
    for (key, value, _) in &rows {
        tx.put(key, value.clone()).unwrap();
    }
    tx.commit().await.unwrap();

    // prefix_charges[k] is the modelled charge of the first k scan rows.
    let mut prefix_charges = vec![0u64];
    let mut layers: HashMap<NodeId, usize> = HashMap::new();
    let mut room = 0usize;
    for (_, value, target) in &rows {
        let index = match target {
            None => SIMHASH_INDEX_ENTRY_BYTES,
            Some((node_id, kind)) => {
                let new_node = !layers.contains_key(node_id);
                let count = layers.entry(*node_id).or_default();
                if matches!(kind, UpperRowKind::Neighbors(_)) {
                    *count += 1;
                }
                match (new_node, kind, *count) {
                    (true, ..) => UPPER_NODE_INDEX_ENTRY_BYTES,
                    (false, UpperRowKind::Neighbors(_), 2) => 2 * UPPER_LAYER_SLOT_BYTES,
                    (false, UpperRowKind::Neighbors(_), 3..) => UPPER_LAYER_SLOT_BYTES,
                    (false, ..) => 0,
                }
            }
        };
        // SimHashes are decoded into the index, never copied to the slab.
        let len = if target.is_some() { value.len() } else { 0 };
        let slab = if len == 0 {
            0
        } else if len <= room {
            room -= len;
            len as u64
        } else {
            room = chunk.max(len) - len;
            len as u64 + SLAB_CHUNK_HANDLE_BYTES
        };
        prefix_charges.push(prefix_charges.last().unwrap() + index + slab);
    }

    let load = |budget| {
        let db = Arc::clone(&db);
        async move {
            let (store, summary) = VectorMemoryStore::load(
                db.as_ref(),
                DataScope::LegacyUnscoped,
                index_id,
                u64::MAX,
                budget,
                None,
            )
            .await
            .unwrap();
            (store, summary)
        }
    };
    let (_, full) = load(VectorMemoryAdmissionBudget::Unbounded).await;
    assert_eq!(full.loaded_entries, rows.len());
    assert_eq!(full.estimated_bytes, *prefix_charges.last().unwrap());

    for budget in prefix_charges
        .iter()
        .flat_map(|&charge| [charge, charge.saturating_sub(1)])
    {
        let admitted = prefix_charges
            .iter()
            .rposition(|&charge| charge <= budget)
            .unwrap();
        let (store, summary) = load(VectorMemoryAdmissionBudget::Bounded(budget)).await;
        assert_eq!(summary.loaded_entries, admitted, "budget {budget}");
        assert_eq!(
            summary.estimated_bytes, prefix_charges[admitted],
            "budget {budget}"
        );
        let completion = if admitted == rows.len() {
            VectorMemoryStoreLoadCompletion::Complete
        } else {
            VectorMemoryStoreLoadCompletion::BudgetExhausted
        };
        assert_eq!(summary.completion, completion, "budget {budget}");
        for (position, (_, value, target)) in rows.iter().enumerate() {
            let found = match target {
                None => continue,
                Some((node_id, UpperRowKind::Vector)) => store.get_upper_vector(*node_id),
                Some((node_id, UpperRowKind::Neighbors(layer))) => {
                    store.get_upper_neighbors_bytes(*layer, *node_id)
                }
            };
            assert_eq!(found.as_ref(), (position < admitted).then_some(value));
        }
    }
}

#[test]
fn dirty_rows_track_nodes_and_layer_specific_neighbors() {
    let rows = VectorMemoryDirtyRows::default();

    assert!(rows.is_empty());

    rows.mark_upper_neighbors_dirty(2, 7);
    assert!(!rows.is_empty());
    assert!(rows.dirty_nodes().is_empty());

    rows.mark_node_dirty(9);
    assert_eq!(rows.dirty_nodes(), vec![9]);
    assert_eq!(rows.dirty_upper_neighbors(), vec![(2, 7)]);
}

#[tokio::test]
async fn pending_dirty_guards_reference_count_rows_and_all_dirty_state() {
    let pending = Arc::new(VectorMemoryPendingDirtyRows::new());
    let rows = VectorMemoryDirtyRows::default();
    rows.mark_node_dirty(7);
    rows.mark_upper_neighbors_dirty(2, 9);

    let absent = DashMap::<NodeId, usize>::new();
    VectorMemoryPendingDirtyRows::decrement(&absent, 99);
    assert!(absent.is_empty(), "decrementing an absent row is a no-op");

    assert_eq!(pending.generation(), 0);
    assert_eq!(pending.bump_generation(), 0);
    assert_eq!(pending.generation(), 1);
    let publish_guard = pending.lock_publish().await;
    drop(publish_guard);

    assert!(!pending.has_pending_commits());
    let first = pending.acquire(&rows);
    let second = pending.acquire(&rows);
    assert!(pending.has_pending_commits());
    assert!(pending.is_node_dirty(7));
    assert!(pending.is_upper_neighbors_dirty(4, 7));
    assert!(pending.is_upper_neighbors_dirty(2, 9));
    drop(first);
    assert!(
        pending.is_node_dirty(7),
        "the second guard still owns the row"
    );
    assert!(pending.has_pending_commits());
    drop(second);
    assert!(!pending.has_pending_commits());
    assert!(!pending.is_node_dirty(7));
    assert!(!pending.is_upper_neighbors_dirty(2, 9));

    let first_all = pending.acquire_all();
    let second_all = pending.acquire_all();
    assert!(pending.is_all_dirty());
    assert!(
        !pending.has_pending_commits(),
        "retirement fences every row without counting as a storage commit"
    );

    drop(first_all);
    assert!(pending.is_all_dirty());
    drop(second_all);
    assert!(!pending.is_all_dirty());
}

#[test]
fn test_pending_dirty_rows_are_reference_counted_until_guard_release() {
    let pending_rows = Arc::new(VectorMemoryPendingDirtyRows::default());
    let dirty_rows = VectorMemoryDirtyRows::default();
    dirty_rows.mark_node_dirty(7);
    dirty_rows.mark_upper_neighbors_dirty(2, 11);

    let first_guard = pending_rows.acquire(&dirty_rows);
    let second_guard = pending_rows.acquire(&dirty_rows);
    assert!(pending_rows.is_node_dirty(7));
    assert!(pending_rows.is_upper_neighbors_dirty(2, 11));

    drop(first_guard);
    assert!(
        pending_rows.is_node_dirty(7),
        "second guard should keep node dirty"
    );
    assert!(
        pending_rows.is_upper_neighbors_dirty(2, 11),
        "second guard should keep upper-neighbor row dirty"
    );

    drop(second_guard);
    assert!(!pending_rows.is_node_dirty(7));
    assert!(!pending_rows.is_upper_neighbors_dirty(2, 11));
}
