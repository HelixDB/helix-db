//! Production contracts for the resident vector-memory boundary.
//!
//! This child module verifies that cache capability variants,
//! transaction-local and commit-window fences, managed lookup, bounded
//! hydration, shutdown, and corruption handling use the real production key
//! and value codecs. It writes only isolated in-memory databases and does not
//! add or alter any persisted vector format.

use std::collections::HashMap;
use std::sync::Arc;

use bytes::Bytes;
use slatedb::config::DbReaderOptions;
use slatedb::object_store::{memory::InMemory, ObjectStore};
use slatedb::{Db, DbReader, IsolationLevel};
use tokio::sync::watch;

use super::*;
use crate::encoding::keys::scope::TenantId;
use crate::encoding::v2::keys::indexes::vector::{
    VectorMemoryPrefixKey, VectorSimHashKey, VectorUpperNeighborsKey, VectorUpperVectorKey,
};
use crate::encoding::v2::values::indexes::vector::{
    neighbors::encode_upper_neighbors, simhash::encode_simhash,
};
use crate::search::vector::read_fault::{FaultingRead, ReadFault};
use crate::search::vector::storage::VectorRowKeyspace;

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
