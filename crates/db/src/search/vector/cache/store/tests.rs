use std::sync::Arc;

use slatedb::object_store::memory::InMemory;
use slatedb::{Db, IsolationLevel};
use tokio::sync::watch;

use super::*;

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
    let store = Arc::new(VectorMemoryStore::new(DataScope::LegacyUnscoped, 42, 10));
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

/// Opens an isolated in-memory SlateDB for hydration tests.
async fn test_db(name: &str) -> Arc<Db> {
    let object_store = Arc::new(InMemory::new());
    Arc::new(
        Db::open(name, object_store)
            .await
            .expect("test db should open"),
    )
}

#[tokio::test]
async fn descriptor_bound_load_hydrates_supported_rows() {
    let db = test_db("memory_store_hydrates_rows").await;
    let index_id = crate::search::vector::index_id_from_name("memory_store_hydrates_rows_idx");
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

    let store = VectorMemoryStore::new(DataScope::LegacyUnscoped, index_id, u64::MAX);
    let summary = store
        .load_descriptor_bound_with_budget(
            db.as_ref(),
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
    let index_id = crate::search::vector::index_id_from_name("memory_store_skips_invalid_rows_idx");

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

    let store = VectorMemoryStore::new(DataScope::LegacyUnscoped, index_id, u64::MAX);
    assert!(
        store
            .load_descriptor_bound_with_budget(
                db.as_ref(),
                VectorMemoryAdmissionBudget::Unbounded,
                None,
            )
            .await
            .is_err(),
        "descriptor-bound hydration must reject the same malformed prefix"
    );
}

#[tokio::test]
async fn descriptor_bound_load_exits_before_scan_when_shutdown_is_signaled() {
    let db = test_db("memory_store_shutdown_short_circuit").await;
    let index_id =
        crate::search::vector::index_id_from_name("memory_store_shutdown_short_circuit_idx");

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

    let store = VectorMemoryStore::new(DataScope::LegacyUnscoped, index_id, u64::MAX);
    let (shutdown_tx, mut shutdown_rx) = watch::channel(false);
    let _ = shutdown_tx.send(true);

    let summary = store
        .load_descriptor_bound_with_budget(
            db.as_ref(),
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
    let index_id =
        crate::search::vector::index_id_from_name("memory_store_incremental_admission_idx");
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
    let store = VectorMemoryStore::new(DataScope::LegacyUnscoped, index_id, u64::MAX);
    let summary = store
        .load_descriptor_bound_with_budget(
            db.as_ref(),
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

    let empty = VectorMemoryStore::new(DataScope::LegacyUnscoped, index_id, u64::MAX);
    let summary = empty
        .load_descriptor_bound_with_budget(
            db.as_ref(),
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
    let store = VectorMemoryStore::new(DataScope::LegacyUnscoped, 42, 10);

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
    let store = VectorMemoryStore::new(DataScope::LegacyUnscoped, 42, u64::MAX);
    store.insert_simhash(7, SimHash::from_bits(7));
    store.insert_upper_vector(7, Bytes::from_static(&[1, 1, 1]));
    store.insert_upper_neighbors_bytes(1, 7, Bytes::from_static(&[2, 2]));
    store.insert_upper_neighbors_bytes(2, 7, Bytes::from_static(&[3, 3]));

    store.insert_upper_neighbors_bytes(2, 99, Bytes::from_static(&[9]));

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
    let store = VectorMemoryStore::new(DataScope::LegacyUnscoped, 42, u64::MAX);
    for node_id in 0..100_000 {
        store.insert_upper_neighbors_bytes(1, node_id, Bytes::from_static(&[1]));
    }
    store.insert_upper_neighbors_bytes(2, 50_000, Bytes::from_static(&[2]));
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

/// Rows read back from the open chunk and from sealed chunks, empty rows
/// never occupy a chunk, and a released open chunk's id is never reused.
#[test]
fn slab_reads_open_and_sealed_rows_and_never_aliases_after_clear() {
    let slab = VectorMemorySlab::default();
    slab.seal();
    assert!(
        slab.sealed.get(0).is_none(),
        "sealing without an open chunk is a no-op"
    );
    let empty = slab
        .append(&[], VectorMemoryAdmissionBudget::Bounded(0))
        .unwrap();
    assert_eq!(empty.row, SlabRow::EMPTY);
    assert_eq!(empty.charged, 0);
    assert_eq!(slab.read(empty.row).as_deref(), Some(&[][..]));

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
    assert_eq!(slab.read(first.row).as_deref(), Some(&b"first"[..]));

    slab.seal();
    assert_eq!(slab.read(second.row).as_deref(), Some(&b"second"[..]));
    assert_eq!(slab.sealed.get(first.row.chunk).map(Bytes::len), Some(11));

    let open = slab
        .append(b"open", VectorMemoryAdmissionBudget::Unbounded)
        .unwrap();
    assert_eq!(open.row.chunk, first.row.chunk + 1);
    slab.clear();
    assert_eq!(slab.read(open.row), None, "the open chunk is released");
    assert_eq!(
        slab.read(first.row).as_deref(),
        Some(&b"first"[..]),
        "sealed chunks live until the slab drops"
    );
    slab.clear();

    let after = slab
        .append(b"after", VectorMemoryAdmissionBudget::Unbounded)
        .unwrap();
    assert_eq!(after.row.chunk, open.row.chunk + 1);
    assert_eq!(slab.read(after.row).as_deref(), Some(&b"after"[..]));
    assert_eq!(slab.read(open.row), None, "a skipped id never aliases");
    assert_eq!(
        slab.read(SlabRow {
            chunk: after.row.chunk + 1,
            offset: 0,
            len: 1,
        }),
        None,
        "an id past the open chunk is a miss"
    );
}

/// Chunk ids map onto doubling buckets without gaps or overlap.
#[test]
fn sealed_chunk_positions_fill_doubling_buckets() {
    assert_eq!(SealedChunks::position(0), (0, 0));
    assert_eq!(SealedChunks::position(1), (1, 0));
    assert_eq!(SealedChunks::position(2), (1, 1));
    assert_eq!(SealedChunks::position(3), (2, 0));
    assert_eq!(SealedChunks::position(6), (2, 3));
    assert_eq!(SealedChunks::position(7), (3, 0));
    assert_eq!(SealedChunks::position(u32::MAX - 1), (31, (1 << 31) - 1));
    assert_eq!(SealedChunks::position(u32::MAX), (32, 0));
    let slab = VectorMemorySlab::default();
    for id in 0..20u32 {
        slab.sealed.publish(id, Bytes::from(vec![id as u8]));
    }
    for id in 0..20u32 {
        assert_eq!(slab.sealed.get(id).map(|chunk| chunk[0]), Some(id as u8));
    }
    assert_eq!(slab.sealed.get(20), None);
    assert_eq!(slab.sealed.get(40), None);
}

/// Appends charge the row plus a handle for each chunk they open, refuse
/// a row whose charge exceeds the budget without changing the slab, and
/// give a row longer than the chunk size a chunk of its own.
#[test]
fn slab_appends_charge_rows_and_opened_chunks() {
    let chunk = VECTOR_MEMORY_SLAB_CHUNK_BYTES;
    let handle = SLAB_CHUNK_HANDLE_BYTES;
    let slab = VectorMemorySlab::default();
    assert_eq!(
        slab.append(b"four", VectorMemoryAdmissionBudget::Bounded(handle + 3)),
        None
    );
    assert_eq!(
        slab.append(b"four", VectorMemoryAdmissionBudget::Bounded(3)),
        None,
        "a budget below the handle refuses every new chunk"
    );
    assert!(slab.open.lock().bytes.is_none());

    let exact = slab
        .append(b"four", VectorMemoryAdmissionBudget::Bounded(handle + 4))
        .unwrap();
    assert_eq!(exact.charged, handle + 4);
    assert_eq!(
        slab.open.lock().bytes.as_ref().map(Vec::capacity),
        Some(chunk)
    );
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
        slab.open.lock().bytes.as_ref().map(Vec::capacity),
        Some(chunk + 1),
        "a long row gets a chunk of its own length"
    );
    slab.seal();
    assert_eq!(slab.read(large.row).as_deref(), Some(&oversized[..]));
    assert_eq!(slab.read(filled.row).as_deref(), Some(&tail[..]));
    assert_eq!(slab.read(opener.row).as_deref(), Some(&b"x"[..]));
    assert_eq!(slab.read(exact.row).as_deref(), Some(&b"four"[..]));
    assert_eq!(slab.read(next.row).as_deref(), Some(&b"next"[..]));
}

/// Sealing trims a partly filled chunk by copying it into an exact-size
/// allocation, so its spare capacity is freed under any allocator, and
/// publishes a full chunk without copying.
#[test]
fn sealing_copies_partly_filled_chunks_into_exact_allocations() {
    let slab = VectorMemorySlab::default();
    let partial = slab
        .append(b"partial", VectorMemoryAdmissionBudget::Unbounded)
        .unwrap();
    let partial_buffer = slab.open.lock().bytes.as_ref().map(|chunk| chunk.as_ptr());
    slab.seal();
    let sealed = slab.sealed.get(partial.row.chunk).unwrap();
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
    let whole_buffer = slab.open.lock().bytes.as_ref().map(|chunk| chunk.as_ptr());
    slab.seal();
    let sealed = slab.sealed.get(whole.row.chunk).unwrap();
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
    let index_id = crate::search::vector::index_id_from_name("memory_store_exact_charge_idx");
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

    let store = VectorMemoryStore::new(DataScope::LegacyUnscoped, index_id, u64::MAX);
    // A fixture row inserted before the load must not absorb charged rows.
    store.insert_upper_vector(99, Bytes::from_static(b"fixture"));
    let summary = store
        .load_descriptor_bound_with_budget(
            db.as_ref(),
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
        [0, 1, 2].map(|id| store.slab.sealed.get(id).map(Bytes::len)),
        [Some(b"fixture".len()), Some(100), None],
        "the fixture chunk stays separate and the load's chunk is shrunk"
    );
    assert!(store.slab.open.lock().bytes.is_none());
    assert_eq!(store.get_upper_vector(7).as_deref(), Some(&[][..]));
    assert_eq!(store.get_upper_vector(99).as_deref(), Some(&b"fixture"[..]));

    let bounded = VectorMemoryStore::new(DataScope::LegacyUnscoped, index_id, u64::MAX);
    let summary = bounded
        .load_descriptor_bound_with_budget(
            db.as_ref(),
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
    let index_id = crate::search::vector::index_id_from_name("memory_store_prefix_charges_idx");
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
            let store = VectorMemoryStore::new(DataScope::LegacyUnscoped, index_id, u64::MAX);
            let summary = store
                .load_descriptor_bound_with_budget(db.as_ref(), budget, None)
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

/// Readers follow rows while fixture inserts fill and seal chunks.
#[test]
fn concurrent_reads_follow_rows_across_chunk_seals() {
    let store = Arc::new(VectorMemoryStore::new(DataScope::LegacyUnscoped, 1, 0));
    let row = |node_id: NodeId| Bytes::from(vec![node_id.to_le_bytes()[0]; 64 * 1024]);
    let written = Arc::new(AtomicU64::new(0));
    std::thread::scope(|scope| {
        for _ in 0..4 {
            let store = Arc::clone(&store);
            let written = Arc::clone(&written);
            scope.spawn(move || {
                while written.load(Ordering::Acquire) < 64 {
                    let visible = written.load(Ordering::Acquire);
                    for node_id in 0..visible {
                        assert_eq!(store.get_upper_vector(node_id), Some(row(node_id)));
                    }
                }
            });
        }
        for node_id in 0..64 {
            store.insert_upper_vector(node_id, row(node_id));
            written.store(node_id + 1, Ordering::Release);
        }
    });
    assert!(store.slab.sealed.get(2).is_some());
    for node_id in 0..64 {
        assert_eq!(store.get_upper_vector(node_id), Some(row(node_id)));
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
