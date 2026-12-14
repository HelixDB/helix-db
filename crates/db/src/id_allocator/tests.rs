/// Verifies concurrent first allocations share one lease instead of
/// restarting from storage.
///
/// SlateDB writes on a separate task, so on a current-thread runtime the
/// first caller stays suspended in its lease write, holding the extension
/// lock with the lease unpublished. The second caller therefore always
/// takes the initialized branch once it gets that lock, independent of
/// scheduling.
#[tokio::test]
async fn concurrent_first_allocations_share_one_lease() {
    let db = slatedb::Db::builder(
        "id-allocator-first-allocation",
        std::sync::Arc::new(slatedb::object_store::memory::InMemory::new()),
    )
    .build()
    .await
    .expect("in-memory database opens");
    let allocator =
        super::NodeIdAllocator::new_with_refill_threshold(std::sync::Arc::new(db), 10, 0);

    let mut first = std::pin::pin!(allocator.allocate());
    assert!(
        futures::poll!(&mut first).is_pending(),
        "the first caller must suspend before publishing its lease",
    );
    let (first, second) = tokio::join!(first, allocator.allocate());

    assert_eq!(
        [first.expect("first ID"), second.expect("second ID")],
        [0, 1],
        "the second caller must claim from the first caller's lease",
    );
}

use super::*;
use slatedb::object_store::memory::InMemory;
use tokio::sync::Barrier;

async fn test_db() -> Arc<Db> {
    Arc::new(
        Db::builder("test", Arc::new(InMemory::new()))
            .build()
            .await
            .unwrap(),
    )
}

fn test_allocator(db: Arc<Db>, key: Bytes, lease_size: u64) -> IdAllocator {
    let allocator = IdAllocator::new_with_refill_threshold(db, key, lease_size, 0);
    allocator
        .refill_lifecycle
        .store(RefillLifecycle::Closed as u8, Ordering::Release);
    allocator
}

async fn wait_for_refill_lifecycle(allocator: &IdAllocator, expected: RefillLifecycle) {
    tokio::time::timeout(std::time::Duration::from_secs(5), async {
        while RefillLifecycle::load(&allocator.refill_lifecycle) != expected {
            tokio::task::yield_now().await;
        }
    })
    .await
    .expect("allocator reaches the expected refill lifecycle");
}

/// Read the persisted HWM(High Water Mark) directly from storage
async fn read_stored_hwm(db: &Db, key: &Bytes) -> u64 {
    db.get(key)
        .await
        .unwrap()
        .map(|d| u64::from_be_bytes(d.as_ref().try_into().expect("u64 field is 8 bytes")))
        .unwrap_or(0)
}

// =========================================================================
// Basic Functionality
// =========================================================================

#[tokio::test]
async fn test_batch_allocation() {
    let alloc = test_allocator(test_db().await, Bytes::from_static(b"test"), 100);

    assert_eq!(alloc.allocate_batch(5).await.unwrap(), 0..5);
    assert_eq!(alloc.allocate_batch(10).await.unwrap(), 5..15);
    assert_eq!(alloc.allocate().await.unwrap(), 15);
}

#[tokio::test]
async fn test_empty_batch() {
    let alloc = test_allocator(test_db().await, Bytes::from_static(b"test"), 100);

    assert_eq!(alloc.allocate_batch(0).await.unwrap(), 0..0);
    assert_eq!(alloc.allocate().await.unwrap(), 0);
}

// =========================================================================
// Lease Extension
// =========================================================================

#[tokio::test]
async fn test_lease_extension() {
    let alloc = test_allocator(test_db().await, Bytes::from_static(b"test"), 10);

    // Exhaust first lease
    for i in 0..10 {
        assert_eq!(alloc.allocate().await.unwrap(), i);
    }

    // Triggers extension
    assert_eq!(alloc.allocate().await.unwrap(), 10);
    assert!(alloc.remaining_in_lease() > 0);
}

#[tokio::test]
async fn test_large_batch_extends_lease() {
    let alloc = test_allocator(test_db().await, Bytes::from_static(b"test"), 10);

    assert_eq!(alloc.allocate_batch(25).await.unwrap(), 0..25);
    // Lease extended to 30 (rounded up)
    assert_eq!(alloc.remaining_in_lease(), 5);
}

#[tokio::test]
async fn test_initialized_batch_extends_existing_lease() {
    let alloc = test_allocator(test_db().await, Bytes::from_static(b"test"), 5);

    assert_eq!(alloc.allocate_batch(3).await.unwrap(), 0..3);
    assert_eq!(alloc.allocate_batch(4).await.unwrap(), 3..7);
    assert_eq!(alloc.remaining_in_lease(), 3);
}

#[tokio::test]
async fn typed_allocators_delegate_all_public_operations() {
    let db = test_db().await;
    let nodes = NodeIdAllocator::new_with_refill_threshold(Arc::clone(&db), 5, 0);
    let edges = EdgeIdAllocator::new_with_refill_threshold(db, 5, 0);

    assert_eq!(nodes.allocate().await.unwrap(), 0);
    assert_eq!(nodes.allocate_batch(2).await.unwrap(), 1..3);
    assert_eq!(nodes.remaining_in_lease(), 2);

    assert_eq!(edges.allocate().await.unwrap(), 0);
    assert_eq!(edges.allocate_batch(2).await.unwrap(), 1..3);
    assert_eq!(edges.remaining_in_lease(), 2);
}

#[tokio::test]
async fn test_hwm_is_minimal_after_extension() {
    let db = test_db().await;
    let key = Bytes::from_static(b"test");
    let alloc = test_allocator(Arc::clone(&db), key.clone(), 10);

    // Allocate 15 IDs (exhausts first lease of 10, extends to 20)
    for _ in 0..15 {
        alloc.allocate().await.unwrap();
    }

    // HWM should be exactly 20 (not 30)
    let hwm = read_stored_hwm(&db, &key).await;
    assert_eq!(hwm, 20, "HWM should be minimal: 20, not {}", hwm);
}

// =========================================================================
// Persistence
// =========================================================================

#[tokio::test]
async fn test_persistence() {
    let db = test_db().await;
    let key = Bytes::from_static(b"test");

    {
        let alloc = test_allocator(Arc::clone(&db), key.clone(), 100);
        for _ in 0..50 {
            alloc.allocate().await.unwrap();
        }
    }

    // New allocator continues from persisted HWM
    let alloc = test_allocator(db, key, 100);
    assert_eq!(alloc.allocate().await.unwrap(), 100);
}

#[tokio::test]
async fn test_persistence_after_multiple_extensions() {
    let db = test_db().await;
    let key = Bytes::from_static(b"test");

    {
        let alloc = test_allocator(Arc::clone(&db), key.clone(), 10);
        // Allocate 35 IDs, causing 4 lease extensions (10, 20, 30, 40)
        for _ in 0..35 {
            alloc.allocate().await.unwrap();
        }
    }

    let hwm = read_stored_hwm(&db, &key).await;
    assert_eq!(hwm, 40);

    let alloc = test_allocator(db, key, 10);
    assert_eq!(alloc.allocate().await.unwrap(), 40);
}

// =========================================================================
// Concurrent Allocation
// =========================================================================

#[tokio::test(flavor = "multi_thread", worker_threads = 8)]
async fn test_concurrent_batch_allocation() {
    let alloc = Arc::new(test_allocator(
        test_db().await,
        Bytes::from_static(b"test"),
        100,
    ));

    let handles: Vec<_> = (0..10)
        .map(|_| {
            let alloc = Arc::clone(&alloc);
            tokio::spawn(async move { alloc.allocate_batch(50).await.unwrap() })
        })
        .collect();

    let mut all_ids: Vec<u64> = futures::future::join_all(handles)
        .await
        .into_iter()
        .flat_map(|r| r.unwrap())
        .collect();

    all_ids.sort();
    assert_eq!(all_ids, (0..500).collect::<Vec<_>>());
}

// =========================================================================
// Racing Initialization - Multiple tasks see lease_end == 0
// =========================================================================

#[tokio::test(flavor = "multi_thread", worker_threads = 8)]
async fn test_racing_initialization_single_extend() {
    let db = test_db().await;
    let key = Bytes::from_static(b"test");
    let alloc = Arc::new(test_allocator(Arc::clone(&db), key.clone(), 100));

    let num_tasks = 20;
    let barrier = Arc::new(Barrier::new(num_tasks));

    let handles: Vec<_> = (0..num_tasks)
        .map(|_| {
            let alloc = Arc::clone(&alloc);
            let barrier = Arc::clone(&barrier);
            tokio::spawn(async move {
                barrier.wait().await;
                alloc.allocate().await.unwrap()
            })
        })
        .collect();

    let mut all_ids: Vec<u64> = futures::future::join_all(handles)
        .await
        .into_iter()
        .map(|r| r.unwrap())
        .collect();
    all_ids.sort();

    // All IDs should be unique and sequential
    assert_eq!(all_ids, (0..num_tasks as u64).collect::<Vec<_>>());

    // HWM should be exactly 100 (one lease), not 100 * num_tasks
    let hwm = read_stored_hwm(&db, &key).await;
    assert_eq!(
        hwm, 100,
        "HWM should be 100, got {} (indicates multiple extends)",
        hwm
    );
}

#[tokio::test(flavor = "multi_thread", worker_threads = 8)]
async fn test_racing_initialization_batch_single_extend() {
    let db = test_db().await;
    let key = Bytes::from_static(b"test");
    let alloc = Arc::new(test_allocator(Arc::clone(&db), key.clone(), 100));

    let num_tasks = 10;
    let batch_size = 5u64;
    let barrier = Arc::new(Barrier::new(num_tasks));

    let handles: Vec<_> = (0..num_tasks)
        .map(|_| {
            let alloc = Arc::clone(&alloc);
            let barrier = Arc::clone(&barrier);
            tokio::spawn(async move {
                barrier.wait().await;
                alloc.allocate_batch(batch_size).await.unwrap()
            })
        })
        .collect();

    let mut all_ids: Vec<u64> = futures::future::join_all(handles)
        .await
        .into_iter()
        .flat_map(|r| r.unwrap())
        .collect();
    all_ids.sort();

    let expected_count = num_tasks * batch_size as usize;
    assert_eq!(all_ids, (0..expected_count as u64).collect::<Vec<_>>());

    // HWM should be exactly 100
    let hwm = read_stored_hwm(&db, &key).await;
    assert_eq!(hwm, 100, "HWM should be 100, got {}", hwm);
}

// =========================================================================
// Racing Extension - Multiple tasks claim past lease boundary
// =========================================================================

#[tokio::test(flavor = "multi_thread", worker_threads = 8)]
async fn test_racing_extension_single_extend() {
    let db = test_db().await;
    let key = Bytes::from_static(b"test");
    let alloc = Arc::new(test_allocator(Arc::clone(&db), key.clone(), 10));

    // First, allocate 9 IDs (one away from lease boundary)
    for _ in 0..9 {
        alloc.allocate().await.unwrap();
    }

    // Now 20 tasks will race to get the remaining IDs
    let num_tasks = 20;
    let barrier = Arc::new(Barrier::new(num_tasks));

    let handles: Vec<_> = (0..num_tasks)
        .map(|_| {
            let alloc = Arc::clone(&alloc);
            let barrier = Arc::clone(&barrier);
            tokio::spawn(async move {
                barrier.wait().await;
                alloc.allocate().await.unwrap()
            })
        })
        .collect();

    let mut all_ids: Vec<u64> = futures::future::join_all(handles)
        .await
        .into_iter()
        .map(|r| r.unwrap())
        .collect();
    all_ids.sort();

    // All IDs should be unique: 9..29
    assert_eq!(all_ids, (9..29).collect::<Vec<_>>());

    // HWM should be 30 (next_id is 29, rounded up to 30)
    let hwm = read_stored_hwm(&db, &key).await;
    assert_eq!(hwm, 30, "HWM should be 30, got {}", hwm);
}

#[tokio::test(flavor = "multi_thread", worker_threads = 8)]
async fn test_racing_extension_with_small_lease() {
    let db = test_db().await;
    let key = Bytes::from_static(b"test");
    let alloc = Arc::new(test_allocator(Arc::clone(&db), key.clone(), 5));

    let num_tasks = 50;
    let barrier = Arc::new(Barrier::new(num_tasks));

    let handles: Vec<_> = (0..num_tasks)
        .map(|_| {
            let alloc = Arc::clone(&alloc);
            let barrier = Arc::clone(&barrier);
            tokio::spawn(async move {
                barrier.wait().await;
                alloc.allocate().await.unwrap()
            })
        })
        .collect();

    let mut all_ids: Vec<u64> = futures::future::join_all(handles)
        .await
        .into_iter()
        .map(|r| r.unwrap())
        .collect();
    all_ids.sort();

    assert_eq!(all_ids, (0..50).collect::<Vec<_>>());

    // HWM should be 50 (exactly 10 leases of 5)
    let hwm = read_stored_hwm(&db, &key).await;
    assert_eq!(hwm, 50, "HWM should be 50, got {}", hwm);
}

// =========================================================================
// Proactive Refill
// =========================================================================

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn exact_threshold_starts_one_nonblocking_refill() {
    let db = test_db().await;
    let key = Bytes::from_static(b"proactive");
    let alloc = Arc::new(IdAllocator::new_with_refill_threshold(
        Arc::clone(&db),
        key.clone(),
        10,
        5,
    ));

    assert_eq!(alloc.allocate().await.unwrap(), 0);
    for expected in 1..4 {
        assert_eq!(alloc.allocate().await.unwrap(), expected);
    }
    assert_eq!(alloc.remaining_in_lease(), 6);

    let extension_guard = alloc.extend_lock.lock().await;
    let threshold_allocation =
        tokio::time::timeout(std::time::Duration::from_secs(1), alloc.allocate())
            .await
            .expect("threshold allocation must not wait for the extension lock")
            .unwrap();
    assert_eq!(threshold_allocation, 4);
    wait_for_refill_lifecycle(&alloc, RefillLifecycle::InFlight).await;
    assert_eq!(read_stored_hwm(&db, &key).await, 10);

    let concurrent = (0..5)
        .map(|_| {
            let alloc = Arc::clone(&alloc);
            tokio::spawn(async move { alloc.allocate().await.unwrap() })
        })
        .collect::<Vec<_>>();
    let mut concurrent_ids = futures::future::join_all(concurrent)
        .await
        .into_iter()
        .map(|result| result.unwrap())
        .collect::<Vec<_>>();
    concurrent_ids.sort_unstable();
    assert_eq!(concurrent_ids, (5..10).collect::<Vec<_>>());
    assert_eq!(
        RefillLifecycle::load(&alloc.refill_lifecycle),
        RefillLifecycle::InFlight
    );

    drop(extension_guard);
    alloc.shutdown().await;
    assert_eq!(read_stored_hwm(&db, &key).await, 20);
    assert_eq!(
        RefillLifecycle::load(&alloc.refill_lifecycle),
        RefillLifecycle::Closed
    );
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn proactive_refill_preserves_the_next_contiguous_id() {
    let db = test_db().await;
    let key = Bytes::from_static(b"proactive-contiguous");
    let alloc = IdAllocator::new_with_refill_threshold(Arc::clone(&db), key.clone(), 10, 5);

    assert_eq!(alloc.allocate_batch(4).await.unwrap(), 0..4);
    let extension_guard = alloc.extend_lock.lock().await;
    assert_eq!(alloc.allocate().await.unwrap(), 4);
    wait_for_refill_lifecycle(&alloc, RefillLifecycle::InFlight).await;
    assert_eq!(alloc.next_id.load(Ordering::Acquire), 5);
    assert_eq!(read_stored_hwm(&db, &key).await, 10);

    drop(extension_guard);
    wait_for_refill_lifecycle(&alloc, RefillLifecycle::Idle).await;
    assert_eq!(read_stored_hwm(&db, &key).await, 20);
    assert_eq!(alloc.next_id.load(Ordering::Acquire), 5);
    assert_eq!(alloc.allocate_batch(5).await.unwrap(), 5..10);

    alloc.shutdown().await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn writer_open_error_drains_an_inflight_refill_before_closing_storage() {
    let db = test_db().await;
    let writer = Arc::new(crate::HelixWriter::new(
        Arc::clone(&db),
        4,
        2,
        Arc::default(),
    ));

    assert_eq!(writer.node_ids().allocate().await.unwrap(), 0);
    let extension_guard = writer.node_ids().0.extend_lock.lock().await;
    assert_eq!(writer.node_ids().allocate().await.unwrap(), 1);
    wait_for_refill_lifecycle(&writer.node_ids().0, RefillLifecycle::InFlight).await;

    let closing = {
        let writer = Arc::clone(&writer);
        tokio::spawn(async move {
            let result: crate::Result<()> = Err(crate::HelixDbError::Config(
                "injected writer open failure".to_string(),
            ));
            writer.close_on_open_error(result).await
        })
    };
    wait_for_refill_lifecycle(&writer.node_ids().0, RefillLifecycle::ClosingInFlight).await;
    assert!(!closing.is_finished());

    drop(extension_guard);
    let error = closing.await.unwrap().unwrap_err();
    assert!(matches!(
        error,
        crate::HelixDbError::Config(reason) if reason == "injected writer open failure"
    ));
    assert_eq!(
        RefillLifecycle::load(&writer.node_ids().0.refill_lifecycle),
        RefillLifecycle::Closed
    );
    assert_eq!(
        RefillLifecycle::load(&writer.edge_ids().0.refill_lifecycle),
        RefillLifecycle::Closed
    );
    assert!(db.get(b"closed-after-open-error").await.is_err());
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn batch_can_skip_past_threshold_without_waiting() {
    let db = test_db().await;
    let key = Bytes::from_static(b"batch-proactive");
    let alloc = IdAllocator::new_with_refill_threshold(Arc::clone(&db), key.clone(), 10, 5);

    assert_eq!(alloc.allocate_batch(4).await.unwrap(), 0..4);
    let extension_guard = alloc.extend_lock.lock().await;
    assert_eq!(
        tokio::time::timeout(std::time::Duration::from_secs(1), alloc.allocate_batch(3),)
            .await
            .expect("in-lease batch must not wait for proactive refill")
            .unwrap(),
        4..7
    );
    wait_for_refill_lifecycle(&alloc, RefillLifecycle::InFlight).await;

    drop(extension_guard);
    alloc.shutdown().await;
    assert_eq!(read_stored_hwm(&db, &key).await, 20);
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn allocation_past_durable_boundary_waits_for_refill() {
    let db = test_db().await;
    let key = Bytes::from_static(b"blocking-fallback");
    let alloc = Arc::new(IdAllocator::new_with_refill_threshold(
        Arc::clone(&db),
        key.clone(),
        10,
        5,
    ));

    assert_eq!(alloc.allocate_batch(4).await.unwrap(), 0..4);
    let extension_guard = alloc.extend_lock.lock().await;
    assert_eq!(alloc.allocate_batch(6).await.unwrap(), 4..10);
    wait_for_refill_lifecycle(&alloc, RefillLifecycle::InFlight).await;

    let waiting = {
        let alloc = Arc::clone(&alloc);
        tokio::spawn(async move { alloc.allocate().await })
    };
    tokio::time::timeout(std::time::Duration::from_secs(5), async {
        while alloc.next_id.load(Ordering::Acquire) != 11 {
            tokio::task::yield_now().await;
        }
    })
    .await
    .expect("boundary allocation claims its ID before waiting");
    assert!(!waiting.is_finished());

    drop(extension_guard);
    assert_eq!(waiting.await.unwrap().unwrap(), 10);
    alloc.shutdown().await;
    assert_eq!(read_stored_hwm(&db, &key).await, 20);
}

#[tokio::test]
async fn zero_and_large_thresholds_have_defined_headroom() {
    let db = test_db().await;
    let zero_key = Bytes::from_static(b"zero-threshold");
    let zero = IdAllocator::new_with_refill_threshold(Arc::clone(&db), zero_key.clone(), 3, 0);
    assert_eq!(zero.allocate_batch(3).await.unwrap(), 0..3);
    zero.shutdown().await;
    assert_eq!(read_stored_hwm(&db, &zero_key).await, 6);

    let large_key = Bytes::from_static(b"large-threshold");
    let large = IdAllocator::new_with_refill_threshold(Arc::clone(&db), large_key.clone(), 10, 25);
    assert_eq!(large.allocate().await.unwrap(), 0);
    assert_eq!(large.remaining_in_lease(), 29);
    assert_eq!(large.allocate_batch(4).await.unwrap(), 1..5);
    large.shutdown().await;
    assert_eq!(read_stored_hwm(&db, &large_key).await, 40);
}

#[tokio::test]
async fn reopening_can_change_lease_and_threshold_tuning() {
    let db = test_db().await;
    let key = Bytes::from_static(b"retuned");
    let first = IdAllocator::new_with_refill_threshold(Arc::clone(&db), key.clone(), 10, 5);
    assert_eq!(first.allocate().await.unwrap(), 0);
    first.shutdown().await;
    assert_eq!(read_stored_hwm(&db, &key).await, 10);

    let second = IdAllocator::new_with_refill_threshold(Arc::clone(&db), key.clone(), 6, 3);
    assert_eq!(second.allocate().await.unwrap(), 10);
    second.shutdown().await;
    assert_eq!(read_stored_hwm(&db, &key).await, 16);
}

#[tokio::test]
async fn failed_background_refill_retries_and_exhaustion_fails_closed() {
    let db = test_db().await;
    let alloc = IdAllocator::new_with_refill_threshold(
        Arc::clone(&db),
        Bytes::from_static(b"closed-db"),
        4,
        2,
    );
    assert_eq!(alloc.allocate().await.unwrap(), 0);
    db.close().await.unwrap();

    assert_eq!(alloc.allocate().await.unwrap(), 1);
    wait_for_refill_lifecycle(&alloc, RefillLifecycle::Idle).await;
    assert_eq!(alloc.allocate().await.unwrap(), 2);
    wait_for_refill_lifecycle(&alloc, RefillLifecycle::Idle).await;
    assert_eq!(alloc.allocate().await.unwrap(), 3);
    wait_for_refill_lifecycle(&alloc, RefillLifecycle::Idle).await;
    assert!(alloc.allocate().await.is_err());
    alloc.shutdown().await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn reserve_and_allocate_concurrently_preserve_monotonic_ids() {
    let db = test_db().await;
    let alloc = Arc::new(IdAllocator::new_with_refill_threshold(
        db,
        Bytes::from_static(b"concurrent-reserve"),
        10,
        5,
    ));
    assert_eq!(alloc.allocate().await.unwrap(), 0);

    let reservation = {
        let alloc = Arc::clone(&alloc);
        tokio::spawn(async move { alloc.reserve_at_least(50).await })
    };
    let allocation = {
        let alloc = Arc::clone(&alloc);
        tokio::spawn(async move { alloc.allocate_batch(3).await })
    };
    reservation.await.unwrap().unwrap();
    let allocated = allocation.await.unwrap().unwrap();
    let next = alloc.allocate().await.unwrap();
    assert!(allocated.end <= 50 || allocated.start >= 50);
    assert!(next >= 50);
    alloc.shutdown().await;
}

#[test]
fn extension_target_clamps_at_the_end_of_the_id_space() {
    assert_eq!(IdAllocator::extension_target(10, 5, 10, 5), 20);
    assert_eq!(IdAllocator::extension_target(0, 1, 10, 25), 30);
    assert_eq!(
        IdAllocator::extension_target(u64::MAX - 5, u64::MAX - 1, 10, 5),
        u64::MAX
    );
}

#[tokio::test]
async fn allocator_exhaustion_does_not_wrap() {
    let alloc = test_allocator(test_db().await, Bytes::from_static(b"exhaustion"), 10);
    alloc.next_id.store(u64::MAX - 1, Ordering::Release);
    alloc.lease_end.store(u64::MAX, Ordering::Release);

    assert_eq!(alloc.allocate().await.unwrap(), u64::MAX - 1);
    assert!(alloc.allocate().await.is_err());
    assert_eq!(alloc.next_id.load(Ordering::Acquire), u64::MAX);
}

// =========================================================================
// Stress Tests
// =========================================================================

#[tokio::test(flavor = "multi_thread", worker_threads = 8)]
async fn test_stress_mixed_operations() {
    let alloc = Arc::new(test_allocator(
        test_db().await,
        Bytes::from_static(b"test"),
        7,
    ));

    let num_tasks = 50;
    let barrier = Arc::new(Barrier::new(num_tasks));

    let handles: Vec<_> = (0..num_tasks)
        .map(|i| {
            let alloc = Arc::clone(&alloc);
            let barrier = Arc::clone(&barrier);
            tokio::spawn(async move {
                barrier.wait().await;
                if i % 2 == 0 {
                    vec![alloc.allocate().await.unwrap()]
                } else {
                    alloc.allocate_batch(3).await.unwrap().collect()
                }
            })
        })
        .collect();

    let mut all_ids: Vec<u64> = futures::future::join_all(handles)
        .await
        .into_iter()
        .flat_map(|r| r.unwrap())
        .collect();
    all_ids.sort();

    // 25 single + 25 * 3 batch = 25 + 75 = 100 IDs
    assert_eq!(all_ids, (0..100).collect::<Vec<_>>());
}
