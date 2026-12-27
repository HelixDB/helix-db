use super::*;
use std::sync::atomic::Ordering;

/// A turn is free by the time the builds that wait for it are woken: its
/// permit goes back first. Woken while the permit was still held, a build
/// stepped on another thread would find the turn taken, park again and hear
/// no more of it until its park limit.
#[test]
fn a_released_turn_is_free_when_its_waiters_are_woken() {
    let seam = VectorDriverSeam::default();
    let parking = Arc::new(Parking::new(IndexWorkerWakeHandle::default(), seam.clone()));
    let preparing = Arc::new(tokio::sync::Semaphore::new(1));
    let turn = Turn {
        _permit: Arc::clone(&preparing)
            .try_acquire_owned()
            .expect("no build is preparing"),
        _woken: WakeAllOnDrop(Arc::clone(&parking)),
    };
    let waiting = IndexOperationId::from_bytes([0x78; 16]).unwrap();
    parking.park(waiting);
    // What a woken build finds of the turn at the moment it is woken.
    let free_at_wake = Arc::new(std::sync::atomic::AtomicUsize::new(usize::MAX));
    seam.on_bulk_wake({
        let (preparing, free_at_wake) = (Arc::clone(&preparing), Arc::clone(&free_at_wake));
        move || free_at_wake.store(preparing.available_permits(), Ordering::Relaxed)
    });
    drop(turn);
    assert_eq!(free_at_wake.load(Ordering::Relaxed), 1);
    assert_eq!(parking.until(waiting), None);
}
