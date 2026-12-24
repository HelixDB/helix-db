//! Parked operations, the turn for passes 1 and 2, and the wakes that end
//! a build's waits.

use std::collections::HashMap;
use std::sync::Arc;
use std::time::{Duration, Instant};

use crate::index_lifecycle::vector::seam::VectorDriverSeam;
use crate::index_lifecycle::worker::IndexWorkerWakeHandle;
use crate::index_lifecycle::IndexOperationId;

/// Longest a parked operation goes without a step: a wake that never came
/// delays a build by this much, not for good.
pub(super) const PARK_LIMIT: Duration = Duration::from_secs(30);

/// Operations whose next step could only wait, and until when at the latest.
///
/// The worker offers a parked operation no step and ends a claim slice that
/// reaches one ([`crate::index_lifecycle::outbox::IndexOperationDriver::parked_until`]).
/// Whatever a build waits for removes its entry and wakes the worker, so a
/// build parks before it looks at what it waits for: a release between the
/// look and the entry would otherwise wake nobody.
pub(in crate::index_lifecycle::vector::driver) struct Parking {
    parked: parking_lot::Mutex<HashMap<IndexOperationId, Instant>>,
    worker: IndexWorkerWakeHandle,
    /// Told each time every parked operation is woken.
    seam: VectorDriverSeam,
}

impl Parking {
    pub(super) fn new(worker: IndexWorkerWakeHandle, seam: VectorDriverSeam) -> Self {
        Self {
            parked: parking_lot::Mutex::new(HashMap::new()),
            worker,
            seam,
        }
    }

    /// When the worker offers `operation_id` a step again at the latest, or
    /// `None` when it is not parked.
    pub(super) fn until(&self, operation_id: IndexOperationId) -> Option<Instant> {
        self.parked.lock().get(&operation_id).copied()
    }

    pub(super) fn park(&self, operation_id: IndexOperationId) {
        self.parked
            .lock()
            .insert(operation_id, Instant::now() + PARK_LIMIT);
    }

    /// Removes the entry of an operation whose step found nothing to wait
    /// for. Nobody needs waking: the operation is running a step.
    pub(super) fn clear(&self, operation_id: IndexOperationId) {
        self.parked.lock().remove(&operation_id);
    }

    /// Lets `operation_id` step again.
    fn wake(&self, operation_id: IndexOperationId) {
        if self.parked.lock().remove(&operation_id).is_some() {
            self.worker.wake();
        }
    }

    /// Lets every parked operation step again: something several may wait
    /// for was released.
    pub(super) fn wake_all(&self) {
        let mut parked = self.parked.lock();
        if parked.is_empty() {
            return;
        }
        parked.clear();
        drop(parked);
        self.seam.bulk_builds_woken();
        self.worker.wake();
    }
}

/// Wakes one operation when dropped: held by a background task the
/// operation waits for, so the task's end wakes it however the task ends.
pub(super) struct WakeOnDrop {
    pub(super) parking: Arc<Parking>,
    pub(super) operation_id: IndexOperationId,
}

impl Drop for WakeOnDrop {
    fn drop(&mut self) {
        self.parking.wake(self.operation_id);
    }
}

/// The turn for passes 1 and 2, which one build holds at a time. Dropping it
/// wakes the builds that wait for it.
///
/// The fields drop in this order: the permit goes back before the waiting
/// builds are woken. Woken first, a build stepped on another thread could
/// find the turn still taken and park again, with no wake to come when the
/// permit went back a moment later: it would wait out [`PARK_LIMIT`] beside
/// a free turn.
pub(super) struct Turn {
    pub(super) _permit: tokio::sync::OwnedSemaphorePermit,
    pub(super) _woken: WakeAllOnDrop,
}

/// Wakes every parked operation when dropped.
pub(super) struct WakeAllOnDrop(pub(super) Arc<Parking>);

impl Drop for WakeAllOnDrop {
    fn drop(&mut self) {
        self.0.wake_all();
    }
}

#[cfg(test)]
#[path = "parking_tests.rs"]
mod tests;
