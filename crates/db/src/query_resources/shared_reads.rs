//! The reads one request may keep in flight beyond the first of each operator.
use core::num::NonZeroUsize;
use core::sync::atomic::{AtomicUsize, Ordering};

/// Concurrent child reads one secondary-index set, or record reads one range
/// scan, keeps in flight.
///
/// This is [`helix_planner::cost::MAX_PARALLEL_KV_READS`], the default of the
/// planner's `max_parallel_kv_reads`, so pricing and execution share one bound.
pub(crate) const PARALLEL_INDEX_READS: NonZeroUsize = helix_planner::cost::MAX_PARALLEL_KV_READS;

/// Concurrent reads one request may add beyond one per set it is resolving and
/// range it is scanning, shared by every step context of the request.
///
/// A composite takes what is free when it starts reading, and a scan for each
/// group of records it reads together; both return it when their read ends.
/// Taking never waits, so none can block on another.
#[derive(Debug)]
pub(crate) struct SharedIndexReads(AtomicUsize);

impl Default for SharedIndexReads {
    fn default() -> Self {
        Self(AtomicUsize::new(PARALLEL_INDEX_READS.get() - 1))
    }
}

impl SharedIndexReads {
    /// Take up to `wanted` extra reads, as many as are free now.
    pub(crate) fn take(&self, wanted: usize) -> ExtraIndexReads<'_> {
        let (Ok(free) | Err(free)) =
            self.0
                .fetch_update(Ordering::SeqCst, Ordering::SeqCst, |free| {
                    Some(free - free.min(wanted))
                });
        ExtraIndexReads {
            pool: self,
            taken: free.min(wanted),
        }
    }
}

/// Extra reads one composite or scan holds until its read ends.
pub(crate) struct ExtraIndexReads<'a> {
    pool: &'a SharedIndexReads,
    /// Reads taken, at most the number wanted.
    pub(crate) taken: usize,
}

impl Drop for ExtraIndexReads<'_> {
    fn drop(&mut self) {
        self.pool.0.fetch_add(self.taken, Ordering::SeqCst);
    }
}
