//! Lease-based ID allocator for sequential node ID allocation
//!
//! Instead of hitting storage for every ID, we "lease" a range of IDs upfront
//! and allocate from memory. Storage is only touched when:
//! - First allocation (read persisted counter, write new lease)
//! - Lease exhausted (write extended lease)
//!
//! Fast path is lock-free. Lease extension is serialized, and proactive
//! extension runs in one background task per allocator.

use std::sync::atomic::{AtomicU64, AtomicU8, Ordering};
use std::sync::Arc;

use bytes::Bytes;
use slatedb::Db;
use tokio::sync::{Mutex, Notify};

use super::error::Result;
use crate::encoding::v2::keys::metadata;
use crate::encoding::v2::values::id_allocation::IdAllocationWatermarkValue;

/// Default number of IDs to lease at a time.
///
/// Each extension is a durable write, so a lease must outlast many WAL
/// flushes at full ingest rate: with 10,000 IDs, concurrent bulk inserts
/// claimed past the lease and waited for the extension in the foreground,
/// capping them near 50,000 rows a second on S3 (about 300,000 with this
/// lease). IDs are 64-bit, so the up to one lease a writer leaves unused
/// when it closes costs nothing.
pub const DEFAULT_LEASE_SIZE: u64 = 1_000_000;

/// Default remaining-ID threshold for starting a proactive lease refill.
pub const DEFAULT_LEASE_REFILL_THRESHOLD: u64 = DEFAULT_LEASE_SIZE / 2;

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
#[repr(u8)]
enum RefillLifecycle {
    Idle,
    InFlight,
    ClosingInFlight,
    Closed,
}

impl RefillLifecycle {
    fn load(state: &AtomicU8) -> Self {
        match state.load(Ordering::Acquire) {
            value if value == Self::Idle as u8 => Self::Idle,
            value if value == Self::InFlight as u8 => Self::InFlight,
            value if value == Self::ClosingInFlight as u8 => Self::ClosingInFlight,
            value if value == Self::Closed as u8 => Self::Closed,
            value => unreachable!("invalid ID allocator refill lifecycle {value}"),
        }
    }
}

struct RefillCompletion {
    lifecycle: Arc<AtomicU8>,
    finished: Arc<Notify>,
}

impl Drop for RefillCompletion {
    fn drop(&mut self) {
        loop {
            let lifecycle = RefillLifecycle::load(&self.lifecycle);
            let completed = match lifecycle {
                RefillLifecycle::InFlight => RefillLifecycle::Idle,
                RefillLifecycle::ClosingInFlight => RefillLifecycle::Closed,
                RefillLifecycle::Idle | RefillLifecycle::Closed => {
                    unreachable!("completed ID allocator refill was not in flight")
                }
            };
            if self
                .lifecycle
                .compare_exchange(
                    lifecycle as u8,
                    completed as u8,
                    Ordering::AcqRel,
                    Ordering::Acquire,
                )
                .is_ok()
            {
                self.finished.notify_waiters();
                return;
            }
        }
    }
}

/// Lease-based ID allocator
///
/// State machine:
/// - `lease_end == 0`: Uninitialized (must read from storage)
/// - `lease_end > 0`: Initialized, can allocate IDs in range `[0, lease_end)`
/// - `next_id`: Counter for next ID to allocate (may exceed lease_end temporarily)
#[derive(Clone)]
pub struct IdAllocator {
    /// Next ID to hand out. May temporarily exceed lease_end during extension.
    next_id: Arc<AtomicU64>,

    /// Upper bound of current lease (exclusive). Zero means uninitialized.
    lease_end: Arc<AtomicU64>,

    /// How many IDs to acquire per lease extension.
    lease_size: u64,

    /// Remaining durable IDs at which a proactive refill should begin.
    refill_threshold: u64,

    /// Storage backend for persisting the high watermark.
    db: Arc<Db>,

    /// Storage key for the persisted high watermark.
    watermark_key: Bytes,

    /// Lock protecting lease extension. Only held during storage I/O.
    extend_lock: Arc<Mutex<()>>,

    /// Lock-free lifecycle gate for the single proactive refill task.
    refill_lifecycle: Arc<AtomicU8>,

    /// Wakes database close after an in-flight refill finishes.
    refill_finished: Arc<Notify>,
}

impl IdAllocator {
    pub(crate) fn new_with_refill_threshold(
        db: Arc<Db>,
        watermark_key: Bytes,
        lease_size: u64,
        refill_threshold: u64,
    ) -> Self {
        assert_ne!(lease_size, 0, "ID allocator lease size must be nonzero");
        Self {
            next_id: Arc::new(AtomicU64::new(0)),
            lease_end: Arc::new(AtomicU64::new(0)),
            lease_size,
            refill_threshold,
            db,
            watermark_key,
            extend_lock: Arc::new(Mutex::new(())),
            refill_lifecycle: Arc::new(AtomicU8::new(RefillLifecycle::Idle as u8)),
            refill_finished: Arc::new(Notify::new()),
        }
    }

    /// Allocate a single ID.
    ///
    /// Fast path (99.9% of calls): Single atomic increment, no I/O.
    /// Slow path: Lock + storage write when lease exhausted.
    pub async fn allocate(&self) -> Result<u64> {
        let range = if self.lease_end.load(Ordering::Acquire) == 0 {
            self.initialize_and_allocate(1).await?
        } else {
            let range = self.claim_ids(1)?;
            if range.end > self.lease_end.load(Ordering::Acquire) {
                self.ensure_lease_covers_claimed_ids().await?;
            }
            range
        };
        self.start_refill_if_needed();
        Ok(range.start)
    }

    /// Allocate a contiguous batch of IDs.
    ///
    /// More efficient than calling `allocate()` in a loop.
    pub async fn allocate_batch(&self, count: u64) -> Result<std::ops::Range<u64>> {
        if count == 0 {
            return Ok(0..0);
        }

        let range = if self.lease_end.load(Ordering::Acquire) == 0 {
            self.initialize_and_allocate(count).await?
        } else {
            let range = self.claim_ids(count)?;
            if range.end > self.lease_end.load(Ordering::Acquire) {
                self.ensure_lease_covers_claimed_ids().await?;
            }
            range
        };
        self.start_refill_if_needed();
        Ok(range)
    }

    /// Ensure no future allocation returns an ID below `next_id`.
    pub async fn reserve_at_least(&self, next_id: u64) -> Result<()> {
        let _guard = self.extend_lock.lock().await;
        let persisted_counter = self.load_persisted_watermark().await?;
        let current_next = self.next_id.load(Ordering::Acquire);
        let target = persisted_counter.max(current_next).max(next_id);

        self.next_id.fetch_max(target, Ordering::AcqRel);
        let current_lease_end = self.lease_end.load(Ordering::Acquire);
        let durable_lease_end = current_lease_end.max(persisted_counter);
        let next = self.next_id.load(Ordering::Acquire);
        if current_lease_end < next || persisted_counter < next {
            self.persist_lease_extension(durable_lease_end).await?;
        }

        Ok(())
    }

    /// Cold start: read persisted counter from storage, then allocate.
    ///
    /// Called when `lease_end == 0` (uninitialized). Takes lock to ensure
    /// only one thread initializes.
    async fn initialize_and_allocate(&self, count: u64) -> Result<std::ops::Range<u64>> {
        let _guard = self.extend_lock.lock().await;

        // Double-check: another thread may have initialized while we waited
        let lease_end = self.lease_end.load(Ordering::Acquire);
        if lease_end > 0 {
            // Already initialized - do normal allocation under lock
            let range = self.claim_ids(count)?;
            if range.end <= lease_end {
                return Ok(range);
            }
            // Still need to extend
            self.persist_lease_extension(lease_end).await?;
            return Ok(range);
        }

        // We're the initializing thread - read persisted counter
        let persisted_counter = self.load_persisted_watermark().await?;
        self.next_id.store(persisted_counter, Ordering::Release);

        // Claim IDs and extend lease to cover them
        let range = self.claim_ids(count)?;
        self.persist_lease_extension(persisted_counter).await?;

        Ok(range)
    }

    /// Ensure lease covers all claimed IDs.
    ///
    /// Called when a thread claimed an ID past lease_end. Takes lock to
    /// serialize extensions and avoid redundant storage writes.
    async fn ensure_lease_covers_claimed_ids(&self) -> Result<()> {
        let _guard = self.extend_lock.lock().await;

        // Double-check: another thread may have extended while we waited
        let next = self.next_id.load(Ordering::Acquire);
        let lease_end = self.lease_end.load(Ordering::Acquire);
        if next <= lease_end {
            return Ok(()); // Already covered
        }

        self.persist_lease_extension(lease_end).await
    }

    /// Persist enough whole lease chunks to cover claims and refill headroom.
    ///
    /// The caller must hold `extend_lock` and provide the greatest currently
    /// durable watermark observed under that lock. Extending the exclusive
    /// watermark never changes `next_id`, so unused IDs in the current lease
    /// remain the next IDs returned after a proactive refill.
    async fn persist_lease_extension(&self, current_lease_end: u64) -> Result<()> {
        let next = self.next_id.load(Ordering::Acquire);
        let new_lease_end = Self::extension_target(
            current_lease_end,
            next,
            self.lease_size,
            self.refill_threshold,
        );
        if new_lease_end == current_lease_end {
            return Ok(());
        }

        // Persist new high watermark to storage
        let encoded = IdAllocationWatermarkValue::new(new_lease_end).encode();
        crate::transaction::put_unbatched(&self.db, &self.watermark_key, &encoded).await?;

        // Update in-memory lease boundary
        self.lease_end.store(new_lease_end, Ordering::Release);

        Ok(())
    }

    /// Load the persisted watermark from storage.
    ///
    /// Returns 0 if not found (fresh database).
    async fn load_persisted_watermark(&self) -> Result<u64> {
        let value = self
            .db
            .get(&self.watermark_key)
            .await?
            .map(|bytes| {
                IdAllocationWatermarkValue::decode(&bytes).map(|value| value.exclusive_id())
            })
            .transpose()?
            .unwrap_or(0);
        Ok(value)
    }

    /// Compute the next exclusive watermark without overflowing the ID space.
    fn extension_target(
        current_lease_end: u64,
        next_id: u64,
        lease_size: u64,
        refill_threshold: u64,
    ) -> u64 {
        let desired_lease_end = next_id.saturating_add(refill_threshold);
        if desired_lease_end < current_lease_end {
            return current_lease_end;
        }

        let missing = desired_lease_end - current_lease_end;
        let chunks = if missing == 0 {
            1
        } else {
            missing.div_ceil(lease_size)
        };
        current_lease_end
            .saturating_add(chunks.saturating_mul(lease_size))
            .max(desired_lease_end)
    }

    /// Claim a range without allowing the atomic counter to wrap.
    fn claim_ids(&self, count: u64) -> Result<std::ops::Range<u64>> {
        let start = self
            .next_id
            .fetch_update(Ordering::AcqRel, Ordering::Acquire, |next| {
                next.checked_add(count)
            })
            .map_err(|_| {
                crate::HelixDbError::InvariantViolation(
                    "ID allocator exhausted the u64 ID space".to_string(),
                )
            })?;
        Ok(start..start + count)
    }

    /// Start one best-effort refill without delaying the successful claim.
    fn start_refill_if_needed(&self) {
        if self.remaining_in_lease() > self.refill_threshold
            || self
                .refill_lifecycle
                .compare_exchange(
                    RefillLifecycle::Idle as u8,
                    RefillLifecycle::InFlight as u8,
                    Ordering::AcqRel,
                    Ordering::Acquire,
                )
                .is_err()
        {
            return;
        }

        let allocator = self.clone();
        let completion = RefillCompletion {
            lifecycle: Arc::clone(&allocator.refill_lifecycle),
            finished: Arc::clone(&allocator.refill_finished),
        };
        tokio::spawn(async move {
            let _completion = completion;
            if let Err(error) = allocator.refill_if_needed().await {
                tracing::warn!(
                    error = %error,
                    "proactive ID allocator lease refill failed"
                );
            }
        });
    }

    /// Recheck the low-water mark under the extension lock and refill it.
    async fn refill_if_needed(&self) -> Result<()> {
        let _guard = self.extend_lock.lock().await;
        let next = self.next_id.load(Ordering::Acquire);
        let lease_end = self.lease_end.load(Ordering::Acquire);
        if lease_end.saturating_sub(next) > self.refill_threshold {
            return Ok(());
        }
        self.persist_lease_extension(lease_end).await
    }

    /// Prevent new refills and wait for the current background write to finish.
    pub(crate) async fn shutdown(&self) {
        loop {
            match RefillLifecycle::load(&self.refill_lifecycle) {
                RefillLifecycle::Idle => {
                    if self
                        .refill_lifecycle
                        .compare_exchange(
                            RefillLifecycle::Idle as u8,
                            RefillLifecycle::Closed as u8,
                            Ordering::AcqRel,
                            Ordering::Acquire,
                        )
                        .is_ok()
                    {
                        return;
                    }
                }
                RefillLifecycle::InFlight => {
                    let _ = self.refill_lifecycle.compare_exchange(
                        RefillLifecycle::InFlight as u8,
                        RefillLifecycle::ClosingInFlight as u8,
                        Ordering::AcqRel,
                        Ordering::Acquire,
                    );
                }
                RefillLifecycle::ClosingInFlight => {
                    let notified = self.refill_finished.notified();
                    tokio::pin!(notified);
                    notified.as_mut().enable();
                    if RefillLifecycle::load(&self.refill_lifecycle)
                        == RefillLifecycle::ClosingInFlight
                    {
                        notified.await;
                    }
                }
                RefillLifecycle::Closed => return,
            }
        }
    }

    /// Get remaining IDs in current lease.
    pub fn remaining_in_lease(&self) -> u64 {
        let next = self.next_id.load(Ordering::Acquire);
        let end = self.lease_end.load(Ordering::Acquire);
        end.saturating_sub(next)
    }
}

/// Node ID allocator (type-safe wrapper)
pub struct NodeIdAllocator(IdAllocator);

impl NodeIdAllocator {
    pub(crate) fn new_with_refill_threshold(
        db: Arc<Db>,
        lease_size: u64,
        refill_threshold: u64,
    ) -> Self {
        Self(IdAllocator::new_with_refill_threshold(
            db,
            metadata::MetadataKey::next_node_id_key().to_bytes(),
            lease_size,
            refill_threshold,
        ))
    }

    pub async fn allocate(&self) -> Result<u64> {
        self.0.allocate().await
    }

    pub async fn allocate_batch(&self, count: u64) -> Result<std::ops::Range<u64>> {
        self.0.allocate_batch(count).await
    }

    pub async fn reserve_at_least(&self, next_id: u64) -> Result<()> {
        self.0.reserve_at_least(next_id).await
    }

    #[cfg(test)]
    pub(crate) fn remaining_in_lease(&self) -> u64 {
        self.0.remaining_in_lease()
    }

    pub(crate) async fn shutdown(&self) {
        self.0.shutdown().await;
    }
}

/// Edge ID allocator (type-safe wrapper)
pub struct EdgeIdAllocator(IdAllocator);

impl EdgeIdAllocator {
    pub(crate) fn new_with_refill_threshold(
        db: Arc<Db>,
        lease_size: u64,
        refill_threshold: u64,
    ) -> Self {
        Self(IdAllocator::new_with_refill_threshold(
            db,
            metadata::MetadataKey::next_edge_id_key().to_bytes(),
            lease_size,
            refill_threshold,
        ))
    }

    pub async fn allocate(&self) -> Result<u64> {
        self.0.allocate().await
    }

    pub async fn reserve_at_least(&self, next_id: u64) -> Result<()> {
        self.0.reserve_at_least(next_id).await
    }

    pub async fn allocate_batch(&self, count: u64) -> Result<std::ops::Range<u64>> {
        self.0.allocate_batch(count).await
    }

    #[cfg(test)]
    pub(crate) fn remaining_in_lease(&self) -> u64 {
        self.0.remaining_in_lease()
    }

    pub(crate) async fn shutdown(&self) {
        self.0.shutdown().await;
    }
}

#[cfg(test)]
mod tests;
