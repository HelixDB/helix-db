//! The memory budget the bulk builds of one process share: host figures,
//! the ledger, reservations and the allowances a build reserves.

use std::sync::Arc;
use std::time::{Duration, Instant};

use super::parking::Parking;
use crate::config::{self, VectorBulkBuildMemory};
use crate::index_lifecycle::vector::seam::VectorDriverSeam;

/// Least time between two looks at the process's resident memory that the
/// steps of running builds ask for: a look reads `/proc/self/status`.
const OBSERVE_EVERY: Duration = Duration::from_millis(250);

/// Memory a build makes the process hold beside its per-vector bytes and the
/// writes SlateDB buffers, in the pass that holds most.
///
/// What a pass allocates itself is small: the fetches pass 1 keeps in flight
/// (at most [`READ_AHEAD_BYTES`] and one run of [`READ_RUN_BYTES`]), the
/// partly filled last vector chunk, the search buffers of the construction
/// threads, and the rows of one write step. Nearly all of the allowance is
/// memory the process has freed and the allocator has not returned to the OS:
/// buffers of the source reads, which read the source twice, and of the
/// flushes and compactions the written rows go through. It follows the bytes
/// that pass through, not the size of the source or the number of threads.
/// Beside their vectors, their graph and the block cache, builds of 250,000
/// vectors of 1,536 dimensions that wrote two windows ahead held 2.6 to 3.6
/// GiB at their peak, windows included, in six runs on 2 to 64 cores, and a
/// build of a million vectors of 128 dimensions 1.9 GiB.
///
/// [`READ_AHEAD_BYTES`]: super::source::READ_AHEAD_BYTES
/// [`READ_RUN_BYTES`]: super::source::READ_RUN_BYTES
pub(super) const FIXED_ALLOWANCE_BYTES: u64 = 4 << 30;

/// Memtable bytes at which a build that paces its writes starts a flush, and
/// half of those at which it waits for one. SlateDB freezes a memtable at
/// this size by default, so a waited flush writes the SST the memtable would
/// have become anyway.
pub(super) const WRITE_WINDOW_BYTES: u64 = 64 << 20;

/// Times its encoded size a row holds in a memtable and in the SST it is
/// flushed into together: a row of a few bytes holds up to three, most of it
/// in its skip-list node.
pub(super) const WRITE_BUFFER_FOOTPRINT: u64 = 3;

/// Per-vector allowance for the arrays pass 1 grows by doubling (entity ID,
/// source hash, layer and distance header: at most 21 bytes a vector), which
/// hold up to three times their content while one moves.
pub(super) const GROWTH_SLACK_BYTES: u64 = 48;

/// How far ahead of SlateDB's memtable flushes a build's write pass runs.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(super) enum WriteAhead {
    /// As far as SlateDB lets any writer: until its write buffer is full and
    /// stalls them. The build finishes sooner by what the buffer holds.
    Unbounded,
    /// While the memtables hold less than two windows of
    /// [`WRITE_WINDOW_BYTES`], whoever wrote them: the build starts a flush
    /// at one window and waits for it at two.
    Windowed,
}

/// Where the memory figures of the process come from: the process's own,
/// its cgroup or machine ceiling and its resident anonymous memory, unless a
/// test fixed them on the driver's seam
/// ([`VectorDriverSeam::fixed_host_memory`]).
#[derive(Debug, Clone)]
pub(super) struct HostMemory(pub(super) VectorDriverSeam);

impl HostMemory {
    fn ceiling(&self) -> Option<u64> {
        self.0
            .fixed_host_memory()
            .map_or_else(config::memory_ceiling_bytes, |(ceiling, _)| ceiling)
    }

    fn resident(&self) -> Option<u64> {
        self.0
            .fixed_host_memory()
            .map_or_else(config::resident_anonymous_bytes, |(_, resident)| {
                Some(resident)
            })
    }

    /// Least time between two looks at the resident memory that the steps
    /// of running builds ask for ([`BuildMemory::observe`]): none for fixed
    /// figures, which a test changes between steps.
    fn observe_every(&self) -> Duration {
        self.0
            .fixed_host_memory()
            .map_or(OBSERVE_EVERY, |_| Duration::ZERO)
    }
}

/// What the builds hold of the budget, and what they are taken to have done
/// to the process's resident memory.
#[derive(Debug, Default)]
pub(super) struct Ledger {
    /// Bytes the running builds reserve together.
    reserved: u64,
    /// The most the builds are taken to hold or to have left: what the last
    /// builds left that was still resident when `reserved` last left zero,
    /// which these builds reuse, or the most `reserved` has been since,
    /// whichever is more.
    pub(super) peak: u64,
    /// What the rest of the process was taken to hold when `reserved` last
    /// left zero ([`MemoryReservation::admit`]). `None` before the first
    /// build and where the platform reports no resident memory.
    pub(super) rest: Option<u64>,
    /// Resident memory the builds left behind when `reserved` last returned
    /// to zero: what the process held then above the larger of its
    /// configured memory and `rest`, and no more than `peak`.
    pub(super) left: u64,
    /// The least the rest of the process is known to have held while builds
    /// held reservations: the most that was resident beyond `peak` at a
    /// moment the ledger looked. Zero while no build runs.
    pub(super) floor: u64,
    /// When a step of a running build last had the ledger look.
    observed: Option<Instant>,
}

impl Ledger {
    /// Looks at `resident` while builds hold reservations. The builds that
    /// run and the ones that ran with them hold, or left, no more than they
    /// reserved at once, in memory the builds before them left where that
    /// is still resident, so what is resident beyond `peak` is the rest of
    /// the process's.
    fn look(&mut self, resident: Option<u64>) {
        let Some(resident) = resident else {
            return;
        };
        self.floor = self.floor.max(resident.saturating_sub(self.peak));
    }
}

/// What the bulk builds of one process may reserve together, and have.
///
/// The budget is [`VectorBulkBuildMemory::budget_bytes`] against what the
/// rest of the process holds. While a build holds a reservation that cannot
/// be measured, because the build's own memory is resident too and holds
/// less than it reserved for most of its run, so the rest is taken to hold
/// what it held when the first of the running builds was admitted. When the
/// last of them releases, the process still holds memory the builds freed
/// and the allocator kept; whatever is resident then above the level the
/// builds started from is theirs ([`Ledger::left`]), no more than they
/// reserved at once, and is left out of the rest of the process for as long
/// as no build runs. So the next build is measured against the process the
/// builds found, not against what they left in it, and reuses what they
/// left.
///
/// The rest of the process may grow while builds run, and resident memory
/// does not say whose a byte is. What it does say is a lower bound. The
/// builds are taken to account for at most [`Ledger::peak`]: the most they
/// reserved at once since the first of them was admitted, or what the builds
/// before them had left resident at that moment, whichever is more, since
/// they run in that memory. Whatever is resident beyond it is the rest's
/// ([`Ledger::floor`]). The ledger looks whenever a build is admitted or
/// releases and, at most every [`OBSERVE_EVERY`], when a build steps
/// ([`Self::observe`]), which is while builds write and hold most. Growth it
/// sees is the rest's from then on: it is not counted as left by the builds,
/// and it lowers the budget of the builds that follow. The look latches: the
/// most the rest was seen to hold stands, though it was held for a moment
/// only, until less than that is resident, so a spike costs the next builds
/// budget until the allocator has returned the memory. That is the safe
/// side of not knowing whether the rest shrank.
///
/// Growth it cannot see is growth that stays inside that bound: as much as
/// the bound exceeds what the builds really hold at each look. That is not
/// only the part of a reservation a build leaves unused. It is the whole of
/// the larger of the peak reservation and what earlier builds left wherever
/// the running builds hold little of it: a small build after a large one, a
/// build that has released most of its reservation. That much is taken for
/// memory the builds left, and the next budget is too large by it. The error
/// does not add up from one build to the next: the next builds' own run
/// shows the rest again, with everything missed before, as soon as more is
/// resident than their bound. It is not corrected while no build runs, and
/// cannot be
/// from resident memory: memory the allocator keeps after a build freed it
/// and memory the rest of the process uses are both resident, and only the
/// allocator tells them apart. What covers the error is the share of the
/// ceiling every automatic budget keeps free. An operator sees the budget
/// and the rest it was measured against in the log line of each
/// reservation; a process that still grows past its ceiling during a build
/// is killed, which counts the attempt (see "Retries").
///
/// Memory the builds left may go back to the OS while no build runs, and
/// resident memory that fell by it would make the rest of the process look
/// smaller by as much. So the rest is taken to hold at least what it held
/// before the last builds or was seen to hold during them, or all that is
/// resident where that is less: a rest that did shrink is seen once what the
/// builds left is gone too, and until then the budget is the one they were
/// admitted under.
pub(super) struct BuildMemory {
    pub(super) policy: VectorBulkBuildMemory,
    /// Bytes the configuration lets the rest of the process hold.
    pub(super) configured_bytes: u64,
    /// Encoded bytes SlateDB buffers before it stalls writers, which
    /// `configured_bytes` counts once.
    pub(super) write_buffer_bytes: u64,
    pub(super) host: HostMemory,
    pub(super) ledger: parking_lot::Mutex<Ledger>,
    pub(super) parking: Arc<Parking>,
}

impl BuildMemory {
    /// The budget were the rest of the process to hold only what its
    /// configuration bounds: the most any build can ever reserve.
    pub(super) fn capacity(&self) -> u64 {
        self.policy
            .budget_bytes(self.host.ceiling(), self.configured_bytes, None)
    }

    /// Memory a build's write pass makes SlateDB hold: the write buffer's
    /// rows beyond the encoded size the configuration counts them at, or two
    /// windows of rows where that is less.
    pub(super) fn write_allowance(&self, write_ahead: WriteAhead) -> u64 {
        let whole_buffer = self
            .write_buffer_bytes
            .saturating_mul(WRITE_BUFFER_FOOTPRINT - 1);
        match write_ahead {
            WriteAhead::Unbounded => whole_buffer,
            WriteAhead::Windowed => {
                whole_buffer.min(2 * WRITE_BUFFER_FOOTPRINT * WRITE_WINDOW_BYTES)
            }
        }
    }

    /// Bytes the running builds reserve together.
    #[cfg(test)]
    pub(super) fn reserved(&self) -> u64 {
        self.ledger.lock().reserved
    }

    /// Has the ledger look at what is resident, for a step of a running
    /// build: at most once every [`OBSERVE_EVERY`], and not while no build
    /// holds a reservation.
    pub(super) fn observe(&self) {
        let mut ledger = self.ledger.lock();
        let recent = ledger
            .observed
            .is_some_and(|at| at.elapsed() < self.host.observe_every());
        if ledger.reserved == 0 || recent {
            return;
        }
        ledger.observed = Some(Instant::now());
        ledger.look(self.host.resident());
    }

    /// Releases `bytes` of the builds' reservations and wakes the builds
    /// that wait for memory.
    fn release(&self, bytes: u64) {
        if bytes == 0 {
            return;
        }
        let mut ledger = self.ledger.lock();
        let resident = self.host.resident();
        ledger.look(resident);
        ledger.reserved -= bytes;
        if ledger.reserved == 0 {
            // The rest held what it was admitted against, or more where the
            // ledger saw more: that stands for the builds that follow.
            let floor = std::mem::take(&mut ledger.floor);
            ledger.rest = ledger.rest.map(|rest| rest.max(floor));
            let before = self.configured_bytes.max(ledger.rest.unwrap_or(0));
            ledger.left = resident
                .map_or(0, |resident| resident.saturating_sub(before))
                .min(ledger.peak);
        }
        drop(ledger);
        self.parking.wake_all();
    }
}

/// Answer to a build that asks for its memory.
pub(super) enum Admission {
    Reserved(MemoryReservation),
    /// Running builds hold the bytes and will release them.
    Busy,
    /// Nothing the builds can free would make room.
    Refused {
        /// The budget the build did not fit.
        budget_bytes: u64,
        /// The most the budget can ever be.
        capacity_bytes: u64,
    },
}

/// Bytes one build holds of the budget every bulk build shares.
pub(super) struct MemoryReservation {
    memory: Arc<BuildMemory>,
    pub(super) bytes: u64,
    /// The budget the build was admitted under, and what the rest of the
    /// process was taken to hold for it (`None` where the platform reports
    /// no resident memory): what an operator reads in the log.
    pub(super) budget_bytes: u64,
    pub(super) rest_bytes: Option<u64>,
}

impl MemoryReservation {
    /// Reserves `bytes` of `memory`, all of them or none.
    ///
    /// A build that cannot reserve is [`Admission::Busy`] only while other
    /// builds hold a reservation and it fits the budget's capacity: they
    /// release theirs, whereas the rest of the process may never shrink.
    pub(super) fn admit(memory: &Arc<BuildMemory>, bytes: u64) -> Admission {
        let capacity_bytes = memory.capacity();
        let mut ledger = memory.ledger.lock();
        let idle = ledger.reserved == 0;
        let resident = memory.host.resident();
        let rest = if idle {
            // What the builds left may have gone back to the OS since, so
            // the rest holds no less than before them while that much is
            // resident.
            let before = ledger.rest.unwrap_or(0);
            resident.map(|resident| {
                resident
                    .saturating_sub(ledger.left)
                    .max(before.min(resident))
            })
        } else {
            // Builds run: the rest holds what it did when the first of them
            // was admitted, or more where the ledger sees more.
            ledger.look(resident);
            let floor = ledger.floor;
            ledger.rest.map(|rest| rest.max(floor))
        };
        let budget_bytes =
            memory
                .policy
                .budget_bytes(memory.host.ceiling(), memory.configured_bytes, rest);
        let Some(reserved) = ledger
            .reserved
            .checked_add(bytes)
            .filter(|reserved| bytes <= capacity_bytes && *reserved <= budget_bytes)
        else {
            return if idle || bytes > capacity_bytes {
                Admission::Refused {
                    budget_bytes,
                    capacity_bytes,
                }
            } else {
                Admission::Busy
            };
        };
        if idle {
            ledger.rest = rest;
            // What is resident beyond the rest is what the last builds left:
            // a build smaller than that runs in it, and leaves it.
            ledger.peak = resident
                .zip(rest)
                .map_or(0, |(resident, rest)| resident.saturating_sub(rest));
        }
        ledger.reserved = reserved;
        ledger.peak = ledger.peak.max(reserved);
        Admission::Reserved(Self {
            memory: Arc::clone(memory),
            bytes,
            budget_bytes,
            rest_bytes: rest,
        })
    }

    /// Releases what the reservation holds beyond `bytes`.
    pub(super) fn shrink_to(&mut self, bytes: u64) {
        let released = self.bytes.saturating_sub(bytes);
        self.bytes -= released;
        self.memory.release(released);
    }
}

impl Drop for MemoryReservation {
    fn drop(&mut self) {
        self.memory.release(self.bytes);
    }
}

/// Bytes a build of `vectors` vectors reserves when its write pass makes
/// SlateDB hold `write_bytes`.
pub(super) fn build_bytes(bytes_per_vector: u64, vectors: u64, write_bytes: u64) -> u64 {
    vectors
        .saturating_mul(bytes_per_vector)
        .saturating_add(FIXED_ALLOWANCE_BYTES)
        .saturating_add(write_bytes)
}

/// The memory a build was admitted with.
pub(super) struct Reserved {
    pub(super) reservation: MemoryReservation,
    pub(super) bytes_per_vector: u64,
    pub(super) write_ahead: WriteAhead,
    /// [`BuildMemory::write_allowance`] of `write_ahead`.
    pub(super) write_bytes: u64,
}

#[cfg(test)]
#[path = "memory_tests.rs"]
mod tests;
