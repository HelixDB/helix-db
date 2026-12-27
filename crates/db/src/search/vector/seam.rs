//! The one place tests change or watch what vector builds and searches do.
//!
//! Every hook a test needs inside the engine reads one [`VectorSeam`] handed
//! to the session, transaction recorder, pre-search run or index handle at
//! construction. A test build and a shipped build run the same code: what a
//! hook answers depends only on whether a test armed the seam it reads, never
//! on how the binary was compiled.
//!
//! No shipped build arms a seam: only test code can. Production paths that
//! nothing observes pass [`VectorSeam::default`], which holds no hooks. The
//! lifecycle driver gives the sessions it builds one shared
//! [`VectorSeam::armable`] slot instead, which a test arms after the database
//! opened. In both, an unarmed hook is one load and one branch, writes
//! nothing and gives the shipped answer. An armed seam nobody changed still
//! gives every shipped answer, and it records nothing that grows unless a
//! test asks for it.
//!
//! Hooks sit at entity, step, search and storage-call boundaries. None runs
//! per scored candidate: a distance memo counts its own lookups and hands the
//! totals over once per entity ([`VectorSeam::replayed`]), and a search asks
//! once whether its counters are wanted ([`VectorSeam::observes_searches`]),
//! keeping none in the traversal it runs when they are not.

use std::sync::atomic::{AtomicBool, AtomicU64, AtomicUsize, Ordering};
use std::sync::{Arc, OnceLock};
use std::thread::ThreadId;

use parking_lot::Mutex;

use crate::search::vector::hnsw::search::SearchStats;

/// Storage calls a fault position leaves alone: no fault is set.
const NO_FAULT: usize = usize::MAX;

/// What an upsert does with a node that already holds its exact state at its
/// selected layer.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) enum ExactReplay {
    /// Keep the node and its links and stage nothing, as shipped builds do.
    Keep,
    /// Delete and reinsert it: the unskipped reference a test compares a
    /// skipping run against.
    Replace,
}

/// Hooks a test changes or reads through an armed [`VectorSeam`].
///
/// Only test code makes them, so no shipped build allocates, reads or writes
/// one.
#[derive(Debug)]
struct Hooks {
    /// Whether upserts replace exact replays instead of keeping them.
    replace_exact_replays: AtomicBool,
    /// Whether a planner waits for every pre-search job instead of scoring an
    /// unstarted one itself, so each insert replays a complete memo.
    await_workers: AtomicBool,
    /// Entities a session discarded after planning them.
    discarded_entities: AtomicU64,
    /// Distance lookups replaying beams served from a memo, then those the
    /// memo lacked.
    replayed: [AtomicU64; 2],
    /// Threads every shrink ran on, once a test asks for them.
    shrink_threads: Mutex<Option<Vec<ThreadId>>>,
    /// Measured writes left before one fails, or [`NO_FAULT`].
    writes_until_failure: AtomicUsize,
    /// Measured reads left before one fails, or [`NO_FAULT`].
    reads_until_failure: AtomicUsize,
    /// Keys read through measured transactions bound to this seam.
    reads: AtomicU64,
    /// The non-empty cycle of insertion layers the index handle picks
    /// instead of drawing them, and the position of its next pick.
    layers: OnceLock<(Box<[u16]>, AtomicUsize)>,
    /// The seed every search of the index handle starts from instead of its
    /// query-derived one.
    search_seed: OnceLock<u64>,
    /// The counters of the index handle's last search, once a test asks for
    /// them; until then searches keep none.
    search_stats: Mutex<Option<SearchStats>>,
}

impl Default for Hooks {
    fn default() -> Self {
        Self {
            replace_exact_replays: AtomicBool::new(false),
            await_workers: AtomicBool::new(false),
            discarded_entities: AtomicU64::new(0),
            replayed: [AtomicU64::new(0), AtomicU64::new(0)],
            shrink_threads: Mutex::new(None),
            writes_until_failure: AtomicUsize::new(NO_FAULT),
            reads_until_failure: AtomicUsize::new(NO_FAULT),
            reads: AtomicU64::new(0),
            layers: OnceLock::new(),
            search_seed: OnceLock::new(),
            search_stats: Mutex::new(None),
        }
    }
}

impl Hooks {
    /// Consumes one position of `counter`, reporting whether it fails.
    fn take_fault(counter: &AtomicUsize) -> bool {
        counter
            .fetch_update(Ordering::AcqRel, Ordering::Acquire, |remaining| {
                (remaining != NO_FAULT).then_some(remaining.checked_sub(1).unwrap_or(NO_FAULT))
            })
            .is_ok_and(|remaining| remaining == 0)
    }
}

/// What tests change or watch in the vector engine; see the module docs.
///
/// `None` is a seam no test can reach. `Some` is a slot every clone shares: a
/// test that arms it arms every holder, and they all see the same switches
/// and add to the same counts.
#[derive(Debug, Clone, Default)]
pub(crate) struct VectorSeam(Option<Arc<OnceLock<Hooks>>>);

impl VectorSeam {
    /// An unarmed seam a test can arm later, for every holder of a clone.
    pub(crate) fn armable() -> Self {
        Self(Some(Arc::default()))
    }

    /// The hooks, once a test armed them.
    #[inline]
    fn live(&self) -> Option<&Hooks> {
        self.0.as_deref()?.get()
    }

    /// What an upsert does with a node that already holds its exact state.
    #[inline]
    pub(crate) fn exact_replay(&self) -> ExactReplay {
        match self.live() {
            Some(hooks) if hooks.replace_exact_replays.load(Ordering::Relaxed) => {
                ExactReplay::Replace
            }
            _ => ExactReplay::Keep,
        }
    }

    /// Whether a planner may score a pre-search job no worker has started.
    #[inline]
    pub(crate) fn planner_may_overtake(&self) -> bool {
        self.live()
            .is_none_or(|hooks| !hooks.await_workers.load(Ordering::Relaxed))
    }

    /// Counts one entity a session discarded after planning it.
    #[inline]
    pub(crate) fn discarded(&self) {
        let Some(hooks) = self.live() else {
            return;
        };
        hooks.discarded_entities.fetch_add(1, Ordering::Relaxed);
    }

    /// Adds one entity's replayed lookups: those its memo served, then those
    /// it lacked.
    #[inline]
    pub(crate) fn replayed(&self, [served, missed]: [u64; 2]) {
        let Some(hooks) = self.live() else {
            return;
        };
        hooks.replayed[0].fetch_add(served, Ordering::Relaxed);
        hooks.replayed[1].fetch_add(missed, Ordering::Relaxed);
    }

    /// Records the current thread as one a session shrinks on, if a test
    /// asked for those threads.
    #[inline]
    pub(crate) fn shrinking(&self) {
        let Some(hooks) = self.live() else {
            return;
        };
        let mut threads = hooks.shrink_threads.lock();
        let Some(threads) = threads.as_mut() else {
            return;
        };
        threads.push(std::thread::current().id());
    }

    /// The next insertion layer of a test's script, or `None` when layers
    /// are drawn.
    #[inline]
    pub(crate) fn scripted_layer(&self) -> Option<u16> {
        let (layers, next) = self.live()?.layers.get()?;
        Some(layers[next.fetch_add(1, Ordering::Relaxed) % layers.len()])
    }

    /// The seed a test fixed for every search, or `None` when each search
    /// derives its own from the query.
    #[inline]
    pub(crate) fn search_seed(&self) -> Option<u64> {
        self.live()?.search_seed.get().copied()
    }

    /// Whether a test asked for the counters of the index handle's searches.
    #[inline]
    pub(crate) fn observes_searches(&self) -> bool {
        self.live()
            .is_some_and(|hooks| hooks.search_stats.lock().is_some())
    }

    /// Keeps the counters of one completed search, if a test asked for them.
    #[inline]
    pub(crate) fn searched(&self, stats: SearchStats) {
        let Some(hooks) = self.live() else {
            return;
        };
        let mut observed = hooks.search_stats.lock();
        let Some(last) = observed.as_mut() else {
            return;
        };
        *last = stats;
    }
}

/// Measured vector transactions run these around each storage call: a fault
/// a test set, then the read count it watches, then benchmark telemetry.
impl crate::transaction::recording::Hooks for VectorSeam {
    #[inline]
    fn before_write(&self) -> Result<(), slatedb::Error> {
        match self.live() {
            Some(hooks) if Hooks::take_fault(&hooks.writes_until_failure) => Err(
                slatedb::Error::unavailable("injected measured vector write failure".to_string()),
            ),
            _ => Ok(()),
        }
    }

    #[inline]
    fn staged(&self, write: crate::transaction::recording::StagedWrite) {
        #[cfg(feature = "bench-internals")]
        match write {
            crate::transaction::recording::StagedWrite::Put {
                key_bytes,
                value_bytes,
            } => crate::bench_internals::vector::telemetry::record_put(key_bytes, value_bytes),
            crate::transaction::recording::StagedWrite::Delete { key_bytes } => {
                crate::bench_internals::vector::telemetry::record_delete(key_bytes);
            }
        }
        #[cfg(not(feature = "bench-internals"))]
        let _ = write;
    }

    /// Fails the read if a test set a fault for it; otherwise counts its keys.
    #[inline]
    fn before_read(&self, kind: crate::transaction::ReadKind) -> Result<(), slatedb::Error> {
        match self.live() {
            Some(hooks) if Hooks::take_fault(&hooks.reads_until_failure) => {
                return Err(slatedb::Error::unavailable(
                    "injected measured vector read failure".to_string(),
                ));
            }
            Some(hooks) => {
                let keys = match kind {
                    crate::transaction::ReadKind::Point => 1,
                    crate::transaction::ReadKind::MultiGet { keys } => keys,
                    crate::transaction::ReadKind::Scan => 0,
                };
                hooks
                    .reads
                    .fetch_add(u64::try_from(keys).unwrap_or(u64::MAX), Ordering::Relaxed);
            }
            None => {}
        }
        #[cfg(feature = "bench-internals")]
        match kind {
            crate::transaction::ReadKind::Point => {
                crate::bench_internals::vector::telemetry::record_point_get();
            }
            crate::transaction::ReadKind::MultiGet { keys } => {
                crate::bench_internals::vector::telemetry::record_multi_get(keys);
            }
            crate::transaction::ReadKind::Scan => {
                crate::bench_internals::vector::telemetry::record_scan()
            }
        }
        Ok(())
    }
}

/// Fault switches on a measured transaction, for tests that fail one of its
/// storage calls.
#[cfg(test)]
impl crate::search::vector::MeasuredVectorTransaction<'_> {
    /// Fails the next measured write.
    pub(crate) fn fail_next_write(&self) {
        self.fail_write_after(0);
    }

    /// Fails one measured write after `successful_writes` succeed.
    pub(crate) fn fail_write_after(&self, successful_writes: usize) {
        self.hooks().fail_write_after(successful_writes);
    }

    /// Fails one measured read after `successful_reads` succeed.
    ///
    /// This faults the complete measured transaction read boundary, so
    /// mutation contracts can visit every async error continuation without
    /// replacing SlateDB or duplicating vector codecs.
    pub(crate) fn fail_read_after(&self, successful_reads: usize) {
        self.hooks().fail_read_after(successful_reads);
    }
}

/// Switches and reads for tests. A switch arms the seam; a read panics on an
/// unarmed one, which would have counted nothing for the test to read.
#[cfg(test)]
impl VectorSeam {
    /// A seam armed now.
    pub(crate) fn armed() -> Self {
        Self(Some(Arc::new(OnceLock::from(Hooks::default()))))
    }

    /// This seam, armed if it was not; an unreachable seam is replaced by an
    /// armed one.
    pub(crate) fn arm(self) -> Self {
        match self.0 {
            Some(_) => {
                self.hooks();
                self
            }
            None => Self::armed(),
        }
    }

    /// The hooks, arming the shared slot if no test has yet.
    fn hooks(&self) -> &Hooks {
        self.0
            .as_deref()
            .expect("tests arm only a seam they can reach")
            .get_or_init(Hooks::default)
    }

    /// The hooks of a seam a test armed before the run it reads.
    fn armed_hooks(&self) -> &Hooks {
        self.live()
            .expect("a test arms the seam before the run it reads")
    }

    /// Makes inserts cycle through `layers` instead of drawing them.
    pub(crate) fn script_layers(&self, layers: Box<[u16]>) {
        assert!(!layers.is_empty(), "a layer script holds a layer");
        self.hooks()
            .layers
            .set((layers, AtomicUsize::new(0)))
            .expect("layers are scripted once");
    }

    /// Starts keeping the counters of later searches, from an empty
    /// snapshot that a search with no layer-0 pass leaves as it is.
    pub(crate) fn observe_searches(&self) {
        *self.hooks().search_stats.lock() = Some(SearchStats::default());
    }

    /// The counters of the last search since observing started, which stops.
    pub(crate) fn take_search_stats(&self) -> SearchStats {
        self.armed_hooks()
            .search_stats
            .lock()
            .take()
            .expect("searches are observed")
    }

    /// Makes every search start from `seed` instead of its query.
    pub(crate) fn seed_searches(&self, seed: u64) {
        self.hooks()
            .search_seed
            .set(seed)
            .expect("searches are seeded once");
    }

    /// Makes later upserts handle an exact replay as `replay` says.
    pub(crate) fn set_exact_replay(&self, replay: ExactReplay) {
        self.hooks()
            .replace_exact_replays
            .store(replay == ExactReplay::Replace, Ordering::Relaxed);
    }

    /// Makes planners wait for every pre-search job, or stop waiting.
    pub(crate) fn set_await_workers(&self, wait: bool) {
        self.hooks().await_workers.store(wait, Ordering::Relaxed);
    }

    /// Entities sessions sharing this seam discarded.
    pub(crate) fn discarded_entities(&self) -> u64 {
        self.armed_hooks()
            .discarded_entities
            .load(Ordering::Relaxed)
    }

    /// Lookups replaying beams served from a memo, then those it lacked.
    pub(crate) fn replayed_lookups(&self) -> [u64; 2] {
        self.armed_hooks()
            .replayed
            .each_ref()
            .map(|count| count.load(Ordering::Relaxed))
    }

    /// Starts recording the thread of every later shrink.
    pub(crate) fn record_shrink_threads(&self) {
        self.hooks()
            .shrink_threads
            .lock()
            .get_or_insert_with(Vec::new);
    }

    /// The threads shrinks ran on since recording started.
    pub(crate) fn shrink_threads(&self) -> Vec<ThreadId> {
        self.armed_hooks()
            .shrink_threads
            .lock()
            .clone()
            .expect("shrink threads are recorded")
    }

    /// Keys read through measured transactions bound to this seam.
    pub(crate) fn reads(&self) -> u64 {
        self.armed_hooks().reads.load(Ordering::Relaxed)
    }

    /// Fails one measured write after `successful_writes` succeed.
    pub(crate) fn fail_write_after(&self, successful_writes: usize) {
        assert_ne!(successful_writes, NO_FAULT);
        self.hooks()
            .writes_until_failure
            .store(successful_writes, Ordering::Release);
    }

    /// Measured reads left before one fails, or `None` once no fault is set.
    pub(crate) fn read_fault(&self) -> Option<usize> {
        let remaining = self
            .armed_hooks()
            .reads_until_failure
            .load(Ordering::Acquire);
        (remaining != NO_FAULT).then_some(remaining)
    }

    /// Fails one measured read after `successful_reads` succeed.
    pub(crate) fn fail_read_after(&self, successful_reads: usize) {
        assert_ne!(successful_reads, NO_FAULT);
        self.hooks()
            .reads_until_failure
            .store(successful_reads, Ordering::Release);
    }
}

/// A transaction recording its vector writes, whose storage calls run the
/// vector seam.
pub(crate) type MeasuredVectorTransaction<'txn> =
    crate::transaction::recording::Recording<'txn, VectorSeam>;
/// Vector write state shared by every binding of one planning transaction.
pub(crate) type VectorWriteRecorder = crate::transaction::recording::Recorder<VectorSeam>;
