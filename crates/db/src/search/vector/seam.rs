//! The one place tests change or watch what vector builds and searches do.
//!
//! Every hook a test needs inside the engine reads one [`VectorSeam`] handed
//! to the session, transaction recorder, pre-search run or index handle at
//! construction. A test build and a shipped build run the same code: what a
//! hook answers depends only on whether the seam it reads is armed, never on
//! how the binary was compiled.
//!
//! Production paths that nothing observes pass [`VectorSeam::default`], which
//! holds no hooks: each hook is one branch on an absent pointer and gives the
//! shipped answer. The lifecycle driver arms one seam per database
//! ([`VectorSeam::armed`]) for the sessions it builds, so its tests can reach
//! them; an armed seam nobody changes still gives every shipped answer, and
//! it records nothing that grows unless a test asks for it.
//!
//! Hooks sit at entity, step and storage-call boundaries. None runs per
//! scored candidate: a distance memo counts its own lookups and hands the
//! totals over once per entity ([`VectorSeam::replayed`]).

use std::sync::atomic::{AtomicBool, AtomicU64, AtomicUsize, Ordering};
use std::sync::{Arc, OnceLock};
use std::thread::ThreadId;

use parking_lot::Mutex;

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
/// Absent from every unarmed seam, so no production path that passes
/// [`VectorSeam::default`] allocates or reads one.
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
/// Cloning shares the hooks: every holder of a clone of an armed seam sees
/// the same switches and adds to the same counts.
#[derive(Debug, Clone, Default)]
pub(crate) struct VectorSeam(Option<Arc<Hooks>>);

impl VectorSeam {
    /// A seam a test can change and read, giving every shipped answer until
    /// it does.
    pub(crate) fn armed() -> Self {
        Self(Some(Arc::default()))
    }

    /// What an upsert does with a node that already holds its exact state.
    #[inline]
    pub(crate) fn exact_replay(&self) -> ExactReplay {
        match &self.0 {
            Some(hooks) if hooks.replace_exact_replays.load(Ordering::Relaxed) => {
                ExactReplay::Replace
            }
            _ => ExactReplay::Keep,
        }
    }

    /// Whether a planner may score a pre-search job no worker has started.
    #[inline]
    pub(crate) fn planner_may_overtake(&self) -> bool {
        self.0
            .as_ref()
            .is_none_or(|hooks| !hooks.await_workers.load(Ordering::Relaxed))
    }

    /// Counts one entity a session discarded after planning it.
    #[inline]
    pub(crate) fn discarded(&self) {
        let Some(hooks) = &self.0 else {
            return;
        };
        hooks.discarded_entities.fetch_add(1, Ordering::Relaxed);
    }

    /// Adds one entity's replayed lookups: those its memo served, then those
    /// it lacked.
    #[inline]
    pub(crate) fn replayed(&self, [served, missed]: [u64; 2]) {
        let Some(hooks) = &self.0 else {
            return;
        };
        hooks.replayed[0].fetch_add(served, Ordering::Relaxed);
        hooks.replayed[1].fetch_add(missed, Ordering::Relaxed);
    }

    /// Records the current thread as one a session shrinks on, if a test
    /// asked for those threads.
    #[inline]
    pub(crate) fn shrinking(&self) {
        let Some(hooks) = &self.0 else {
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
        let (layers, next) = self.0.as_ref()?.layers.get()?;
        Some(layers[next.fetch_add(1, Ordering::Relaxed) % layers.len()])
    }

    /// The seed a test fixed for every search, or `None` when each search
    /// derives its own from the query.
    #[inline]
    pub(crate) fn search_seed(&self) -> Option<u64> {
        self.0.as_ref()?.search_seed.get().copied()
    }

    /// The failure of the measured write about to be staged, if one is set.
    #[inline]
    pub(crate) fn before_write(&self) -> Result<(), slatedb::Error> {
        match &self.0 {
            Some(hooks) if Hooks::take_fault(&hooks.writes_until_failure) => Err(
                slatedb::Error::unavailable("injected measured vector write failure".to_string()),
            ),
            _ => Ok(()),
        }
    }

    /// The failure of the measured read of `keys` keys about to run, if one
    /// is set; otherwise counts the keys.
    #[inline]
    pub(crate) fn before_read(&self, keys: usize) -> Result<(), slatedb::Error> {
        let Some(hooks) = &self.0 else {
            return Ok(());
        };
        if Hooks::take_fault(&hooks.reads_until_failure) {
            return Err(slatedb::Error::unavailable(
                "injected measured vector read failure".to_string(),
            ));
        }
        hooks
            .reads
            .fetch_add(u64::try_from(keys).unwrap_or(u64::MAX), Ordering::Relaxed);
        Ok(())
    }
}

/// Switches and reads for tests. Each one panics on an unarmed seam, which
/// no test can have meant to change.
#[cfg(test)]
impl VectorSeam {
    fn hooks(&self) -> &Hooks {
        self.0
            .as_deref()
            .expect("tests change or read only an armed seam")
    }

    /// This seam, armed if it was not.
    pub(crate) fn arm(self) -> Self {
        match self.0 {
            Some(_) => self,
            None => Self::armed(),
        }
    }

    /// Makes inserts cycle through `layers` instead of drawing them.
    pub(crate) fn script_layers(&self, layers: Box<[u16]>) {
        assert!(!layers.is_empty(), "a layer script holds a layer");
        self.hooks()
            .layers
            .set((layers, AtomicUsize::new(0)))
            .expect("layers are scripted once");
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
        self.hooks().discarded_entities.load(Ordering::Relaxed)
    }

    /// Lookups replaying beams served from a memo, then those it lacked.
    pub(crate) fn replayed_lookups(&self) -> [u64; 2] {
        self.hooks()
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
        self.hooks()
            .shrink_threads
            .lock()
            .clone()
            .expect("shrink threads are recorded")
    }

    /// Keys read through measured transactions bound to this seam.
    pub(crate) fn reads(&self) -> u64 {
        self.hooks().reads.load(Ordering::Relaxed)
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
        let remaining = self.hooks().reads_until_failure.load(Ordering::Acquire);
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
