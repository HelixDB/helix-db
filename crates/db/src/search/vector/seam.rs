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

use std::sync::atomic::{AtomicBool, AtomicU64, Ordering};
use std::sync::Arc;
use std::thread::ThreadId;

use parking_lot::Mutex;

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
#[derive(Debug, Default)]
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
}
