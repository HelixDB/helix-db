//! The one place tests change or watch what the vector lifecycle driver does.
//!
//! A [`VectorDriverSeam`] is made once per driver and handed, at
//! construction, to everything the driver builds that a test needs to reach:
//! its planning-session cache, which gives every session it makes the
//! engine's seam ([`VectorDriverSeam::search`]), and queue publication, which
//! plans through that cache and measures its reads through that seam. A test
//! build and a shipped build run the same code: what a hook answers depends
//! only on what a test set, never on how the binary was compiled.
//!
//! Every driver's seam starts unarmed, and only test code can arm it. Until a
//! test does, each hook is one load and one branch that writes nothing and
//! gives the shipped answer, so a shipped driver never touches a shared
//! counter. A test arms the seam of a database it opened through that
//! database's driver, as it reaches any other driver state, before the run
//! it measures. An armed seam nobody changed still gives every shipped
//! answer, and nothing it records grows without bound. Its hooks sit at step
//! and attempt boundaries, off every per-row and per-candidate path.

use std::sync::atomic::{AtomicBool, AtomicU64, Ordering};
use std::sync::{Arc, OnceLock};

use crate::error::HelixDbError;
use crate::search::vector::seam::VectorSeam;

/// Hooks every clone of one [`VectorDriverSeam`] shares once a test armed it.
#[derive(Debug, Default)]
struct Hooks {
    /// Whether publication attempts alternate, starting with one that
    /// starts its pre-search workers, between starting and failing to, so a
    /// run meets attempts that plan beside workers and ones that plan alone.
    alternate_presearch_starts: AtomicBool,
    /// Attempts that reached their pre-search start while alternating.
    presearch_starts: AtomicU64,
    /// Entries publication planning evicted from its sessions.
    publication_evictions: AtomicU64,
}

/// What tests change or watch in one vector lifecycle driver; see the
/// module docs.
///
/// Cloning shares both slots: a test that arms one arms it for every holder.
#[derive(Debug, Clone)]
pub(crate) struct VectorDriverSeam {
    /// The engine seam of every session the driver's cache makes.
    search: VectorSeam,
    /// The driver's own hooks, once a test armed them.
    hooks: Arc<OnceLock<Hooks>>,
}

impl Default for VectorDriverSeam {
    /// An unarmed seam, the only kind a shipped build makes.
    fn default() -> Self {
        Self {
            search: VectorSeam::armable(),
            hooks: Arc::default(),
        }
    }
}

impl VectorDriverSeam {
    /// The engine seam of every session the driver's cache makes.
    pub(crate) fn search(&self) -> &VectorSeam {
        &self.search
    }

    /// The failure of the publication attempt about to start its pre-search
    /// workers, if one is set.
    pub(crate) fn before_presearch_start(&self) -> Result<(), HelixDbError> {
        let Some(hooks) = self.hooks.get() else {
            return Ok(());
        };
        if !hooks.alternate_presearch_starts.load(Ordering::Relaxed)
            || hooks
                .presearch_starts
                .fetch_add(1, Ordering::Relaxed)
                .is_multiple_of(2)
        {
            return Ok(());
        }
        Err(HelixDbError::InvariantViolation(
            "injected pre-search start failure".to_string(),
        ))
    }

    /// Adds the entries one publication attempt's planning evicted after
    /// checkout: per entity and at rebinds, not the checkout's own trim.
    pub(crate) fn publication_evicted(&self, evictions: u64) {
        let Some(hooks) = self.hooks.get() else {
            return;
        };
        hooks
            .publication_evictions
            .fetch_add(evictions, Ordering::Relaxed);
    }
}

/// Switches and reads for tests. A switch arms the driver's hooks; a read
/// panics on an unarmed seam, which would have counted nothing for the test
/// to read.
#[cfg(test)]
impl VectorDriverSeam {
    /// A seam whose hooks and engine seam are both armed now.
    pub(crate) fn armed() -> Self {
        let seam = Self::default();
        seam.arm();
        seam
    }

    /// Arms the driver's hooks and its engine seam, before the run a test
    /// reads; arming an armed seam changes nothing.
    pub(crate) fn arm(&self) -> &Self {
        self.hooks();
        self.search.clone().arm();
        self
    }

    /// The driver's hooks, arming them if no test has yet.
    fn hooks(&self) -> &Hooks {
        self.hooks.get_or_init(Hooks::default)
    }

    /// The driver's hooks, armed by the test before the run it reads.
    fn armed_hooks(&self) -> &Hooks {
        self.hooks
            .get()
            .expect("a test arms the seam before the run it reads")
    }

    /// Makes every other later publication attempt, starting with the
    /// second, fail to start its pre-search workers and plan alone.
    pub(crate) fn alternate_presearch_starts(&self) {
        self.hooks().presearch_starts.store(0, Ordering::Relaxed);
        self.hooks()
            .alternate_presearch_starts
            .store(true, Ordering::Relaxed);
    }

    /// Entries publication planning evicted from its sessions.
    pub(crate) fn publication_evictions(&self) -> u64 {
        self.armed_hooks()
            .publication_evictions
            .load(Ordering::Relaxed)
    }
}
