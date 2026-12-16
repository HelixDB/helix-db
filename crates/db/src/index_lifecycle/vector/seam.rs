//! The one place tests change or watch what the vector lifecycle driver does.
//!
//! A [`VectorDriverSeam`] is made once per driver and handed, at
//! construction, to everything the driver builds that a test needs to reach:
//! its planning-session cache, which gives every session it makes the
//! engine's seam ([`VectorDriverSeam::search`]), and queue publication, which
//! plans through that cache and measures its reads through that seam. A test build and a shipped build run the same
//! code, and a seam no test changed gives every shipped answer: what a hook
//! answers depends only on what a test set, never on how the binary was
//! compiled. Nothing a seam records grows without bound.
//!
//! The seam is made with its driver, so a test reaches the one a database
//! opened with through that database's driver, as it reaches any other
//! driver state. Its hooks sit at step and attempt boundaries, off every
//! per-row and per-candidate path.

use std::sync::atomic::{AtomicBool, AtomicU64, Ordering};
use std::sync::Arc;

use crate::error::HelixDbError;
use crate::search::vector::seam::VectorSeam;

/// Hooks every clone of one [`VectorDriverSeam`] shares.
#[derive(Debug)]
struct Hooks {
    /// The engine seam of every session the driver's cache makes.
    search: VectorSeam,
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
#[derive(Debug, Clone)]
pub(crate) struct VectorDriverSeam(Arc<Hooks>);

impl Default for VectorDriverSeam {
    fn default() -> Self {
        Self(Arc::new(Hooks {
            search: VectorSeam::armed(),
            alternate_presearch_starts: AtomicBool::new(false),
            presearch_starts: AtomicU64::new(0),
            publication_evictions: AtomicU64::new(0),
        }))
    }
}

impl VectorDriverSeam {
    /// The engine seam of every session the driver's cache makes.
    pub(crate) fn search(&self) -> &VectorSeam {
        &self.0.search
    }

    /// The failure of the publication attempt about to start its pre-search
    /// workers, if one is set.
    pub(crate) fn before_presearch_start(&self) -> Result<(), HelixDbError> {
        if !self.0.alternate_presearch_starts.load(Ordering::Relaxed)
            || self
                .0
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
        self.0
            .publication_evictions
            .fetch_add(evictions, Ordering::Relaxed);
    }
}

/// Switches and reads for tests.
#[cfg(test)]
impl VectorDriverSeam {
    /// Makes every other later publication attempt, starting with the
    /// second, fail to start its pre-search workers and plan alone.
    pub(crate) fn alternate_presearch_starts(&self) {
        self.0.presearch_starts.store(0, Ordering::Relaxed);
        self.0
            .alternate_presearch_starts
            .store(true, Ordering::Relaxed);
    }

    /// Entries publication planning evicted from its sessions.
    pub(crate) fn publication_evictions(&self) -> u64 {
        self.0.publication_evictions.load(Ordering::Relaxed)
    }
}
