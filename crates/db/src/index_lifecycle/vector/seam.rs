//! The one place tests change or watch what the vector lifecycle driver does.
//!
//! A [`VectorDriverSeam`] is made once per driver and handed, at
//! construction, to everything the driver builds that a test needs to reach:
//! its planning-session cache, which gives every session it makes the
//! engine's seam ([`VectorDriverSeam::search`]), and queue publication, which
//! plans through that cache and measures its reads through that seam, and
//! the bulk builds: their passes, parking, host memory figures and the
//! status reads of their operations. A test build and a shipped build run
//! the same code: what a hook answers depends only on what a test set, never
//! on how the binary was compiled.
//!
//! Every driver's seam starts unarmed, and only test code can arm it. Until a
//! test does, each hook is one load and one branch that writes nothing and
//! gives the shipped answer, so a shipped driver never touches a shared
//! counter. A test arms the seam of a database it opened through that
//! database's driver, as it reaches any other driver state, before the run
//! it measures. An armed seam nobody changed still gives every shipped
//! answer, and nothing it records grows without bound. Its hooks sit at step
//! and attempt boundaries, off every per-row and per-candidate path.

use std::sync::atomic::{AtomicBool, AtomicU64, AtomicUsize, Ordering};
use std::sync::{Arc, OnceLock};

use parking_lot::Mutex;

use crate::error::HelixDbError;
use crate::search::vector::seam::VectorSeam;

/// Failures and pauses a test puts into the passes of a driver's bulk
/// builds. Each count is how many of the next calls fail.
#[derive(Debug, Default)]
pub(crate) struct BulkFaults {
    /// Pass-1 runs that fail, before they read, with an error the outbox
    /// retries.
    pub(crate) read: AtomicUsize,
    /// Pass-1 runs that fail, before they read, with an error that would
    /// block the operation, before any of `read`.
    pub(crate) read_blocked: AtomicUsize,
    /// Permits pass-1 runs take before they read, one each: a test that
    /// sets it lets runs through one at a time.
    pub(crate) read_gate: Mutex<Option<Arc<tokio::sync::Semaphore>>>,
    /// Uploads of an attempt's count that fail with an error that would
    /// block the operation.
    pub(crate) flush: AtomicUsize,
    /// Uploads of an attempt's count that fail with an error the outbox
    /// retries, before any of `flush`.
    pub(crate) flush_retried: AtomicUsize,
    /// Steps that delete a partly written graph and fail with an error the
    /// outbox retries.
    pub(crate) discard: AtomicUsize,
    /// Reads of a row that blocks a build that fail with an error the
    /// outbox retries.
    pub(crate) row_read: AtomicUsize,
    /// Pass-3 steps that panic before they read.
    pub(crate) write_panics: AtomicUsize,
    /// Runs read, by the probe and by pass 1.
    pub(crate) runs: AtomicUsize,
}

impl BulkFaults {
    /// Takes one of `faults`, if any is left.
    fn take(faults: &AtomicUsize) -> bool {
        faults
            .fetch_update(Ordering::Relaxed, Ordering::Relaxed, |faults| {
                faults.checked_sub(1)
            })
            .is_ok()
    }
}

/// What a test runs at the moment every parked bulk build is woken.
type OnWake = Box<dyn Fn() + Send + Sync>;

/// Hooks every clone of one [`VectorDriverSeam`] shares once a test armed it.
struct Hooks {
    /// Whether publication attempts alternate, starting with one that
    /// starts its pre-search workers, between starting and failing to, so a
    /// run meets attempts that plan beside workers and ones that plan alone.
    alternate_presearch_starts: AtomicBool,
    /// Attempts that reached their pre-search start while alternating.
    presearch_starts: AtomicU64,
    /// Entries publication planning evicted from its sessions.
    publication_evictions: AtomicU64,
    /// Failures and pauses of the bulk passes.
    bulk: BulkFaults,
    /// Bulk steps that found their build waiting. A test cannot tell one
    /// from a step that ran by looking for the parked operation afterwards:
    /// what the build waited for may have woken it by then.
    parked_steps: AtomicU64,
    /// Whether pass 2 holds its construction thread, before it links
    /// anything, until the build is cancelled.
    hold_linking: AtomicBool,
    /// What runs each time parked bulk builds are woken, once a test sets it.
    on_wake: Mutex<Option<OnWake>>,
    /// The memory ceiling and resident anonymous bytes bulk builds read
    /// instead of the process's, once a test fixes them.
    host_memory: OnceLock<(Option<u64>, Arc<AtomicU64>)>,
    /// Whether status reads stop between their first look at the bulk-stage
    /// sightings and their read of the operation's records.
    gate_status_reads: AtomicBool,
    /// One permit for each status read that has reached the gate.
    status_reads_arrived: tokio::sync::Semaphore,
    /// One permit lets one gated status read through.
    status_reads_open: tokio::sync::Semaphore,
}

impl std::fmt::Debug for Hooks {
    fn fmt(&self, formatter: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        formatter
            .debug_struct("Hooks")
            .field("bulk", &self.bulk)
            .field("parked_steps", &self.parked_steps)
            .finish_non_exhaustive()
    }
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

impl Default for Hooks {
    fn default() -> Self {
        Self {
            alternate_presearch_starts: AtomicBool::new(false),
            presearch_starts: AtomicU64::new(0),
            publication_evictions: AtomicU64::new(0),
            bulk: BulkFaults::default(),
            parked_steps: AtomicU64::new(0),
            hold_linking: AtomicBool::new(false),
            on_wake: Mutex::new(None),
            host_memory: OnceLock::new(),
            gate_status_reads: AtomicBool::new(false),
            status_reads_arrived: tokio::sync::Semaphore::const_new(0),
            status_reads_open: tokio::sync::Semaphore::const_new(0),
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

    /// Waits for the pass-1 run's permit, if a test gates runs, then gives
    /// the run's failure, if one is set.
    pub(crate) async fn before_bulk_read(&self) -> Result<(), HelixDbError> {
        let Some(hooks) = self.hooks.get() else {
            return Ok(());
        };
        let faults = &hooks.bulk;
        faults.runs.fetch_add(1, Ordering::Relaxed);
        let gate = faults.read_gate.lock().clone();
        match gate {
            None => {}
            Some(gate) => gate
                .acquire()
                .await
                .expect("the read gate stays open")
                .forget(),
        }
        BulkFaults::take(&faults.read_blocked)
            .then(|| HelixDbError::InvariantViolation("injected pass-1 read fault".to_string()))
            .or_else(|| {
                BulkFaults::take(&faults.read).then(|| {
                    HelixDbError::TransactionConflict("injected pass-1 read fault".to_string())
                })
            })
            .map_or(Ok(()), Err)
    }

    /// The failure of the next step that deletes a partly written graph, if
    /// one is set.
    pub(crate) fn bulk_discard_fault(&self) -> Option<HelixDbError> {
        BulkFaults::take(&self.hooks.get()?.bulk.discard)
            .then(|| HelixDbError::TransactionConflict("injected discard fault".to_string()))
    }

    /// The failure of the next read of a blocking row, if one is set.
    pub(crate) fn bulk_row_read_fault(&self) -> Option<HelixDbError> {
        BulkFaults::take(&self.hooks.get()?.bulk.row_read)
            .then(|| HelixDbError::TransactionConflict("injected row read fault".to_string()))
    }

    /// Panics if a test set a pass-3 panic: the step's unwind guard turns it
    /// into the torn-step failure a real panic there would be.
    pub(crate) fn before_bulk_write(&self) {
        let Some(hooks) = self.hooks.get() else {
            return;
        };
        assert!(
            !BulkFaults::take(&hooks.bulk.write_panics),
            "injected pass-3 panic"
        );
    }

    /// The failure of the next upload of an attempt's count, if one is set.
    pub(crate) fn bulk_flush_fault(&self) -> Option<HelixDbError> {
        let faults = &self.hooks.get()?.bulk;
        BulkFaults::take(&faults.flush_retried)
            .then(|| HelixDbError::TransactionConflict("injected flush fault".to_string()))
            .or_else(|| {
                BulkFaults::take(&faults.flush)
                    .then(|| HelixDbError::InvariantViolation("injected flush fault".to_string()))
            })
    }

    /// Counts one bulk step that found its build waiting.
    pub(crate) fn bulk_step_parked(&self) {
        let Some(hooks) = self.hooks.get() else {
            return;
        };
        hooks.parked_steps.fetch_add(1, Ordering::Relaxed);
    }

    /// Whether pass 2 holds its construction thread until its build is
    /// cancelled.
    pub(crate) fn holds_bulk_linking(&self) -> bool {
        self.hooks
            .get()
            .is_some_and(|hooks| hooks.hold_linking.load(Ordering::Relaxed))
    }

    /// Runs what a test set to run when parked bulk builds are woken.
    pub(crate) fn bulk_builds_woken(&self) {
        let Some(hooks) = self.hooks.get() else {
            return;
        };
        let Some(on_wake) = &*hooks.on_wake.lock() else {
            return;
        };
        on_wake();
    }

    /// The memory ceiling and resident anonymous bytes a test fixed for bulk
    /// builds to read instead of the process's, or `None`.
    pub(crate) fn fixed_host_memory(&self) -> Option<(Option<u64>, u64)> {
        self.hooks
            .get()?
            .host_memory
            .get()
            .map(|(ceiling, resident)| (*ceiling, resident.load(Ordering::Relaxed)))
    }

    /// Stops a status read at the gate a test set, until the test lets it
    /// through: steps the worker takes meanwhile happen between the two
    /// looks at the sightings.
    pub(crate) async fn before_status_records(&self) {
        let Some(hooks) = self
            .hooks
            .get()
            .filter(|hooks| hooks.gate_status_reads.load(Ordering::Acquire))
        else {
            return;
        };
        hooks.status_reads_arrived.add_permits(1);
        hooks
            .status_reads_open
            .acquire()
            .await
            .expect("the status gate stays open")
            .forget();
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

    /// Failures and pauses of the bulk passes, for a test to set and read.
    pub(crate) fn bulk_faults(&self) -> &BulkFaults {
        &self.hooks().bulk
    }

    /// Bulk steps that found their build waiting.
    pub(crate) fn parked_bulk_steps(&self) -> u64 {
        self.armed_hooks().parked_steps.load(Ordering::Relaxed)
    }

    /// Holds the construction thread of every later pass 2 until its build
    /// is cancelled.
    pub(crate) fn hold_bulk_linking(&self) {
        self.hooks().hold_linking.store(true, Ordering::Relaxed);
    }

    /// Runs `on_wake` each time parked bulk builds are woken.
    pub(crate) fn on_bulk_wake(&self, on_wake: impl Fn() + Send + Sync + 'static) {
        *self.hooks().on_wake.lock() = Some(Box::new(on_wake));
    }

    /// Makes bulk builds read `ceiling` and the bytes `resident` holds as
    /// the host's memory figures, and look at them on every step.
    pub(crate) fn fix_host_memory(&self, ceiling: Option<u64>, resident: Arc<AtomicU64>) {
        self.hooks()
            .host_memory
            .set((ceiling, resident))
            .expect("a seam's host memory is fixed once");
    }

    /// Stops later status reads at the gate, or lets them pass it.
    pub(crate) fn gate_status_reads(&self, gated: bool) {
        self.hooks()
            .gate_status_reads
            .store(gated, Ordering::Release);
    }

    /// Waits until one more status read has reached the gate.
    pub(crate) async fn status_read_arrived(&self) {
        self.armed_hooks()
            .status_reads_arrived
            .acquire()
            .await
            .expect("the status gate stays open")
            .forget();
    }

    /// Lets one gated status read through.
    pub(crate) fn open_status_read(&self) {
        self.armed_hooks().status_reads_open.add_permits(1);
    }
}
