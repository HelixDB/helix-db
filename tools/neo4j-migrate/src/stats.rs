//! Progress counters shared by every worker, and a periodic progress line.

use std::sync::atomic::{AtomicBool, AtomicU64, Ordering::Relaxed};
use std::time::{Duration, Instant};

/// Monotonic counters. Cheap to update from any task.
#[derive(Debug, Default)]
pub struct Stats {
    pub nodes: AtomicU64,
    pub rels: AtomicU64,
    pub rels_missing_endpoint: AtomicU64,
    /// Relationship endpoints looked up in Helix (not found in `NodeIds`).
    pub endpoint_lookups: AtomicU64,
    pub reconciled_rows_skipped: AtomicU64,
    pub requests: AtomicU64,
    pub bytes: AtomicU64,
    pub cdc_events: AtomicU64,
    pub rehomed: AtomicU64,
    pub cdc_rejected: AtomicU64,
    /// Microseconds snapshot workers spent waiting on Neo4j rows, on endpoint
    /// lookups, and on Helix writes. Divided by wall time, each is the average
    /// number of workers blocked there.
    pub source_wait_us: AtomicU64,
    pub resolve_wait_us: AtomicU64,
    pub write_wait_us: AtomicU64,
    pub ranges_done: AtomicU64,
    pub ranges_total: AtomicU64,
    pub cdc_caught_up: AtomicBool,
}

impl Stats {
    pub fn add_nodes(&self, rows: u64, bytes: u64) {
        self.nodes.fetch_add(rows, Relaxed);
        self.requests.fetch_add(1, Relaxed);
        self.bytes.fetch_add(bytes, Relaxed);
    }

    pub fn add_rels(&self, rows: u64, bytes: u64) {
        self.rels.fetch_add(rows, Relaxed);
        self.requests.fetch_add(1, Relaxed);
        self.bytes.fetch_add(bytes, Relaxed);
    }

    pub fn add_cdc(&self, events: u64, bytes: u64) {
        self.cdc_events.fetch_add(events, Relaxed);
        self.requests.fetch_add(1, Relaxed);
        self.bytes.fetch_add(bytes, Relaxed);
    }

    pub fn add_rehomed(&self) {
        self.rehomed.fetch_add(1, Relaxed);
    }

    pub fn set_cdc_caught_up(&self, caught_up: bool) {
        self.cdc_caught_up.store(caught_up, Relaxed);
    }

    /// One JSON-ish progress line with rates since the previous call.
    pub fn report(&self, phase: &str, previous: &mut (Instant, [u64; 7])) {
        let now = [
            self.nodes.load(Relaxed),
            self.rels.load(Relaxed),
            self.cdc_events.load(Relaxed),
            self.bytes.load(Relaxed),
            self.source_wait_us.load(Relaxed),
            self.resolve_wait_us.load(Relaxed),
            self.write_wait_us.load(Relaxed),
        ];
        let secs = previous.0.elapsed().as_secs_f64().max(1e-3);
        let rate = |i: usize| ((now[i] - previous.1[i]) as f64 / secs) as u64;
        tracing::info!(
            phase,
            nodes = now[0],
            rels = now[1],
            cdc_events = now[2],
            nodes_per_s = rate(0),
            rels_per_s = rate(1),
            cdc_per_s = rate(2),
            mib_per_s = rate(3) / (1 << 20),
            source_busy = format!("{:.1}", rate(4) as f64 / 1e6),
            resolve_busy = format!("{:.1}", rate(5) as f64 / 1e6),
            write_busy = format!("{:.1}", rate(6) as f64 / 1e6),
            ranges_done = self.ranges_done.load(Relaxed),
            ranges_total = self.ranges_total.load(Relaxed),
            rels_missing_endpoint = self.rels_missing_endpoint.load(Relaxed),
            endpoint_lookups = self.endpoint_lookups.load(Relaxed),
            reconciled_rows_skipped = self.reconciled_rows_skipped.load(Relaxed),
            rehomed = self.rehomed.load(Relaxed),
            cdc_rejected = self.cdc_rejected.load(Relaxed),
            cdc_caught_up = self.cdc_caught_up.load(Relaxed),
            "progress"
        );
        *previous = (Instant::now(), now);
    }
}

/// Log progress every `every` until the returned handle is aborted.
pub fn spawn_reporter(
    stats: std::sync::Arc<Stats>,
    phase: std::sync::Arc<std::sync::Mutex<&'static str>>,
    every: Duration,
) -> tokio::task::JoinHandle<()> {
    tokio::spawn(async move {
        let mut previous = (Instant::now(), [0; 7]);
        loop {
            tokio::time::sleep(every).await;
            let current = *phase.lock().expect("phase lock is never poisoned");
            stats.report(current, &mut previous);
        }
    })
}
