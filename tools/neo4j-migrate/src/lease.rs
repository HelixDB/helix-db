//! One migrator per checkpoint: a lease stored on the checkpoint node.
//!
//! Contract:
//! - A run takes the lease only once the previous owner's heartbeat is older
//!   than [`TAKEOVER_AFTER`]. A live owner renews every [`RENEW_EVERY`], so
//!   two live migrators never both own it.
//! - Before every write the owner checks that its last successful renewal is
//!   younger than [`VALID_FOR`]; otherwise it renews first (or stops, if
//!   another run took over). A paused or partitioned migrator therefore stops
//!   writing before anyone can take over.
//! - `TAKEOVER_AFTER` exceeds `VALID_FOR` plus the request timeout, so even a
//!   request sent just before the lease lapsed has finished (or timed out)
//!   before a new owner writes.
//!
//! Clocks: heartbeats are wall-clock milliseconds written by the owner and
//! read by a would-be successor, so hosts may disagree by a few seconds; the
//! margins above are minutes.

use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::Mutex;
use std::time::{Duration, Instant, SystemTime, UNIX_EPOCH};

use anyhow::bail;

use crate::requests;
use crate::sink::Sink;

pub const RENEW_EVERY: Duration = Duration::from_secs(10);
pub const VALID_FOR: Duration = Duration::from_secs(60);
pub const TAKEOVER_AFTER: Duration = Duration::from_secs(180);
/// Longest any Helix request may run; the sink's timeout.
pub const REQUEST_TIMEOUT: Duration = Duration::from_secs(90);

fn now_ms() -> i64 {
    SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .map_or(0, |d| d.as_millis() as i64)
}

/// The lease this process holds.
#[derive(Debug)]
pub struct Lease {
    sink: Sink,
    state_key: String,
    owner: String,
    renewed: Mutex<Instant>,
    lost: AtomicBool,
}

impl Lease {
    /// Wait until no other live migrator owns `state_key`, then take it.
    pub async fn acquire(sink: Sink, state_key: &str) -> anyhow::Result<Self> {
        let owner = format!(
            "{}-{}-{:x}",
            std::env::var("HOSTNAME").unwrap_or_default(),
            std::process::id(),
            now_ms()
        );
        loop {
            let response = sink
                .send_unfenced(&requests::read_lease(state_key), false)
                .await?;
            let row = &response["lease"][0];
            let holder = row["owner"].as_str();
            let age = row["heartbeat_ms"]
                .as_i64()
                .map(|ms| Duration::from_millis(now_ms().saturating_sub(ms).max(0) as u64));
            let (Some(holder), Some(age)) = (holder, age) else {
                break;
            };
            if age >= TAKEOVER_AFTER {
                tracing::warn!(
                    previous = holder,
                    ?age,
                    "taking over a stale migration lease"
                );
                break;
            }
            tracing::info!(
                previous = holder,
                wait = ?(TAKEOVER_AFTER - age),
                "waiting for the previous migrator's lease to expire"
            );
            tokio::time::sleep(RENEW_EVERY).await;
        }
        sink.send_unfenced(&requests::take_lease(state_key, &owner, now_ms()), true)
            .await?;
        tracing::info!(%owner, "lease acquired");
        Ok(Self {
            sink,
            state_key: state_key.to_string(),
            owner,
            renewed: Mutex::new(Instant::now()),
            lost: AtomicBool::new(false),
        })
    }

    pub fn owner(&self) -> &str {
        &self.owner
    }

    /// Extend the lease; fails for good once another run owns it.
    pub async fn renew(&self) -> anyhow::Result<()> {
        if self.lost.load(Ordering::Acquire) {
            bail!("migration lease lost: another migrator took over");
        }
        let response = self
            .sink
            .send_unfenced(
                &requests::renew_lease(&self.state_key, &self.owner, now_ms()),
                true,
            )
            .await?;
        let renewed = response["renewed"]
            .as_u64()
            .or_else(|| response["renewed"].as_array()?.first()?.as_u64())
            .unwrap_or(0);
        if renewed == 0 {
            self.lost.store(true, Ordering::Release);
            bail!("migration lease lost: another migrator took over");
        }
        *self.renewed.lock().expect("lease lock is never poisoned") = Instant::now();
        Ok(())
    }

    /// Gate for every write: the lease must be fresh.
    pub async fn ensure(&self) -> anyhow::Result<()> {
        if self.lost.load(Ordering::Acquire) {
            bail!("migration lease lost: another migrator took over");
        }
        let age = self
            .renewed
            .lock()
            .expect("lease lock is never poisoned")
            .elapsed();
        match age < VALID_FOR {
            true => Ok(()),
            false => self.renew().await,
        }
    }

    /// Renew in the background until the lease is lost.
    pub fn spawn_renewer(self: std::sync::Arc<Self>) -> tokio::task::JoinHandle<()> {
        tokio::spawn(async move {
            loop {
                tokio::time::sleep(RENEW_EVERY).await;
                match self.renew().await {
                    Ok(()) => {}
                    Err(err) if self.lost.load(Ordering::Acquire) => {
                        tracing::error!(%err, "stopping writes");
                        return;
                    }
                    Err(err) => tracing::warn!(%err, "lease renewal failed; retrying"),
                }
            }
        })
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn takeover_waits_out_a_lapsed_lease_and_a_timed_out_request() {
        // A request may run up to the sink's timeout after the lease lapsed.
        assert!(TAKEOVER_AFTER > VALID_FOR + REQUEST_TIMEOUT);
        assert!(VALID_FOR > RENEW_EVERY * 3);
    }
}
