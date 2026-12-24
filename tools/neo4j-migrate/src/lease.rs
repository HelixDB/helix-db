//! One migrator per checkpoint: a lease stored next to the checkpoint.
//!
//! Two nodes per state key hold it:
//! - the lease node (`owner`), which only a take or a release writes. Every
//!   data write reads it inside its own transaction and fails unless this
//!   migrator is the owner ([`requests::fence_entries`]), so a migrator that
//!   lost the lease can never commit, however long it was paused;
//! - the heartbeat node (`owner`, `heartbeat_ms`), which the owner renews.
//!   Renewals never touch the lease node, so they never conflict with writes.
//!
//! Contract:
//! - A run takes the lease only once the previous owner's heartbeat is older
//!   than [`TAKEOVER_AFTER`], or was released. The take is a compare-and-set
//!   on the heartbeat it read, so of two runs that start together exactly
//!   one wins; the other waits like any successor.
//! - A live owner renews every [`RENEW_EVERY`], one attempt each with a fresh
//!   timestamp. Before every write attempt the sink checks that the last
//!   renewal was sent less than [`VALID_FOR`] ago, else renews first, and
//!   stops for good once a renewal finds another owner.
//! - `TAKEOVER_AFTER` exceeds `VALID_FOR` plus the request timeout, so a
//!   successor normally starts only after the old owner stopped sending. The
//!   in-transaction fence makes that timing a liveness matter, not a safety one.
//!
//! Clocks: heartbeats are wall-clock milliseconds written by the owner and
//! read by a would-be successor, so hosts may disagree by a few seconds; the
//! margins above are minutes.

use std::sync::atomic::{AtomicBool, AtomicU64, Ordering};
use std::sync::{Arc, Mutex};
use std::time::{Duration, Instant, SystemTime, UNIX_EPOCH};

use anyhow::Context;
use serde_json::Value;

use crate::requests::{self, Fence, Seen};
use crate::sink::Sink;

pub const RENEW_EVERY: Duration = Duration::from_secs(10);
/// Longest one renewal attempt may take.
pub const RENEW_TIMEOUT: Duration = Duration::from_secs(8);
pub const VALID_FOR: Duration = Duration::from_secs(60);
pub const TAKEOVER_AFTER: Duration = Duration::from_secs(180);
/// Longest any Helix request may run; the sink's timeout.
pub const REQUEST_TIMEOUT: Duration = Duration::from_secs(90);

fn now_ms() -> i64 {
    SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .map_or(0, |d| d.as_millis() as i64)
}

/// A count variable of a response (`1` or `[1]`), 0 when missing.
fn count(response: &Value, name: &str) -> u64 {
    response[name]
        .as_u64()
        .or_else(|| response[name].as_array()?.first()?.as_u64())
        .unwrap_or(0)
}

/// Why the lease could not be confirmed.
#[derive(Debug, thiserror::Error)]
pub enum LeaseError {
    /// Another migrator owns the lease; this run must stop writing for good.
    #[error("migration lease lost: another migrator took over")]
    Lost,
    /// The renewal did not get through (Helix unreachable, a conflict, a
    /// timeout); writes wait and try again.
    #[error("lease renewal failed: {0}")]
    Unconfirmed(String),
}

/// The lease this process holds.
#[derive(Debug)]
pub struct Lease {
    state_key: String,
    owner: String,
    /// When the newest successful renewal was sent (not answered).
    renewed: Mutex<Instant>,
    lost: AtomicBool,
}

impl Lease {
    /// A process-unique owner id.
    fn new_owner() -> String {
        static NEXT: AtomicU64 = AtomicU64::new(0);
        format!(
            "{}-{}-{:x}-{}",
            std::env::var("HOSTNAME").unwrap_or_default(),
            std::process::id(),
            now_ms(),
            NEXT.fetch_add(1, Ordering::Relaxed)
        )
    }

    /// Stop promptly while a different owner is live. Once we issue a
    /// conditional take, finish confirming it so our caller can release it.
    pub async fn acquire(
        sink: &Sink,
        state_key: &str,
        mut stop: tokio::sync::watch::Receiver<bool>,
    ) -> anyhow::Result<Option<Self>> {
        let owner = Self::new_owner();
        let mut delay = Duration::ZERO;
        loop {
            let response = tokio::select! {
                biased;
                Ok(_) = stop.wait_for(|stop| *stop) => return Ok(None),
                result = async {
                    if !delay.is_zero() {
                        tokio::time::sleep(delay).await;
                    }
                    sink.send_unfenced(&requests::read_lease(state_key), false).await
                } => result?,
            };
            delay = Duration::ZERO;
            let row = response["heartbeat"]
                .as_array()
                .and_then(|rows| rows.first());
            let seen = match row {
                None => Seen::Nothing,
                Some(row) => Seen::Heartbeat {
                    owner: row["owner"].as_str().map(str::to_string),
                    heartbeat_ms: row["heartbeat_ms"].as_i64(),
                },
            };
            let live = match &seen {
                Seen::Heartbeat {
                    owner: Some(holder),
                    heartbeat_ms: Some(ms),
                } if *holder != owner => Some((
                    holder.clone(),
                    Duration::from_millis(now_ms().saturating_sub(*ms).max(0) as u64),
                )),
                Seen::Nothing | Seen::Heartbeat { .. } => None,
            };
            match live {
                Some((holder, age)) if age < TAKEOVER_AFTER => {
                    tracing::info!(
                        previous = %holder,
                        wait = ?(TAKEOVER_AFTER - age),
                        "waiting for the previous migrator's lease to expire"
                    );
                    delay = RENEW_EVERY.min(TAKEOVER_AFTER - age);
                    continue;
                }
                Some((holder, age)) => {
                    tracing::warn!(previous = %holder, ?age, "taking over a stale migration lease");
                }
                None => {}
            }
            let sent = Instant::now();
            let taken = sink
                .send_unfenced(
                    &requests::take_lease(state_key, &owner, now_ms(), &seen),
                    true,
                )
                .await;
            let response = match taken {
                Ok(response) => response,
                // Two first takes created the same lease node: the other won.
                Err(err) if err.code() == Some("unique_constraint_violation") => {
                    tracing::info!("another migrator took the lease first");
                    delay = Duration::from_secs(1);
                    continue;
                }
                Err(err) => return Err(err.into()),
            };
            if count(&response, "held") == 0 {
                tracing::info!("another migrator took the lease first");
                continue;
            }
            let lease = Self {
                state_key: state_key.to_string(),
                owner: owner.clone(),
                renewed: Mutex::new(sent),
                lost: AtomicBool::new(false),
            };
            // Read back through a conditional renewal before the first write.
            let started = Instant::now();
            loop {
                match lease.renew(sink).await {
                    Ok(()) => {
                        tracing::info!(owner = %lease.owner, "lease acquired");
                        return Ok(Some(lease));
                    }
                    Err(LeaseError::Lost) => break,
                    Err(err) if started.elapsed() < sink.config().retry_budget => {
                        tracing::warn!(%err, "confirming the new lease; retrying");
                        tokio::time::sleep(Duration::from_secs(1)).await;
                    }
                    Err(err) => return Err(err).context("confirming the new lease"),
                }
            }
            tracing::info!("another migrator took the lease first");
        }
    }

    pub fn owner(&self) -> &str {
        &self.owner
    }

    /// What every data write of this run carries.
    pub fn fence(&self) -> Fence {
        Fence {
            state_key: self.state_key.clone(),
            owner: self.owner.clone(),
        }
    }

    fn mark_lost(&self) -> LeaseError {
        self.lost.store(true, Ordering::Release);
        LeaseError::Lost
    }

    /// Extend the lease with one attempt carrying a fresh timestamp; fails
    /// for good once another run owns it.
    pub async fn renew(&self, sink: &Sink) -> Result<(), LeaseError> {
        if self.lost.load(Ordering::Acquire) {
            return Err(LeaseError::Lost);
        }
        let sent = Instant::now();
        let response = sink
            .send_once(
                &requests::renew_lease(&self.state_key, &self.owner, now_ms()),
                RENEW_TIMEOUT,
            )
            .await
            .map_err(|err| LeaseError::Unconfirmed(err.to_string()))?;
        if count(&response, "renewed") == 0 {
            return Err(self.mark_lost());
        }
        let mut renewed = self.renewed.lock().expect("lease lock is never poisoned");
        *renewed = (*renewed).max(sent);
        Ok(())
    }

    /// Gate for every write attempt: the newest renewal was sent less than
    /// [`VALID_FOR`] ago, else renew now.
    pub async fn ensure(&self, sink: &Sink) -> Result<(), LeaseError> {
        if self.lost.load(Ordering::Acquire) {
            return Err(LeaseError::Lost);
        }
        let age = self
            .renewed
            .lock()
            .expect("lease lock is never poisoned")
            .elapsed();
        match age < VALID_FOR {
            true => Ok(()),
            false => self.renew(sink).await,
        }
    }

    /// Whether this run still owns the gate node (one attempt); marks the
    /// lease lost if not. Explains a write Helix refused or left unresolved.
    pub async fn confirm(&self, sink: &Sink) -> Result<(), LeaseError> {
        let response = sink
            .send_once(&requests::read_lease(&self.state_key), RENEW_TIMEOUT)
            .await
            .map_err(|err| LeaseError::Unconfirmed(err.to_string()))?;
        match response["lease"][0]["owner"].as_str() == Some(self.owner.as_str()) {
            true => Ok(()),
            false => Err(self.mark_lost()),
        }
    }

    /// Give the lease up after a clean stop, so a restart takes it at once.
    pub async fn release(&self, sink: &Sink) -> anyhow::Result<()> {
        self.lost.store(true, Ordering::Release);
        sink.send_unfenced(&requests::release_lease(&self.state_key, &self.owner), true)
            .await
            .context("releasing the migration lease")?;
        tracing::info!("lease released");
        Ok(())
    }

    /// Renew in the background until the lease is lost.
    pub fn spawn_renewer(self: Arc<Self>, sink: Sink) -> tokio::task::JoinHandle<()> {
        tokio::spawn(async move {
            loop {
                tokio::time::sleep(RENEW_EVERY).await;
                match self.renew(&sink).await {
                    Ok(()) => {}
                    Err(LeaseError::Lost) => {
                        tracing::error!(
                            "migration lease lost: another migrator took over; stopping writes"
                        );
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
        assert!(RENEW_TIMEOUT < RENEW_EVERY);
    }

    #[test]
    fn counts_read_scalars_and_one_element_lists() {
        let response = serde_json::json!({"a": 1, "b": [1], "c": [], "d": null});
        assert_eq!(count(&response, "a"), 1);
        assert_eq!(count(&response, "b"), 1);
        assert_eq!(count(&response, "c"), 0);
        assert_eq!(count(&response, "d"), 0);
        assert_eq!(count(&response, "missing"), 0);
    }

    #[test]
    fn owners_are_unique_within_a_process() {
        assert_ne!(Lease::new_owner(), Lease::new_owner());
    }
}
