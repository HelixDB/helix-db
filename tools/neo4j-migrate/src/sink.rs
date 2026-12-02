//! HTTP client for Helix `/v2/query` with the retry rules a migration needs.
//!
//! Contract: [`Sink::send`] either returns the response body of a committed
//! request, or one [`SendError`] that tells the caller what is known about
//! the commit:
//! - [`SendError::OutcomeUnknown`]: the request may or may not have committed;
//!   reconcile by reading before resending.
//! - [`SendError::TooLarge`]: nothing committed; split the batch.
//! - [`SendError::Rejected`]: nothing committed; the request is wrong as sent.
//! - [`SendError::LeaseLost`]: nothing committed; another migrator owns the
//!   checkpoint and this run must stop.
//!
//! Errors Helix marks retryable (`transaction_conflict`, `index_backpressure`,
//! rate limits, a starting or failing-over writer) never commit, so `send`
//! retries them itself with capped exponential backoff.
//!
//! Fencing: once a lease is set, every attempt of a write (the first one and
//! every resend) first checks the lease ([`crate::lease::Lease::ensure`]), so
//! no attempt goes out more than `VALID_FOR` after the newest renewal was
//! sent. Data writes also carry the fence inside their transaction
//! ([`crate::requests::fence_entries`]); a write Helix refuses or leaves
//! unresolved is checked against the lease and reported as `LeaseLost` when
//! another run owns it.

use std::io::Write as _;
use std::time::Duration;

use helix_ast::prelude::QueryRequest;
use reqwest::StatusCode;
use serde_json::Value;

/// Connection settings for the target Helix deployment.
#[derive(Debug, Clone)]
pub struct SinkConfig {
    /// Base URL, e.g. `http://localhost:8080` or a Cloud gateway URL.
    pub url: String,
    /// Bearer token for Helix Cloud.
    pub api_key: Option<String>,
    /// `x-helix-database-id` for Helix Cloud.
    pub database_id: Option<String>,
    /// Gzip request bodies (Helix Cloud gateways accept and require this for
    /// large batches; a self-hosted server does not decode gzip).
    pub gzip: bool,
    /// Per-request timeout.
    pub timeout: Duration,
    /// Give up retrying retryable errors after this long.
    pub retry_budget: Duration,
}

/// What is known about a request that did not succeed.
#[derive(Debug, Clone, PartialEq, Eq, thiserror::Error)]
pub enum SendError {
    #[error("commit outcome unknown: {0}")]
    OutcomeUnknown(String),
    #[error("batch too large: {0}")]
    TooLarge(String),
    #[error("rejected ({status} {code}): {message}")]
    Rejected {
        status: u16,
        code: String,
        message: String,
    },
    #[error("migration lease lost: another migrator took over")]
    LeaseLost,
}

impl SendError {
    /// The Helix error code of a rejection, e.g. `unique_constraint_violation`.
    pub fn code(&self) -> Option<&str> {
        match self {
            Self::Rejected { code, .. } => Some(code),
            Self::OutcomeUnknown(_) | Self::TooLarge(_) | Self::LeaseLost => None,
        }
    }
}

/// Whether a write may be resent after an unknown outcome.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Idempotence {
    /// Resending is always safe (reads, upserts, guarded steps, DDL).
    Idempotent,
    /// The caller reconciles (reads what committed) before resending.
    ReconcileFirst,
}

/// How one failed attempt is handled.
#[derive(Debug, Clone, PartialEq, Eq)]
enum Failure {
    /// Nothing committed; resend the same request after a backoff.
    Retry(String),
    Final(SendError),
}

/// Classify an HTTP error response by status and Helix error code.
fn classify(status: StatusCode, body: &[u8]) -> Failure {
    let parsed: Value = serde_json::from_slice(body).unwrap_or(Value::Null);
    let code = parsed["error"].as_str().unwrap_or("").to_string();
    let message = parsed["msg"]
        .as_str()
        .map(str::to_string)
        .unwrap_or_else(|| String::from_utf8_lossy(&body[..body.len().min(512)]).into_owned());
    let retryable = parsed["retryable"].as_bool() == Some(true);
    let detail = format!("{} {code}: {message}", status.as_u16());
    match (status.as_u16(), code.as_str()) {
        // The planner shares one rule budget across a request's entries; a
        // big batch can exhaust it and come back as an internal planner
        // error. Splitting is the remedy (a one-row batch still fails).
        (
            _,
            "query_memory_limit_exceeded"
            | "index_operation_batch_too_large"
            | "payload_too_large"
            | "internal_planner_error",
        )
        | (413, _) => Failure::Final(SendError::TooLarge(detail)),
        (400, "invalid_request_body") if message.contains("limit") => {
            Failure::Final(SendError::TooLarge(detail))
        }
        (409 | 429, _) if retryable => Failure::Retry(detail),
        (429, "" | "rate_limited") => Failure::Retry(detail),
        // Cloud gateways shed load and wait out failovers before forwarding.
        (429 | 503, code)
            if code.eq_ignore_ascii_case("failover_wait_unavailable")
                || code.eq_ignore_ascii_case("rate_limit_unavailable") =>
        {
            Failure::Retry(detail)
        }
        // A writer that is starting, moving or briefly unready never committed.
        (503, "writer_mode_required" | "database_closed" | "not_ready" | "unavailable") => {
            Failure::Retry(detail)
        }
        (408 | 500 | 502 | 503 | 504, _) => Failure::Final(SendError::OutcomeUnknown(detail)),
        (status, _) => Failure::Final(SendError::Rejected {
            status,
            code,
            message,
        }),
    }
}

/// A Helix target.
#[derive(Debug, Clone)]
pub struct Sink {
    http: reqwest::Client,
    config: SinkConfig,
    endpoint: String,
    /// Once set, every write first checks this run still holds the lease.
    lease: std::sync::Arc<std::sync::OnceLock<std::sync::Arc<crate::lease::Lease>>>,
}

impl Sink {
    pub fn new(config: SinkConfig) -> anyhow::Result<Self> {
        let http = reqwest::Client::builder()
            .timeout(config.timeout)
            .pool_max_idle_per_host(256)
            .tcp_nodelay(true)
            .build()?;
        let endpoint = format!("{}/v2/query", config.url.trim_end_matches('/'));
        Ok(Self {
            http,
            config,
            endpoint,
            lease: std::sync::Arc::default(),
        })
    }

    pub fn config(&self) -> &SinkConfig {
        &self.config
    }

    /// Fence every later write (on this sink and its clones) with `lease`.
    pub fn set_lease(&self, lease: std::sync::Arc<crate::lease::Lease>) {
        let _ = self.lease.set(lease);
    }

    /// Serialize a request to the JSON wire format.
    pub fn encode(request: &QueryRequest) -> Vec<u8> {
        serde_json::to_vec(request).expect("query requests always serialize")
    }

    /// Send one *idempotent* request (a read, a checkpoint upsert, an
    /// `if_not_exists` index DDL), retrying unknown outcomes until the retry
    /// budget runs out: resending such a request is always safe. Writes are
    /// fenced.
    ///
    /// `durable: false` acks once applied in memory (self-hosted only; a crash
    /// may lose the newest acked writes, never a gap).
    pub async fn send(&self, request: &QueryRequest, durable: bool) -> Result<Value, SendError> {
        let fenced = matches!(request.query(), helix_ast::prelude::BatchQuery::Write(_));
        self.deliver(
            Self::encode(request),
            durable,
            fenced,
            Idempotence::Idempotent,
        )
        .await
    }

    /// [`Sink::send`] without the lease check (the lease's own requests).
    pub async fn send_unfenced(
        &self,
        request: &QueryRequest,
        durable: bool,
    ) -> Result<Value, SendError> {
        self.deliver(
            Self::encode(request),
            durable,
            false,
            Idempotence::Idempotent,
        )
        .await
    }

    /// Send an already encoded, fenced write. With
    /// [`Idempotence::ReconcileFirst`], unknown outcomes are returned to the
    /// caller, which must reconcile before resending.
    pub async fn send_bytes(
        &self,
        body: Vec<u8>,
        durable: bool,
        idempotence: Idempotence,
    ) -> Result<Value, SendError> {
        self.deliver(body, durable, true, idempotence).await
    }

    /// One unfenced attempt within `timeout`: no retries, so the request
    /// carries the values it was built with (a renewal's fresh timestamp).
    pub async fn send_once(
        &self,
        request: &QueryRequest,
        timeout: Duration,
    ) -> Result<Value, SendError> {
        let body = self.compress(Self::encode(request));
        self.attempt(&body, true, Some(timeout))
            .await
            .map_err(|failure| match failure {
                Failure::Retry(detail) => SendError::OutcomeUnknown(detail),
                Failure::Final(err) => err,
            })
    }

    fn compress(&self, body: Vec<u8>) -> Vec<u8> {
        match self.config.gzip {
            true => {
                let mut encoder = flate2::write::GzEncoder::new(
                    Vec::with_capacity(body.len() / 4),
                    flate2::Compression::fast(),
                );
                encoder
                    .write_all(&body)
                    .expect("writing to a Vec cannot fail");
                encoder.finish().expect("writing to a Vec cannot fail")
            }
            false => body,
        }
    }

    /// Check the lease before an attempt. A renewal that did not get through
    /// is retried like a busy server.
    async fn fence(&self) -> Result<(), Failure> {
        let Some(lease) = self.lease.get() else {
            return Ok(());
        };
        match lease.ensure(self).await {
            Ok(()) => Ok(()),
            Err(crate::lease::LeaseError::Lost) => Err(Failure::Final(SendError::LeaseLost)),
            Err(err @ crate::lease::LeaseError::Unconfirmed(_)) => {
                Err(Failure::Retry(err.to_string()))
            }
        }
    }

    /// Send until committed, refused, or out of retry budget. Every attempt
    /// of a fenced request is preceded by a lease check.
    async fn deliver(
        &self,
        body: Vec<u8>,
        durable: bool,
        fenced: bool,
        idempotence: Idempotence,
    ) -> Result<Value, SendError> {
        let body = self.compress(body);
        let started = std::time::Instant::now();
        let mut backoff = Duration::from_millis(100);
        loop {
            let checked = match fenced {
                true => self.fence().await,
                false => Ok(()),
            };
            let failure = match checked {
                Ok(()) => match self.attempt(&body, durable, None).await {
                    Ok(value) => return Ok(value),
                    Err(failure) => failure,
                },
                Err(failure) => failure,
            };
            // A refused or unresolved fenced write may have met the
            // in-transaction fence (Helix reports that refusal as a query
            // error): stop for good if another run owns the lease now.
            if fenced
                && matches!(
                    failure,
                    Failure::Final(SendError::Rejected { .. } | SendError::OutcomeUnknown(_))
                )
                && self.deposed().await
            {
                return Err(SendError::LeaseLost);
            }
            let within_budget = started.elapsed() < self.config.retry_budget;
            match failure {
                Failure::Retry(detail) if within_budget => {
                    tracing::debug!(%detail, ?backoff, "retrying helix request");
                    tokio::time::sleep(backoff).await;
                    backoff = (backoff * 2).min(Duration::from_secs(10));
                }
                Failure::Retry(detail) => {
                    return Err(SendError::OutcomeUnknown(format!(
                        "retry budget exhausted: {detail}"
                    )));
                }
                Failure::Final(SendError::OutcomeUnknown(detail))
                    if idempotence == Idempotence::Idempotent && within_budget =>
                {
                    tracing::warn!(%detail, "idempotent request outcome unknown; resending");
                    tokio::time::sleep(Duration::from_secs(1)).await;
                }
                Failure::Final(err) => return Err(err),
            }
        }
    }

    /// Whether another run owns the lease now (one short read; `false` when
    /// that read fails).
    async fn deposed(&self) -> bool {
        let Some(lease) = self.lease.get() else {
            return false;
        };
        matches!(
            lease.confirm(self).await,
            Err(crate::lease::LeaseError::Lost)
        )
    }

    async fn attempt(
        &self,
        body: &[u8],
        durable: bool,
        timeout: Option<Duration>,
    ) -> Result<Value, Failure> {
        // Every read must see the migrator's own writes, so none may be
        // served by a lagging Helix Cloud reader replica.
        let mut request = self
            .http
            .post(&self.endpoint)
            .header("content-type", "application/json")
            .header("x-helix-require-writer", "true")
            .body(body.to_vec());
        if self.config.gzip {
            request = request.header("content-encoding", "gzip");
        }
        if let Some(key) = &self.config.api_key {
            request = request.bearer_auth(key);
        }
        if let Some(id) = &self.config.database_id {
            request = request.header("x-helix-database-id", id);
        }
        if !durable {
            request = request.header("x-helix-await-durable", "false");
        }
        if let Some(timeout) = timeout {
            request = request.timeout(timeout);
        }
        let response = match request.send().await {
            Ok(response) => response,
            // Never reached the server: nothing committed.
            Err(err) if err.is_connect() => return Err(Failure::Retry(err.to_string())),
            Err(err) => return Err(Failure::Final(SendError::OutcomeUnknown(err.to_string()))),
        };
        let status = response.status();
        let bytes = response
            .bytes()
            .await
            .map_err(|err| Failure::Final(SendError::OutcomeUnknown(err.to_string())))?;
        match status.is_success() {
            true if bytes.is_empty() => Ok(Value::Null),
            true => serde_json::from_slice(&bytes).map_err(|err| {
                Failure::Final(SendError::OutcomeUnknown(format!("bad response: {err}")))
            }),
            false => Err(classify(status, &bytes)),
        }
    }

    /// `GET /readyz` succeeds.
    pub async fn ready(&self) -> bool {
        let url = format!("{}/readyz", self.config.url.trim_end_matches('/'));
        let mut request = self.http.get(url);
        if let Some(key) = &self.config.api_key {
            request = request.bearer_auth(key);
        }
        matches!(request.send().await, Ok(r) if r.status().is_success())
    }
}

/// Pull the strings of one property out of `value_map` rows.
///
/// ```
/// use helix_neo4j_migrate::sink::column_strings;
/// let rows = serde_json::json!([{"_neo4j_id": "a"}, {"_neo4j_id": "b"}, {"x": 1}]);
/// assert_eq!(column_strings(&rows, "_neo4j_id"), vec!["a", "b"]);
/// ```
pub fn column_strings(rows: &Value, column: &str) -> Vec<String> {
    rows.as_array()
        .into_iter()
        .flatten()
        .filter_map(|row| row.get(column)?.as_str().map(str::to_string))
        .collect()
}

#[cfg(test)]
mod tests {
    use super::*;

    fn class(status: u16, body: &str) -> Failure {
        classify(StatusCode::from_u16(status).unwrap(), body.as_bytes())
    }

    #[test]
    fn retryable_conflicts_and_backpressure_are_retried() {
        assert!(matches!(
            class(
                409,
                r#"{"error":"transaction_conflict","msg":"x","retryable":true}"#
            ),
            Failure::Retry(_)
        ));
        assert!(matches!(
            class(
                429,
                r#"{"error":"index_backpressure","msg":"x","retryable":true}"#
            ),
            Failure::Retry(_)
        ));
    }

    #[test]
    fn unique_violations_are_final_rejections() {
        let failure = class(
            409,
            r#"{"error":"unique_constraint_violation","msg":"dup","retryable":false}"#,
        );
        assert_eq!(
            failure,
            Failure::Final(SendError::Rejected {
                status: 409,
                code: "unique_constraint_violation".into(),
                message: "dup".into()
            })
        );
    }

    #[test]
    fn size_limits_ask_for_a_split() {
        assert!(matches!(
            class(429, r#"{"error":"query_memory_limit_exceeded","msg":"x"}"#),
            Failure::Final(SendError::TooLarge(_))
        ));
        assert!(matches!(
            class(
                400,
                r#"{"error":"index_operation_batch_too_large","msg":"x"}"#
            ),
            Failure::Final(SendError::TooLarge(_))
        ));
        assert!(matches!(
            class(413, ""),
            Failure::Final(SendError::TooLarge(_))
        ));
        assert!(matches!(
            class(
                400,
                r#"{"error":"internal_planner_error","msg":"planner error: unsupported cascades plan: selected optimizer result root count did not match pending roots"}"#
            ),
            Failure::Final(SendError::TooLarge(_))
        ));
    }

    #[test]
    fn timeouts_and_internal_errors_have_unknown_outcomes() {
        for status in [408, 500, 502, 504] {
            assert!(matches!(
                class(status, r#"{"error":"query_deadline_exceeded","msg":"x"}"#),
                Failure::Final(SendError::OutcomeUnknown(_))
            ));
        }
        assert!(matches!(
            class(
                503,
                r#"{"error":"writer_fenced_commit_outcome_unknown","msg":"x"}"#
            ),
            Failure::Final(SendError::OutcomeUnknown(_))
        ));
    }

    #[test]
    fn gateway_load_shedding_is_retried() {
        assert!(matches!(
            class(503, r#"{"error":"FAILOVER_WAIT_UNAVAILABLE","msg":"x"}"#),
            Failure::Retry(_)
        ));
        assert!(matches!(
            class(503, r#"{"error":"backend_unavailable","msg":"x"}"#),
            Failure::Final(SendError::OutcomeUnknown(_))
        ));
    }

    #[test]
    fn unready_writers_are_retried() {
        assert!(matches!(
            class(503, r#"{"error":"writer_mode_required","msg":"x"}"#),
            Failure::Retry(_)
        ));
    }

    #[test]
    fn non_json_errors_keep_a_message() {
        let Failure::Final(SendError::Rejected { message, .. }) = class(400, "plain text") else {
            panic!("400 must be a rejection");
        };
        assert_eq!(message, "plain text");
    }
}
