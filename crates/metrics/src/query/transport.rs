//! Non-blocking anonymous query telemetry transport.
//!
//! Every recorded query is counted, whether or not its `query.execute` event
//! is delivered. While counts change, a `query.summary` event with the
//! session's cumulative counts is set every [`SUMMARY_INTERVAL`], and once
//! more at shutdown. The transport sends a summary ahead of queued events and
//! resends it until ingest accepts it, so a session's query count is the
//! `queries` of its last summary even when individual events are dropped by
//! the bounded queue or rate-limited by the ingest service.

use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::Arc;
use std::time::Duration;

use serde::Serialize;
use thiserror::Error;

use crate::attribution;
use crate::cli;
use crate::telemetry::{self, Source};

use super::{ClusterId, QueryEvent};

/// How often a changed session summary is sent.
pub const SUMMARY_INTERVAL: Duration = Duration::from_secs(60);

#[derive(Debug, Error)]
pub enum TransportConfigError {
    #[error("query telemetry source must be helix-server or helix-embedded")]
    InvalidSource,
    #[error(transparent)]
    LocalConfiguration(#[from] cli::CliMetricsError),
    #[error(transparent)]
    Telemetry(#[from] telemetry::TelemetryError),
    #[error(transparent)]
    Query(#[from] super::ValidationError),
    #[error("HELIX_CLUSTER_ID must be valid UTF-8")]
    InvalidClusterIdEncoding,
}

/// Cumulative counts of one session. Each count only grows.
#[derive(Clone, Copy, Debug, Default, Eq, PartialEq)]
pub struct MetricsCounterSnapshot {
    pub emitted_events: u64,
    pub dropped_invalid_events: u64,
    pub dropped_ingress_full: u64,
}

impl MetricsCounterSnapshot {
    /// Every query recorded in the session, whether its event was queued or
    /// dropped.
    ///
    /// ```
    /// use helix_metrics::query::transport::MetricsCounterSnapshot;
    ///
    /// let snapshot = MetricsCounterSnapshot {
    ///     emitted_events: 5,
    ///     dropped_invalid_events: 1,
    ///     dropped_ingress_full: 2,
    /// };
    /// assert_eq!(snapshot.queries(), 8);
    /// ```
    #[must_use]
    pub const fn queries(&self) -> u64 {
        self.emitted_events
            .saturating_add(self.dropped_invalid_events)
            .saturating_add(self.dropped_ingress_full)
    }

    fn summary_event(self) -> Result<telemetry::Event, telemetry::TelemetryError> {
        #[derive(Serialize)]
        struct Properties {
            queries: u64,
            dropped_invalid: u64,
            dropped_queue_full: u64,
        }

        telemetry::Event::new(
            "query.summary",
            serde_json::to_value(Properties {
                queries: self.queries(),
                dropped_invalid: self.dropped_invalid_events,
                dropped_queue_full: self.dropped_ingress_full,
            })?,
        )
    }
}

#[derive(Default)]
struct MetricsCounters {
    emitted_events: AtomicU64,
    dropped_invalid_events: AtomicU64,
    dropped_ingress_full: AtomicU64,
}

impl MetricsCounters {
    fn snapshot(&self) -> MetricsCounterSnapshot {
        MetricsCounterSnapshot {
            emitted_events: self.emitted_events.load(Ordering::Relaxed),
            dropped_invalid_events: self.dropped_invalid_events.load(Ordering::Relaxed),
            dropped_ingress_full: self.dropped_ingress_full.load(Ordering::Relaxed),
        }
    }
}

#[derive(Clone)]
pub struct OssQueryMetrics {
    recorder: telemetry::Recorder,
    cluster_id: Option<ClusterId>,
    counters: Arc<MetricsCounters>,
}

impl OssQueryMetrics {
    /// Records one event without waiting for delivery.
    #[must_use]
    pub fn record(&self, event: QueryEvent) -> bool {
        let event = match event.into_telemetry_with_cluster(self.cluster_id.as_ref()) {
            Ok(event) => event,
            Err(_) => {
                self.counters
                    .dropped_invalid_events
                    .fetch_add(1, Ordering::Relaxed);
                return false;
            }
        };
        if self.recorder.record(event) {
            self.counters.emitted_events.fetch_add(1, Ordering::Relaxed);
            true
        } else {
            self.counters
                .dropped_ingress_full
                .fetch_add(1, Ordering::Relaxed);
            false
        }
    }

    #[must_use]
    pub fn counters(&self) -> MetricsCounterSnapshot {
        self.counters.snapshot()
    }
}

/// Owns delivery and periodic summaries of one session.
pub struct QueryMetricsRuntime {
    telemetry: Option<telemetry::Runtime>,
    summaries: tokio::task::JoinHandle<()>,
    recorder: telemetry::Recorder,
    counters: Arc<MetricsCounters>,
}

impl QueryMetricsRuntime {
    /// Sets the session's final summary, then flushes it ahead of queued
    /// events for a bounded amount of time.
    pub async fn shutdown(mut self) {
        self.summaries.abort();
        let Some(telemetry) = self.telemetry.take() else {
            return;
        };
        let snapshot = self.counters.snapshot();
        (snapshot.queries() > 0)
            .then(|| snapshot.summary_event().ok())
            .flatten()
            .into_iter()
            .for_each(|summary| self.recorder.set_summary(summary));
        telemetry.shutdown().await;
    }
}

impl Drop for QueryMetricsRuntime {
    fn drop(&mut self) {
        self.summaries.abort();
    }
}

pub struct StartedQueryMetrics {
    pub recorder: OssQueryMetrics,
    pub runtime: QueryMetricsRuntime,
}

/// Starts query telemetry for `identity`, detecting attribution from this
/// process. `version` is the sending product's version.
pub fn start(
    source: Source,
    version: &str,
    identity: &super::OssIdentity,
    endpoint: impl Into<String>,
) -> Result<StartedQueryMetrics, TransportConfigError> {
    start_with(
        source,
        identity.client_info(version, &attribution::Attribution::detect(None))?,
        endpoint,
        None,
        SUMMARY_INTERVAL,
    )
}

fn start_with(
    source: Source,
    client: telemetry::ClientInfo,
    endpoint: impl Into<String>,
    cluster_id: Option<ClusterId>,
    summary_interval: Duration,
) -> Result<StartedQueryMetrics, TransportConfigError> {
    if !matches!(source, Source::Server | Source::Embedded) {
        return Err(TransportConfigError::InvalidSource);
    }
    let started = telemetry::start(source, client, endpoint, summary_interval)?;
    let counters = Arc::new(MetricsCounters::default());
    let summaries = tokio::spawn(report_summaries(
        started.recorder.clone(),
        Arc::clone(&counters),
        summary_interval,
    ));
    Ok(StartedQueryMetrics {
        recorder: OssQueryMetrics {
            recorder: started.recorder.clone(),
            cluster_id,
            counters: Arc::clone(&counters),
        },
        runtime: QueryMetricsRuntime {
            telemetry: Some(started.runtime),
            summaries,
            recorder: started.recorder,
            counters,
        },
    })
}

/// Sets the session's summary whenever its counts changed since the last
/// one. The transport delivers it; see [`telemetry::Recorder::set_summary`].
async fn report_summaries(
    recorder: telemetry::Recorder,
    counters: Arc<MetricsCounters>,
    summary_interval: Duration,
) {
    let mut interval = tokio::time::interval(summary_interval);
    interval.set_missed_tick_behavior(tokio::time::MissedTickBehavior::Delay);
    interval.tick().await;
    let mut reported = MetricsCounterSnapshot::default();
    loop {
        interval.tick().await;
        let snapshot = counters.snapshot();
        if snapshot == reported {
            continue;
        }
        let Ok(summary) = snapshot.summary_event() else {
            continue;
        };
        recorder.set_summary(summary);
        reported = snapshot;
    }
}

/// Starts telemetry from persisted privacy settings and environment overrides.
///
/// `version` is the sending product's version. `storage_deployment` is the
/// deployment ID derived from the database's storage, if any;
/// `HELIX_DEPLOYMENT_ID` replaces it.
pub fn start_oss_from_env(
    source: Source,
    version: &str,
    storage_deployment: Option<attribution::DeploymentId>,
) -> Result<Option<StartedQueryMetrics>, TransportConfigError> {
    let Some(settings) = cli::load_query_metrics_settings()? else {
        return Ok(None);
    };
    let cluster_id = cluster_id_from_env()?;
    let client = settings.identity.client_info(
        version,
        &attribution::Attribution::detect(storage_deployment),
    )?;
    start_with(
        source,
        client,
        settings.endpoint,
        cluster_id,
        SUMMARY_INTERVAL,
    )
    .map(Some)
}

fn cluster_id_from_env() -> Result<Option<ClusterId>, TransportConfigError> {
    cluster_id_from_env_value(std::env::var("HELIX_CLUSTER_ID"))
}

fn cluster_id_from_env_value(
    value: Result<String, std::env::VarError>,
) -> Result<Option<ClusterId>, TransportConfigError> {
    match value {
        Ok(cluster_id) => ClusterId::new(cluster_id).map(Some).map_err(Into::into),
        Err(std::env::VarError::NotPresent) => Ok(None),
        Err(std::env::VarError::NotUnicode(_)) => {
            Err(TransportConfigError::InvalidClusterIdEncoding)
        }
    }
}

#[cfg(test)]
mod tests;
