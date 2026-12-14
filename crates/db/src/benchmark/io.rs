//! HTTP-attempt diagnostics below object_store's retry loop.
//!
//! Delegates to its normal reqwest connector without changing retries, timeouts,
//! signing, pooling or response bodies. Offered upload bytes and delivered download
//! bytes are application measurements, NOT wire bytes. EC2 packet counters must
//! independently account for buffering, TLS/HTTP overhead and TCP retransmission.
//! Counts include object_store retries, but redirects and protocol-level retries
//! inside reqwest are below this hook. Do not label them wire request counts.

use std::{
    collections::BTreeMap,
    pin::Pin,
    sync::{Arc, OnceLock},
    task::{Context, Poll},
};

use async_trait::async_trait;
use bytes::Bytes;
use http_body::{Body, Frame, SizeHint};
use parking_lot::Mutex;
use serde::Serialize;
use slatedb::object_store::{self, client, ClientOptions};

static METRICS: OnceLock<Arc<Metrics>> = OnceLock::new();

#[derive(Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord, Serialize)]
#[serde(rename_all = "snake_case")]
enum Service {
    S3,
    NonS3OrUnsigned,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord, Serialize)]
#[serde(rename_all = "UPPERCASE")]
enum Method {
    Get,
    Head,
    Put,
    Post,
    Delete,
    Other,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord, Serialize)]
struct Key {
    service: Service,
    method: Method,
}

#[derive(Debug, Default, Clone, Serialize)]
struct Counters {
    connector_attempts: u64,
    request_body_bytes_offered: u64,
    response_body_bytes_delivered: u64,
    in_flight: u64,
    peak_in_flight: u64,
    headers: BTreeMap<u16, u64>,
    transport_errors: BTreeMap<&'static str, u64>,
    cancelled_before_headers: u64,
    bodies_complete: u64,
    bodies_failed: u64,
    bodies_dropped: u64,
}

#[derive(Debug, Default)]
struct Metrics(Mutex<BTreeMap<Key, Counters>>);

#[derive(Serialize)]
struct Sample {
    #[serde(flatten)]
    key: Key,
    #[serde(flatten)]
    counters: Counters,
}

impl Metrics {
    fn snapshot(&self) -> Vec<Sample> {
        self.0
            .lock()
            .iter()
            .map(|(key, counters)| Sample {
                key: *key,
                counters: counters.clone(),
            })
            .collect()
    }
}

/// Wrapper for the dependency's own connector, including credential-provider I/O.
#[derive(Debug, Clone)]
pub(crate) struct Connector {
    metrics: Arc<Metrics>,
}

impl Default for Connector {
    fn default() -> Self {
        Self {
            metrics: METRICS.get_or_init(|| Arc::new(Metrics::default())).clone(),
        }
    }
}

impl client::HttpConnector for Connector {
    fn connect(&self, options: &ClientOptions) -> object_store::Result<client::HttpClient> {
        let inner = client::ReqwestConnector::default().connect(options)?;
        Ok(client::HttpClient::new(ObservedClient {
            inner,
            metrics: self.metrics.clone(),
        }))
    }
}

#[derive(Debug)]
struct ObservedClient {
    inner: client::HttpClient,
    metrics: Arc<Metrics>,
}

struct Attempt {
    metrics: Arc<Metrics>,
    key: Key,
}

/// Ownership of an unresolved attempt makes cancellation observable on drop.
struct AwaitingHeaders(Option<Attempt>);

impl Drop for AwaitingHeaders {
    fn drop(&mut self) {
        let Some(attempt) = self.0.take() else {
            return;
        };
        let mut metrics = attempt.metrics.0.lock();
        let counters = metrics.get_mut(&attempt.key).expect("attempt was started");
        counters.cancelled_before_headers += 1;
        counters.in_flight -= 1;
    }
}

fn error_kind(error: &client::HttpError) -> &'static str {
    match error.kind() {
        client::HttpErrorKind::Connect => "connect",
        client::HttpErrorKind::Request => "request",
        client::HttpErrorKind::Timeout => "timeout",
        client::HttpErrorKind::Interrupted => "interrupted",
        client::HttpErrorKind::Decode => "decode",
        client::HttpErrorKind::Unknown => "unknown",
        _ => "unrecognized",
    }
}

#[async_trait]
impl client::HttpService for ObservedClient {
    async fn call(
        &self,
        request: client::HttpRequest,
    ) -> Result<client::HttpResponse, client::HttpError> {
        // Do not log URLs, keys, headers, credentials, or payload contents. The
        // signing service distinguishes S3 traffic from IMDS/STS credential calls.
        let signed_s3 = request
            .headers()
            .get("authorization")
            .and_then(|value| value.to_str().ok())
            .is_some_and(|value| {
                value.starts_with("AWS4-HMAC-SHA256 ") && value.contains("/s3/aws4_request,")
            });
        let key = Key {
            service: if signed_s3 {
                Service::S3
            } else {
                Service::NonS3OrUnsigned
            },
            method: match request.method().as_str() {
                "GET" => Method::Get,
                "HEAD" => Method::Head,
                "PUT" => Method::Put,
                "POST" => Method::Post,
                "DELETE" => Method::Delete,
                _ => Method::Other,
            },
        };
        {
            let mut metrics = self.metrics.0.lock();
            let counters = metrics.entry(key).or_default();
            counters.connector_attempts += 1;
            counters.request_body_bytes_offered +=
                u64::try_from(request.body().content_length()).expect("HTTP body fits u64");
            counters.in_flight += 1;
            counters.peak_in_flight = counters.peak_in_flight.max(counters.in_flight);
        }
        let mut awaiting = AwaitingHeaders(Some(Attempt {
            metrics: self.metrics.clone(),
            key,
        }));
        let response = self.inner.execute(request).await;
        let attempt = awaiting.0.take().expect("one result for one attempt");
        match response {
            Err(error) => {
                let mut metrics = attempt.metrics.0.lock();
                let counters = metrics.get_mut(&key).expect("attempt was started");
                *counters
                    .transport_errors
                    .entry(error_kind(&error))
                    .or_default() += 1;
                counters.in_flight -= 1;
                Err(error)
            }
            Ok(response) => {
                let (parts, body) = response.into_parts();
                *attempt
                    .metrics
                    .0
                    .lock()
                    .get_mut(&key)
                    .expect("attempt was started")
                    .headers
                    .entry(parts.status.as_u16())
                    .or_default() += 1;
                let mut body = ObservedBody {
                    inner: body,
                    record: Some(BodyRecord {
                        attempt,
                        delivered: 0,
                    }),
                };
                if body.inner.is_end_stream() {
                    body.finish(BodyEnd::Complete);
                }
                Ok(client::HttpResponse::from_parts(
                    parts,
                    client::HttpResponseBody::new(body),
                ))
            }
        }
    }
}

struct BodyRecord {
    attempt: Attempt,
    delivered: u64,
}
struct ObservedBody {
    inner: client::HttpResponseBody,
    record: Option<BodyRecord>,
}
enum BodyEnd {
    Complete,
    Failed,
    Dropped,
}

impl ObservedBody {
    fn finish(&mut self, end: BodyEnd) {
        let Some(record) = self.record.take() else {
            return;
        };
        let mut metrics = record.attempt.metrics.0.lock();
        let counters = metrics
            .get_mut(&record.attempt.key)
            .expect("attempt was started");
        counters.response_body_bytes_delivered += record.delivered;
        counters.in_flight -= 1;
        match end {
            BodyEnd::Complete => counters.bodies_complete += 1,
            BodyEnd::Failed => counters.bodies_failed += 1,
            BodyEnd::Dropped => counters.bodies_dropped += 1,
        }
    }
}

impl Drop for ObservedBody {
    fn drop(&mut self) {
        self.finish(BodyEnd::Dropped);
    }
}

impl Body for ObservedBody {
    type Data = Bytes;
    type Error = client::HttpError;

    fn poll_frame(
        mut self: Pin<&mut Self>,
        cx: &mut Context<'_>,
    ) -> Poll<Option<Result<Frame<Bytes>, Self::Error>>> {
        let result = Pin::new(&mut self.inner).poll_frame(cx);
        match &result {
            Poll::Ready(Some(Ok(frame))) => {
                let Some(record) = self.record.as_mut() else {
                    return result;
                };
                record.delivered += u64::try_from(frame.data_ref().map_or(0, Bytes::len))
                    .expect("HTTP frame fits u64");
                if self.inner.is_end_stream() {
                    self.finish(BodyEnd::Complete);
                }
            }
            Poll::Ready(Some(Err(_))) => self.finish(BodyEnd::Failed),
            Poll::Ready(None) => self.finish(BodyEnd::Complete),
            Poll::Pending => {}
        }
        result
    }

    fn is_end_stream(&self) -> bool {
        self.inner.is_end_stream()
    }
    fn size_hint(&self) -> SizeHint {
        self.inner.size_hint()
    }
}

/// Returns the process-wide counters, or an empty list before any client
/// connected through [`Connector`].
pub(super) fn snapshot() -> serde_json::Value {
    let Some(metrics) = METRICS.get() else {
        return serde_json::Value::Array(Vec::new());
    };
    serde_json::to_value(metrics.snapshot()).expect("connector counters are JSON representable")
}

#[cfg(test)]
mod tests;
