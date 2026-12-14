use super::*;
use client::{HttpConnector, HttpService};
use std::collections::VecDeque;

#[derive(Debug)]
enum Reply {
    Response(client::HttpResponse),
    Error(client::HttpErrorKind),
    Pending,
}

#[derive(Debug, Clone)]
struct Script(Arc<Mutex<VecDeque<Reply>>>);

#[async_trait]
impl HttpService for Script {
    async fn call(
        &self,
        _: client::HttpRequest,
    ) -> Result<client::HttpResponse, client::HttpError> {
        let next = self.0.lock().pop_front().expect("unexpected HTTP attempt");
        match next {
            Reply::Response(response) => Ok(response),
            Reply::Error(kind) => Err(client::HttpError::new(
                kind,
                std::io::Error::other("fixture"),
            )),
            Reply::Pending => std::future::pending().await,
        }
    }
}

#[derive(Debug, Clone)]
struct ScriptConnector {
    script: Script,
    metrics: Arc<Metrics>,
}

impl HttpConnector for ScriptConnector {
    fn connect(&self, _: &ClientOptions) -> object_store::Result<client::HttpClient> {
        Ok(client::HttpClient::new(ObservedClient {
            inner: client::HttpClient::new(self.script.clone()),
            metrics: self.metrics.clone(),
        }))
    }
}

fn response(status: u16, body: impl Into<Bytes>) -> client::HttpResponse {
    let mut response = client::HttpResponse::new(client::HttpResponseBody::from(body.into()));
    *response.status_mut() = status.try_into().unwrap();
    response
        .headers_mut()
        .insert("etag", "\"fixture\"".parse().unwrap());
    response
}

fn request(method: &str, signed: bool) -> client::HttpRequest {
    let mut request = client::HttpRequest::new(Bytes::from_static(b"upload").into());
    *request.method_mut() = method.parse().unwrap();
    *request.uri_mut() = "https://private.example/private-object".parse().unwrap();
    if signed {
        request.headers_mut().insert("authorization", "AWS4-HMAC-SHA256 Credential=secret/20260101/us-east-1/s3/aws4_request, SignedHeaders=host, Signature=secret".parse().unwrap());
    }
    request
}

fn client(replies: Vec<Reply>) -> (client::HttpClient, Arc<Metrics>) {
    let metrics = Arc::new(Metrics::default());
    let connector = ScriptConnector {
        script: Script(Arc::new(Mutex::new(replies.into()))),
        metrics: metrics.clone(),
    };
    (
        connector.connect(&ClientOptions::default()).unwrap(),
        metrics,
    )
}

#[tokio::test]
async fn complete_empty_and_abandoned_bodies_preserve_http_semantics() {
    let (client, metrics) = client(vec![
        Reply::Response(response(200, "download")),
        Reply::Response(response(204, "")),
        Reply::Response(response(404, "unread")),
    ]);
    let response = client.execute(request("GET", true)).await.unwrap();
    assert_eq!(response.status().as_u16(), 200);
    assert_eq!(response.headers()["etag"], "\"fixture\"");
    assert_eq!(response.body().size_hint().exact(), Some(8));
    assert_eq!(metrics.snapshot()[0].counters.in_flight, 1);
    assert_eq!(response.into_body().bytes().await.unwrap(), "download");
    drop(client.execute(request("GET", true)).await.unwrap());
    drop(client.execute(request("GET", true)).await.unwrap());
    let snapshot = metrics.snapshot();
    let counters = &snapshot[0].counters;
    assert_eq!(snapshot[0].key.service, Service::S3);
    assert_eq!(counters.connector_attempts, 3);
    assert_eq!(counters.request_body_bytes_offered, 18);
    assert_eq!(counters.response_body_bytes_delivered, 8);
    assert_eq!(
        (
            counters.bodies_complete,
            counters.bodies_dropped,
            counters.in_flight
        ),
        (2, 1, 0)
    );
    assert_eq!(
        counters.headers,
        BTreeMap::from([(200, 1), (204, 1), (404, 1)])
    );
    let json = serde_json::to_string(&snapshot).unwrap();
    for sensitive in [
        "secret",
        "private.example",
        "private-object",
        "upload",
        "download",
    ] {
        assert!(!json.contains(sensitive));
    }
}

#[tokio::test]
async fn transport_errors_keep_retry_classification_and_cancellation_is_counted() {
    let kinds = [
        client::HttpErrorKind::Connect,
        client::HttpErrorKind::Request,
        client::HttpErrorKind::Timeout,
        client::HttpErrorKind::Interrupted,
        client::HttpErrorKind::Decode,
        client::HttpErrorKind::Unknown,
    ];
    let (client, metrics) = client(
        kinds
            .iter()
            .copied()
            .map(Reply::Error)
            .chain([Reply::Pending])
            .collect(),
    );
    for kind in kinds {
        assert_eq!(
            client
                .execute(request("PUT", true))
                .await
                .unwrap_err()
                .kind(),
            kind
        );
    }
    assert!(tokio::time::timeout(
        std::time::Duration::from_millis(1),
        client.execute(request("PUT", true))
    )
    .await
    .is_err());
    let snapshot = metrics.snapshot();
    let counters = &snapshot[0].counters;
    assert_eq!(counters.connector_attempts, 7);
    assert_eq!(counters.transport_errors.values().sum::<u64>(), 6);
    assert_eq!(counters.cancelled_before_headers, 1);
    assert_eq!(counters.in_flight, 0);
}

struct Chunks {
    frames: VecDeque<Result<Frame<Bytes>, client::HttpError>>,
    pending: bool,
}

impl Body for Chunks {
    type Data = Bytes;
    type Error = client::HttpError;
    fn poll_frame(
        mut self: Pin<&mut Self>,
        cx: &mut Context<'_>,
    ) -> Poll<Option<Result<Frame<Bytes>, Self::Error>>> {
        if std::mem::take(&mut self.pending) {
            cx.waker().wake_by_ref();
            return Poll::Pending;
        }
        Poll::Ready(self.frames.pop_front())
    }
}

#[tokio::test]
async fn chunk_errors_trailers_and_partial_drops_account_only_delivered_bytes() {
    use futures::StreamExt;
    let bodies = [
        Chunks {
            frames: VecDeque::from([
                Ok(Frame::data(Bytes::from_static(b"abc"))),
                Err(client::HttpError::new(
                    client::HttpErrorKind::Interrupted,
                    std::io::Error::other("stream"),
                )),
            ]),
            pending: true,
        },
        Chunks {
            frames: VecDeque::from([
                Ok(Frame::data(Bytes::from_static(b"def"))),
                Ok(Frame::trailers(Default::default())),
            ]),
            pending: false,
        },
        Chunks {
            frames: VecDeque::from([
                Ok(Frame::data(Bytes::from_static(b"gh"))),
                Ok(Frame::data(Bytes::from_static(b"unread"))),
            ]),
            pending: false,
        },
    ];
    let (client, metrics) = client(
        bodies
            .into_iter()
            .map(|body| {
                Reply::Response(client::HttpResponse::new(client::HttpResponseBody::new(
                    body,
                )))
            })
            .collect(),
    );
    let mut first = client
        .execute(request("GET", true))
        .await
        .unwrap()
        .into_body()
        .bytes_stream();
    assert_eq!(first.next().await.unwrap().unwrap(), "abc");
    assert_eq!(
        first.next().await.unwrap().unwrap_err().kind(),
        client::HttpErrorKind::Interrupted
    );
    drop(first);
    assert_eq!(
        client
            .execute(request("GET", true))
            .await
            .unwrap()
            .into_body()
            .bytes()
            .await
            .unwrap(),
        "def"
    );
    let mut third = client
        .execute(request("GET", true))
        .await
        .unwrap()
        .into_body()
        .bytes_stream();
    assert_eq!(third.next().await.unwrap().unwrap(), "gh");
    drop(third);
    let snapshot = metrics.snapshot();
    let counters = &snapshot[0].counters;
    assert_eq!(counters.response_body_bytes_delivered, 8);
    assert_eq!(
        (
            counters.bodies_complete,
            counters.bodies_failed,
            counters.bodies_dropped,
            counters.in_flight
        ),
        (1, 1, 1, 0)
    );
}

#[tokio::test]
async fn methods_and_non_s3_traffic_are_separate_and_in_flight_is_exact() {
    let methods = ["GET", "HEAD", "PUT", "POST", "DELETE", "PATCH"];
    let (client, metrics) = client(
        (0..methods.len() * 2)
            .map(|_| Reply::Response(response(200, "body")))
            .collect(),
    );
    let mut responses = Vec::new();
    for signed in [false, true] {
        for method in methods {
            responses.push(client.execute(request(method, signed)).await.unwrap());
        }
    }
    assert_eq!(metrics.snapshot().len(), 12);
    assert!(metrics
        .snapshot()
        .iter()
        .all(|row| row.counters.in_flight == 1));
    drop(responses);
    assert!(metrics
        .snapshot()
        .iter()
        .all(|row| row.counters.in_flight == 0 && row.counters.bodies_dropped == 1));
}

#[tokio::test]
async fn real_sdk_retry_counts_each_attempt_instead_of_each_object_put() {
    use slatedb::object_store::ObjectStoreExt;
    let metrics = Arc::new(Metrics::default());
    let script = Script(Arc::new(Mutex::new(VecDeque::from([
        Reply::Response(response(503, "busy")),
        Reply::Response(response(200, "")),
    ]))));
    let store = object_store::aws::AmazonS3Builder::new()
        .with_bucket_name("fixture")
        .with_region("us-east-1")
        .with_access_key_id("fixture")
        .with_secret_access_key("fixture")
        .with_http_connector(ScriptConnector {
            script: script.clone(),
            metrics: metrics.clone(),
        })
        .build()
        .unwrap();
    store
        .put(
            &object_store::path::Path::from("object"),
            Bytes::from_static(b"payload").into(),
        )
        .await
        .unwrap();
    assert!(script.0.lock().is_empty());
    let snapshot = metrics.snapshot();
    assert_eq!(snapshot.len(), 1);
    assert_eq!(
        snapshot[0].key,
        Key {
            service: Service::S3,
            method: Method::Put
        }
    );
    let counters = &snapshot[0].counters;
    assert_eq!(
        (
            counters.connector_attempts,
            counters.request_body_bytes_offered,
            counters.in_flight
        ),
        (2, 14, 0)
    );
    assert_eq!(counters.headers, BTreeMap::from([(200, 1), (503, 1)]));
}
