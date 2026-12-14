use serde_json::{json, Value};
use tokio::io::{AsyncBufReadExt as _, AsyncReadExt as _, AsyncWriteExt as _};
use tokio::net::TcpListener;
use tokio::sync::mpsc;

use super::*;
use crate::query::{
    CanonicalQuery, InstallationId, OssIdentity, QueryName, QueryOutcome, QueryType,
};

/// Accepts telemetry over HTTP/1.1 keep-alive and forwards each decoded
/// envelope, answering `429` to the first `rejected` requests and `202`
/// after.
async fn capture(rejected: u64) -> (String, mpsc::UnboundedReceiver<telemetry::Envelope>) {
    let listener = TcpListener::bind("127.0.0.1:0").await.expect("bind");
    let endpoint = format!(
        "http://{}/v1/events",
        listener.local_addr().expect("address")
    );
    let (sender, receiver) = mpsc::unbounded_channel();
    let answered = Arc::new(AtomicU64::new(0));
    tokio::spawn(async move {
        while let Ok((stream, _)) = listener.accept().await {
            let sender = sender.clone();
            let answered = Arc::clone(&answered);
            tokio::spawn(async move {
                let mut stream = tokio::io::BufReader::new(stream);
                loop {
                    let mut content_length = 0;
                    loop {
                        let mut line = String::new();
                        if stream.read_line(&mut line).await.unwrap_or(0) == 0 {
                            return;
                        }
                        let line = line.trim_end();
                        if line.is_empty() {
                            break;
                        }
                        let Some((name, value)) = line.split_once(':') else {
                            continue;
                        };
                        if name.eq_ignore_ascii_case("content-length") {
                            content_length = value.trim().parse().expect("content length");
                        }
                    }
                    let mut body = vec![0; content_length];
                    stream.read_exact(&mut body).await.expect("body");
                    let _ = sender
                        .send(telemetry::Envelope::from_slice(&body).expect("valid envelope"));
                    let status: &[u8] = if answered.fetch_add(1, Ordering::Relaxed) < rejected {
                        b"HTTP/1.1 429 Too Many Requests\r\ncontent-length: 0\r\n\r\n"
                    } else {
                        b"HTTP/1.1 202 Accepted\r\ncontent-length: 0\r\n\r\n"
                    };
                    stream.get_mut().write_all(status).await.expect("respond");
                }
            });
        }
    });
    (endpoint, receiver)
}

fn client() -> telemetry::ClientInfo {
    OssIdentity::new(InstallationId::now(), None)
        .client_info("9.9.9", &attribution::Attribution::detect(None))
        .expect("client")
}

fn query(name: &str) -> QueryEvent {
    QueryEvent::now(
        Some(QueryName::new(name).expect("query name")),
        CanonicalQuery::new(r#"{"queries":[],"returns":[]}"#).expect("query"),
        QueryType::Read,
        1,
        crate::query::RequestContext::default(),
        QueryOutcome::Succeeded {
            warnings: Vec::new(),
        },
        None,
    )
}

fn drain(received: &mut mpsc::UnboundedReceiver<telemetry::Envelope>) -> Vec<telemetry::Envelope> {
    std::iter::from_fn(|| received.try_recv().ok()).collect()
}

fn summaries(envelopes: &[telemetry::Envelope]) -> Vec<Value> {
    envelopes
        .iter()
        .flat_map(|envelope| &envelope.events)
        .filter(|event| event.name == "query.summary")
        .map(|event| event.properties.clone())
        .collect()
}

fn executions(envelopes: &[telemetry::Envelope]) -> usize {
    envelopes
        .iter()
        .flat_map(|envelope| &envelope.events)
        .filter(|event| event.name == "query.execute")
        .count()
}

#[tokio::test]
async fn summaries_are_cumulative_skip_idle_ticks_and_end_with_a_final_summary() {
    let (endpoint, mut received) = capture(0).await;
    let client = client();
    let started = start_with(
        Source::Server,
        client.clone(),
        endpoint,
        Some(ClusterId::new("cluster-1").expect("cluster ID")),
        Duration::from_millis(20),
    )
    .expect("loopback endpoint");
    for _ in 0..3 {
        assert!(started.recorder.record(query("find_users")));
    }

    let mut envelopes = Vec::new();
    while summaries(&envelopes).is_empty() {
        envelopes.push(received.recv().await.expect("envelope"));
    }
    assert_eq!(
        summaries(&envelopes),
        [json!({"queries": 3, "dropped_invalid": 0, "dropped_queue_full": 0})]
    );
    tokio::time::sleep(Duration::from_millis(1_500)).await;
    envelopes.extend(drain(&mut received));
    assert_eq!(summaries(&envelopes).len(), 1, "idle ticks send nothing");
    assert_eq!(executions(&envelopes), 3);

    assert!(started.recorder.record(query("find_users")));
    assert!(!started.recorder.record(query(&"n".repeat(20_000))));
    started.runtime.shutdown().await;
    envelopes.extend(drain(&mut received));
    assert_eq!(
        summaries(&envelopes).last(),
        Some(&json!({"queries": 5, "dropped_invalid": 1, "dropped_queue_full": 0}))
    );
    assert_eq!(executions(&envelopes), 4);
    assert!(envelopes.iter().all(|envelope| envelope.client == client));
    assert!(envelopes
        .iter()
        .flat_map(|envelope| &envelope.events)
        .filter(|event| event.name == "query.execute")
        .all(|event| event.properties["cluster_id"] == "cluster-1"));
}

#[tokio::test]
async fn final_summary_counts_events_a_full_queue_dropped() {
    let (endpoint, mut received) = capture(0).await;
    let started = start_with(Source::Embedded, client(), endpoint, None, SUMMARY_INTERVAL)
        .expect("loopback endpoint");
    // The current-thread runtime cannot drain the queue until this loop
    // yields, so exactly the queue capacity is accepted.
    let accepted = (0..1_500)
        .filter(|_| started.recorder.record(query("bulk")))
        .count();
    assert_eq!(accepted, 1_000);
    assert_eq!(started.recorder.counters().dropped_ingress_full, 500);

    started.runtime.shutdown().await;
    let envelopes = drain(&mut received);
    assert_eq!(
        envelopes[0].events[0].name, "query.summary",
        "the final summary leads the queued events"
    );
    assert_eq!(executions(&envelopes), 1_000);
    assert_eq!(
        summaries(&envelopes),
        [json!({"queries": 1_500, "dropped_invalid": 0, "dropped_queue_full": 500})]
    );
}

#[tokio::test]
async fn a_rejected_summary_is_resent_until_accepted() {
    let (endpoint, mut received) = capture(1).await;
    let started = start_with(
        Source::Server,
        client(),
        endpoint,
        None,
        Duration::from_millis(20),
    )
    .expect("loopback endpoint");
    assert!(started.recorder.record(query("find_users")));
    assert!(started.recorder.record(query("find_users")));

    // The first request, carrying the summary and both events, gets a 429;
    // the summary alone goes again once its retry time has passed.
    let rejected = received.recv().await.expect("rejected envelope");
    assert_eq!(summaries(std::slice::from_ref(&rejected)).len(), 1);
    assert_eq!(executions(&[rejected]), 2);
    let resent = received.recv().await.expect("resent summary");
    assert_eq!(
        summaries(std::slice::from_ref(&resent)),
        [json!({"queries": 2, "dropped_invalid": 0, "dropped_queue_full": 0})]
    );
    assert_eq!(executions(std::slice::from_ref(&resent)), 0);
    let accepted = resent.events[0].event_id.clone();
    started.runtime.shutdown().await;
    let after = drain(&mut received);
    assert!(
        after
            .iter()
            .flat_map(|envelope| &envelope.events)
            .all(|event| event.event_id != accepted),
        "an accepted summary is not sent again"
    );
    assert_eq!(
        summaries(&after),
        [json!({"queries": 2, "dropped_invalid": 0, "dropped_queue_full": 0})],
        "shutdown sends the final counts once"
    );
}

#[tokio::test]
async fn an_unaccepted_summary_rides_with_events_but_waits_to_go_alone() {
    let (endpoint, mut received) = capture(u64::MAX).await;
    let started = start_with(Source::Server, client(), endpoint, None, SUMMARY_INTERVAL)
        .expect("loopback endpoint");
    started.runtime.recorder.set_summary(
        MetricsCounterSnapshot {
            emitted_events: 7,
            ..MetricsCounterSnapshot::default()
        }
        .summary_event()
        .expect("summary"),
    );
    let first = received.recv().await.expect("first attempt");
    assert_eq!(summaries(&[first]).len(), 1);
    tokio::time::sleep(Duration::from_millis(2_500)).await;
    assert!(
        drain(&mut received).is_empty(),
        "an endpoint that refuses is not retried every flush"
    );

    assert!(started.recorder.record(query("find_users")));
    let with_events = received.recv().await.expect("events with the summary");
    assert_eq!(with_events.events[0].name, "query.summary");
    assert_eq!(executions(&[with_events]), 1);
    drop(started.runtime);
}

#[tokio::test]
async fn sessions_without_queries_send_nothing() {
    let (endpoint, mut received) = capture(0).await;
    let started = start_with(
        Source::Embedded,
        client(),
        endpoint,
        None,
        Duration::from_millis(10),
    )
    .expect("loopback endpoint");
    tokio::time::sleep(Duration::from_millis(100)).await;
    started.runtime.shutdown().await;
    assert!(drain(&mut received).is_empty());
}

#[tokio::test]
async fn dropping_the_runtime_stops_summaries() {
    let identity = OssIdentity::new(InstallationId::now(), None);
    let started = start(Source::Embedded, "9.9.9", &identity, "http://127.0.0.1:9")
        .expect("loopback endpoint");
    let summaries = started.runtime.summaries.abort_handle();
    drop(started.runtime);
    tokio::time::timeout(Duration::from_secs(1), async {
        while !summaries.is_finished() {
            tokio::task::yield_now().await;
        }
    })
    .await
    .expect("summary task stops with its runtime");
}

#[test]
fn rejects_sources_without_query_events() {
    assert!(matches!(
        start_with(
            Source::Cli,
            client(),
            "http://127.0.0.1:9",
            None,
            SUMMARY_INTERVAL
        ),
        Err(TransportConfigError::InvalidSource)
    ));
}

#[test]
fn summary_counts_saturate() {
    let snapshot = MetricsCounterSnapshot {
        emitted_events: u64::MAX,
        dropped_invalid_events: 1,
        dropped_ingress_full: 1,
    };
    assert_eq!(snapshot.queries(), u64::MAX);
    assert_eq!(
        snapshot.summary_event().expect("summary").properties,
        json!({"queries": u64::MAX, "dropped_invalid": 1, "dropped_queue_full": 1})
    );
}

#[test]
fn cluster_identity_uses_only_the_environment_contract() {
    assert_eq!(
        cluster_id_from_env_value(Ok("cluster-1".to_owned())).expect("valid cluster environment"),
        Some(ClusterId::new("cluster-1").expect("cluster ID"))
    );
    assert_eq!(
        cluster_id_from_env_value(Err(std::env::VarError::NotPresent))
            .expect("missing cluster environment"),
        None
    );
    assert!(matches!(
        cluster_id_from_env_value(Ok(" cluster-1".to_owned())),
        Err(TransportConfigError::Query(
            super::super::ValidationError::InvalidContextId("cluster_id")
        ))
    ));
    assert!(matches!(
        cluster_id_from_env_value(Err(std::env::VarError::NotUnicode(
            std::ffi::OsString::new()
        ))),
        Err(TransportConfigError::InvalidClusterIdEncoding)
    ));
}
