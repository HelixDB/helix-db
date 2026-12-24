//! Crash-safety paths against an in-process Helix server (memory storage):
//! the lease, the in-transaction fence, checkpoint settling, reconcile on
//! resume, and dead-lettering. Neo4j is replaced by a fake [`RangeSource`]
//! (snapshot) or by planned steps (replay).

use std::collections::BTreeMap;
use std::num::{NonZeroU64, NonZeroUsize};
use std::sync::atomic::{AtomicBool, AtomicU64, Ordering};
use std::sync::Arc;
use std::time::Duration;

use futures::StreamExt;
use helix_ast::prelude::{g, write_batch, IndexSpec, Predicate, PropertyValue, QueryRequest};
use serde_json::Value;
use tokio::io::{AsyncReadExt, AsyncWriteExt};

use crate::cdc::{Applier, Pending};
use crate::indexes::{self, Ensurer};
use crate::lease::{Lease, LeaseError};
use crate::migrate;
use crate::model::{Endpoint, LabelPolicy, NodeRecord, Properties, RelRecord, NEO4J_ID};
use crate::requests::{self, Fence, Seen, Step};
use crate::sink::{Idempotence, SendError, Sink, SinkConfig};
use crate::snapshot::{self, Ctx, Kind, Probe, RangeSource, Rows, Tuning};
use crate::source::SourceIndex;
use crate::state::{
    ChangeCapture, IndexMirror, MigrationState, MirroredBuild, Phase, RangeProgress, FORMAT,
};
use crate::stats::Stats;
use crate::value::VectorPolicy;

const KEY: &str = "neo4j";

/// A free loopback address for one test server. Test processes run side by
/// side (nextest), and a port freed here could be taken by another process
/// before the server binds it; on Linux every `127.0.0.0/8` address is
/// loopback, so each server gets an address of its own, derived from the pid.
/// Elsewhere (macOS) this falls back to `127.0.0.1`.
fn private_addr() -> std::net::SocketAddr {
    static NEXT: AtomicU64 = AtomicU64::new(0);
    let pid = std::process::id();
    let n = NEXT.fetch_add(1, Ordering::Relaxed);
    let own = std::net::Ipv4Addr::new(
        127,
        1 + ((pid >> 8) % 254) as u8,
        (pid & 0xff) as u8,
        1 + (n % 254) as u8,
    );
    [own, std::net::Ipv4Addr::LOCALHOST]
        .into_iter()
        .find_map(|ip| std::net::TcpListener::bind((ip, 0)).ok()?.local_addr().ok())
        .expect("a free loopback port")
}

/// A Helix server on a free local port, stopped on drop.
struct Helix {
    url: String,
    stop: Option<tokio::sync::oneshot::Sender<()>>,
    thread: Option<std::thread::JoinHandle<()>>,
}

impl Helix {
    async fn start(name: &str) -> Self {
        Self::with_queue(name, db::config::IndexOperationQueueTuning::default()).await
    }

    async fn with_queue(
        name: &str,
        index_operation_queue: db::config::IndexOperationQueueTuning,
    ) -> Self {
        let http_addr = private_addr();
        let config = server::ServerConfig {
            http_addr,
            grpc_addr: "127.0.0.1:0".parse().unwrap(),
            db_path: format!("neo4j-migrate-{name}"),
            storage: server::StorageConfig::Memory,
            wal_flush_interval_ms: None,
            wal_flush_mode: db::config::WalFlushMode::default(),
            sst_compression: db::config::SstCompression::default(),
            vector_bulk_build_memory: db::config::VectorBulkBuildMemory::default(),
            index_operation_queue,
        };
        let (stop, stopped) = tokio::sync::oneshot::channel::<()>();
        let thread = std::thread::spawn(move || {
            tokio::runtime::Builder::new_multi_thread()
                .worker_threads(2)
                .enable_all()
                .build()
                .unwrap()
                .block_on(server::run_with_shutdown(config, async move {
                    let _ = stopped.await;
                }))
                .expect("helix server runs");
        });
        let helix = Self {
            url: format!("http://{http_addr}"),
            stop: Some(stop),
            thread: Some(thread),
        };
        let sink = helix.sink();
        for _ in 0..300 {
            if sink.ready().await {
                return helix;
            }
            tokio::time::sleep(Duration::from_millis(100)).await;
        }
        panic!("helix did not become ready");
    }

    fn sink(&self) -> Sink {
        sink_at(&self.url)
    }
}

impl Drop for Helix {
    fn drop(&mut self) {
        if let Some(stop) = self.stop.take() {
            let _ = stop.send(());
        }
        if let Some(thread) = self.thread.take() {
            let _ = thread.join();
        }
    }
}

fn sink_at(url: &str) -> Sink {
    Sink::new(SinkConfig {
        url: url.to_string(),
        api_key: None,
        database_id: None,
        gzip: false,
        timeout: Duration::from_secs(30),
        retry_budget: Duration::from_secs(60),
    })
    .unwrap()
}

async fn acquire(sink: &Sink, key: &str) -> anyhow::Result<Lease> {
    let (_done, stop) = tokio::sync::watch::channel(false);
    Ok(Lease::acquire(sink, key, stop)
        .await?
        .expect("no stop requested"))
}

/// A leased sink with the migration indexes for `labels` and `types`.
async fn leased(helix: &Helix, labels: &[&str], types: &[&str]) -> (Sink, Arc<Lease>) {
    let sink = helix.sink();
    let mut ensurer = Ensurer::default();
    ensurer.ensure_state_index(&sink).await.unwrap();
    ensurer
        .ensure_targets(
            &sink,
            &labels.iter().map(|l| l.to_string()).collect(),
            &types.iter().map(|t| t.to_string()).collect(),
        )
        .await
        .unwrap();
    let lease = Arc::new(acquire(&sink, KEY).await.unwrap());
    sink.set_lease(lease.clone());
    (sink, lease)
}

fn node(id: &str, label: &str) -> NodeRecord {
    NodeRecord {
        element_id: id.to_string(),
        labels: vec![label.to_string()],
        properties: Properties::from([("name".to_string(), PropertyValue::String(id.into()))]),
    }
}

fn rel(id: &str, from: &NodeRecord, to: &NodeRecord) -> RelRecord {
    let end = |n: &NodeRecord| Endpoint {
        element_id: n.element_id.clone(),
        labels: n.labels.clone(),
    };
    RelRecord {
        element_id: id.to_string(),
        rel_type: "KNOWS".to_string(),
        start: end(from),
        end: end(to),
        properties: Properties::from([("w".to_string(), PropertyValue::I64(1))]),
    }
}

fn policy() -> LabelPolicy {
    LabelPolicy::new(vec![], "Node".into())
}

fn state(node_ranges: u64) -> MigrationState {
    MigrationState {
        format: FORMAT,
        source_database_id: "db".into(),
        capture: ChangeCapture::Cdc { start: "C0".into() },
        range_size: NonZeroU64::new(10).unwrap(),
        phase: Phase::Nodes,
        nodes: RangeProgress::new(node_ranges * 10, NonZeroU64::new(10).unwrap()),
        rels: RangeProgress::new(node_ranges * 10, NonZeroU64::new(10).unwrap()),
        indexes: IndexMirror::Pending,
        labels: policy(),
        vectors: VectorPolicy::new(0),
    }
}

async fn count_nodes(sink: &Sink, label: &str) -> u64 {
    let response = sink
        .send(&requests::count_nodes(label), false)
        .await
        .unwrap();
    response["count"].as_u64().unwrap()
}

async fn count_edges(sink: &Sink, rel_type: &str) -> u64 {
    let response = sink
        .send(&requests::count_edges(rel_type), false)
        .await
        .unwrap();
    response["count"].as_u64().unwrap()
}

/// `(checkpoint document, cursor)` as stored.
async fn stored(sink: &Sink) -> (Option<MigrationState>, Option<String>) {
    let response = sink.send(&requests::read_state(KEY), false).await.unwrap();
    let row = &response["state"][0];
    (
        row["state"]
            .as_str()
            .map(|text| MigrationState::from_json(text).unwrap()),
        row["cdc_cursor"].as_str().map(str::to_string),
    )
}

async fn lease_row(sink: &Sink) -> Value {
    sink.send_unfenced(&requests::read_lease(KEY), false)
        .await
        .unwrap()
}

/// Take the lease from whoever holds it, without waiting: what a successor
/// does once the old heartbeat is stale.
async fn take_over(sink: &Sink, owner: &str) {
    let row = lease_row(sink).await;
    let seen = Seen::Heartbeat {
        owner: row["heartbeat"][0]["owner"].as_str().map(str::to_string),
        heartbeat_ms: row["heartbeat"][0]["heartbeat_ms"].as_i64(),
    };
    let response = sink
        .send_unfenced(&requests::take_lease(KEY, owner, 1, &seen), true)
        .await
        .unwrap();
    assert_eq!(response["held"], 1, "{response}");
}

fn node_id(value: &Value) -> Option<u64> {
    value.as_u64().or_else(|| value.as_str()?.parse().ok())
}

async fn assert_no_fence_garbage(sink: &Sink) {
    assert_eq!(count_nodes(sink, requests::FENCE_LABEL).await, 0);
    assert_eq!(count_edges(sink, requests::FENCE_LABEL).await, 0);
}

// --- lease ------------------------------------------------------------------

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn stop_interrupts_a_lease_wait_without_disturbing_the_holder() {
    let helix = Helix::start("stop-lease-wait").await;
    let (sink, holder) = leased(&helix, &[], &[]).await;
    let (signal, stop) = tokio::sync::watch::channel(false);
    let waiting = Lease::acquire(&sink, KEY, stop);
    tokio::pin!(waiting);
    assert!(
        tokio::time::timeout(Duration::from_millis(200), &mut waiting)
            .await
            .is_err()
    );
    signal.send(true).unwrap();
    assert!(tokio::time::timeout(Duration::from_secs(2), waiting)
        .await
        .expect("stop must interrupt the heartbeat wait")
        .unwrap()
        .is_none());
    holder.renew(&sink).await.unwrap();
    assert_eq!(lease_row(&sink).await["lease"][0]["owner"], holder.owner());
}

/// Start two acquirers together; exactly one gets the lease, the other keeps
/// waiting for it to expire.
async fn race(sink: &Sink) {
    let a = tokio::spawn({
        let sink = sink.clone();
        async move { acquire(&sink, KEY).await }
    });
    let b = tokio::spawn({
        let sink = sink.clone();
        async move { acquire(&sink, KEY).await }
    });
    let (winner, loser) = match futures::future::select(a, b).await {
        futures::future::Either::Left(won) | futures::future::Either::Right(won) => won,
    };
    let winner = winner.unwrap().unwrap();
    tokio::time::sleep(Duration::from_secs(3)).await;
    assert!(!loser.is_finished(), "both acquirers got the lease");
    loser.abort();
    let row = lease_row(sink).await;
    assert_eq!(row["lease"][0]["owner"], winner.owner(), "{row}");
    assert_eq!(row["heartbeat"][0]["owner"], winner.owner(), "{row}");
    // The winner can write; the loser never could.
    winner.renew(sink).await.unwrap();
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn simultaneous_starts_on_a_fresh_checkpoint_elect_one_owner() {
    let helix = Helix::start("race-fresh").await;
    let sink = helix.sink();
    Ensurer::default().ensure_state_index(&sink).await.unwrap();
    race(&sink).await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn simultaneous_takeovers_of_a_stale_lease_elect_one_owner() {
    let helix = Helix::start("race-stale").await;
    let sink = helix.sink();
    Ensurer::default().ensure_state_index(&sink).await.unwrap();
    // A dead owner whose heartbeat is from 1970.
    let response = sink
        .send_unfenced(&requests::take_lease(KEY, "dead", 0, &Seen::Nothing), true)
        .await
        .unwrap();
    assert_eq!(response["held"], 1);
    race(&sink).await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_take_against_a_changed_heartbeat_takes_nothing() {
    let helix = Helix::start("cas").await;
    let sink = helix.sink();
    Ensurer::default().ensure_state_index(&sink).await.unwrap();
    let first = acquire(&sink, KEY).await.unwrap();
    let stale = Seen::Heartbeat {
        owner: Some(first.owner().to_string()),
        heartbeat_ms: Some(1),
    };
    let response = sink
        .send_unfenced(&requests::take_lease(KEY, "late", 2, &stale), true)
        .await
        .unwrap();
    assert_eq!(response["held"], 0, "{response}");
    // A second fresh-start take changes nothing either.
    let response = sink
        .send_unfenced(&requests::take_lease(KEY, "late", 2, &Seen::Nothing), true)
        .await
        .unwrap();
    assert_eq!(response["held"], 0, "{response}");
    assert_eq!(lease_row(&sink).await["lease"][0]["owner"], first.owner());
    first.renew(&sink).await.unwrap();
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_first_take_that_hits_the_unique_index_waits_instead_of_failing() {
    let helix = Helix::start("unique-take").await;
    let sink = helix.sink();
    Ensurer::default().ensure_state_index(&sink).await.unwrap();
    let node = |label: &str, props: Vec<(&str, PropertyValue)>| {
        QueryRequest::write(write_batch().var_as("n", g().add_n(label, props)))
    };
    // What a racing first take leaves visible: its lease node, before the
    // heartbeat this run reads.
    sink.send_unfenced(
        &node(
            requests::LEASE_LABEL,
            vec![
                (requests::STATE_KEY, PropertyValue::String(KEY.into())),
                ("owner", PropertyValue::String("other".into())),
            ],
        ),
        true,
    )
    .await
    .unwrap();
    let acquiring = tokio::spawn({
        let sink = sink.clone();
        async move { acquire(&sink, KEY).await }
    });
    tokio::time::sleep(Duration::from_secs(2)).await;
    assert!(
        !acquiring.is_finished(),
        "a lost first take must not fail the run"
    );
    // The other run's heartbeat appears, long stale: this run takes over.
    sink.send_unfenced(
        &node(
            requests::HEARTBEAT_LABEL,
            vec![
                (requests::STATE_KEY, PropertyValue::String(KEY.into())),
                ("owner", PropertyValue::String("other".into())),
                ("heartbeat_ms", PropertyValue::I64(0)),
            ],
        ),
        true,
    )
    .await
    .unwrap();
    let lease = tokio::time::timeout(Duration::from_secs(20), acquiring)
        .await
        .expect("acquired after the heartbeat appeared")
        .unwrap()
        .unwrap();
    assert_eq!(lease_row(&sink).await["lease"][0]["owner"], lease.owner());
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_released_lease_is_taken_at_once() {
    let helix = Helix::start("release").await;
    let sink = helix.sink();
    Ensurer::default().ensure_state_index(&sink).await.unwrap();
    let first = acquire(&sink, KEY).await.unwrap();
    first.release(&sink).await.unwrap();
    let second = tokio::time::timeout(Duration::from_secs(10), acquire(&sink, KEY))
        .await
        .expect("a released lease needs no wait")
        .unwrap();
    assert_eq!(lease_row(&sink).await["lease"][0]["owner"], second.owner());
    assert!(matches!(first.renew(&sink).await, Err(LeaseError::Lost)));
}

// --- the in-transaction fence --------------------------------------------------

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn every_fenced_write_of_a_deposed_owner_commits_nothing() {
    let helix = Helix::start("fence").await;
    let (sink, lease) = leased(&helix, &["Doc"], &["KNOWS"]).await;
    let fence = lease.fence();
    let (a, b) = (node("a", "Doc"), node("b", "Doc"));
    sink.send(
        &requests::create_nodes(&fence, &policy(), &[a.clone(), b.clone()]),
        true,
    )
    .await
    .unwrap();
    let mut first = state(1);
    first.nodes.done.insert(0);
    sink.send(
        &requests::write_state(&fence, &first.to_json(), Some("C1")),
        true,
    )
    .await
    .unwrap();
    take_over(&helix.sink(), "successor").await;

    // The deposed run still believes its lease is valid. A raw sink (no
    // lease check) shows the transaction itself refuses every write.
    let raw = helix.sink();
    let ids = {
        let response = sink
            .send(
                &requests::resolve_nodes(&BTreeMap::from([(
                    "Doc".to_string(),
                    vec!["a".to_string(), "b".to_string()],
                )])),
                false,
            )
            .await
            .unwrap();
        let rows = response["l0"].as_array().unwrap().clone();
        let id = |eid: &str| {
            rows.iter()
                .find(|r| r[NEO4J_ID] == eid)
                .and_then(|r| node_id(&r["$id"]))
                .unwrap()
        };
        (id("a"), id("b"))
    };
    let knows = rel("r1", &a, &b);
    let stale_writes = [
        requests::create_nodes(&fence, &policy(), &[node("c", "Doc")]),
        requests::create_edges(&fence, &[(&knows, ids.0, ids.1)], false),
        requests::create_edges(&fence, &[(&knows, ids.0, ids.1)], true),
        requests::replay(
            &fence,
            &[Step::DropNode {
                label: "Doc".into(),
                element_id: "a".into(),
            }],
            Some("C0"),
        ),
        requests::replay(
            &fence,
            &[Step::DropNode {
                label: "Doc".into(),
                element_id: "b".into(),
            }],
            None,
        ),
        requests::reject(&fence, "C0", "[]", "stale"),
        requests::write_state(&fence, &state(1).to_json(), Some("C0")),
    ];
    for request in &stale_writes {
        let refused = raw
            .send_bytes(Sink::encode(request), true, Idempotence::ReconcileFirst)
            .await
            .unwrap_err();
        assert!(
            refused
                .to_string()
                .contains("requires at least one target vertex"),
            "{refused:?}"
        );
    }
    assert_eq!(count_nodes(&raw, "Doc").await, 2);
    assert_eq!(count_edges(&raw, "KNOWS").await, 0);
    assert_eq!(count_nodes(&raw, requests::REJECTED_LABEL).await, 0);
    // The checkpoint did not roll back: still range 0 done, cursor C1.
    let (doc, cursor) = stored(&raw).await;
    assert_eq!(doc.unwrap().nodes.done.len(), 1);
    assert_eq!(cursor.as_deref(), Some("C1"));
    assert_no_fence_garbage(&raw).await;

    // Through the leased sink the refusal is reported as a lost lease, and
    // every later write stops before it is sent.
    let refused = sink.send(&stale_writes[6], true).await.unwrap_err();
    assert_eq!(refused, SendError::LeaseLost);
    let refused = sink
        .send_bytes(
            Sink::encode(&stale_writes[0]),
            false,
            Idempotence::ReconcileFirst,
        )
        .await
        .unwrap_err();
    assert_eq!(refused, SendError::LeaseLost);
    assert!(matches!(lease.renew(&sink).await, Err(LeaseError::Lost)));
}

/// An HTTP/1.1 proxy in front of Helix that intercepts queries whose body
/// contains `marker` while `hold` is set. By default the sink retries them.
struct Proxy {
    url: String,
    hold: Arc<AtomicBool>,
    refused: Arc<AtomicU64>,
}

impl Proxy {
    async fn start(target: &str, marker: &'static str) -> Self {
        Self::with_reply(target, marker, (503,
            br#"{"error":"writer_mode_required","msg":"held by the test proxy","retryable":true}"#,
        )).await
    }

    /// Keep an operation in flight until the test releases status reads.
    async fn running_build(target: &str) -> Self {
        let proxy = Self::with_reply(
            target,
            "neo4j_migrate_index_status",
            (200, br#"{"op":{"status":"running"}}"#),
        )
        .await;
        proxy.hold.store(true, Ordering::SeqCst);
        proxy
    }

    async fn with_reply(target: &str, marker: &'static str, reply: (u16, &'static [u8])) -> Self {
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let url = format!("http://{}", listener.local_addr().unwrap());
        let hold = Arc::new(AtomicBool::new(false));
        let refused = Arc::new(AtomicU64::new(0));
        let target = target.to_string();
        let (hold_task, refused_task) = (hold.clone(), refused.clone());
        tokio::spawn(async move {
            let client = reqwest::Client::new();
            loop {
                let Ok((socket, _)) = listener.accept().await else {
                    return;
                };
                let (client, target) = (client.clone(), target.clone());
                let (hold, refused) = (hold_task.clone(), refused_task.clone());
                tokio::spawn(async move {
                    let _ =
                        proxy_connection(socket, &client, &target, marker, &hold, &refused, reply)
                            .await;
                });
            }
        });
        Self { url, hold, refused }
    }
}

async fn proxy_connection(
    mut socket: tokio::net::TcpStream,
    client: &reqwest::Client,
    target: &str,
    marker: &str,
    hold: &AtomicBool,
    refused: &AtomicU64,
    intercept: (u16, &[u8]),
) -> std::io::Result<()> {
    let mut buffer = Vec::new();
    loop {
        let head_end = loop {
            if let Some(end) = buffer.windows(4).position(|w| w == b"\r\n\r\n") {
                break end + 4;
            }
            let mut chunk = [0u8; 8192];
            let read = socket.read(&mut chunk).await?;
            if read == 0 {
                return Ok(());
            }
            buffer.extend_from_slice(&chunk[..read]);
        };
        let head = String::from_utf8_lossy(&buffer[..head_end]).to_string();
        let mut lines = head.split("\r\n");
        let mut request_line = lines.next().unwrap_or_default().split(' ');
        let (method, path) = (
            request_line.next().unwrap_or_default().to_string(),
            request_line.next().unwrap_or_default().to_string(),
        );
        let headers: Vec<(String, String)> = lines
            .filter_map(|line| {
                let (name, value) = line.split_once(':')?;
                Some((name.trim().to_ascii_lowercase(), value.trim().to_string()))
            })
            .collect();
        let length: usize = headers
            .iter()
            .find(|(name, _)| name == "content-length")
            .and_then(|(_, value)| value.parse().ok())
            .unwrap_or(0);
        while buffer.len() < head_end + length {
            let mut chunk = [0u8; 65536];
            let read = socket.read(&mut chunk).await?;
            if read == 0 {
                return Ok(());
            }
            buffer.extend_from_slice(&chunk[..read]);
        }
        let body = buffer[head_end..head_end + length].to_vec();
        buffer.drain(..head_end + length);
        let held = hold.load(Ordering::SeqCst) && String::from_utf8_lossy(&body).contains(marker);
        let (status, reply) = match held {
            true => {
                refused.fetch_add(1, Ordering::SeqCst);
                (intercept.0, intercept.1.to_vec())
            }
            false => {
                let mut forward = client.request(
                    method
                        .parse::<reqwest::Method>()
                        .unwrap_or(reqwest::Method::GET),
                    format!("{target}{path}"),
                );
                for (name, value) in &headers {
                    if name == "content-type" || name.starts_with("x-helix-") {
                        forward = forward.header(name, value);
                    }
                }
                match forward.body(body).send().await {
                    Ok(response) => {
                        let status = response.status().as_u16();
                        (status, response.bytes().await.unwrap_or_default().to_vec())
                    }
                    Err(_) => return Ok(()),
                }
            }
        };
        let head = format!(
            "HTTP/1.1 {status} X\r\ncontent-type: application/json\r\ncontent-length: {}\r\n\r\n",
            reply.len()
        );
        socket.write_all(head.as_bytes()).await?;
        socket.write_all(&reply).await?;
    }
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_takeover_during_retries_refuses_the_resend() {
    let helix = Helix::start("mid-retry").await;
    let proxy = Proxy::start(&helix.url, "neo4j_migrate_nodes").await;
    // Migrator A talks to Helix through the proxy.
    let a_sink = sink_at(&proxy.url);
    let mut ensurer = Ensurer::default();
    ensurer.ensure_state_index(&a_sink).await.unwrap();
    ensurer
        .ensure_targets(&a_sink, &["Doc".to_string()].into(), &Default::default())
        .await
        .unwrap();
    let lease = Arc::new(acquire(&a_sink, KEY).await.unwrap());
    a_sink.set_lease(lease.clone());
    let fence = lease.fence();

    proxy.hold.store(true, Ordering::SeqCst);
    let write = tokio::spawn({
        let a_sink = a_sink.clone();
        let body = Sink::encode(&requests::create_nodes(
            &fence,
            &policy(),
            &[node("x", "Doc")],
        ));
        async move {
            a_sink
                .send_bytes(body, false, Idempotence::ReconcileFirst)
                .await
        }
    });
    // A is retrying a retryable refusal.
    for _ in 0..100 {
        if proxy.refused.load(Ordering::SeqCst) >= 2 {
            break;
        }
        tokio::time::sleep(Duration::from_millis(100)).await;
    }
    assert!(proxy.refused.load(Ordering::SeqCst) >= 2, "A never retried");
    // B takes over while A waits between attempts; then A's resend arrives.
    take_over(&helix.sink(), "B").await;
    proxy.hold.store(false, Ordering::SeqCst);
    let result = tokio::time::timeout(Duration::from_secs(30), write)
        .await
        .expect("A's resend finishes")
        .unwrap();
    assert_eq!(result.unwrap_err(), SendError::LeaseLost);
    let raw = helix.sink();
    assert_eq!(count_nodes(&raw, "Doc").await, 0);
    assert_no_fence_garbage(&raw).await;
    assert_eq!(lease_row(&raw).await["lease"][0]["owner"], "B");
}

// --- snapshot ---------------------------------------------------------------------

/// A Neo4j stand-in: nodes by internal id, relationships by the internal ids
/// of their start and end nodes.
struct FakeSource {
    nodes: Vec<(u64, NodeRecord)>,
    rels: Vec<([u64; 2], RelRecord)>,
}

impl RangeSource for FakeSource {
    async fn node_range(&self, lo: u64, hi: u64) -> anyhow::Result<Rows<(u64, NodeRecord)>> {
        let rows: Vec<_> = self
            .nodes
            .iter()
            .filter(|(id, _)| (lo..hi).contains(id))
            .map(|row| Ok(row.clone()))
            .collect();
        Ok(futures::stream::iter(rows).boxed())
    }

    async fn rel_range(&self, lo: u64, hi: u64) -> anyhow::Result<Rows<(RelRecord, [u64; 2])>> {
        let rows: Vec<_> = self
            .rels
            .iter()
            .filter(|(ends, _)| (lo..hi).contains(&ends[0]))
            .map(|(ends, r)| Ok((r.clone(), *ends)))
            .collect();
        Ok(futures::stream::iter(rows).boxed())
    }
}

/// 40 nodes (ids 0..40, ranges of 10) in a ring of `KNOWS` relationships.
fn graph() -> FakeSource {
    let nodes: Vec<(u64, NodeRecord)> = (0..40)
        .map(|i| {
            (
                i,
                node(&format!("n{i}"), if i % 2 == 0 { "Doc" } else { "Person" }),
            )
        })
        .collect();
    let rels = (0..40)
        .map(|i| {
            let (from, to) = (&nodes[i as usize].1, &nodes[((i + 1) % 40) as usize].1);
            ([i, (i + 1) % 40], rel(&format!("r{i}"), from, to))
        })
        .collect();
    FakeSource { nodes, rels }
}

fn ctx(sink: &Sink, fence: Fence, source: FakeSource, durable: bool) -> Arc<Ctx<FakeSource>> {
    Arc::new(Ctx {
        source,
        sink: sink.clone(),
        fence,
        policy: policy(),
        stats: Arc::new(Stats::default()),
        node_ids: crate::node_ids::NodeIds::new(40, ["Doc".to_string(), "Person".to_string()]),
        tuning: Tuning {
            concurrency: NonZeroUsize::new(3).unwrap(),
            batch_bytes: NonZeroUsize::new(8 << 20).unwrap(),
            batch_rows: NonZeroUsize::new(4).unwrap(),
            durable,
            checkpoint_every: Duration::from_millis(50),
        },
    })
}

/// Every element id of `ids` exists exactly once under `rel_type`.
async fn assert_edges_once(sink: &Sink, rel_type: &str, ids: Vec<String>) {
    let response = sink
        .send(&requests::fetch_edges(rel_type, ids.clone()), false)
        .await
        .unwrap();
    let mut found: Vec<String> = crate::sink::column_strings(&response["rows"], NEO4J_ID);
    found.sort();
    let mut expected = ids;
    expected.sort();
    assert_eq!(found, expected);
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn settle_reruns_a_range_whose_fast_bulk_write_was_lost() {
    let helix = Helix::start("settle").await;
    let (sink, lease) = leased(&helix, &["Doc"], &[]).await;
    let fence = lease.fence();
    let mut progress = state(2);
    sink.send(
        &requests::write_state(&fence, &progress.to_json(), Some("C0")),
        true,
    )
    .await
    .unwrap();
    let range = |r: u64| [node(&format!("a{r}"), "Doc"), node(&format!("b{r}"), "Doc")];
    for r in 0..2 {
        sink.send_bytes(
            Sink::encode(&requests::create_nodes(&fence, &policy(), &range(r))),
            false,
            Idempotence::ReconcileFirst,
        )
        .await
        .unwrap();
    }
    // A Helix restart dropped range 1's newest acknowledged write.
    sink.send(
        &QueryRequest::write(
            write_batch().var_as(
                "gone",
                g().n_with_label_where(
                    "Doc",
                    Predicate::eq(NEO4J_ID, PropertyValue::String("b1".into())),
                )
                .drop(),
            ),
        ),
        true,
    )
    .await
    .unwrap();
    let probe = |id: &str| Probe {
        label: "Doc".into(),
        element_id: id.into(),
    };
    let lost = snapshot::settle(
        &sink,
        &fence,
        Kind::Nodes,
        &mut progress,
        vec![(0, vec![probe("b0")]), (1, vec![probe("b1")])],
    )
    .await
    .unwrap();
    assert_eq!(lost, vec![1]);
    let (doc, _) = stored(&sink).await;
    let done = doc.unwrap().nodes.done;
    assert!(done.contains(0) && !done.contains(1), "{done:?}");

    // Ranges without probes (durable writes) are done as acknowledged.
    let lost = snapshot::settle(&sink, &fence, Kind::Nodes, &mut progress, vec![(1, vec![])])
        .await
        .unwrap();
    assert!(lost.is_empty());
    assert!(stored(&sink).await.0.unwrap().nodes.complete());
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn resume_reconciles_partial_ranges_below_dispatched_without_duplicates() {
    let helix = Helix::start("resume").await;
    let (sink, lease) = leased(&helix, &["Doc", "Person"], &["KNOWS"]).await;
    let fence = lease.fence();
    let source = graph();
    // A killed run left range 0 half written, range 1 whole, and some of
    // range 0's relationships; ranges 0-1 were dispatched, none checkpointed.
    let partial: Vec<NodeRecord> = source.nodes[..5]
        .iter()
        .chain(&source.nodes[10..20])
        .map(|(_, n)| n.clone())
        .collect();
    sink.send(&requests::create_nodes(&fence, &policy(), &partial), true)
        .await
        .unwrap();
    let mut progress = state(4);
    progress.nodes.dispatched = 2;
    progress.rels.dispatched = 1;
    let (stop_tx, stop) = tokio::sync::watch::channel(false);
    let first = ctx(&sink, fence.clone(), graph(), false);
    assert!(
        snapshot::run(first.clone(), Kind::Nodes, &mut progress, stop.clone())
            .await
            .unwrap()
    );
    assert_eq!(count_nodes(&sink, "Doc").await, 20);
    assert_eq!(count_nodes(&sink, "Person").await, 20);
    assert!(first.stats.reconciled_rows_skipped.load(Ordering::Relaxed) >= 15);

    // Write range 0's first relationships as a killed run would have.
    let resolved = sink
        .send(
            &requests::resolve_nodes(&BTreeMap::from([
                ("Doc".to_string(), vec!["n0".to_string(), "n2".to_string()]),
                (
                    "Person".to_string(),
                    vec!["n1".to_string(), "n3".to_string()],
                ),
            ])),
            false,
        )
        .await
        .unwrap();
    let id = |eid: &str| {
        ["l0", "l1"]
            .iter()
            .flat_map(|l| resolved[*l].as_array().cloned().unwrap_or_default())
            .find(|r| r[NEO4J_ID] == eid)
            .and_then(|r| node_id(&r["$id"]))
            .unwrap()
    };
    let (r0, r1, r2) = (&source.rels[0].1, &source.rels[1].1, &source.rels[2].1);
    sink.send(
        &requests::create_edges(
            &fence,
            &[
                (r0, id("n0"), id("n1")),
                (r1, id("n1"), id("n2")),
                (r2, id("n2"), id("n3")),
            ],
            false,
        ),
        true,
    )
    .await
    .unwrap();
    assert!(snapshot::run(first, Kind::Rels, &mut progress, stop)
        .await
        .unwrap());
    drop(stop_tx);
    assert_eq!(count_edges(&sink, "KNOWS").await, 40);
    assert_edges_once(&sink, "KNOWS", (0..40).map(|i| format!("r{i}")).collect()).await;
    let (doc, _) = stored(&sink).await;
    let doc = doc.unwrap();
    assert!(doc.nodes.complete() && doc.rels.complete());
}

/// Relationship endpoints the node snapshot created come from the node id
/// table: a run that copied the nodes looks none up. A process started after
/// the node snapshot (a restart) has an empty table, looks every endpoint up,
/// and still writes each relationship once.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn relationship_endpoints_skip_lookups_only_in_the_run_that_created_them() {
    let (_stop_tx, stop) = tokio::sync::watch::channel(false);
    let lookups = |ctx: &Ctx<FakeSource>| ctx.stats.endpoint_lookups.load(Ordering::Relaxed);

    let helix = Helix::start("endpoints-fresh").await;
    let (sink, lease) = leased(&helix, &["Doc", "Person"], &["KNOWS"]).await;
    let mut progress = state(4);
    let fresh = ctx(&sink, lease.fence(), graph(), true);
    assert!(
        snapshot::run(fresh.clone(), Kind::Nodes, &mut progress, stop.clone())
            .await
            .unwrap()
    );
    assert!(
        snapshot::run(fresh.clone(), Kind::Rels, &mut progress, stop.clone())
            .await
            .unwrap()
    );
    assert_eq!(lookups(&fresh), 0);
    assert_edges_once(&sink, "KNOWS", (0..40).map(|i| format!("r{i}")).collect()).await;
    assert_eq!(fresh.stats.rels_missing_endpoint.load(Ordering::Relaxed), 0);

    let helix = Helix::start("endpoints-resumed").await;
    let (sink, lease) = leased(&helix, &["Doc", "Person"], &["KNOWS"]).await;
    let mut progress = state(4);
    let first = ctx(&sink, lease.fence(), graph(), true);
    assert!(
        snapshot::run(first.clone(), Kind::Nodes, &mut progress, stop.clone())
            .await
            .unwrap()
    );
    drop(first);
    let resumed = ctx(&sink, lease.fence(), graph(), true);
    assert!(
        snapshot::run(resumed.clone(), Kind::Rels, &mut progress, stop)
            .await
            .unwrap()
    );
    // Every node is an endpoint; batches look each of theirs up once.
    assert!(lookups(&resumed) >= 40, "{}", lookups(&resumed));
    assert_edges_once(&sink, "KNOWS", (0..40).map(|i| format!("r{i}")).collect()).await;
    assert_eq!(
        resumed.stats.rels_missing_endpoint.load(Ordering::Relaxed),
        0
    );
}

// --- replay -------------------------------------------------------------------------

fn doc_upsert(id: usize, dims: usize) -> Step {
    let props = Properties::from([
        (
            NEO4J_ID.to_string(),
            PropertyValue::String(format!("d{id}")),
        ),
        (
            "embedding".to_string(),
            PropertyValue::F32Array(vec![0.5; dims]),
        ),
    ]);
    Step::UpsertNode {
        label: "Doc".into(),
        element_id: format!("d{id}"),
        create: props.clone(),
        set: props,
        remove: vec![],
    }
}

/// A leased replay target with a 4-dimension vector index on `Doc.embedding`.
async fn replay_target(name: &str) -> (Helix, Sink, Arc<Lease>) {
    let helix = Helix::start(name).await;
    let (sink, lease) = leased(&helix, &["Doc"], &[]).await;
    let spec = IndexSpec::NodeVector {
        label: "Doc".into(),
        property: "embedding".into(),
        dimension: NonZeroUsize::new(4).unwrap(),
        metric: helix_ast::prelude::VectorDistanceMetric::Cosine,
        tenant_property: None,
    };
    if let Some(op) = indexes::create(&sink, spec).await.unwrap() {
        indexes::wait(&sink, &op).await.unwrap();
    }
    sink.send(
        &requests::write_state(&lease.fence(), &state(1).to_json(), Some("C0")),
        true,
    )
    .await
    .unwrap();
    (helix, sink, lease)
}

async fn dead_letters(sink: &Sink) -> Vec<Value> {
    let response = sink
        .send(
            &QueryRequest::read(
                helix_ast::prelude::read_batch()
                    .var_as(
                        "rows",
                        g().n_with_label(requests::REJECTED_LABEL)
                            .value_map(Some(vec!["cursor", "steps", "error"])),
                    )
                    .returning(["rows"]),
            ),
            false,
        )
        .await
        .unwrap();
    response["rows"].as_array().cloned().unwrap_or_default()
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn small_events_apply_with_their_cursor() {
    let (_helix, sink, lease) = replay_target("replay-small").await;
    let fence = lease.fence();
    let stats = Stats::default();
    let applier = Applier {
        sink: &sink,
        fence: &fence,
        stats: &stats,
    };
    let events = vec![
        Pending {
            cursor: "C1".into(),
            steps: vec![doc_upsert(1, 4)],
        },
        Pending {
            cursor: "C2".into(),
            steps: vec![doc_upsert(2, 4)],
        },
    ];
    applier.flush(&events).await.unwrap();
    // Replaying the same events again changes nothing.
    applier.flush(&events).await.unwrap();
    assert_eq!(count_nodes(&sink, "Doc").await, 2);
    assert_eq!(stored(&sink).await.1.as_deref(), Some("C2"));
    // A refused small event is dead-lettered and the cursor moves past it.
    applier
        .flush(&[Pending {
            cursor: "C3".into(),
            steps: vec![doc_upsert(3, 3)],
        }])
        .await
        .unwrap();
    assert_eq!(stored(&sink).await.1.as_deref(), Some("C3"));
    assert_eq!(dead_letters(&sink).await.len(), 1);
}

/// One event too big for one transaction (two chunks), refused for the value
/// of step `bad_step`: the whole event is dead-lettered and the cursor moves on.
async fn chunked_event_is_dead_lettered(name: &str, bad_step: usize) {
    let (_helix, sink, lease) = replay_target(name).await;
    let fence = lease.fence();
    let stats = Stats::default();
    let applier = Applier {
        sink: &sink,
        fence: &fence,
        stats: &stats,
    };
    let steps: Vec<Step> = (0..1500)
        .map(|i| doc_upsert(i, if i == bad_step { 3 } else { 4 }))
        .collect();
    let event = Pending {
        cursor: "C1".into(),
        steps,
    };
    applier.flush(std::slice::from_ref(&event)).await.unwrap();
    assert_eq!(stored(&sink).await.1.as_deref(), Some("C1"));
    assert_eq!(stats.cdc_rejected.load(Ordering::Relaxed), 1);
    let letters = dead_letters(&sink).await;
    assert_eq!(letters.len(), 1, "{letters:?}");
    assert_eq!(letters[0]["cursor"], "C1");
    let steps = letters[0]["steps"].as_str().unwrap();
    // The record holds the whole event, not just the refused chunk.
    assert!(
        steps.contains("\"d0\""),
        "{}",
        steps.chars().take(200).collect::<String>()
    );
    assert!(letters[0]["error"].as_str().unwrap().contains("vector"));
    // Replay continues after it.
    applier
        .flush(&[Pending {
            cursor: "C2".into(),
            steps: vec![doc_upsert(5000, 4)],
        }])
        .await
        .unwrap();
    assert_eq!(stored(&sink).await.1.as_deref(), Some("C2"));
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_chunked_event_refused_in_an_early_chunk_is_dead_lettered_whole() {
    chunked_event_is_dead_lettered("chunk-early", 10).await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_chunked_event_refused_in_its_last_chunk_is_dead_lettered_whole() {
    chunked_event_is_dead_lettered("chunk-last", 1400).await;
}

// --- mirrored index builds ---------------------------------------------------

fn index_deadline() -> tokio::time::Instant {
    tokio::time::Instant::now() + Duration::from_secs(60)
}

fn doc_vector_index() -> SourceIndex {
    SourceIndex::Vector {
        label: "Doc".into(),
        property: "embedding".into(),
        dimensions: 4,
        similarity: "cosine".into(),
    }
}

async fn operation_status(sink: &Sink, operation_id: &str) -> String {
    let response = sink
        .send(&requests::index_operation(operation_id), false)
        .await
        .unwrap();
    indexes::find_str(&response, "status")
        .unwrap_or_else(|| panic!("no status in {response}"))
        .to_string()
}

/// Poll until the operation reaches `status`.
async fn await_status(sink: &Sink, operation_id: &str, status: &str) {
    let deadline = std::time::Instant::now() + Duration::from_secs(60);
    loop {
        let current = operation_status(sink, operation_id).await;
        if current == status {
            return;
        }
        assert!(
            std::time::Instant::now() < deadline,
            "operation {operation_id} is {current}, never {status}"
        );
        tokio::time::sleep(Duration::from_millis(50)).await;
    }
}

/// Write Doc nodes with vectors of these lengths (no vector index yet, so
/// every length is accepted).
async fn write_docs(sink: &Sink, lease: &Lease, dims: &[usize]) {
    let fence = lease.fence();
    let stats = Stats::default();
    let applier = Applier {
        sink,
        fence: &fence,
        stats: &stats,
    };
    let events: Vec<Pending> = dims
        .iter()
        .enumerate()
        .map(|(i, &dims)| Pending {
            cursor: format!("C{i}"),
            steps: vec![doc_upsert(i, dims)],
        })
        .collect();
    applier.flush(&events).await.unwrap();
}

/// Seed a checkpoint just after catch-up and before a simulated restart.
async fn cdc_checkpoint(
    sink: &Sink,
    fence: &Fence,
    indexes: IndexMirror,
    cursor: &str,
) -> MigrationState {
    let mut checkpoint = state(1);
    checkpoint.phase = Phase::Cdc;
    checkpoint.indexes = indexes;
    sink.send(
        &requests::write_state(fence, &checkpoint.to_json(), Some(cursor)),
        true,
    )
    .await
    .unwrap();
    checkpoint
}

/// The first run opts out while a submitted build is still running, then
/// dies. If the build blocks and fills its queue, only the checkpoint can
/// tell the next run which operation to abort before replaying the event.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn opting_out_keeps_an_unfinished_build_watchable_before_replay() {
    let queue = db::config::IndexOperationQueueTuning::default()
        .with_max_members(NonZeroU64::new(1).unwrap());
    let helix = Helix::with_queue("opt-out", queue).await;
    let (sink, lease) = leased(&helix, &["Doc"], &[]).await;
    let fence = lease.fence();
    write_docs(&sink, &lease, &[4, 3]).await;
    let spec = indexes::mirror_spec(&doc_vector_index()).unwrap();
    let id = indexes::create(&sink, spec.clone()).await.unwrap().unwrap();
    await_status(&sink, &id, "blocked").await;

    // Simulate a build that only blocks after the opt-out. Lookup by
    // definition, the queue, the checkpoint and the abort are all real.
    let proxy = Proxy::running_build(&helix.url).await;
    let plan = IndexMirror::Starting {
        specs: vec![
            spec.clone(),
            IndexSpec::node_equality("Doc", "not_submitted"),
        ],
    };
    let mut checkpoint = cdc_checkpoint(&sink, &fence, plan, "C1").await;
    let budget = Duration::from_secs(10);
    let mut builds = indexes::Builds::new(&checkpoint.indexes);
    builds.reattach(&sink_at(&proxy.url), budget).await.unwrap();
    assert_eq!(proxy.refused.load(Ordering::SeqCst), 1);
    migrate::disable_mirroring(&sink, &fence, &mut checkpoint, &builds)
        .await
        .unwrap();
    drop(builds);
    let (saved, cursor) = migrate::load_state(&sink, KEY).await.unwrap().unwrap();
    assert_eq!(cursor.as_deref(), Some("C1"));
    assert_eq!(
        saved.indexes,
        IndexMirror::DisabledWithBuilds {
            builds: vec![MirroredBuild {
                index: spec,
                operation_id: id.clone(),
            }],
            unresolved: vec![],
        }
    );
    // A second opt-out while status is still running retains the receipt.
    let mut repeat = indexes::Builds::new(&saved.indexes);
    repeat.reattach(&sink_at(&proxy.url), budget).await.unwrap();
    assert_eq!(repeat.disabled_checkpoint(), saved.indexes);

    let stats = Stats::default();
    let applier = Applier {
        sink: &sink,
        fence: &fence,
        stats: &stats,
    };
    let event = |i| Pending {
        cursor: format!("C{i}"),
        steps: vec![doc_upsert(i, 4)],
    };
    applier.flush(&[event(2)]).await.unwrap();
    let stuck = [event(3)];
    let err = applier.flush(&stuck).await.unwrap_err();
    assert_eq!(
        err.downcast_ref::<SendError>().and_then(SendError::code),
        Some("index_build_blocked"),
        "{err:#}"
    );

    let (restored, cursor) = migrate::load_state(&sink, KEY).await.unwrap().unwrap();
    assert_eq!(cursor.as_deref(), Some("C2"));
    let mut resumed = indexes::Builds::new(&restored.indexes);
    resumed.reattach(&sink, budget).await.unwrap();
    // Keep the receipt until a later status poll confirms the abort.
    assert_eq!(resumed.disabled_checkpoint(), saved.indexes);
    applier.flush(&stuck).await.unwrap();
    assert_eq!(stored(&sink).await.1.as_deref(), Some("C3"));
    resumed
        .wait(&sink, budget, Duration::from_millis(50))
        .await
        .unwrap();
    assert_eq!(operation_status(&sink, &id).await, "aborted");
    assert_eq!(resumed.disabled_checkpoint(), IndexMirror::Disabled);
}

/// Finalize must not claim a successful opt-out while handed-off builds
/// might still block writes. Once they settle it can skip conversion.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn disabled_cutover_waits_for_an_existing_build_and_preserves_it() {
    let helix = Helix::start("opt-out-cutover").await;
    let (sink, lease) = leased(&helix, &["Doc"], &[]).await;
    let spec = IndexSpec::node_equality("Doc", "key");
    let id = indexes::create(&sink, spec.clone()).await.unwrap().unwrap();
    let disabled = IndexMirror::DisabledWithBuilds {
        builds: vec![MirroredBuild {
            index: spec.clone(),
            operation_id: id.clone(),
        }],
        unresolved: vec![],
    };
    cdc_checkpoint(&sink, &lease.fence(), disabled, "C7").await;
    let proxy = Proxy::running_build(&helix.url).await;
    let err = migrate::prepare_cutover(&sink_at(&proxy.url), KEY, Duration::from_millis(500))
        .await
        .unwrap_err();
    assert!(
        matches!(err.downcast_ref(), Some(indexes::BuildError::Timeout(ids)) if ids.contains(&id)),
        "{err:#}"
    );
    await_status(&sink, &id, "succeeded").await;
    assert!(migrate::prepare_cutover(&sink, KEY, Duration::from_secs(5))
        .await
        .unwrap()
        .is_none());
    assert!(indexes::create(&sink, spec).await.unwrap().is_none());
    assert_eq!(stored(&sink).await.1.as_deref(), Some("C7"));
}

/// A run mirrors a vector index that source data blocks, checkpoints the
/// build and dies before its watcher looks. The restarted run's checkpoint
/// still names the build: re-attaching aborts it before replay resumes, and
/// its watch ends once the abort finishes.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_restart_reattaches_to_a_blocked_mirrored_build_and_aborts_it() {
    let helix = Helix::start("mirror-blocked").await;
    let (sink, lease) = leased(&helix, &["Doc"], &[]).await;
    write_docs(&sink, &lease, &[4, 3]).await;

    let builds = indexes::start_builds(
        &sink,
        indexes::mirror_spec(&doc_vector_index()),
        index_deadline(),
    )
    .await
    .unwrap();
    assert_eq!(builds.len(), 1, "{builds:?}");
    let operation_id = builds[0].operation_id.clone();
    await_status(&sink, &operation_id, "blocked").await;
    let mut first = state(1);
    first.phase = Phase::Cdc;
    first.indexes = IndexMirror::Started { builds };
    sink.send(
        &requests::write_state(&lease.fence(), &first.to_json(), Some("C9")),
        true,
    )
    .await
    .unwrap();
    // The first run "crashes": nothing watches the blocked build any more.

    let (resumed, _) = stored(&sink).await;
    let resumed = resumed.expect("checkpoint stored");
    assert_eq!(resumed.indexes, first.indexes);
    // An abort that never gets through is bounded, even on the initial
    // status pass and even with a much longer HTTP retry budget.
    let proxy = Proxy::start(&helix.url, "neo4j_migrate_abort_index").await;
    proxy.hold.store(true, Ordering::SeqCst);
    // Even a crash before saving the operation ID must find this blocked
    // build and try to unblock replay. The timeout must name the recovered ID.
    let mut watch = indexes::Builds::new(&IndexMirror::Starting {
        specs: vec![indexes::mirror_spec(&doc_vector_index()).unwrap()],
    });
    let err = watch
        .reattach(&sink_at(&proxy.url), Duration::from_secs(1))
        .await
        .unwrap_err();
    assert!(proxy.refused.load(Ordering::SeqCst) > 0);
    assert!(matches!(
        err.downcast_ref(),
        Some(indexes::BuildError::Timeout(_))
    ));
    assert!(err.to_string().contains(&operation_id));

    let mut watch = indexes::Builds::new(&resumed.indexes);
    let left = watch
        .reattach(&sink, Duration::from_secs(60))
        .await
        .unwrap();
    // Aborted before reattach returns, so before replay could hit it.
    assert_ne!(operation_status(&sink, &operation_id).await, "blocked");
    watch
        .wait(&sink, left, Duration::from_millis(50))
        .await
        .unwrap();
    assert_eq!(operation_status(&sink, &operation_id).await, "aborted");

    // A new finalize invocation must rediscover the abort from the original
    // checkpoint, including when it happens in the very first status pass.
    let mut cutover = indexes::Builds::new(&resumed.indexes);
    cutover
        .wait(&sink, Duration::from_secs(60), Duration::from_millis(50))
        .await
        .unwrap();
    for builds in [&watch, &cutover] {
        let err = builds.ensure_complete(&[]).unwrap_err();
        assert!(matches!(err, indexes::BuildError::Incomplete(_)));
        for detail in [&operation_id, "Doc", "embedding", "aborted"] {
            assert!(err.to_string().contains(detail), "{err}");
        }
    }

    // A retry follows changes to the source definition, including removal.
    let budget = Duration::from_secs(60);
    let every = Duration::from_millis(50);
    assert!(cutover.retry_specs(&[]).is_empty());
    let changed = SourceIndex::Vector {
        label: "Doc".into(),
        property: "embedding".into(),
        dimensions: 3,
        similarity: "euclidean".into(),
    };
    assert_eq!(
        cutover.retry_specs(std::slice::from_ref(&changed)),
        [indexes::mirror_spec(&changed).unwrap()]
    );

    // A restart during abort cleanup still sees a running operation.
    // The retry must wait to observe the abort before planning a replacement.
    write_docs(&sink, &lease, &[4, 4]).await;
    let proxy = Proxy::running_build(&helix.url).await;
    let mut retry = indexes::Builds::new(&resumed.indexes);
    let proxied = sink_at(&proxy.url);
    let schema = [doc_vector_index()];
    let plan = async {
        retry.wait(&proxied, budget, every).await.unwrap();
        retry.retry_specs(&schema)
    };
    tokio::pin!(plan);
    // Let the first running responses arrive without allowing the retry
    // to finish. Only after cleanup may it start a replacement.
    assert!(tokio::time::timeout(Duration::from_secs(1), &mut plan)
        .await
        .is_err());
    assert!(proxy.refused.load(Ordering::SeqCst) > 0);
    proxy.hold.store(false, Ordering::SeqCst);
    let replacement = indexes::start_builds(&sink, plan.await, index_deadline())
        .await
        .unwrap();
    assert_eq!(replacement.len(), 1);
    assert!(replacement.iter().all(|b| b.operation_id != operation_id));
    let mut repaired = indexes::Builds::new(&IndexMirror::Started {
        builds: replacement,
    });
    repaired
        .wait(&sink, Duration::from_secs(60), Duration::from_millis(50))
        .await
        .unwrap();
    repaired.ensure_complete(&[]).unwrap();
    assert!(indexes::start_builds(
        &sink,
        indexes::mirror_spec(&doc_vector_index()),
        index_deadline()
    )
    .await
    .unwrap()
    .is_empty());
}

/// `start_builds` converges on builds it already started (a crash between it and
/// the checkpoint reruns it), and a re-attached watch ends once every build
/// succeeded. Expired operation history leaves the index unverified.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn rerun_mirroring_converges_and_the_watch_ends_when_builds_succeed() {
    let helix = Helix::start("mirror-succeeds").await;
    let (sink, lease) = leased(&helix, &["Doc"], &[]).await;
    write_docs(&sink, &lease, &[4, 4, 4]).await;
    let indexes = [
        doc_vector_index(),
        SourceIndex::Range {
            label: "Doc".into(),
            property: "name".into(),
        },
    ];

    let builds = indexes::start_builds(
        &sink,
        indexes.iter().filter_map(indexes::mirror_spec),
        index_deadline(),
    )
    .await
    .unwrap();
    let again = indexes::start_builds(
        &sink,
        indexes.iter().filter_map(indexes::mirror_spec),
        index_deadline(),
    )
    .await
    .unwrap();
    assert!(
        again.iter().all(|build| builds.contains(build)),
        "{again:?} not within {builds:?}"
    );

    let mut tracked = builds.clone();
    tracked.push(MirroredBuild {
        index: IndexSpec::NodeEquality {
            label: "Gone".into(),
            property: "x".into(),
            unique: false,
        },
        operation_id: "00000000-0000-4000-8000-000000000000".into(),
    });
    let mut watch = indexes::Builds::new(&IndexMirror::Started { builds: tracked });
    watch
        .wait(&sink, Duration::from_secs(60), Duration::from_millis(50))
        .await
        .unwrap();
    let err = watch.ensure_complete(&[]).unwrap_err();
    assert!(matches!(err, indexes::BuildError::Incomplete(_)));
    assert!(err.to_string().contains("unverified"));
    assert!(err.to_string().contains("Gone"));
    assert!(!err.to_string().contains("Doc"));
    // The missing operation is no longer required by the source.
    assert!(watch.retry_specs(&indexes).is_empty());
    let retained = [SourceIndex::Range {
        label: "Gone".into(),
        property: "x".into(),
    }];
    let retried = watch.retry_specs(&retained);
    assert_eq!(retried, [indexes::mirror_spec(&retained[0]).unwrap()]);
    for build in &builds {
        assert_eq!(
            operation_status(&sink, &build.operation_id).await,
            "succeeded"
        );
    }
    // The healthy checkpoint can be checked repeatedly without new builds.
    for mirror in [IndexMirror::Started { builds }, IndexMirror::Pending] {
        let mut watch = indexes::Builds::new(&mirror);
        watch
            .wait(&sink, Duration::from_secs(60), Duration::from_millis(50))
            .await
            .unwrap();
        watch.ensure_complete(&[]).unwrap();
        assert_eq!(watch.disabled_checkpoint(), IndexMirror::Disabled);
    }
}

/// A successful conversion retires the plain index and its operation.
/// Rechecking the original checkpoint must still be safe after cutover.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn finalize_twice_rechecks_the_replacement_unique_index() {
    let helix = Helix::start("mirror-unique").await;
    let (sink, _lease) = leased(&helix, &["Doc"], &[]).await;
    let schema = [SourceIndex::Unique {
        label: "Doc".into(),
        property: "key".into(),
    }];
    let mirror = IndexMirror::Started {
        builds: indexes::start_builds(
            &sink,
            schema.iter().filter_map(indexes::mirror_spec),
            index_deadline(),
        )
        .await
        .unwrap(),
    };
    for _ in 0..2 {
        let mut watch = indexes::Builds::new(&mirror);
        watch
            .wait(&sink, Duration::from_secs(60), Duration::from_millis(50))
            .await
            .unwrap();
        // On the second pass the unique index is already live. Retrying
        // its retired plain index would cause index_definition_conflict.
        assert!(watch.retry_specs(&schema).is_empty());
        indexes::finalize(
            &sink,
            &watch,
            &schema,
            tokio::time::Instant::now() + Duration::from_secs(60),
        )
        .await
        .unwrap();
    }
}

/// A retry for a different index can conflict after a partial finalize.
/// Opting out then back in must not downgrade the converted constraint.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn re_enabling_mirroring_preserves_converted_constraints_only() {
    let helix = Helix::start("resume-unique").await;
    let (sink, _lease) = leased(&helix, &["Doc"], &[]).await;
    let schema = ["key", "other"].map(|property| SourceIndex::Unique {
        label: "Doc".into(),
        property: property.into(),
    });
    let plain = indexes::mirror_spec(&schema[0]).unwrap();
    let other = indexes::mirror_spec(&schema[1]).unwrap();
    let unique = IndexSpec::node_unique_equality("Doc", "key");
    let id = indexes::create(&sink, unique).await.unwrap().unwrap();
    indexes::wait(&sink, &id).await.unwrap();
    for mirror in [
        IndexMirror::Disabled,
        IndexMirror::Starting {
            specs: vec![plain.clone()],
        },
    ] {
        let builds = indexes::Builds::new(&mirror);
        let mut plan = vec![plain.clone(), other.clone()];
        builds
            .preserve_conversions(&sink, &schema, &mut plan, index_deadline())
            .await
            .unwrap();
        assert_eq!(plan, std::slice::from_ref(&other));
    }
    let range = SourceIndex::Range {
        label: "Doc".into(),
        property: "key".into(),
    };
    let mut plan = vec![plain.clone()];
    indexes::Builds::new(&IndexMirror::Disabled)
        .preserve_conversions(&sink, &[range], &mut plan, index_deadline())
        .await
        .unwrap();
    assert_eq!(plan, [plain]);
    assert_eq!(operation_status(&sink, &id).await, "succeeded");
}

/// A crash after a create retires a failed plain operation but happens
/// before the replacement ID is saved. The durable plan must reattach to
/// the replacement before deciding whether the unique conversion ran.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn interrupted_constraint_retry_recovers_its_replacement_and_cursor() {
    let helix = Helix::start("retry-crash").await;
    let (sink, lease) = leased(&helix, &["Doc"], &[]).await;
    let schema = [SourceIndex::Unique {
        label: "Doc".into(),
        property: "key".into(),
    }];
    let plain = indexes::mirror_spec(&schema[0]).unwrap();
    let old = IndexMirror::Started {
        builds: vec![MirroredBuild {
            index: plain.clone(),
            operation_id: "old".into(),
        }],
    };
    let proxy = Proxy::with_reply(
        "",
        "neo4j_migrate_index_status",
        (200, br#"{"op":{"status":"aborted"}}"#),
    )
    .await;
    proxy.hold.store(true, Ordering::SeqCst);
    let mut interrupted = indexes::Builds::new(&old);
    interrupted
        .wait(
            &sink_at(&proxy.url),
            Duration::from_secs(5),
            Duration::from_millis(50),
        )
        .await
        .unwrap();
    let specs = interrupted.retry_specs(&schema);
    assert_eq!(specs, std::slice::from_ref(&plain));
    cdc_checkpoint(&sink, &lease.fence(), IndexMirror::Starting { specs }, "C9").await;

    // Lose the receipt for the first create and resume from durable state.
    let id = indexes::create(&sink, plain.clone())
        .await
        .unwrap()
        .unwrap();
    let (stored_state, _) = stored(&sink).await;
    let mut resumed = stored_state.unwrap();
    let mut recovered = indexes::Builds::new(&resumed.indexes);
    let budget = Duration::from_secs(60);
    let every = Duration::from_millis(50);
    let proxy = Proxy::running_build(&helix.url).await;
    let held = sink_at(&proxy.url);
    recovered.reattach(&held, budget).await.unwrap();
    let err = recovered
        .wait(&held, Duration::from_millis(250), every)
        .await
        .unwrap_err();
    assert!(err.to_string().contains(&id), "{err}");
    recovered.wait(&sink, budget, every).await.unwrap();
    let specs = recovered.retry_specs(&schema);
    assert!(specs.is_empty());
    migrate::submit_builds(&sink, &lease.fence(), &mut resumed, specs, index_deadline())
        .await
        .unwrap();
    let (after, cursor) = stored(&sink).await;
    assert_eq!(cursor.as_deref(), Some("C9"));
    assert_eq!(after.as_ref(), Some(&resumed));
    assert!(matches!(resumed.indexes, IndexMirror::Started { .. }));
}

/// A rejected definition cannot prevent catch-up or stop the operator
/// from retiring it. The different, active Helix index stays untouched.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn reattaching_to_a_conflicting_plan_only_reads_the_exact_definition() {
    let (_helix, sink, lease) = replay_target("index-conflict").await;
    let proposed = SourceIndex::Vector {
        label: "Doc".into(),
        property: "embedding".into(),
        dimensions: 3,
        similarity: "cosine".into(),
    };
    let mut checkpoint = state(1);
    checkpoint.phase = Phase::Cdc;
    let fence = lease.fence();
    let specs = vec![indexes::mirror_spec(&proposed).unwrap()];
    let err = migrate::submit_builds(
        &sink,
        &fence,
        &mut checkpoint,
        specs.clone(),
        index_deadline(),
    )
    .await
    .unwrap_err();
    assert!(
        matches!(err.downcast_ref(), Some(indexes::BuildError::Incomplete(_))),
        "{err:#}"
    );
    let (stored_state, _) = stored(&sink).await;
    let mut checkpoint = stored_state.unwrap();
    let mut builds = indexes::Builds::new(&checkpoint.indexes);
    let budget = Duration::from_secs(60);
    builds.reattach(&sink, budget).await.unwrap();
    // The 4-dimensional index must not produce a receipt for 3 dimensions.
    assert_eq!(builds.retry_specs(&[proposed]), specs);
    // Replay can commit new events before the very same conflict recurs.
    builds
        .during_replay(&sink, write_docs(&sink, &lease, &[4, 4]))
        .await;
    let err = migrate::submit_builds(&sink, &fence, &mut checkpoint, specs, index_deadline())
        .await
        .unwrap_err();
    assert!(matches!(
        err.downcast_ref(),
        Some(indexes::BuildError::Incomplete(_))
    ));
    assert_eq!(stored(&sink).await.1.as_deref(), Some("C1"));
    let fresh = builds.retry_specs(&[]);
    assert!(fresh.is_empty());
    assert!(
        migrate::prepare_cutover(&sink, KEY, Duration::from_secs(10))
            .await
            .unwrap_err()
            .is::<indexes::BuildError>()
    );
    migrate::submit_builds(&sink, &fence, &mut checkpoint, fresh, index_deadline())
        .await
        .unwrap();
    assert!(
        indexes::create(&sink, indexes::mirror_spec(&doc_vector_index()).unwrap())
            .await
            .unwrap()
            .is_none()
    );
}

/// A checkpointed plan may never have reached Helix. Discovering it must
/// neither create a deleted index nor reserve the wrong similarity metric.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn retry_never_creates_a_removed_or_redefined_unsubmitted_index() {
    let helix = Helix::start("superseded-plan").await;
    let (sink, lease) = leased(&helix, &["Doc"], &[]).await;
    let cosine = indexes::mirror_spec(&doc_vector_index()).unwrap();
    let mut checkpoint = state(1);
    checkpoint.phase = Phase::Cdc;
    checkpoint.indexes = IndexMirror::Starting {
        specs: vec![cosine.clone()],
    };
    let mut watch = indexes::Builds::new(&checkpoint.indexes);
    let budget = Duration::from_secs(60);
    let every = Duration::from_millis(50);
    watch.reattach(&sink, budget).await.unwrap();
    assert!(watch.retry_specs(&[]).is_empty());
    let euclidean = SourceIndex::Vector {
        label: "Doc".into(),
        property: "embedding".into(),
        dimensions: 4,
        similarity: "euclidean".into(),
    };
    let fresh = watch.retry_specs(std::slice::from_ref(&euclidean));
    assert_eq!(fresh, [indexes::mirror_spec(&euclidean).unwrap()]);
    let missing = sink
        .send(&requests::index_build(cosine.clone()), false)
        .await
        .unwrap_err();
    assert_eq!(missing.code(), Some("index_not_found"));
    migrate::submit_builds(
        &sink,
        &lease.fence(),
        &mut checkpoint,
        fresh,
        index_deadline(),
    )
    .await
    .unwrap();
    let mut active = indexes::Builds::new(&checkpoint.indexes);
    active.wait(&sink, budget, every).await.unwrap();
    active.ensure_complete(&[]).unwrap();
    let wrong = sink
        .send(&requests::index_build(cosine), false)
        .await
        .unwrap_err();
    assert_eq!(wrong.code(), Some("index_not_found"));
}

/// A rolling upgrade can leave an older target with no receipt lookup.
/// Only that specific capability miss permits recovery without a receipt.
#[tokio::test]
async fn an_older_target_can_resume_without_creating_a_removed_index() {
    let proxy = Proxy::with_reply(
        "",
        "neo4j_migrate_index_build",
        (
            400,
            br#"{"error":"invalid_query_json","msg":"unknown variant `get_index_build`"}"#,
        ),
    )
    .await;
    proxy.hold.store(true, Ordering::SeqCst);
    let spec = indexes::mirror_spec(&doc_vector_index()).unwrap();
    let specs = vec![spec.clone(), IndexSpec::node_equality("Doc", "other")];
    let mut builds = indexes::Builds::new(&IndexMirror::Starting {
        specs: specs.clone(),
    });
    builds
        .reattach(&sink_at(&proxy.url), Duration::from_secs(5))
        .await
        .unwrap();
    assert_eq!(proxy.refused.load(Ordering::SeqCst), 1);
    assert!(builds.retry_specs(&[]).is_empty());
    let disabled = builds.disabled_checkpoint();
    assert_eq!(builds.retry_specs(&[doc_vector_index()]), [spec]);
    assert_eq!(
        disabled,
        IndexMirror::DisabledWithBuilds {
            builds: vec![],
            unresolved: specs,
        }
    );
    // An opt-out during a rolling upgrade must retry only the lookup.
    let upgraded = Proxy::with_reply(
        "",
        "neo4j_migrate_index_build",
        (
            404,
            br#"{"error":"index_not_found","msg":"never submitted"}"#,
        ),
    )
    .await;
    upgraded.hold.store(true, Ordering::SeqCst);
    let mut resumed = indexes::Builds::new(&disabled);
    resumed
        .reattach(&sink_at(&upgraded.url), Duration::from_secs(5))
        .await
        .unwrap();
    assert_eq!(upgraded.refused.load(Ordering::SeqCst), 2);
    assert_eq!(resumed.disabled_checkpoint(), IndexMirror::Disabled);

    let constraints = [
        SourceIndex::Unique {
            label: "Doc".into(),
            property: "key".into(),
        },
        doc_vector_index(),
    ];
    let mut plan = constraints
        .iter()
        .filter_map(indexes::mirror_spec)
        .collect();
    indexes::Builds::new(&IndexMirror::Disabled)
        .preserve_conversions(
            &sink_at(&proxy.url),
            &constraints,
            &mut plan,
            index_deadline(),
        )
        .await
        .unwrap();
    assert_eq!(plan, [indexes::mirror_spec(&doc_vector_index()).unwrap()]);

    // A Helix Cloud gateway wraps the same rejection in its own code.
    let cloud = Proxy::with_reply(
        "",
        "neo4j_migrate_index_build",
        (
            400,
            br#"{"error":"invalid_request","msg":"Invalid request: invalid query JSON: unknown variant `get_index_build`, expected one of `n`"}"#,
        ),
    )
    .await;
    cloud.hold.store(true, Ordering::SeqCst);
    let mut on_cloud = indexes::Builds::new(&disabled);
    on_cloud
        .reattach(&sink_at(&cloud.url), Duration::from_secs(5))
        .await
        .unwrap();
    assert_eq!(on_cloud.disabled_checkpoint(), disabled);

    // A different decoding error must not silently discard receipts.
    let invalid = Proxy::with_reply(
        "",
        "neo4j_migrate_index_build",
        (
            400,
            br#"{"error":"invalid_query_json","msg":"malformed definition"}"#,
        ),
    )
    .await;
    invalid.hold.store(true, Ordering::SeqCst);
    let err = builds
        .reattach(&sink_at(&invalid.url), Duration::from_secs(5))
        .await
        .unwrap_err();
    assert!(format!("{err:#}").contains("malformed definition"));
}

/// Time spent retrying a create is charged to the command. A timeout leaves
/// the intent recoverable and never lets finalize see a completed mirror.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_stalled_create_is_bounded_and_leaves_a_recoverable_plan() {
    let helix = Helix::start("create-timeout").await;
    let (sink, lease) = leased(&helix, &["Doc"], &[]).await;
    let proxy = Proxy::start(&helix.url, "neo4j_migrate_create_index").await;
    proxy.hold.store(true, Ordering::SeqCst);
    let mut checkpoint = state(1);
    checkpoint.phase = Phase::Cdc;
    let specs = vec![indexes::mirror_spec(&doc_vector_index()).unwrap()];
    let err = tokio::time::timeout(
        Duration::from_secs(5),
        migrate::submit_builds(
            &sink_at(&proxy.url),
            &lease.fence(),
            &mut checkpoint,
            specs.clone(),
            tokio::time::Instant::now() + Duration::from_secs(1),
        ),
    )
    .await
    .expect("bounded create")
    .unwrap_err();
    assert!(proxy.refused.load(Ordering::SeqCst) > 0);
    assert!(
        matches!(err.downcast_ref(), Some(indexes::BuildError::Timeout(_))),
        "{err:#}"
    );
    assert!(err.to_string().contains("embedding"));
    assert_eq!(
        stored(&sink).await.0.unwrap().indexes,
        IndexMirror::Starting { specs }
    );
    assert!(
        migrate::prepare_cutover(&sink, KEY, Duration::from_secs(10))
            .await
            .unwrap_err()
            .is::<indexes::BuildError>()
    );
}

/// Only a deliberate, post-catch-up opt-out can bypass index finalization.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn cutover_requires_a_finished_checkpoint_or_explicit_opt_out() {
    let helix = Helix::start("cutover-state").await;
    let (sink, lease) = leased(&helix, &[], &[]).await;
    let incomplete = |err: anyhow::Error| {
        assert!(
            matches!(err.downcast_ref(), Some(indexes::BuildError::Incomplete(_))),
            "{err}"
        );
    };
    incomplete(
        migrate::prepare_cutover(&sink, KEY, Duration::from_secs(10))
            .await
            .unwrap_err(),
    );
    let mut checkpoint = state(1);
    for (phase, indexes) in [
        (Phase::Nodes, IndexMirror::Disabled),
        (Phase::Cdc, IndexMirror::Pending),
        (Phase::Cdc, IndexMirror::Starting { specs: vec![] }),
        (Phase::Cdc, IndexMirror::Disabled),
        (Phase::Cdc, IndexMirror::Started { builds: vec![] }),
    ] {
        checkpoint.phase = phase;
        checkpoint.indexes = indexes;
        sink.send(
            &requests::write_state(&lease.fence(), &checkpoint.to_json(), Some("C9")),
            true,
        )
        .await
        .unwrap();
        let result = migrate::prepare_cutover(&sink, KEY, Duration::from_secs(10)).await;
        match (&checkpoint.phase, &checkpoint.indexes) {
            (Phase::Cdc, IndexMirror::Disabled) => assert!(result.unwrap().is_none()),
            (Phase::Cdc, IndexMirror::Started { .. }) => {
                assert_eq!(result.unwrap().as_ref(), Some(&checkpoint))
            }
            _ => incomplete(result.unwrap_err()),
        }
    }
}

fn keyed_doc(id: &str, key: i64) -> Step {
    let props = Properties::from([
        (NEO4J_ID.to_owned(), PropertyValue::String(id.into())),
        ("key".to_owned(), PropertyValue::I64(key)),
    ]);
    Step::UpsertNode {
        label: "Doc".into(),
        element_id: id.into(),
        create: props.clone(),
        set: props,
        remove: vec![],
    }
}

/// After a partial finalize, replay can see the new owner of a unique
/// value before it sees the old owner relinquish it. Recover in place.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn dropping_a_converted_index_unsticks_replay_and_finalize_rebuilds_it() {
    let helix = Helix::start("unique-replay").await;
    let (sink, lease) = leased(&helix, &["Doc"], &[]).await;
    let fence = lease.fence();
    let schema = [SourceIndex::Unique {
        label: "Doc".into(),
        property: "key".into(),
    }];
    let mut checkpoint = cdc_checkpoint(&sink, &fence, IndexMirror::Pending, "C0").await;
    sink.send(
        &requests::replay(&fence, &[keyed_doc("a", 1), keyed_doc("b", 2)], None),
        true,
    )
    .await
    .unwrap();
    migrate::submit_builds(
        &sink,
        &fence,
        &mut checkpoint,
        schema.iter().filter_map(indexes::mirror_spec).collect(),
        index_deadline(),
    )
    .await
    .unwrap();
    let budget = Duration::from_secs(30);
    let every = Duration::from_millis(50);
    let mut builds = indexes::Builds::new(&checkpoint.indexes);
    builds.wait(&sink, budget, every).await.unwrap();
    indexes::finalize(&sink, &builds, &schema, index_deadline())
        .await
        .unwrap();

    let stats = Stats::default();
    let applier = Applier {
        sink: &sink,
        fence: &fence,
        stats: &stats,
    };
    let moved = [Pending {
        cursor: "C1".into(),
        steps: vec![keyed_doc("a", 2), keyed_doc("b", 3)],
    }];
    let err = applier.flush(&moved).await.unwrap_err();
    assert_eq!(
        err.downcast_ref::<SendError>().and_then(SendError::code),
        Some("unique_constraint_violation"),
        "{err:#}"
    );
    let (restored, cursor) = migrate::load_state(&sink, KEY).await.unwrap().unwrap();
    assert_eq!(cursor.as_deref(), Some("C0"));
    assert_eq!(count_nodes(&sink, requests::REJECTED_LABEL).await, 0);

    let unique = IndexSpec::node_unique_equality("Doc", "key");
    let drop = sink
        .send(&requests::drop_index(unique.clone()), true)
        .await
        .unwrap();
    indexes::wait(&sink, indexes::find_str(&drop, "operation_id").unwrap())
        .await
        .unwrap();
    let mut resumed = indexes::Builds::new(&restored.indexes);
    resumed.reattach(&sink, budget).await.unwrap();
    applier.flush(&moved).await.unwrap();
    assert_eq!(stored(&sink).await.1.as_deref(), Some("C1"));
    resumed.wait(&sink, budget, every).await.unwrap();
    indexes::finalize(&sink, &resumed, &schema, index_deadline())
        .await
        .unwrap();
    assert!(indexes::create(&sink, unique).await.unwrap().is_none());
}

/// A unique build blocked by duplicate values is resumable by finalize
/// itself, even though its operation ID is outside the mirror checkpoint.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn finalize_retries_a_blocked_unique_build_after_data_repair() {
    let helix = Helix::start("unique-blocked").await;
    let (sink, lease) = leased(&helix, &["Doc"], &[]).await;
    let fence = lease.fence();
    sink.send(
        &requests::replay(&fence, &[keyed_doc("a", 1), keyed_doc("b", 1)], None),
        true,
    )
    .await
    .unwrap();
    let schema = [SourceIndex::Unique {
        label: "Doc".into(),
        property: "key".into(),
    }];
    let mut builds = indexes::Builds::new(&IndexMirror::Started {
        builds: indexes::start_builds(
            &sink,
            schema.iter().filter_map(indexes::mirror_spec),
            index_deadline(),
        )
        .await
        .unwrap(),
    });
    let budget = Duration::from_secs(60);
    builds
        .wait(&sink, budget, Duration::from_millis(50))
        .await
        .unwrap();
    let deadline = || tokio::time::Instant::now() + budget;
    let err = indexes::finalize(&sink, &builds, &schema, deadline())
        .await
        .unwrap_err();
    let Some(indexes::BuildError::Incomplete(detail)) = err.downcast_ref() else {
        panic!("{err:#}")
    };
    for expected in ["Doc", "key", "operation", "blocked"] {
        assert!(detail.contains(expected), "{detail}");
    }
    sink.send(&requests::replay(&fence, &[keyed_doc("b", 2)], None), true)
        .await
        .unwrap();
    indexes::finalize(&sink, &builds, &schema, deadline())
        .await
        .unwrap();
    assert!(indexes::create(
        &sink,
        IndexSpec::NodeEquality {
            label: "Doc".into(),
            property: "key".into(),
            unique: true,
        }
    )
    .await
    .unwrap()
    .is_none());
}

/// The unique build is in no checkpoint. If finalize gave up on it without
/// an abort, it would outlive a constraint the operator then removes.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_unique_build_finalize_gives_up_on_stops_rejecting_writes() {
    let helix = Helix::start("unique-abandoned").await;
    let (sink, lease) = leased(&helix, &["Doc"], &[]).await;
    let fence = lease.fence();
    let write = |id: &str| {
        let steps = [keyed_doc(id, 1)];
        let (sink, request) = (sink.clone(), requests::replay(&fence, &steps, None));
        async move { sink.send(&request, true).await }
    };
    write("a").await.unwrap();
    write("b").await.unwrap();
    let schema = [SourceIndex::Unique {
        label: "Doc".into(),
        property: "key".into(),
    }];
    let builds = indexes::Builds::new(&IndexMirror::Started { builds: vec![] });
    let err = indexes::finalize(&sink, &builds, &schema, index_deadline())
        .await
        .unwrap_err();
    assert!(
        matches!(err.downcast_ref(), Some(indexes::BuildError::Incomplete(detail))
            if detail.contains("aborted") && detail.contains("uniqueness_violation")),
        "{err:#}"
    );
    let unique = IndexSpec::node_unique_equality("Doc", "key");
    let gone = sink
        .send(&requests::index_build(unique), false)
        .await
        .unwrap_err();
    assert_eq!(gone.code(), Some("index_not_found"));

    // The operator drops the constraint in Neo4j instead of the duplicates.
    indexes::finalize(&sink, &builds, &[], index_deadline())
        .await
        .unwrap();
    write("c").await.unwrap();
}

/// Drop `work` once its abort of `index` is applied but not yet durable, as
/// a killed migrator would. Helix then never starts the cleanup by itself.
async fn stop_during_abort(sink: &Sink, index: IndexSpec, work: impl Future<Output = ()>) {
    let aborting = async {
        loop {
            let build = sink
                .send(&requests::index_build(index.clone()), false)
                .await;
            if build.is_ok_and(|build| {
                indexes::find_str(&build, "stage").is_some_and(|s| s.starts_with("aborting"))
            }) {
                return;
            }
        }
    };
    tokio::select! {
        () = aborting => {}
        () = work => panic!("{index:?} was never seen aborting"),
    }
}

/// `finalize` must finish what an interrupted one left behind: its index is
/// busy until the abort is cleaned up, and no other command need follow.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn finalize_recovers_from_a_stop_while_aborting_its_unique_build() {
    let helix = Helix::start("unique-interrupted").await;
    let (sink, lease) = leased(&helix, &["Doc"], &[]).await;
    let fence = lease.fence();
    let duplicates = requests::replay(&fence, &[keyed_doc("a", 1), keyed_doc("b", 1)], None);
    sink.send(&duplicates, true).await.unwrap();
    let schema = [SourceIndex::Unique {
        label: "Doc".into(),
        property: "key".into(),
    }];
    let builds = indexes::Builds::new(&IndexMirror::Started { builds: vec![] });
    let unique = IndexSpec::node_unique_equality("Doc", "key");
    stop_during_abort(&sink, unique.clone(), async {
        let _ = indexes::finalize(&sink, &builds, &schema, index_deadline()).await;
    })
    .await;

    let repair = requests::replay(&fence, &[keyed_doc("b", 2)], None);
    sink.send(&repair, true).await.unwrap();
    indexes::finalize(&sink, &builds, &schema, index_deadline())
        .await
        .unwrap();
    assert!(indexes::create(&sink, unique).await.unwrap().is_none());
}

/// The same stop while aborting a mirrored build: the next wait must see it
/// aborted instead of running out of budget.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn waiting_recovers_from_a_stop_while_aborting_a_mirrored_build() {
    let helix = Helix::start("mirror-interrupted").await;
    let (sink, lease) = leased(&helix, &["Doc"], &[]).await;
    write_docs(&sink, &lease, &[4, 3]).await;
    let vector = indexes::mirror_spec(&doc_vector_index()).unwrap();
    let mirror = IndexMirror::Started {
        builds: indexes::start_builds(&sink, [vector.clone()], index_deadline())
            .await
            .unwrap(),
    };
    let (budget, every) = (Duration::from_secs(60), Duration::from_millis(50));
    stop_during_abort(&sink, vector, async {
        let _ = indexes::Builds::new(&mirror)
            .wait(&sink, budget, every)
            .await;
    })
    .await;

    let mut resumed = indexes::Builds::new(&mirror);
    resumed.wait(&sink, budget, every).await.unwrap();
    let err = resumed.ensure_complete(&[doc_vector_index()]).unwrap_err();
    assert!(err.to_string().contains("aborted"), "{err}");
}

/// Index changes are not in CDC. Finalize must notice a definition no run
/// has mirrored, without creating it, and wait for one that still builds.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn finalize_requires_every_current_neo4j_index() {
    let helix = Helix::start("unmirrored").await;
    let (sink, lease) = leased(&helix, &["Doc"], &[]).await;
    write_docs(&sink, &lease, &[4, 3]).await;
    let range = SourceIndex::Range {
        label: "Doc".into(),
        property: "key".into(),
    };
    let mut builds = indexes::Builds::new(&IndexMirror::Started {
        builds: indexes::start_builds(&sink, indexes::mirror_spec(&range), index_deadline())
            .await
            .unwrap(),
    });
    builds
        .wait(&sink, Duration::from_secs(60), Duration::from_millis(50))
        .await
        .unwrap();
    let finalize = |sink: Sink, indexes: Vec<SourceIndex>| {
        let builds = &builds;
        async move { indexes::finalize(&sink, builds, &indexes, index_deadline()).await }
    };
    let incomplete = |result: anyhow::Result<()>, expected: &str| {
        let err = result.unwrap_err();
        assert!(
            matches!(err.downcast_ref(), Some(indexes::BuildError::Incomplete(detail))
                if detail.contains("embedding") && detail.contains(expected)),
            "{err:#}"
        );
    };
    finalize(sink.clone(), vec![range.clone()]).await.unwrap();

    let current = vec![range.clone(), doc_vector_index()];
    incomplete(
        finalize(sink.clone(), current.clone()).await,
        "retry-indexes",
    );
    let vector = indexes::mirror_spec(&doc_vector_index()).unwrap();
    let missing = sink
        .send(&requests::index_build(vector.clone()), false)
        .await
        .unwrap_err();
    assert_eq!(missing.code(), Some("index_not_found"));

    // A build outside the checkpoint counts only once it succeeds.
    let blocked = indexes::create(&sink, vector.clone()).await.unwrap();
    await_status(&sink, &blocked.unwrap(), "blocked").await;
    incomplete(finalize(sink.clone(), current.clone()).await, "aborted");
    write_docs(&sink, &lease, &[4, 4]).await;
    indexes::create(&sink, vector.clone()).await.unwrap();
    finalize(sink.clone(), current).await.unwrap();
    assert!(indexes::create(&sink, vector).await.unwrap().is_none());

    // The old definition is still active, but Neo4j now has another one.
    let redefined = SourceIndex::Vector {
        label: "Doc".into(),
        property: "embedding".into(),
        dimensions: 4,
        similarity: "euclidean".into(),
    };
    incomplete(
        finalize(sink.clone(), vec![range.clone(), redefined.clone()]).await,
        "Euclidean",
    );
    // A server without the lookup cannot tell, and must not block cutover.
    let older = Proxy::with_reply(
        &helix.url,
        "neo4j_migrate_index_build",
        (
            400,
            br#"{"error":"invalid_query_json","msg":"unknown variant `get_index_build`"}"#,
        ),
    )
    .await;
    older.hold.store(true, Ordering::SeqCst);
    finalize(sink_at(&older.url), vec![range, redefined])
        .await
        .unwrap();
}

/// A missing status must not count as success. Report both checkpoint IDs,
/// even if a transport retry prevents the second request from starting.
#[tokio::test]
async fn mirrored_wait_covers_missing_status_and_in_flight_retries() {
    let mirror = IndexMirror::Started {
        builds: [
            doc_vector_index(),
            SourceIndex::Fulltext {
                label: "Doc".into(),
                property: "content".into(),
            },
        ]
        .iter()
        .enumerate()
        .map(|(i, source)| MirroredBuild {
            index: indexes::mirror_spec(source).unwrap(),
            operation_id: format!("op-{i}"),
        })
        .collect(),
    };
    let marker = "neo4j_migrate_index_status";
    // Each poll asks about both builds. A missing status is asked for again,
    // though the create that wakes the index worker keeps failing. A refused
    // request is retried within its poll.
    for (proxy, requests) in [
        (
            Proxy::with_reply("", marker, (200, br#"{"op":{}}"#)).await,
            3,
        ),
        (Proxy::start("", marker).await, 1),
    ] {
        proxy.hold.store(true, Ordering::SeqCst);
        let sink = sink_at(&proxy.url);
        let mut watch = indexes::Builds::new(&mirror);
        // Replay remains independent of both the finite wait and the watcher.
        assert_eq!(
            watch.during_replay(&sink, async { "cursor" }).await,
            "cursor"
        );
        let err = tokio::time::timeout(
            Duration::from_secs(5),
            watch.wait(&sink, Duration::from_millis(500), Duration::from_millis(20)),
        )
        .await
        .expect("the watch must bound HTTP retries")
        .unwrap_err();
        assert!(proxy.refused.load(Ordering::SeqCst) >= requests);
        let indexes::BuildError::Timeout(pending) = err else {
            panic!("{err}")
        };
        for id in ["op-0", "op-1"] {
            assert!(pending.contains(id), "{pending}");
        }
        let IndexMirror::DisabledWithBuilds { builds, .. } = watch.disabled_checkpoint() else {
            panic!("unconfirmed operations must survive opt-out");
        };
        assert_eq!(IndexMirror::Started { builds }, mirror);
    }

    let proxy = Proxy::with_reply("", marker, (200, br#"{"op":{"status":"aborted"}}"#)).await;
    proxy.hold.store(true, Ordering::SeqCst);
    let sink = sink_at(&proxy.url);
    let mut watch = indexes::Builds::new(&mirror);
    watch.handoff(&sink).await;
    let err = indexes::finalize(
        &sink,
        &watch,
        &[],
        tokio::time::Instant::now() + Duration::from_secs(5),
    )
    .await
    .unwrap_err();
    let Some(indexes::BuildError::Incomplete(missing)) = err.downcast_ref() else {
        panic!("{err}")
    };
    for detail in ["op-0", "op-1", "embedding", "content", "aborted"] {
        assert!(missing.contains(detail), "{missing}");
    }
}
