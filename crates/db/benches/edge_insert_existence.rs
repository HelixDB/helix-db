//! Bulk edge inserts between nodes that carry large embeddings.
//!
//! Every edge insert proves both endpoints exist. Nodes here hold one
//! `BENCH_DIM`-wide `f32` embedding, so an endpoint read that loads the whole
//! node row is costly. Each round sends `BENCH_EDGES` edges in requests of
//! `BENCH_BATCH` edges from `concurrency` clients and reports edges per second
//! and per-request latency percentiles, in one of two request shapes:
//!
//! - `literal`: one `g().n(id(from)).add_e(T, id(to), props)` entry per edge;
//! - `for_each`: one `for_each_param` entry over `{f, t, p0}` rows.
//!
//! `cargo bench` measures. Under `cargo test`, which passes no `--bench`
//! flag, it runs one small smoke round per shape and fails on any request
//! error, so CI checks the fixture without timing it.
//!
//! Measurement configuration (environment):
//! - `BENCH_NODES` endpoint nodes, default 100000
//! - `BENCH_EDGES` edges per round, default 1000000
//! - `BENCH_BATCH` edges per request, default 1000
//! - `BENCH_DIM` embedding width, default 1536
//! - `BENCH_CONCURRENCY` comma-separated client counts, default `1,8`
//! - `BENCH_MODES` comma-separated subset of `literal,for_each`
//! - `BENCH_STORAGE` `memory` (default) or `disk`
//! - `BENCH_DISK_ROOT` directory for `disk`, default a temporary directory
//! - `BENCH_SETTLE_S` seconds to wait after loading nodes, so compaction of
//!   the load does not land in the first round, default 0
//!
//! On Linux each round also reports the process CPU time per thousand edges,
//! which background compaction disturbs less than wall-clock throughput.

use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::Arc;
use std::time::Instant;

use db::{HelixDB, HelixDbSource};
use helix_ast::prelude::*;

const EDGE_LABEL: &str = "LINKS";
const NODE_BATCH: usize = 200;

/// One measured request shape.
#[derive(Clone, Copy, Debug)]
enum Mode {
    Literal,
    ForEach,
}

impl Mode {
    fn parse(name: &str) -> Self {
        match name {
            "literal" => Self::Literal,
            "for_each" => Self::ForEach,
            other => panic!("unknown mode {other:?}; expected literal or for_each"),
        }
    }

    const fn name(self) -> &'static str {
        match self {
            Self::Literal => "literal",
            Self::ForEach => "for_each",
        }
    }

    /// One request creating an edge for each `(from, to, weight)`.
    fn request(self, edges: &[(u64, u64, i64)]) -> QueryRequest {
        match self {
            Self::Literal => QueryRequest::write(WriteBatch {
                entries: edges
                    .iter()
                    .map(|(from, to, weight)| {
                        BatchEntry::Query(Box::new(NamedQuery {
                            name: None,
                            condition: None,
                            root: g()
                                .n(NodeRef::id(*from))
                                .add_e(
                                    EDGE_LABEL,
                                    NodeRef::id(*to),
                                    vec![("w", PropertyValue::I64(*weight))],
                                )
                                .into_ast(),
                        }))
                    })
                    .collect(),
                returns: Vec::new(),
            }),
            Self::ForEach => {
                let body = WriteBatch {
                    entries: vec![BatchEntry::Query(Box::new(NamedQuery {
                        name: None,
                        condition: None,
                        root: g()
                            .n(NodeRef::param("f"))
                            .add_e(
                                EDGE_LABEL,
                                NodeRef::param("t"),
                                vec![("w", PropertyInput::param("p0"))],
                            )
                            .into_ast(),
                    }))],
                    returns: Vec::new(),
                };
                let rows = edges
                    .iter()
                    .map(|(from, to, weight)| {
                        QueryValue::Object(
                            [
                                ("f".to_string(), QueryValue::I64(id_i64(*from))),
                                ("t".to_string(), QueryValue::I64(id_i64(*to))),
                                ("p0".to_string(), QueryValue::I64(*weight)),
                            ]
                            .into_iter()
                            .collect(),
                        )
                    })
                    .collect();
                let row_type = ObjectFields::new([
                    ("f".to_string(), QueryParamType::I64),
                    ("t".to_string(), QueryParamType::I64),
                    ("p0".to_string(), QueryParamType::I64),
                ])
                .expect("row fields are distinct");
                QueryRequest::write(write_batch().for_each_param("rows", body))
                    .with_typed_parameter(
                        "rows",
                        QueryParamType::Array(Box::new(QueryParamType::Record(row_type))),
                        QueryValue::Array(rows),
                    )
                    .expect("rows match their declared type")
            }
        }
    }
}

fn id_i64(id: u64) -> i64 {
    i64::try_from(id).expect("node ids fit i64")
}

fn env_or<T: std::str::FromStr>(name: &str, default: T) -> T {
    std::env::var(name)
        .ok()
        .map(|value| {
            value
                .parse()
                .unwrap_or_else(|_| panic!("{name} must parse, got {value:?}"))
        })
        .unwrap_or(default)
}

fn env_list(name: &str, default: &str) -> Vec<String> {
    std::env::var(name)
        .unwrap_or_else(|_| default.to_string())
        .split(',')
        .map(str::trim)
        .filter(|item| !item.is_empty())
        .map(str::to_string)
        .collect()
}

/// A deterministic xorshift stream, so before/after runs insert the same edges.
fn next_random(state: &mut u64) -> u64 {
    *state ^= *state << 13;
    *state ^= *state >> 7;
    *state ^= *state << 17;
    *state
}

/// Process user plus system CPU time in clock ticks, where `/proc` has it.
fn cpu_ticks() -> Option<u64> {
    let stat = std::fs::read_to_string("/proc/self/stat").ok()?;
    // Fields after the parenthesized command name; utime and stime are the
    // 14th and 15th fields of the whole line.
    let mut fields = stat.rsplit_once(')')?.1.split_whitespace().skip(11);
    Some(fields.next()?.parse::<u64>().ok()? + fields.next()?.parse::<u64>().ok()?)
}

fn percentile(sorted: &[u32], fraction: f64) -> u32 {
    if sorted.is_empty() {
        return 0;
    }
    // Nearest-rank percentile; the cast is bounded by the slice length.
    let rank = ((sorted.len() as f64) * fraction).ceil() as usize;
    sorted[rank.clamp(1, sorted.len()) - 1]
}

/// Creates `count` embedding nodes from 8 clients and returns their ids.
async fn create_nodes(db: &Arc<HelixDB>, count: usize, dim: usize) -> Vec<u64> {
    let next = Arc::new(AtomicU64::new(0));
    let clients: Vec<_> = (0..8)
        .map(|_| {
            let db = Arc::clone(db);
            let next = Arc::clone(&next);
            tokio::spawn(async move {
                let mut ids = Vec::new();
                loop {
                    let start = usize::try_from(next.fetch_add(
                        u64::try_from(NODE_BATCH).expect("batch fits u64"),
                        Ordering::Relaxed,
                    ))
                    .expect("node index fits usize");
                    if start >= count {
                        return ids;
                    }
                    let end = (start + NODE_BATCH).min(count);
                    let entries = (start..end)
                        .map(|node| {
                            let embedding = (0..dim)
                                .map(|i| ((node * 31 + i) % 1009) as f32 / 1009.0)
                                .collect::<Vec<f32>>();
                            BatchEntry::Query(Box::new(NamedQuery {
                                name: Some(format!("n{node}")),
                                condition: None,
                                root: g()
                                    .add_n(
                                        "Doc",
                                        vec![
                                            ("key", PropertyValue::I64(id_i64(node as u64))),
                                            ("embedding", PropertyValue::from(embedding)),
                                        ],
                                    )
                                    .id()
                                    .into_ast(),
                            }))
                        })
                        .collect();
                    let returns = (start..end).map(|node| format!("n{node}")).collect();
                    let response = db
                        .query(QueryRequest::write(WriteBatch { entries, returns }))
                        .await
                        .expect("node batch is created");
                    ids.extend((start..end).map(|node| {
                        let value = &response[format!("n{node}")];
                        value
                            .as_u64()
                            .or_else(|| value.as_array()?.first()?.as_u64())
                            .unwrap_or_else(|| panic!("node {node} has one id, got {value}"))
                    }));
                }
            })
        })
        .collect();
    let mut ids = Vec::with_capacity(count);
    for client in clients {
        ids.extend(client.await.expect("node client joins"));
    }
    ids.sort_unstable();
    ids
}

/// Inserts `edges` edges between random `nodes` from `concurrency` clients;
/// returns the number of failed requests.
async fn run_round(
    db: &Arc<HelixDB>,
    nodes: &Arc<Vec<u64>>,
    mode: Mode,
    concurrency: usize,
    edges: usize,
    batch: usize,
    seed: u64,
) -> u64 {
    let batches = edges.div_ceil(batch);
    let next = Arc::new(AtomicU64::new(0));
    let started = Instant::now();
    let cpu_before = cpu_ticks();
    let clients: Vec<_> = (0..concurrency)
        .map(|_| {
            let db = Arc::clone(db);
            let nodes = Arc::clone(nodes);
            let next = Arc::clone(&next);
            tokio::spawn(async move {
                let mut latencies = Vec::new();
                let mut errors = 0_u64;
                let mut retries = 0_u64;
                loop {
                    let index = next.fetch_add(1, Ordering::Relaxed);
                    if index >= u64::try_from(batches).expect("batches fit u64") {
                        return (latencies, errors, retries);
                    }
                    let mut state =
                        seed ^ (index.wrapping_add(1)).wrapping_mul(0x9E37_79B9_7F4A_7C15);
                    let pairs = (0..batch)
                        .map(|i| {
                            let from =
                                nodes[(next_random(&mut state) % nodes.len() as u64) as usize];
                            let to = nodes[(next_random(&mut state) % nodes.len() as u64) as usize];
                            (from, to, i as i64)
                        })
                        .collect::<Vec<_>>();
                    let request = mode.request(&pairs);
                    let sent = Instant::now();
                    // Concurrent batches that pick the same `(from, to)` pair
                    // write the same pair row; the loser retries, as a client would.
                    loop {
                        match db.query(request.clone()).await {
                            Ok(_) => {
                                latencies.push(
                                    u32::try_from(sent.elapsed().as_micros()).unwrap_or(u32::MAX),
                                );
                                break;
                            }
                            Err(error) if error.is_transaction_conflict() => retries += 1,
                            Err(error) => {
                                if errors == 0 {
                                    eprintln!("edge batch failed: {error}");
                                }
                                errors += 1;
                                break;
                            }
                        }
                    }
                }
            })
        })
        .collect();
    let mut latencies = Vec::new();
    let mut errors = 0;
    let mut retries = 0;
    for client in clients {
        let (client_latencies, client_errors, client_retries) =
            client.await.expect("edge client joins");
        latencies.extend(client_latencies);
        errors += client_errors;
        retries += client_retries;
    }
    let elapsed = started.elapsed().as_secs_f64();
    let edges_done = latencies.len() * batch;
    // Linux reports CPU time in 100 Hz ticks.
    let cpu_ms_per_kedge = cpu_before
        .zip(cpu_ticks())
        .map_or(f64::NAN, |(before, after)| {
            (after - before) as f64 * 10.0 / (edges_done as f64 / 1000.0)
        });
    latencies.sort_unstable();
    println!(
        "mode={} concurrency={} batch={} requests={} edges_per_sec={:.0} cpu_ms_per_kedge={:.0} p50_ms={:.1} p99_ms={:.1} retries={} errors={}",
        mode.name(),
        concurrency,
        batch,
        latencies.len(),
        edges_done as f64 / elapsed,
        cpu_ms_per_kedge,
        f64::from(percentile(&latencies, 0.50)) / 1000.0,
        f64::from(percentile(&latencies, 0.99)) / 1000.0,
        retries,
        errors,
    );
    errors
}

fn main() {
    let measuring = std::env::args().any(|arg| arg == "--bench");
    let (nodes, edges, batch, dim, settle) = if measuring {
        (
            env_or("BENCH_NODES", 100_000_usize),
            env_or("BENCH_EDGES", 1_000_000_usize),
            env_or("BENCH_BATCH", 1_000_usize),
            env_or("BENCH_DIM", 1536_usize),
            env_or("BENCH_SETTLE_S", 0_u64),
        )
    } else {
        (200, 400, 100, 8, 0)
    };
    let concurrency: Vec<usize> = env_list("BENCH_CONCURRENCY", "1,8")
        .iter()
        .map(|value| value.parse().expect("BENCH_CONCURRENCY holds integers"))
        .collect();
    let modes: Vec<Mode> = env_list("BENCH_MODES", "literal,for_each")
        .iter()
        .map(|name| Mode::parse(name))
        .collect();
    let storage = std::env::var("BENCH_STORAGE").unwrap_or_else(|_| "memory".to_string());
    let temporary = (storage == "disk" && std::env::var_os("BENCH_DISK_ROOT").is_none())
        .then(|| tempfile::tempdir().expect("bench disk root"));
    let source = match storage.as_str() {
        "disk" => HelixDbSource::Disk {
            root: temporary.as_ref().map_or_else(
                || {
                    std::env::var_os("BENCH_DISK_ROOT")
                        .expect("disk root")
                        .into()
                },
                |root| root.path().to_path_buf(),
            ),
            database: "edge-insert-existence".to_string(),
        },
        "memory" => HelixDbSource::InMemory {
            database: "edge-insert-existence".to_string(),
        },
        other => panic!("unknown BENCH_STORAGE {other:?}; expected memory or disk"),
    };

    let runtime = tokio::runtime::Builder::new_multi_thread()
        .enable_all()
        .build()
        .expect("bench runtime starts");
    runtime.block_on(async {
        let db = Arc::new(HelixDB::open(source).await.expect("database opens"));
        let started = Instant::now();
        let ids = Arc::new(create_nodes(&db, nodes, dim).await);
        println!(
            "setup storage={storage} nodes={nodes} dim={dim} edges={edges} batch={batch} node_load_s={:.1} workers={}",
            started.elapsed().as_secs_f64(),
            std::thread::available_parallelism().map_or(0, usize::from),
        );
        tokio::time::sleep(std::time::Duration::from_secs(settle)).await;
        let mut seed = 0x5EED_u64;
        for mode in &modes {
            for &clients in &concurrency {
                seed = seed.wrapping_add(1);
                let errors = run_round(&db, &ids, *mode, clients, edges, batch, seed).await;
                assert!(
                    measuring || errors == 0,
                    "smoke round {} x{clients} saw {errors} request errors",
                    mode.name()
                );
            }
        }
        Arc::try_unwrap(db)
            .unwrap_or_else(|_| panic!("bench holds the only database handle"))
            .close()
            .await
            .expect("database closes");
    });
}
