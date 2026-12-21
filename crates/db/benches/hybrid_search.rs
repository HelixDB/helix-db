//! Hybrid (vector + BM25) search latency against its single searches.
//!
//! The fixture is `BENCH_DOCS` `Doc` nodes in 32 topics. Each carries a
//! `BENCH_DIM`-wide embedding near its topic's centroid and a body of
//! Zipfian words plus its topic word, so the vector and text rankings agree
//! only in part, as with real data. Vector (cosine) and text indexes are
//! built through DDL before measuring. Every probe returns `$id` plus its
//! score annotations and cycles through the same `BENCH_QUERIES` queries:
//!
//! - `vector`, `text`: one search with `k = 50`, cut to 10 rows;
//! - `hybrid_k{10,50,200,800}`: the hybrid source with that `k` per arm and
//!   `limit = 10`;
//! - `app_fused`: the old workaround, both `k = 50` searches in one read
//!   batch, fused here with reciprocal rank fusion (`rrf_k = 60`);
//! - `within_vector`, `within_text`, `within_hybrid`: the prefiltered forms
//!   over a fixed scope of every tenth document.
//!
//! `cargo bench` measures and prints the median, p90 and p99 of
//! `BENCH_ITERS` sequential runs per probe. Under `cargo test`, which passes
//! no `--bench` flag, it runs a small smoke fixture and checks that every
//! hybrid probe returns the fusion of its single searches.
//!
//! Measurement configuration (environment):
//! - `BENCH_DOCS` documents, default 20000
//! - `BENCH_DIM` embedding width, default 128
//! - `BENCH_QUERIES` distinct queries, default 64
//! - `BENCH_ITERS` runs per probe, default 400

use std::collections::BTreeMap;
use std::num::NonZeroUsize;
use std::time::{Duration, Instant};

use db::{HelixDB, HelixDbSource};
use helix_ast::prelude::*;

const LABEL: &str = "Doc";
const TOPICS: usize = 32;
const VOCABULARY: usize = 4_000;
const BODY_WORDS: usize = 40;
const WRITE_BATCH: usize = 500;
const RRF_K: u32 = 60;
const LIMIT: usize = 10;
const K: usize = 50;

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

/// SplitMix64 step: a deterministic stream without a seeded RNG dependency.
fn mix(state: u64) -> u64 {
    let mut z = state.wrapping_add(0x9E37_79B9_7F4A_7C15);
    z = (z ^ (z >> 30)).wrapping_mul(0xBF58_476D_1CE4_E5B9);
    z = (z ^ (z >> 27)).wrapping_mul(0x94D0_49BB_1331_11EB);
    z ^ (z >> 31)
}

/// Uniform in `[-1, 1)` for `(stream, index)`.
fn uniform(stream: u64, index: u64) -> f32 {
    let bits = mix(mix(stream) ^ index) >> 40;
    (bits as f32 / (1_u64 << 24) as f32) * 2.0 - 1.0
}

fn centroid(topic: usize, dim: usize) -> Vec<f32> {
    (0..dim)
        .map(|axis| uniform(0xC0FFEE + topic as u64, axis as u64))
        .collect()
}

/// A point `spread` away from `topic`'s centroid, drawn from `stream`.
fn near(topic: usize, dim: usize, stream: u64, spread: f32) -> Vec<f32> {
    centroid(topic, dim)
        .into_iter()
        .enumerate()
        .map(|(axis, value)| value + spread * uniform(stream, axis as u64))
        .collect()
}

/// Zipfian word ranks (s = 1) by inverse CDF over a fixed vocabulary.
struct Zipf(Vec<f64>);

impl Zipf {
    fn new() -> Self {
        let weights = (1..=VOCABULARY).map(|rank| 1.0 / rank as f64);
        let total: f64 = weights.clone().sum();
        Self(
            weights
                .scan(0.0, |sum, weight| {
                    *sum += weight / total;
                    Some(*sum)
                })
                .collect(),
        )
    }

    fn word(&self, draw: u64) -> usize {
        let unit = (draw >> 11) as f64 / (1_u64 << 53) as f64;
        self.0.partition_point(|cumulative| *cumulative < unit)
    }
}

fn body(doc: usize, topic: usize, zipf: &Zipf) -> String {
    (0..BODY_WORDS)
        .map(|word| match word % 10 {
            0 => format!("topic{topic}"),
            _ => format!("w{}", zipf.word(mix(((doc as u64) << 8) | word as u64))),
        })
        .collect::<Vec<_>>()
        .join(" ")
}

/// Writes the documents and returns their IDs in creation order.
async fn load(db: &HelixDB, docs: usize, dim: usize) -> Vec<u64> {
    let zipf = Zipf::new();
    let mut ids = Vec::with_capacity(docs);
    for start in (0..docs).step_by(WRITE_BATCH) {
        let end = (start + WRITE_BATCH).min(docs);
        let names = (start..end)
            .map(|doc| format!("d{doc}"))
            .collect::<Vec<_>>();
        let write = (start..end).fold(write_batch(), |write, doc| {
            let topic = doc % TOPICS;
            write.var_as(
                &format!("d{doc}"),
                g().add_n(
                    LABEL,
                    vec![
                        (
                            "embedding",
                            PropertyInput::from(near(topic, dim, doc as u64, 0.6)),
                        ),
                        ("body", PropertyInput::from(body(doc, topic, &zipf))),
                    ],
                )
                .id(),
            )
        });
        let response = db
            .query(QueryRequest::write(write.returning(names.clone())))
            .await
            .expect("document batch is written");
        ids.extend(names.iter().map(|name| {
            let value = &response[name.as_str()];
            value
                .as_u64()
                .or_else(|| value.as_array()?.first()?.as_u64())
                .unwrap_or_else(|| panic!("{name} has one id, got {value}"))
        }));
    }
    ids
}

/// Creates the vector and text indexes and waits for both to activate.
async fn create_indexes(db: &HelixDB, dim: usize) {
    let ddl = [
        g().create_vector_index_nodes(
            LABEL,
            "embedding",
            NonZeroUsize::new(dim).expect("BENCH_DIM is positive"),
            VectorDistanceMetric::Cosine,
            None::<&str>,
        ),
        g().create_text_index_nodes(LABEL, "body", None::<&str>),
    ];
    for create in ddl {
        let receipt = db
            .query(QueryRequest::write(
                write_batch()
                    .var_as("operation", create)
                    .returning(["operation"]),
            ))
            .await
            .expect("index is accepted");
        let Some(operation) = receipt["operation"]["operation_id"].as_str() else {
            panic!("an accepted index has an operation ID: {receipt}");
        };
        let operation = operation.to_owned();
        let deadline = Instant::now() + Duration::from_secs(1_800);
        loop {
            let status = db
                .query(QueryRequest::read(
                    read_batch()
                        .var_as("status", g().get_index_operation(operation.as_str()))
                        .returning(["status"]),
                ))
                .await
                .expect("index status reads");
            match status["status"]["status"].as_str() {
                Some("succeeded") => break,
                Some("queued" | "running") if Instant::now() < deadline => {
                    tokio::time::sleep(Duration::from_millis(50)).await;
                }
                state => panic!("index operation {operation} ended in {state:?}"),
            }
        }
    }
}

/// One measured query: its vector, its text and the probe shape.
struct Query {
    vector: Vec<f32>,
    text: String,
}

fn queries(count: usize, dim: usize) -> Vec<Query> {
    (0..count)
        .map(|query| {
            let topic = (query * 7) % TOPICS;
            let stream = 0xABCD_0000 + query as u64;
            Query {
                vector: near(topic, dim, stream, 0.6),
                // The topic word plus two mid-frequency words, so BM25 ranks
                // more than the topic's documents.
                text: format!(
                    "topic{topic} w{} w{}",
                    20 + mix(stream) % 200,
                    20 + mix(stream + 1) % 200
                ),
            }
        })
        .collect()
}

#[derive(Clone, Copy, Debug)]
enum Probe {
    Vector,
    Text,
    Hybrid(usize),
    AppFused,
    WithinVector,
    WithinText,
    WithinHybrid,
}

impl Probe {
    const ALL: [Self; 10] = [
        Self::Vector,
        Self::Text,
        Self::Hybrid(10),
        Self::Hybrid(50),
        Self::Hybrid(200),
        Self::Hybrid(800),
        Self::AppFused,
        Self::WithinVector,
        Self::WithinText,
        Self::WithinHybrid,
    ];

    fn name(self) -> String {
        match self {
            Self::Vector => "vector".to_owned(),
            Self::Text => "text".to_owned(),
            Self::Hybrid(k) => format!("hybrid_k{k}"),
            Self::AppFused => "app_fused".to_owned(),
            Self::WithinVector => "within_vector".to_owned(),
            Self::WithinText => "within_text".to_owned(),
            Self::WithinHybrid => "within_hybrid".to_owned(),
        }
    }
}

fn hybrid_arms(query: &Query, k: usize) -> (HybridVectorArm, HybridTextArm) {
    (
        HybridVectorArm::new("embedding", query.vector.clone(), k),
        HybridTextArm::new("body", query.text.as_str(), k),
    )
}

/// The request for `probe`, each read bound to `out` (and `text` for the
/// second search of `AppFused`).
fn request(probe: Probe, query: &Query, scope: &[u64]) -> QueryRequest {
    let vector = || {
        g().vector_search_nodes(LABEL, "embedding", query.vector.clone(), K, None)
            .value_map(Some(vec!["$id", "$distance"]))
    };
    let text = || {
        g().text_search_nodes(LABEL, "body", query.text.as_str(), K, None)
            .value_map(Some(vec!["$id", "$score"]))
    };
    let within = || g().n(NodeRef::ids(scope.to_vec()));
    let hybrid_fields = ["$id", "$rrf_score", "$distance", "$score"];
    let read = match probe {
        Probe::Vector => read_batch().var_as(
            "out",
            g().vector_search_nodes(LABEL, "embedding", query.vector.clone(), K, None)
                .limit(LIMIT)
                .value_map(Some(vec!["$id", "$distance"])),
        ),
        Probe::Text => read_batch().var_as(
            "out",
            g().text_search_nodes(LABEL, "body", query.text.as_str(), K, None)
                .limit(LIMIT)
                .value_map(Some(vec!["$id", "$score"])),
        ),
        Probe::Hybrid(k) => {
            let (vector, text) = hybrid_arms(query, k);
            read_batch().var_as(
                "out",
                g().hybrid_search_nodes(LABEL, vector, text, LIMIT, RrfK::DEFAULT, None)
                    .value_map(Some(hybrid_fields.to_vec())),
            )
        }
        Probe::AppFused => {
            return QueryRequest::read(
                read_batch()
                    .var_as("out", vector())
                    .var_as("text", text())
                    .returning(["out", "text"]),
            );
        }
        Probe::WithinVector => read_batch().var_as(
            "out",
            within()
                .vector_search(LABEL, "embedding", query.vector.clone(), K, None)
                .limit(LIMIT)
                .value_map(Some(vec!["$id", "$distance"])),
        ),
        Probe::WithinText => read_batch().var_as(
            "out",
            within()
                .text_search(LABEL, "body", query.text.as_str(), K, None)
                .limit(LIMIT)
                .value_map(Some(vec!["$id", "$score"])),
        ),
        Probe::WithinHybrid => {
            let (vector, text) = hybrid_arms(query, K);
            read_batch().var_as(
                "out",
                within()
                    .hybrid_search(LABEL, vector, text, LIMIT, RrfK::DEFAULT, None)
                    .value_map(Some(hybrid_fields.to_vec())),
            )
        }
    };
    QueryRequest::read(read.returning(["out"]))
}

fn row_ids(rows: &serde_json::Value) -> Vec<u64> {
    rows.as_array()
        .unwrap_or_else(|| panic!("rows are an array, got {rows}"))
        .iter()
        .map(|row| row["$id"].as_u64().expect("row has an ID"))
        .collect()
}

/// Reciprocal rank fusion of ranked ID lists, as an application does it:
/// `Σ 1 / (RRF_K + rank)` in list order, best first, ties by ID.
fn fuse(lists: &[Vec<u64>], limit: usize) -> Vec<u64> {
    let mut scores = BTreeMap::<u64, f64>::new();
    for list in lists {
        for (id, rank) in list.iter().zip(1_u32..) {
            *scores.entry(*id).or_default() += 1.0 / f64::from(RRF_K + rank);
        }
    }
    let mut fused = scores.into_iter().collect::<Vec<_>>();
    fused.sort_by(|(left_id, left), (right_id, right)| {
        right.total_cmp(left).then(left_id.cmp(right_id))
    });
    fused.into_iter().take(limit).map(|(id, _)| id).collect()
}

/// Runs `probe` once and returns its final IDs (fused here for `AppFused`).
async fn run(db: &HelixDB, probe: Probe, query: &Query, scope: &[u64]) -> Vec<u64> {
    let response = db
        .query(request(probe, query, scope))
        .await
        .unwrap_or_else(|error| panic!("{} fails: {error}", probe.name()));
    let Probe::AppFused = probe else {
        return row_ids(&response["out"]);
    };
    fuse(
        &[row_ids(&response["out"]), row_ids(&response["text"])],
        LIMIT,
    )
}

/// Checks that each hybrid probe answers with the fusion of the single
/// searches it names, read in one request so both see one snapshot.
async fn check_fusion(db: &HelixDB, query: &Query, scope: &[u64]) {
    let within = || g().n(NodeRef::ids(scope.to_vec()));
    let source = {
        let (vector, text) = hybrid_arms(query, K);
        [
            g().hybrid_search_nodes(LABEL, vector, text, LIMIT, RrfK::DEFAULT, None),
            g().vector_search_nodes(LABEL, "embedding", query.vector.clone(), K, None),
            g().text_search_nodes(LABEL, "body", query.text.as_str(), K, None),
        ]
    };
    let prefiltered = {
        let (vector, text) = hybrid_arms(query, K);
        [
            within().hybrid_search(LABEL, vector, text, LIMIT, RrfK::DEFAULT, None),
            within().vector_search(LABEL, "embedding", query.vector.clone(), K, None),
            within().text_search(LABEL, "body", query.text.as_str(), K, None),
        ]
    };
    for (probe, [hybrid, vector_search, text_search], app_fused) in [
        (Probe::Hybrid(K), source, true),
        (Probe::WithinHybrid, prefiltered, false),
    ] {
        let response = db
            .query(QueryRequest::read(
                read_batch()
                    .var_as("hybrid", hybrid.value_map(Some(vec!["$id"])))
                    .var_as("vector", vector_search.value_map(Some(vec!["$id"])))
                    .var_as("text", text_search.value_map(Some(vec!["$id"])))
                    .returning(["hybrid", "vector", "text"]),
            ))
            .await
            .expect("fusion check reads");
        let expected = fuse(
            &[row_ids(&response["vector"]), row_ids(&response["text"])],
            LIMIT,
        );
        assert!(!expected.is_empty(), "{} finds documents", probe.name());
        assert_eq!(row_ids(&response["hybrid"]), expected, "{}", probe.name());
        assert_eq!(
            run(db, probe, query, scope).await,
            expected,
            "{}",
            probe.name()
        );
        if app_fused {
            assert_eq!(
                run(db, Probe::AppFused, query, scope).await,
                expected,
                "app-side fusion matches the native step"
            );
        }
    }
}

fn main() {
    let measuring = std::env::args().any(|arg| arg == "--bench");
    let (docs, dim, query_count, iters) = if measuring {
        (
            env_or("BENCH_DOCS", 20_000_usize),
            env_or("BENCH_DIM", 128_usize),
            env_or("BENCH_QUERIES", 64_usize),
            env_or("BENCH_ITERS", 400_usize),
        )
    } else {
        (400, 16, 4, 2)
    };
    assert!(
        docs >= 10 && dim > 0 && query_count > 0 && iters > 0,
        "BENCH_DOCS must be at least 10; BENCH_DIM, BENCH_QUERIES and BENCH_ITERS positive"
    );
    let runtime = tokio::runtime::Builder::new_multi_thread()
        .enable_all()
        .build()
        .expect("bench runtime starts");
    runtime.block_on(async {
        let db = HelixDB::open(HelixDbSource::InMemory {
            database: "hybrid-search-bench".to_string(),
        })
        .await
        .expect("database opens");
        let started = Instant::now();
        let ids = load(&db, docs, dim).await;
        let loaded = started.elapsed();
        create_indexes(&db, dim).await;
        let scope = ids.iter().step_by(10).copied().collect::<Vec<_>>();
        let queries = queries(query_count, dim);
        println!(
            "setup docs={docs} dim={dim} scope={} queries={query_count} load_s={:.1} index_s={:.1}",
            scope.len(),
            loaded.as_secs_f64(),
            (started.elapsed() - loaded).as_secs_f64()
        );
        for query in &queries {
            check_fusion(&db, query, &scope).await;
        }
        for probe in Probe::ALL {
            // One warm pass over every query, untimed.
            for query in &queries {
                run(&db, probe, query, &scope).await;
            }
            // Sequential awaits: each sample must run alone to time one query.
            let mut micros = Vec::with_capacity(iters);
            for query in queries.iter().cycle().take(iters) {
                let started = Instant::now();
                run(&db, probe, query, &scope).await;
                micros.push(started.elapsed().as_micros());
            }
            micros.sort_unstable();
            println!(
                "probe={} docs={docs} dim={dim} iters={iters} median_us={} p90_us={} p99_us={}",
                probe.name(),
                micros[iters / 2],
                micros[iters * 9 / 10],
                micros[(iters * 99 / 100).min(iters - 1)]
            );
        }
        db.close().await.expect("database closes");
    });
}
