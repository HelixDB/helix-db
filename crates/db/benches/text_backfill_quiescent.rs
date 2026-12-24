use std::time::{Duration, Instant};

use db::encoding::v2::keys::scope::DataScope;
use db::index_lifecycle::{IndexOperationId, IndexOperationStatus};
use db::{DbConfig, HelixDB, HelixDbSource};
use helix_ast::query::{QueryRequest, SearchConsistency};
use helix_ast::{batch, traversal, value::PropertyInput};
use tempfile::TempDir;

const LABEL: &str = "Passage";
const PROPERTY: &str = "body";
const TENANT: &str = "tenant";
const DEFAULT_PASSAGES: usize = 43_871;
const DEFAULT_PARTITIONS: usize = 32;
const INSERT_BATCH_SIZE: usize = 500;

const COMMON_TERMS: &[&str] = &[
    "system",
    "query",
    "index",
    "graph",
    "passage",
    "document",
    "storage",
    "partition",
    "manifest",
    "snapshot",
    "transaction",
    "segment",
    "compaction",
    "retrieval",
    "ranking",
    "vector",
    "memory",
    "durable",
    "cache",
    "stream",
    "worker",
    "pipeline",
    "projection",
    "watermark",
    "freshness",
    "latency",
    "throughput",
    "replica",
    "checkpoint",
    "consistency",
    "batch",
    "schema",
];

const DOMAIN_TERMS: &[&str] = &[
    "bm25",
    "tantivy",
    "slatedb",
    "quiescent",
    "reconciliation",
    "backfill",
    "analyzer",
    "tokenizer",
    "posting",
    "bloom",
    "hotcache",
    "objectstore",
    "merkle",
    "roaring",
    "bitmap",
    "serializable",
    "fencing",
    "outbox",
    "lifecycle",
    "generation",
    "tenant",
    "isolation",
    "deterministic",
    "invariant",
    "telemetry",
    "duration",
    "cardinality",
    "frequency",
    "corpus",
    "pruning",
    "validation",
    "activation",
    "metadata",
    "artifact",
    "footer",
    "trailer",
    "prefetch",
    "memtable",
    "flush",
    "upload",
    "merge",
    "split",
    "cursor",
    "prefix",
    "range",
    "point",
    "epoch",
    "drain",
];

fn env_usize(name: &str, default: usize) -> usize {
    std::env::var(name)
        .ok()
        .and_then(|value| value.parse::<usize>().ok())
        .unwrap_or(default)
}

fn synthetic_passage(index: usize, partition: usize) -> String {
    let mut state = (index as u64)
        .wrapping_mul(6364136223846793005)
        .wrapping_add((partition as u64).wrapping_mul(1442695040888963407))
        .wrapping_add(1);
    let mut next_u64 = || {
        state = state
            .wrapping_mul(6364136223846793005)
            .wrapping_add(1442695040888963407);
        state
    };
    let mut text = String::with_capacity(512);
    for token_idx in 0..72 {
        if token_idx > 0 {
            text.push(' ');
        }
        let r = next_u64();
        let choice = r % 100;
        if choice < 45 {
            let idx = ((r >> 8) as usize) % COMMON_TERMS.len();
            text.push_str(COMMON_TERMS[idx]);
        } else if choice < 80 {
            let idx = ((r >> 8) as usize) % DOMAIN_TERMS.len();
            text.push_str(DOMAIN_TERMS[idx]);
        } else if choice < 95 {
            let rare_id = ((r >> 8) as usize) % 2_048;
            text.push_str("topic");
            text.push_str(&rare_id.to_string());
        } else {
            let unique_id = (index / 5) + (((r >> 16) as usize) % 3);
            text.push_str("ref");
            text.push_str(&unique_id.to_string());
        }
    }
    text
}

fn partition_for(index: usize, partitions: usize) -> usize {
    if partitions <= 1 {
        return 0;
    }
    let bucket = index % 100;
    if bucket < 40 {
        index % (partitions.min(4))
    } else if bucket < 80 {
        let mid_start = partitions.min(4);
        let mid_len = (partitions / 2).saturating_sub(mid_start).max(1);
        (mid_start + (index % mid_len)) % partitions
    } else {
        index % partitions
    }
}

fn proc_memory_kib(key: &str) -> Option<u64> {
    let status = std::fs::read_to_string("/proc/self/status").ok()?;
    for line in status.lines() {
        if let Some(rest) = line.strip_prefix(key) {
            return rest
                .split_whitespace()
                .next()
                .and_then(|value| value.parse::<u64>().ok());
        }
    }
    None
}

fn dir_size_bytes(path: &std::path::Path) -> u64 {
    let mut total = 0_u64;
    let Ok(entries) = std::fs::read_dir(path) else {
        return 0;
    };
    for entry in entries.flatten() {
        let Ok(meta) = entry.metadata() else {
            continue;
        };
        if meta.is_dir() {
            total = total.saturating_add(dir_size_bytes(&entry.path()));
        } else {
            total = total.saturating_add(meta.len());
        }
    }
    total
}

async fn load_corpus(db: &HelixDB, passages: usize, partitions: usize) {
    let mut inserted = 0;
    while inserted < passages {
        let end = (inserted + INSERT_BATCH_SIZE).min(passages);
        let mut builder = batch::write_batch();
        for index in inserted..end {
            let partition = partition_for(index, partitions);
            let tenant = format!("tenant-{partition:04}");
            let body = synthetic_passage(index, partition);
            let var_name = format!("p{index}");
            builder = builder.var_as(
                &var_name,
                traversal::g().add_n(
                    LABEL,
                    vec![
                        (TENANT, PropertyInput::from(tenant)),
                        (PROPERTY, PropertyInput::from(body)),
                    ],
                ),
            );
        }
        let last = format!("p{}", end - 1);
        let request = QueryRequest::write(builder.returning([last.as_str()]));
        Box::pin(db.query(request))
            .await
            .expect("corpus batch insert succeeds");
        inserted = end;
    }
}

async fn search_hits(db: &HelixDB, query: &str, tenant: &str, limit: usize) -> Vec<(u64, u64)> {
    let request = QueryRequest::read(
        batch::read_batch()
            .var_as(
                "hits",
                traversal::g().text_search_nodes(
                    LABEL,
                    PROPERTY,
                    query,
                    limit,
                    Some(helix_ast::value::PropertyValue::from(tenant)),
                ),
            )
            .returning(["hits"]),
    )
    .with_search_consistency(SearchConsistency::Strong)
    .expect("strong consistency validates");
    let result = Box::pin(db.query(request))
        .await
        .expect("text search succeeds");
    let mut hits = result["hits"].as_array().map_or_else(Vec::new, |hits| {
        hits.iter()
            .map(|hit| {
                (
                    hit["$id"].as_u64().expect("hit has $id"),
                    hit["$score"].as_f64().expect("hit has $score").to_bits(),
                )
            })
            .collect::<Vec<_>>()
    });
    hits.sort_by(|left, right| {
        f64::from_bits(right.1)
            .total_cmp(&f64::from_bits(left.1))
            .then_with(|| left.0.cmp(&right.0))
    });
    hits
}

fn main() {
    let runtime = tokio::runtime::Builder::new_multi_thread()
        .enable_all()
        .build()
        .expect("benchmark runtime starts");
    runtime.block_on(run());
}

async fn run() {
    let measuring = std::env::args().any(|arg| arg == "--bench");
    let (default_passages, default_partitions) = if measuring {
        (DEFAULT_PASSAGES, DEFAULT_PARTITIONS)
    } else {
        (256, 4)
    };
    let passages = env_usize("HELIX_TEXT_BACKFILL_PASSAGES", default_passages);
    let partitions = env_usize("HELIX_TEXT_BACKFILL_PARTITIONS", default_partitions);

    let tempdir = TempDir::new().expect("tempdir creates");
    let source = HelixDbSource::Disk {
        root: tempdir.path().to_path_buf(),
        database: "text-backfill-quiescent".to_string(),
    };
    let db = if std::env::var("HELIX_TEXT_BACKFILL_CONFIG").as_deref() == Ok("embedded") {
        HelixDB::open(source)
            .await
            .expect("embedded local-disk HelixDB opens")
    } else {
        HelixDB::open_with_config(source, DbConfig::new())
            .await
            .expect("local-disk HelixDB opens")
    };

    let load_started = Instant::now();
    load_corpus(&db, passages, partitions).await;
    let load_elapsed = load_started.elapsed();
    let disk_before_bytes = dir_size_bytes(tempdir.path());
    let rss_before_kib = proc_memory_kib("VmRSS:").unwrap_or(0);
    let hwm_before_kib = proc_memory_kib("VmHWM:").unwrap_or(0);

    let create_started = Instant::now();
    let create_response = Box::pin(
        db.query(QueryRequest::write(
            batch::write_batch()
                .var_as(
                    "created",
                    traversal::g().create_text_index_nodes(LABEL, PROPERTY, Some(TENANT)),
                )
                .returning(["created"]),
        )),
    )
    .await
    .expect("create text index succeeds");
    let operation_id_str = create_response["created"]["operation_id"]
        .as_str()
        .expect("receipt has operation_id");
    let operation_id = IndexOperationId::new(
        uuid::Uuid::parse_str(operation_id_str).expect("operation_id uuid parses"),
    )
    .expect("operation_id is non-nil");

    let terminal = loop {
        let status = db
            .get_index_operation(DataScope::LegacyUnscoped, operation_id)
            .await
            .expect("operation status reads");
        match status {
            IndexOperationStatus::Queued { .. } | IndexOperationStatus::Running { .. } => {
                tokio::time::sleep(Duration::from_millis(10)).await;
            }
            other @ (IndexOperationStatus::Blocked { .. }
            | IndexOperationStatus::Succeeded { .. }
            | IndexOperationStatus::Aborted { .. }) => break other,
        }
    };
    let build_elapsed = create_started.elapsed();
    let disk_after_bytes = dir_size_bytes(tempdir.path());
    let rss_after_kib = proc_memory_kib("VmRSS:").unwrap_or(0);
    let hwm_after_kib = proc_memory_kib("VmHWM:").unwrap_or(0);

    assert!(
        matches!(terminal, IndexOperationStatus::Succeeded { .. }),
        "text index build did not succeed: {terminal:?}"
    );
    let common = terminal.common();

    println!(
        "passages={} partitions={} load_ms={} build_ms={} disk_before_bytes={} disk_after_bytes={} disk_delta_bytes={} rss_before_kib={} rss_after_kib={} hwm_before_kib={} hwm_after_kib={}",
        passages,
        partitions,
        load_elapsed.as_millis(),
        build_elapsed.as_millis(),
        disk_before_bytes,
        disk_after_bytes,
        disk_after_bytes.saturating_sub(disk_before_bytes),
        rss_before_kib,
        rss_after_kib,
        hwm_before_kib,
        hwm_after_kib,
    );
    println!(
        "progress entities={} input_bytes={} output_operations={} output_bytes={}",
        common.progress.entities,
        common.progress.input_bytes,
        common.progress.output_operations,
        common.progress.output_bytes,
    );
    if let Some(stages) = &common.stage_metrics {
        let sum_us: u64 = stages.iter().map(|s| s.duration_micros).sum();
        let sum_src: u64 = stages.iter().map(|s| s.source_bytes_read).sum();
        println!(
            "stage_metrics_total stages={} sum_duration_ms={:.3} sum_source_bytes_read={}",
            stages.len(),
            sum_us as f64 / 1000.0,
            sum_src,
        );
        for s in stages {
            let pct = if sum_us > 0 {
                (s.duration_micros as f64 / sum_us as f64) * 100.0
            } else {
                0.0
            };
            println!(
                "  stage={:?} steps={} duration_ms={:.3} pct={:.1}% source_bytes_read={} input_bytes={} output_ops={} output_bytes={} upload_bytes={}",
                s.stage,
                s.steps,
                s.duration_micros as f64 / 1000.0,
                pct,
                s.source_bytes_read,
                s.input_bytes,
                s.output_operations,
                s.output_bytes,
                s.upload_bytes,
            );
        }
    }

    let sample_queries = [
        ("tenant-0000", "quiescent reconciliation bm25"),
        ("tenant-0001", "slatedb manifest compaction"),
        ("tenant-0005", "projection watermark freshness topic42"),
    ];
    for (tenant, query) in sample_queries {
        let hits = search_hits(&db, query, tenant, 10).await;
        println!(
            "query tenant={} q={:?} hits={} top={:?}",
            tenant,
            query,
            hits.len(),
            hits.iter().take(3).collect::<Vec<_>>(),
        );
    }

    db.close().await.expect("HelixDB closes cleanly");
}
