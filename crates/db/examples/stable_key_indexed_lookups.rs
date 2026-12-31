//! Demonstrates and measures indexed stable-key edge lookups on local disk:
//! `e_with_label("REL").has("namespace", ...).has("stableKey", ...)` and
//! `e_with_label("REL").has("namespace", ...).where_(Predicate::is_in_param("stableKey", "keys"))`.
//!
//! Run with:
//! `cargo run --release -p db --example stable_key_indexed_lookups`

use std::time::{Duration, Instant};

use db::{HelixDB, HelixDbSource};
use helix_ast::expr::Predicate;
use helix_ast::graph::{EdgeRef, NodeRef};
use helix_ast::index::IndexSpec;
use helix_ast::projection::PropertyProjection;
use helix_ast::query::{QueryRequest, QueryValue};
use helix_ast::value::PropertyInput;
use helix_ast::{batch, traversal};

const LABEL: &str = "REL";
const NAMESPACES: [&str; 4] = ["ns-0", "ns-1", "ns-2", "ns-3"];
const SIZES: [usize; 3] = [500, 2_000, 8_000];
const BATCH_SIZE: usize = 250;
const POINT_PROBES: usize = 40;
const MEMBERSHIP_PROBES: usize = 20;
const MEMBERSHIP_KEYS: usize = 8;
const MUTATION_COUNT: usize = 100;

type Result<T> = std::result::Result<T, Box<dyn std::error::Error + Send + Sync>>;

async fn open_disk(root: &std::path::Path, name: &str) -> Result<HelixDB> {
    Ok(HelixDB::open(HelixDbSource::Disk {
        root: root.to_path_buf(),
        database: name.to_owned(),
    })
    .await?)
}

async fn create_endpoints(db: &HelixDB) -> Result<(u64, u64)> {
    let created = db
        .query(QueryRequest::write(
            batch::write_batch()
                .var_as(
                    "src",
                    traversal::g()
                        .add_n("Node", Vec::<(&str, PropertyInput)>::new())
                        .id(),
                )
                .var_as(
                    "dst",
                    traversal::g()
                        .add_n("Node", Vec::<(&str, PropertyInput)>::new())
                        .id(),
                )
                .returning(["src", "dst"]),
        ))
        .await?;
    Ok((
        created["src"][0].as_u64().ok_or("missing src id")?,
        created["dst"][0].as_u64().ok_or("missing dst id")?,
    ))
}

async fn seed_edges(
    db: &HelixDB,
    src: u64,
    dst: u64,
    start: usize,
    count: usize,
    prefix: &str,
) -> Result<Vec<u64>> {
    let mut ids = Vec::with_capacity(count);
    let mut offset = 0;
    while offset < count {
        let chunk = (count - offset).min(BATCH_SIZE);
        let mut write = batch::write_batch();
        let mut names = Vec::with_capacity(chunk);
        for local in 0..chunk {
            let ordinal = start + offset + local;
            let ns = NAMESPACES[ordinal % NAMESPACES.len()];
            let key = format!("{prefix}-{ns}-k{ordinal:06}");
            let var = format!("e{local}");
            write = write.var_as(
                &var,
                traversal::g()
                    .n(NodeRef::id(src))
                    .add_e(
                        LABEL,
                        NodeRef::id(dst),
                        vec![
                            ("namespace", PropertyInput::from(ns)),
                            ("stableKey", PropertyInput::from(key)),
                        ],
                    )
                    .id(),
            );
            names.push(var);
        }
        let response = db
            .query(QueryRequest::write(write.returning(names.clone())))
            .await?;
        for name in names {
            ids.push(response[&name][0].as_u64().ok_or("missing edge id")?);
        }
        offset += chunk;
    }
    Ok(ids)
}

async fn create_index_timed(db: &HelixDB, spec: IndexSpec) -> Result<Duration> {
    let started = Instant::now();
    let receipt = db
        .query(QueryRequest::write(
            batch::write_batch()
                .var_as("op", traversal::g().create_index_if_not_exists(spec))
                .returning(["op"]),
        ))
        .await?;
    let operation_id = receipt["op"]["operation_id"]
        .as_str()
        .ok_or("missing operation_id")?
        .to_owned();
    tokio::time::timeout(Duration::from_secs(120), async {
        loop {
            let status = db
                .query(QueryRequest::read(
                    batch::read_batch()
                        .var_as("status", traversal::g().get_index_operation(&operation_id))
                        .returning(["status"]),
                ))
                .await?;
            match status["status"]["status"].as_str() {
                Some("succeeded") => return Ok::<(), Box<dyn std::error::Error + Send + Sync>>(()),
                Some("queued" | "running") => tokio::time::sleep(Duration::from_millis(5)).await,
                other => return Err(format!("unexpected index status: {other:?}").into()),
            }
        }
    })
    .await??;
    Ok(started.elapsed())
}

fn point_request(namespace: &str, stable_key: &str) -> QueryRequest {
    QueryRequest::read(
        batch::read_batch()
            .var_as(
                "edges",
                traversal::g()
                    .e_with_label(LABEL)
                    .has("namespace", namespace)
                    .has("stableKey", stable_key)
                    .project(vec![
                        PropertyProjection::new("namespace"),
                        PropertyProjection::new("stableKey"),
                    ]),
            )
            .returning(["edges"]),
    )
}

fn membership_request(namespace: &str, keys: Vec<String>) -> QueryRequest {
    QueryRequest::read(
        batch::read_batch()
            .var_as(
                "edges",
                traversal::g()
                    .e_with_label(LABEL)
                    .has("namespace", namespace)
                    .where_(Predicate::is_in_param("stableKey", "keys"))
                    .project(vec![
                        PropertyProjection::new("namespace"),
                        PropertyProjection::new("stableKey"),
                    ]),
            )
            .returning(["edges"]),
    )
    .with_parameter_value(
        "keys",
        QueryValue::Array(keys.into_iter().map(QueryValue::String).collect()),
    )
}

async fn measure_point_us(db: &HelixDB, size: usize) -> Result<f64> {
    let mut total = Duration::ZERO;
    for probe in 0..POINT_PROBES {
        let ordinal = (probe * (size / POINT_PROBES.max(1)).max(1)) % size;
        let ns = NAMESPACES[ordinal % NAMESPACES.len()];
        let key = format!("seed-{ns}-k{ordinal:06}");
        let started = Instant::now();
        let response = db.query(point_request(ns, &key)).await?;
        total += started.elapsed();
        let rows = response["edges"].as_array().ok_or("missing edges array")?;
        if rows.len() != 1 {
            return Err(format!("expected 1 row for {key}, got {}", rows.len()).into());
        }
    }
    Ok(total.as_secs_f64() * 1_000_000.0 / POINT_PROBES as f64)
}

async fn measure_membership_us(db: &HelixDB, size: usize) -> Result<f64> {
    let mut total = Duration::ZERO;
    for probe in 0..MEMBERSHIP_PROBES {
        let ns = NAMESPACES[probe % NAMESPACES.len()];
        let mut keys = Vec::with_capacity(MEMBERSHIP_KEYS);
        let mut expected = 0usize;
        for slot in 0..MEMBERSHIP_KEYS {
            if slot == MEMBERSHIP_KEYS - 1 {
                keys.push(format!("absent-{probe}-{slot}"));
                continue;
            }
            let raw = (probe * 17 + slot * 31) % (size / NAMESPACES.len()).max(1);
            let ordinal = raw * NAMESPACES.len() + (probe % NAMESPACES.len());
            if ordinal < size {
                keys.push(format!("seed-{ns}-k{ordinal:06}"));
                expected += 1;
            }
        }
        let started = Instant::now();
        let response = db.query(membership_request(ns, keys)).await?;
        total += started.elapsed();
        let rows = response["edges"].as_array().ok_or("missing edges array")?;
        if rows.len() != expected {
            return Err(format!("expected {expected} membership rows, got {}", rows.len()).into());
        }
    }
    Ok(total.as_secs_f64() * 1_000_000.0 / MEMBERSHIP_PROBES as f64)
}

async fn measure_mutations(db: &HelixDB, src: u64, dst: u64, tag: &str) -> Result<(f64, f64, f64)> {
    let insert_start = Instant::now();
    let inserted = seed_edges(db, src, dst, 0, MUTATION_COUNT, tag).await?;
    let insert_ms = insert_start.elapsed().as_secs_f64() * 1_000.0;

    let update_start = Instant::now();
    let mut update_batch = batch::write_batch();
    let mut update_vars = Vec::with_capacity(MUTATION_COUNT);
    for (i, edge_id) in inserted.iter().enumerate() {
        let var = format!("u{i}");
        update_batch = update_batch.var_as(
            &var,
            traversal::g()
                .e(EdgeRef::id(*edge_id))
                .set_property("stableKey", format!("{tag}-moved-{i:06}")),
        );
        update_vars.push(var);
    }
    db.query(QueryRequest::write(update_batch.returning(update_vars)))
        .await?;
    let update_ms = update_start.elapsed().as_secs_f64() * 1_000.0;

    let delete_start = Instant::now();
    let mut delete_batch = batch::write_batch();
    let mut delete_vars = Vec::with_capacity(MUTATION_COUNT);
    for (i, edge_id) in inserted.iter().enumerate() {
        let var = format!("d{i}");
        delete_batch = delete_batch.var_as(&var, traversal::g().e(EdgeRef::id(*edge_id)).drop());
        delete_vars.push(var);
    }
    db.query(QueryRequest::write(delete_batch.returning(delete_vars)))
        .await?;
    let delete_ms = delete_start.elapsed().as_secs_f64() * 1_000.0;

    Ok((insert_ms, update_ms, delete_ms))
}

#[tokio::main]
async fn main() -> Result<()> {
    let temp = tempfile::tempdir()?;
    println!("== Stable-Key Edge Lookup Scaling, Build Time, and Mutation Cost (Local Disk) ==\n");

    let mut printed_plans = false;

    for size in SIZES {
        let unindexed = open_disk(temp.path(), &format!("unindexed-{size}")).await?;
        let non_unique = open_disk(temp.path(), &format!("non-unique-{size}")).await?;
        let unique = open_disk(temp.path(), &format!("unique-{size}")).await?;

        let (u_src, u_dst) = create_endpoints(&unindexed).await?;
        let (e_src, e_dst) = create_endpoints(&non_unique).await?;
        let (q_src, q_dst) = create_endpoints(&unique).await?;

        seed_edges(&unindexed, u_src, u_dst, 0, size, "seed").await?;
        seed_edges(&non_unique, e_src, e_dst, 0, size, "seed").await?;
        seed_edges(&unique, q_src, q_dst, 0, size, "seed").await?;

        let eq_build =
            create_index_timed(&non_unique, IndexSpec::edge_equality(LABEL, "stableKey")).await?;
        let uniq_build =
            create_index_timed(&unique, IndexSpec::edge_unique_equality(LABEL, "stableKey"))
                .await?;

        if !printed_plans {
            let sample = point_request("ns-0", "seed-ns-0-k000000");
            let scan_plan = unindexed.explain_query(sample.clone()).await?;
            let eq_plan = non_unique.explain_query(sample.clone()).await?;
            let uniq_plan = unique.explain_query(sample).await?;
            println!(
                "Plan diagnostics (unindexed):  {}",
                serde_json::to_string(&scan_plan.accesses)?
            );
            println!(
                "Plan diagnostics (non-unique): {}",
                serde_json::to_string(&eq_plan.accesses)?
            );
            println!(
                "Plan diagnostics (unique):     {}\n",
                serde_json::to_string(&uniq_plan.accesses)?
            );
            println!(
                "{:<7} | {:>12} | {:>12} | {:>12} | {:>11} | {:>11} | {:>11} | {:>11} | {:>11}",
                "edges",
                "scan pt(us)",
                "eq pt(us)",
                "uniq pt(us)",
                "scan in(us)",
                "eq in(us)",
                "uniq in(us)",
                "eq bld(ms)",
                "uniq bld(ms)"
            );
            println!("{}", "-".repeat(126));
            printed_plans = true;
        }

        let scan_pt = measure_point_us(&unindexed, size).await?;
        let eq_pt = measure_point_us(&non_unique, size).await?;
        let uniq_pt = measure_point_us(&unique, size).await?;

        let scan_in = measure_membership_us(&unindexed, size).await?;
        let eq_in = measure_membership_us(&non_unique, size).await?;
        let uniq_in = measure_membership_us(&unique, size).await?;

        println!(
            "{:<7} | {:>12.1} | {:>12.1} | {:>12.1} | {:>11.1} | {:>11.1} | {:>11.1} | {:>11.1} | {:>11.1}",
            size,
            scan_pt,
            eq_pt,
            uniq_pt,
            scan_in,
            eq_in,
            uniq_in,
            eq_build.as_secs_f64() * 1_000.0,
            uniq_build.as_secs_f64() * 1_000.0,
        );

        if size == *SIZES.last().unwrap_or(&size) {
            let (u_ins, u_upd, u_del) = measure_mutations(&unindexed, u_src, u_dst, "mut").await?;
            let (e_ins, e_upd, e_del) = measure_mutations(&non_unique, e_src, e_dst, "mut").await?;
            let (q_ins, q_upd, q_del) = measure_mutations(&unique, q_src, q_dst, "mut").await?;
            println!("\n== Mutation Cost at {size} edges ({MUTATION_COUNT} inserts / {MUTATION_COUNT} updates / {MUTATION_COUNT} deletes) ==");
            println!(
                "unindexed:  insert={u_ins:.1} ms, update_key={u_upd:.1} ms, delete={u_del:.1} ms"
            );
            println!(
                "non-unique: insert={e_ins:.1} ms, update_key={e_upd:.1} ms, delete={e_del:.1} ms"
            );
            println!(
                "unique:     insert={q_ins:.1} ms, update_key={q_upd:.1} ms, delete={q_del:.1} ms"
            );
        }

        unindexed.close().await?;
        non_unique.close().await?;
        unique.close().await?;
    }

    Ok(())
}
