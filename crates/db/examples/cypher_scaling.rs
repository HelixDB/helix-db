//! Local correctness-checked scaling measurements. Run in release mode and
//! redirect stdout to a file under target; no wall-clock dates are recorded.
use db::{cypher, HelixDB, HelixDbSource};
use helix_ast::{batch, graph, index, query, traversal};
use serde_json::json;
use std::{
    collections::BTreeMap,
    time::{Duration, Instant},
};

type Result<T> = std::result::Result<T, Box<dyn std::error::Error + Send + Sync>>;

fn main() -> Result<()> {
    let arguments = std::env::args().skip(1).collect::<Vec<_>>();
    let sizes = if arguments.is_empty() {
        vec![64, 512, 4096]
    } else {
        arguments
            .iter()
            .map(|value| value.parse())
            .collect::<std::result::Result<Vec<usize>, _>>()?
    };
    println!("{}", serde_json::to_string_pretty(&report(sizes)?)?);
    Ok(())
}

/// Measures every case at each size, failing on the first wrong result or
/// exceeded guard.
fn report(sizes: Vec<usize>) -> Result<serde_json::Value> {
    // Match the existing index lifecycle integration suite's stack allowance.
    std::thread::Builder::new()
        .name("cypher-scaling".into())
        .stack_size(16 * 1024 * 1024)
        .spawn(|| {
            tokio::runtime::Builder::new_current_thread()
                .enable_all()
                .build()?
                .block_on(run(sizes))
        })?
        .join()
        .expect("benchmark thread did not panic")
}

async fn run(sizes: Vec<usize>) -> Result<serde_json::Value> {
    // `composed_window_limit` expects three rows past a skip of two, and by
    // 36,000 creating the fixture exceeds the query memory budget.
    if sizes.iter().any(|n| !(5..=32_768).contains(n)) {
        return Err("benchmark sizes must be between 5 and 32768".into());
    }
    let mut reports = Vec::new();
    for size in sizes {
        let directory = tempfile::tempdir()?;
        let source = HelixDbSource::Disk {
            root: directory.path().to_owned(),
            database: "cypher-scaling".into(),
        };
        let config = source
            .embedded_default_config()
            .with_query_telemetry(db::config::QueryTelemetry::Disabled);
        let db = HelixDB::open_with_config(source.clone(), config.clone()).await?;
        let setup = fixture(&db, size).await;
        db.flush_writer().await?;
        db.close().await?;
        setup?;
        let db = HelixDB::open_with_config(source, config).await?;
        let measured = measure(&db, size).await;
        db.close().await?;
        reports.extend(measured?);
        reports.extend(measure_duplicate_join(size).await?);
        reports.extend(measure_product(size).await?);
    }
    Ok(json!({
        "schema_version":1,"storage":"local_disk","debug_build":cfg!(debug_assertions),
        "memory_measurement":"query admission estimate; excludes unintegrated native buffers",
        "storage_measurement":"foreground object-store reads and cache accesses from SlateDB task-scoped observer",
        "samples":reports
    }))
}

async fn fixture(db: &HelixDB, size: usize) -> Result<()> {
    let nodes = db.cypher(cypher::Request::new(format!("UNWIND range(0,{}) AS i CREATE (n:Chain {{key:i}}),(:Left {{key:i}}),(:Right {{key:i}}) RETURN n",size-1))).await?;
    let mut ids = BTreeMap::new();
    for row in nodes.rows {
        let node = &row[0];
        ids.insert(
            node["properties"]["key"].as_u64().ok_or("node key")?,
            node["id"].as_str().ok_or("node ID")?.parse::<u64>()?,
        );
    }
    for start in (0..size).step_by(128) {
        let mut writes = batch::write_batch();
        for n in start..(start + 128).min(size) {
            let target = (n + 1) % size;
            writes = writes.var_as(
                &format!("edge_{n}"),
                traversal::g()
                    .n(graph::NodeRef::id(ids[&(n as u64)]))
                    .add_e(
                        "NEXT",
                        graph::NodeRef::id(ids[&(target as u64)]),
                        Vec::<(&str, helix_ast::value::PropertyValue)>::new(),
                    ),
            );
            // A high-fan-out hub and high-in-degree sink in the same graph.
            if n > 1 {
                writes = writes
                    .var_as(
                        &format!("spoke_{n}"),
                        traversal::g().n(graph::NodeRef::id(ids[&0])).add_e(
                            "SPOKE",
                            graph::NodeRef::id(ids[&(n as u64)]),
                            Vec::<(&str, helix_ast::value::PropertyValue)>::new(),
                        ),
                    )
                    .var_as(
                        &format!("sink_{n}"),
                        traversal::g()
                            .n(graph::NodeRef::id(ids[&(n as u64)]))
                            .add_e(
                                "SINK",
                                graph::NodeRef::id(ids[&1]),
                                Vec::<(&str, helix_ast::value::PropertyValue)>::new(),
                            ),
                    );
            }
            if n % 3 == 0 && n + 2 < size {
                writes = writes
                    .var_as(
                        &format!("triangle_a_{n}"),
                        traversal::g()
                            .n(graph::NodeRef::id(ids[&(n as u64)]))
                            .add_e(
                                "TRIANGLE",
                                graph::NodeRef::id(ids[&((n + 1) as u64)]),
                                Vec::<(&str, helix_ast::value::PropertyValue)>::new(),
                            ),
                    )
                    .var_as(
                        &format!("triangle_b_{n}"),
                        traversal::g()
                            .n(graph::NodeRef::id(ids[&((n + 1) as u64)]))
                            .add_e(
                                "TRIANGLE",
                                graph::NodeRef::id(ids[&((n + 2) as u64)]),
                                Vec::<(&str, helix_ast::value::PropertyValue)>::new(),
                            ),
                    )
                    .var_as(
                        &format!("triangle_c_{n}"),
                        traversal::g()
                            .n(graph::NodeRef::id(ids[&((n + 2) as u64)]))
                            .add_e(
                                "TRIANGLE",
                                graph::NodeRef::id(ids[&(n as u64)]),
                                Vec::<(&str, helix_ast::value::PropertyValue)>::new(),
                            ),
                    );
            }
        }
        db.query(query::QueryRequest::write(writes)).await?;
    }
    let receipt = db
        .query(query::QueryRequest::write(
            batch::write_batch()
                .var_as(
                    "index",
                    traversal::g().create_index_if_not_exists(
                        index::IndexSpec::node_unique_equality("Chain", "key"),
                    ),
                )
                .returning(["index"]),
        ))
        .await?;
    let operation = receipt["index"]["operation_id"]
        .as_str()
        .ok_or("index operation ID")?;
    tokio::time::timeout(Duration::from_secs(60), async {
        loop {
            let response = db
                .query(query::QueryRequest::read(
                    batch::read_batch()
                        .var_as("status", traversal::g().get_index_operation(operation))
                        .returning(["status"]),
                ))
                .await?;
            match response["status"]["status"].as_str() {
                Some("succeeded") => return Ok::<_, Box<dyn std::error::Error + Send + Sync>>(()),
                Some("queued" | "running") => tokio::task::yield_now().await,
                _ => return Err(format!("index build did not succeed: {response}").into()),
            }
        }
    })
    .await??;
    Ok(())
}

// Keep duplicate-key fixtures separate so adding this case does not change the
// graph topology, source labels or stored payloads of the existing benchmarks.
async fn measure_duplicate_join(size: usize) -> Result<Vec<serde_json::Value>> {
    let directory = tempfile::tempdir()?;
    let source = HelixDbSource::Disk {
        root: directory.path().to_owned(),
        database: "cypher-duplicate-join-scaling".into(),
    };
    let config = source
        .embedded_default_config()
        .with_query_telemetry(db::config::QueryTelemetry::Disabled);
    let db = HelixDB::open_with_config(source.clone(), config.clone()).await?;
    let setup = db.cypher(cypher::Request::new(format!(
        "UNWIND range(0,{}) AS i CREATE (:L {{key:toInteger(i/64)}}),(:R {{key:toInteger(i/64)}})",size-1,
    ))).await;
    db.flush_writer().await?;
    db.close().await?;
    setup?;
    let db = HelixDB::open_with_config(source, config).await?;
    let matches = size / 64 * 64 * 64 + (size % 64).pow(2);
    let measured = measure_cases(
        &db,
        size,
        [(
            "duplicate_join",
            "MATCH (a:L),(b:R) WHERE a.key=b.key RETURN count(*)".into(),
            json!([[matches]]),
        )],
    )
    .await;
    db.close().await?;
    measured
}

// Independent fixture: keep the established graph benchmark denominator stable.
async fn measure_product(size: usize) -> Result<Vec<serde_json::Value>> {
    let directory = tempfile::tempdir()?;
    let source = HelixDbSource::Disk {
        root: directory.path().to_owned(),
        database: "cypher-product-scaling".into(),
    };
    let config = source
        .embedded_default_config()
        .with_query_telemetry(db::config::QueryTelemetry::Disabled);
    let db = HelixDB::open_with_config(source.clone(), config.clone()).await?;
    let inner = size.min(64);
    let setup = db.cypher(cypher::Request::new(format!(
        "CREATE (:Anchor) WITH 1 AS marker UNWIND range(1,{size}) AS k CREATE (:Outer {{key:k}}) WITH k WHERE k<={inner} CREATE (:Inner {{key:k}})"
    ))).await;
    db.flush_writer().await?;
    db.close().await?;
    setup?;
    let db = HelixDB::open_with_config(source, config).await?;
    let measured = measure_cases(
        &db,
        size,
        [
            (
                "product_aggregate",
                "MATCH (a:Outer),(b:Inner) RETURN count(*),sum(a.key),sum(b.key)".into(),
                json!([[
                    size * inner,
                    size * (size + 1) / 2 * inner,
                    inner * (inner + 1) / 2 * size
                ]]),
            ),
            (
                "product_limit",
                "MATCH (a:Outer),(b:Inner) RETURN 1 AS found LIMIT 1".into(),
                json!([[1]]),
            ),
            (
                "product_correlated_aggregate",
                format!("UNWIND range(1,{size}) AS outer MATCH (a:Inner),(b:Anchor) RETURN count(*),sum(outer)"),
                json!([[size * inner, size * (size + 1) / 2 * inner]]),
            ),
            (
                "product_correlated_join",
                format!("UNWIND range(1,{size}) AS outer MATCH (a:Inner),(b:Inner) WHERE a.key=b.key RETURN count(*),sum(outer)"),
                json!([[size * inner, size * (size + 1) / 2 * inner]]),
            ),
        ],
    )
    .await;
    db.close().await?;
    measured
}

async fn measure(db: &HelixDB, size: usize) -> Result<Vec<serde_json::Value>> {
    let correlated_values: Vec<_> = (0..4 * size)
        .map(|index| index % (size + 1))
        .filter(|key| *key < size)
        .collect();
    let mixed_values = (0..size)
        .flat_map(|key| [key, key + 1])
        .filter(|key| key % 2 == 0)
        .flat_map(|key| [key, key])
        .collect::<Vec<_>>();
    let mut mixed_top = mixed_values.clone();
    mixed_top.sort_unstable_by(|left, right| right.cmp(left));
    mixed_top.truncate(5);
    let mixed_prefix = "MATCH (a:Left) UNWIND [a.key,a.key+1] AS key WITH key WHERE key%2=0 UNWIND [key,key] AS value";
    let mut compact_chain = "MATCH (a:Left) WITH a.key AS value_0".to_owned();
    for index in 1..65 {
        compact_chain.push_str(&format!(" WITH value_{} AS value_{index}", index - 1));
    }
    compact_chain.push_str(" RETURN sum(value_64)");
    let queries = [
        (
            "selective_index",
            format!("MATCH (n:Chain {{key:{}}}) RETURN n.key", size / 2),
            json!([[size / 2]]),
        ),
        (
            "membership_index",
            format!("MATCH (n:Chain) WHERE n.key IN [0,{},{},{}] RETURN n.key ORDER BY n.key", size / 2, size - 1, size + 1),
            json!([[0], [size / 2], [size - 1]]),
        ),
        (
            "correlated_index",
            format!("UNWIND [0,{},null,{}] AS key OPTIONAL MATCH (n:Chain {{key:key}}) RETURN key,n.key ORDER BY key", size / 2, size + 1),
            json!([[0,0],[size / 2,size / 2],[size + 1,null],[null,null]]),
        ),
        (
            "chain",
            "MATCH (a:Chain)-[:NEXT]->(b)-[:NEXT]->(c) RETURN count(*)".into(),
            json!([[size]]),
        ),
        (
            "correlated_index_aggregate",
            format!("UNWIND range(0,{}) AS i WITH i%{} AS key OPTIONAL MATCH (n:Chain {{key:key}}) RETURN count(*),count(n),sum(n.key)", 4 * size - 1, size + 1),
            json!([[4 * size, correlated_values.len(), correlated_values.iter().sum::<usize>()]]),
        ),
        (
            "correlated_index_chain",
            format!("UNWIND range(0,{}) AS i WITH i%{} AS key OPTIONAL MATCH (a:Chain {{key:key}})-[:NEXT]->(b) RETURN count(*),count(a),sum(b.key)",4*size-1,size+1),
            json!([[4*size,correlated_values.len(),correlated_values.iter().map(|key|(key+1)%size).sum::<usize>()]]),
        ),
        (
            "correlated_index_product",
            format!("UNWIND range(0,{}) AS key MATCH (a:Chain {{key:key}}),(b:Left) RETURN count(*),sum(a.key)",size.min(64)-1),
            json!([[size.min(64)*size,size.min(64)*(size.min(64)-1)/2*size]]),
        ),
        (
            "correlated_index_join",
            format!("UNWIND range(0,{}) AS i WITH i%{} AS key OPTIONAL MATCH (a:Chain {{key:key}}),(b:Right) WHERE a.key=b.key RETURN count(*),count(a),sum(b.key)",4*size-1,size+1),
            json!([[4*size,correlated_values.len(),correlated_values.iter().sum::<usize>()]]),
        ),
        (
            "barrier_distinct_product",
            format!("UNWIND range(0,{}) AS i WITH DISTINCT i%{} AS key MATCH (a:Chain {{key:key}}),(b:Left) RETURN count(*),sum(a.key)",2*size.min(64)-1,size.min(64)),
            json!([[size.min(64)*size,size.min(64)*(size.min(64)-1)/2*size]]),
        ),
        (
            "barrier_sorted_top_k",
            format!("UNWIND range(0,{}) AS key WITH key ORDER BY key DESC OPTIONAL MATCH (a:Chain {{key:key}})-[:NEXT]->(b) RETURN b.key ORDER BY b.key DESC LIMIT 5",size.min(64)-1),
            {
                let mut expected=(0..size.min(64)).map(|key|(key+1)%size).collect::<Vec<_>>();
                expected.sort_unstable_by(|a,b|b.cmp(a));
                json!(expected.into_iter().take(5).map(|key|vec![key]).collect::<Vec<_>>())
            },
        ),
        (
            "barrier_aggregate_star",
            "UNWIND [0,0] AS key WITH min(key) AS key MATCH (a:Chain {key:key})-[:SPOKE]->(b) RETURN count(*),sum(b.key)".into(),
            json!([[size-2,size*(size-1)/2-1]]),
        ),
        (
            "star",
            "MATCH (a:Chain {key:0})-[:SPOKE]->(b) RETURN count(*)".into(),
            json!([[size - 2]]),
        ),
        (
            "star_limit",
            "MATCH (a:Chain)-[:SPOKE]->(b) RETURN 1 AS found LIMIT 1".into(),
            json!([[1]]),
        ),
        (
            "cycle",
            "MATCH (a:Chain)-[:TRIANGLE]->(b)-[:TRIANGLE]->(c)-[:TRIANGLE]->(a) RETURN count(*)"
                .into(),
            json!([[size / 3 * 3]]),
        ),
        (
            "skew",
            "MATCH (a:Chain {key:0})-[:SPOKE]->(b)-[:SINK]->(c) RETURN count(*)".into(),
            json!([[size - 2]]),
        ),
        (
            "join",
            "MATCH (a:Left),(b:Right) WHERE a.key=b.key RETURN count(*)".into(),
            json!([[size]]),
        ),
        (
            "optional",
            "MATCH (a:Left) OPTIONAL MATCH (a)-[:MISSING]->(b) RETURN count(*)".into(),
            json!([[size]]),
        ),
        (
            "optional_limit",
            "MATCH (a:Left) OPTIONAL MATCH (a)-[:MISSING]->(b) WITH a, b LIMIT 1 RETURN count(*), count(b)".into(),
            json!([[1, 0]]),
        ),
        (
            "optional_hub_limit",
            "MATCH (a:Chain) OPTIONAL MATCH (a)-[:SPOKE]->(b) WITH a, b LIMIT 1 RETURN count(*)".into(),
            json!([[1]]),
        ),
        (
            "where_limit",
            "MATCH (a:Left) WHERE a.key >= 0 AND a.key IS NOT NULL WITH a LIMIT 3 RETURN count(*)".into(),
            json!([[3]]),
        ),
        (
            "bound_chain",
            "MATCH (a:Chain) OPTIONAL MATCH p=(a)-[:NEXT]->(b)-[:NEXT]->(c) RETURN count(*),count(p),sum(length(p))".into(),
            // NEXT forms one directed cycle. Every start has exactly one
            // two-edge path, with distinct edge identities at these sizes.
            json!([[size,size,2*size]]),
        ),
        (
            "aggregation",
            "MATCH (a:Left) RETURN sum(a.key),avg(a.key)".into(),
            json!([[size * (size - 1) / 2, (size - 1) as f64 / 2.0]]),
        ),
        (
            "average_large_integer",
            "MATCH (a:Left) RETURN avg(9223372036854775807)".into(),
            json!([[i64::MAX as f64]]),
        ),
        (
            "average_large_float",
            "MATCH (a:Left) RETURN avg(1e308)".into(),
            json!([[1e308]]),
        ),
        (
            "average_grouped_float",
            "MATCH (a:Left) RETURN a.key % 16 AS bucket,avg(1e308) AS mean ORDER BY bucket".into(),
            json!((0..size.min(16)).map(|bucket|json!([bucket,1e308])).collect::<Vec<_>>()),
        ),
        (
            "top_k",
            "MATCH (a:Left) RETURN a.key AS key ORDER BY key DESC LIMIT 3".into(),
            json!([[size - 1], [size - 2], [size - 3]]),
        ),
        (
            "distinct_window",
            "MATCH (a:Left) RETURN DISTINCT a.key AS key SKIP 1 LIMIT 2".into(),
            json!([[1], [2]]),
        ),
        (
            "distinct_empty_window",
            "MATCH (a:Left) RETURN DISTINCT a.key AS key SKIP 2147483647 LIMIT 0".into(),
            json!([]),
        ),
        (
            "top_k_empty_window",
            "MATCH (a:Left) RETURN a.key AS key ORDER BY key DESC SKIP 2147483647 LIMIT 0".into(),
            json!([]),
        ),
        (
            "projection_chain",
            "MATCH (a:Left) WITH a.key AS key WITH key+1 AS value RETURN sum(value),avg(value)".into(),
            json!([[size * (size + 1) / 2, (size + 1) as f64 / 2.0]]),
        ),
        (
            "compact_projection_chain",
            compact_chain,
            json!([[size * (size - 1) / 2]]),
        ),
        (
            "projection_chain_top_k",
            "MATCH (a:Left) WITH a.key AS key WITH key+1 AS value RETURN value ORDER BY value DESC LIMIT 3".into(),
            json!([[size], [size - 1], [size - 2]]),
        ),
        (
            "projection_chain_limit",
            "MATCH (a:Left) WITH a AS first WITH first AS second RETURN 1 AS found LIMIT 1".into(),
            json!([[1]]),
        ),
        (
            "composed_window_limit",
            "MATCH (a:Left) WITH a LIMIT 1000000 WITH a SKIP 2 LIMIT 10000 RETURN 1 AS found LIMIT 3".into(),
            json!([[1], [1], [1]]),
        ),
        (
            "composed_window_exhausted",
            "MATCH (a:Left) WITH a LIMIT 2 WITH a SKIP 3 LIMIT 5 RETURN count(*)".into(),
            json!([[0]]),
        ),
        (
            "composed_window_range",
            "UNWIND range(1,1000000000) AS x WITH x LIMIT 1000000 WITH x SKIP 5 LIMIT 200 RETURN x SKIP 6 LIMIT 2".into(),
            json!([[12], [13]]),
        ),
        (
            "empty_window_skips",
            "MATCH (a:Left) WITH a SKIP 1000000 LIMIT 1000000 RETURN a SKIP 1000000 LIMIT 0".into(),
            json!([]),
        ),
        (
            "empty_window_range",
            "UNWIND range(1,1000000000) AS x WITH x SKIP 1000000 LIMIT 1000000 RETURN x SKIP 1000000 LIMIT 0".into(),
            json!([]),
        ),
        (
            "mixed_unwind_aggregation",
            format!("{mixed_prefix} RETURN count(*),sum(value)"),
            json!([[mixed_values.len(), mixed_values.iter().sum::<usize>()]]),
        ),
        (
            "mixed_unwind_top_k",
            format!("{mixed_prefix} RETURN value ORDER BY value DESC LIMIT 5"),
            json!(mixed_top.into_iter().map(|value| [value]).collect::<Vec<_>>()),
        ),
        (
            "mixed_scalar_aggregation",
            "MATCH (a:Left) RETURN 1+sum(a.key)+count(*) AS total ORDER BY 2-sum(a.key)"
                .into(),
            json!([[1 + size * (size - 1) / 2 + size]]),
        ),
        (
            "mixed_scalar_aggregation_top_k",
            "MATCH (a:Left) WITH a.key%7 AS g,a.key AS x RETURN g,1+sum(x) AS total ORDER BY 2-sum(x),g LIMIT 3".into(),
            {
                let mut groups = BTreeMap::<usize, usize>::new();
                for key in 0..size {
                    *groups.entry(key % 7).or_default() += key;
                }
                let mut expected: Vec<_> = groups.into_iter().collect();
                expected.sort_unstable_by(|a,b| b.1.cmp(&a.1).then_with(||a.0.cmp(&b.0)));
                json!(expected.into_iter().take(3).map(|(group,sum)| [group,1+sum]).collect::<Vec<_>>())
            },
        ),
    ];
    measure_cases(db, size, queries).await
}

async fn measure_cases(
    db: &HelixDB,
    size: usize,
    queries: impl IntoIterator<Item = (&'static str, String, serde_json::Value)>,
) -> Result<Vec<serde_json::Value>> {
    let mut measurements = Vec::new();
    for (case, statement, expected) in queries {
        for iteration in 0..4 {
            let observer = slatedb::QueryMetricsObserver::default();
            let started = Instant::now();
            let response = slatedb::scope_query_metrics(
                observer.clone(),
                db.cypher(cypher::Request::new(&statement)),
            )
            .await
            .map_err(|error| format!("{case} at size {size}: {error}"))?;
            let elapsed = started.elapsed().as_micros();
            if serde_json::to_value(&response.rows)? != expected {
                return Err(format!("incorrect {case} result at size {size}").into());
            }
            if case == "duplicate_join" {
                let matches = size / 64 * 64 * 64 + (size % 64).pow(2);
                // Build IDs scale linearly; probe output must remain bounded by
                // a batch even when each key has 64 duplicates on both sides.
                if response.resources.peak_memory_bytes > 2 * 1024 * 1024 + 64 * size
                    || response.resources.reads.scans != 0
                    || response.resources.reads.point_gets > 2
                    || response.resources.reads.multi_get_batches
                        > 2 * matches.div_ceil(512) + 4 * size.div_ceil(512) + 8
                {
                    return Err(format!("duplicate join exceeded its memory/access guard at size {size}: peak={}, reads={:?}",response.resources.peak_memory_bytes,response.resources.reads).into());
                }
            }
            if case.starts_with("product_")
                && (response.resources.peak_memory_bytes > 2 * 1024 * 1024 + 64 * size
                    || response.resources.reads.scans != 0
                    || response.resources.reads.point_gets != 2)
            {
                return Err(format!("{case} exceeded its memory/source-read guard at size {size}: peak={}, reads={:?}",response.resources.peak_memory_bytes,response.resources.reads).into());
            }
            // Three unique owners and one absent key: index reads, never a scan.
            if case == "membership_index"
                && (response.resources.reads.scans != 0
                    || response.resources.reads.point_gets > 4
                    || response.resources.reads.multi_get_keys > 16)
            {
                return Err(format!(
                    "{case} read beyond its indexed members at size {size}: {:?}",
                    response.resources.reads,
                )
                .into());
            }
            // A limit across a pure OPTIONAL MATCH expands only demanded
            // parents, and stops a hub parent after one correlated batch: 170
            // edge pairs, each one point get and two multi-get keys.
            if (case == "optional_limit"
                && (response.resources.reads.scans != 0
                    || response.resources.reads.point_gets > 4
                    || response.resources.reads.multi_get_keys > 16))
                || (case == "optional_hub_limit"
                    && (response.resources.reads.scans != 0
                        || response.resources.reads.point_gets > 180
                        || response.resources.reads.multi_get_keys > 360))
            {
                return Err(format!(
                    "{case} expanded beyond its demanded parents at size {size}: {:?}",
                    response.resources.reads,
                )
                .into());
            }
            // A WHERE that cannot fail stops its source at the demanded rows.
            if case == "where_limit"
                && (response.resources.reads.scans != 0
                    || response.resources.reads.point_gets > 4
                    || response.resources.reads.multi_get_keys > 16)
            {
                return Err(format!(
                    "{case} read beyond its demanded candidates at size {size}: {:?}",
                    response.resources.reads,
                )
                .into());
            }
            if case == "product_limit"
                && (response.resources.reads.multi_get_batches > 3
                    || response.resources.reads.multi_get_keys > 4)
            {
                return Err(format!(
                    "product limit read beyond its demanded candidates at size {size}: {:?}",
                    response.resources.reads,
                )
                .into());
            }
            if case == "projection_chain_limit" && response.resources.reads.multi_get_keys > 8 {
                return Err(format!(
                    "downstream limit failed to bound property reads at size {size}"
                )
                .into());
            }
            if case.starts_with("composed_window_")
                && (response.resources.reads.multi_get_keys > 16
                    || response.resources.peak_memory_bytes > 256 * 1024)
            {
                return Err(format!(
                    "{case} exceeded its composed demand guard at size {size}: peak={}, reads={:?}",
                    response.resources.peak_memory_bytes, response.resources.reads
                )
                .into());
            }
            if case.starts_with("empty_window_")
                && (response.resources.reads.multi_get_keys != 0
                    || response.resources.peak_memory_bytes > 128 * 1024)
            {
                return Err(format!(
                    "{case} exceeded its empty-source demand guard at size {size}: peak={}, reads={:?}",
                    response.resources.peak_memory_bytes, response.resources.reads
                )
                .into());
            }
            if matches!(
                case,
                "distinct_window" | "distinct_empty_window" | "top_k_empty_window"
            ) && response.resources.peak_memory_bytes > 2 * 1024 * 1024
            {
                return Err(format!(
                    "{case} exceeded its constant retained-state guard at size {size}: peak={}",
                    response.resources.peak_memory_bytes,
                )
                .into());
            }
            if case.starts_with("average_")
                // Numeric state stays bounded per group. These workloads have
                // one or at most sixteen groups; source/property reads batch.
                && (response.resources.peak_memory_bytes > 2 * 1024 * 1024
                    || response.resources.reads.multi_get_keys > 3 * size
                    || response.resources.reads.multi_get_batches > 3 * size.div_ceil(512)
                    || response.resources.reads.point_gets > 1
                    || response.resources.reads.scans != 0)
            {
                return Err(format!(
                    "{case} exceeded its bounded-state/read guard at size {size}: peak={}, reads={:?}",
                    response.resources.peak_memory_bytes, response.resources.reads,
                ).into());
            }
            if case.starts_with("mixed_scalar_aggregation")
                // The existing 512-row graph hydration/validation batch peaks
                // near 1.4 MiB. Leave bounded aggregate-state headroom while
                // rejecting retention of the complete 4,096-row relation.
                && (response.resources.peak_memory_bytes > 2 * 1024 * 1024
                    || response.resources.reads.multi_get_keys > 3 * size
                    || response.resources.reads.multi_get_batches > 3 * size.div_ceil(512)
                    || response.resources.reads.scans != 0)
            {
                return Err(format!(
                    "{case} exceeded its memory/property-read guard at size {size}: peak={}, reads={:?}",
                    response.resources.peak_memory_bytes, response.resources.reads,
                ).into());
            }
            if case == "compact_projection_chain"
                // The fixture also retains graph hydration and validation batches.
                // Three key passes match the ordinary projection-chain baseline;
                // additional aliases must not introduce additional graph reads.
                && (response.resources.peak_memory_bytes > 2 * 1024 * 1024
                    || response.resources.reads.multi_get_keys > 3 * size
                    || response.resources.reads.multi_get_batches > 3 * size.div_ceil(512)
                    || response.resources.reads.point_gets > 1
                    || response.resources.reads.scans != 0)
            {
                return Err(format!(
                    "long WITH chain exceeded its memory/property-read guard at size {size}: peak={}, reads={:?}",
                    response.resources.peak_memory_bytes, response.resources.reads,
                ).into());
            }
            if case == "correlated_index_aggregate"
                // The allocator-verified sparse map bounds replace the old
                // undercounted 512 KiB estimate. One MiB covers a normal batch;
                // retaining the 16,384-row input would still fail this guard.
                && (response.resources.peak_memory_bytes > 1024 * 1024
                    || response.resources.reads.scans != 0
                    || response.resources.reads.point_gets > 8 * size
                    // Candidate and completion events share each 512-event
                    // batch; validation and aggregation each hydrate its rows.
                    || response.resources.reads.multi_get_batches > 8 * size.div_ceil(256) + 8)
            {
                return Err(format!(
                    "correlated lookup exceeded its memory/access guard at size {size}: peak={}, reads={:?}",
                    response.resources.peak_memory_bytes, response.resources.reads,
                ).into());
            }
            // Every probe is one point get for its index entry, and every match
            // one for its owner's record. An expanded match adds one for its
            // neighbor row and one for the pair row of each edge. The chain and
            // the join probe 4 * size rows, the star one key, and the others
            // `probes` keys. Multi-gets read endpoints and properties: two
            // batches for an expanded probe, one for a joined probe, and shared
            // batches for the rest.
            let probes = size.min(64);
            let indexed_reads = match case {
                "correlated_index_chain" => Some((16 * size, 9 * size + 8)),
                "correlated_index_join" => Some((8 * size, 5 * size + 8)),
                "correlated_index_product" | "barrier_distinct_product" => {
                    Some((2 * probes + 1, (probes + 1) * size.div_ceil(128) + 8))
                }
                "barrier_sorted_top_k" => Some((4 * probes, 2 * probes + 8)),
                "barrier_aggregate_star" => Some((size + 1, 8 * size.div_ceil(256) + 8)),
                _ => None,
            };
            // The join retains its build side in a table that doubles, so a row
            // costs up to 2 * 8/7 buckets of 145 bytes just after it grows.
            let indexed_memory = match case {
                "correlated_index_join" => 1024 * 1024 + 352 * size,
                _ => 2 * 1024 * 1024 + 64 * size,
            };
            if indexed_reads.is_some_and(|(point_gets, multi_get_batches)| {
                response.resources.peak_memory_bytes > indexed_memory
                    || response.resources.reads.scans != 0
                    || response.resources.reads.point_gets > point_gets
                    || response.resources.reads.multi_get_batches > multi_get_batches
            }) {
                return Err(format!("{case} exceeded its indexed pattern memory/read guard at size {size}: peak={}, reads={:?}",response.resources.peak_memory_bytes,response.resources.reads).into());
            }
            if case == "star_limit"
                && (response.resources.reads.scans != 0
                    || response.resources.reads.point_gets > 4
                    || response.resources.reads.multi_get_keys > 16)
            {
                return Err(format!(
                    "{case} read beyond its demanded edge at size {size}: {:?}",
                    response.resources.reads,
                )
                .into());
            }
            if matches!(case, "optional" | "bound_chain")
                && response.resources.peak_memory_bytes > 1024 * 1024
            {
                return Err(format!(
                    "{case} retained its correlated relation at size {size}: peak={}",
                    response.resources.peak_memory_bytes,
                )
                .into());
            }
            if case == "bound_chain"
                && (response.resources.reads.scans != 0
                    || response.resources.reads.point_gets > 4 * size + 1
                    || response.resources.reads.multi_get_batches
                        > 4 * size + 2 * size.div_ceil(512) + 8)
            {
                // The two expansions retain per-parent topology reads: a
                // neighbor row and the pair row of its one edge. Final pattern
                // metadata must share batches across those parents.
                return Err(format!(
                    "bound-chain property hydration regressed at size {size}: {:?}",
                    response.resources.reads,
                )
                .into());
            }
            // The star's count finds its hub by key in four point gets, then
            // reads the hub's `size - 2` spokes in chunks of up to 1024: one
            // scan per chunk, or one point get for a last chunk of one. It
            // hydrates no endpoint. A count that reports fewer scans or
            // scanned spokes has lost reads.
            if case == "star"
                && (response.resources.reads.point_gets > 5
                    || response.resources.reads.multi_get_batches != 0
                    || !(1..=(size - 2).div_ceil(1024)).contains(&response.resources.reads.scans)
                    || !(size - 3..=size - 2).contains(&response.resources.reads.scan_rows))
            {
                return Err(format!(
                    "{case} did not read just its hub and spokes at size {size}: {:?}",
                    response.resources.reads,
                )
                .into());
            }
            if case.starts_with("mixed_unwind_")
                && response.resources.reads.multi_get_batches > 4 * size.div_ceil(512) + 4
            {
                return Err(
                    format!("UNWIND failed to batch input property reads at size {size}").into(),
                );
            }
            // Each hop reads its parents' neighbor rows again, one point get
            // each, while an edge's pair row is read once and then reused from
            // the request's read cache. The cycle looks up the pair of each
            // closing edge too. The chain's last parent ends on its first edge,
            // whose pair row a full cache has evicted. Endpoints and properties
            // share batches.
            let batches = size.div_ceil(512);
            let expansion_reads = match case {
                "chain" => Some((3 * size + 2, 10 * batches + 2)),
                "cycle" => Some((4 * size + 1, 10 * batches + 2)),
                "skew" => Some((3 * size, 5 * batches + 4)),
                "optional" => Some((size + 1, batches + 1)),
                _ => None,
            };
            if expansion_reads.is_some_and(|(point_gets, multi_get_batches)| {
                response.resources.reads.scans != 0
                    || response.resources.reads.point_gets > point_gets
                    || response.resources.reads.multi_get_batches > multi_get_batches
            }) {
                return Err(format!(
                    "{case} exceeded its expansion read guard at size {size}: {:?}",
                    response.resources.reads,
                )
                .into());
            }
            let storage = observer.snapshot();
            measurements.push(json!({"case":case,"size":size,"iteration":iteration,"latency_micros":elapsed,
                "planner":response.diagnostics,"peak_memory_bytes":response.resources.peak_memory_bytes,"logical_reads":response.resources.reads,
                "object_storage_reads":storage.object_storage_reads,
                "block_cache_hits":storage.block_cache.hits,"block_cache_misses":storage.block_cache.misses,
                "object_cache_hits":storage.object_cache.hits,"object_cache_misses":storage.object_cache.misses}));
        }
    }
    Ok(measurements)
}

#[cfg(test)]
mod tests {
    /// Reads do not depend on timing or the build profile, so a change that
    /// moves a case past its read guard fails here. The hub has 198 edges,
    /// more than the 170 of one correlated batch, so reading it whole shows.
    /// The join's hash table comes near its memory guard at this size too; the
    /// other memory guards need larger ones.
    ///
    /// A guard finds its case by name, so a renamed case would lose it.
    #[test]
    fn every_case_stays_within_its_read_guards() {
        let report = super::report(vec![200]).unwrap();
        let samples = report["samples"].as_array().unwrap();
        for guarded in [
            "bound_chain",
            "chain",
            "cycle",
            "skew",
            "optional",
            "optional_limit",
            "optional_hub_limit",
            "star",
            "star_limit",
            "correlated_index_chain",
            "correlated_index_join",
            "correlated_index_product",
            "barrier_distinct_product",
            "barrier_sorted_top_k",
            "barrier_aggregate_star",
        ] {
            assert!(
                samples.iter().any(|sample| sample["case"] == guarded),
                "{guarded} ran"
            );
        }
    }
}
