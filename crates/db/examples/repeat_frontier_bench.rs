//! Repeat timings for closure, exact-depth, `until` and k-hop traversals whose
//! repeat feeds `dedup()`, friends-of-friends repeats read by `limit(10)` or
//! `exists()`, plus a bare walk count as a control.
//!
//! Seeds two disjoint graphs in one in-memory database:
//!
//! - a layered DAG of `PROBE_LAYERS` (default 10) layers of `PROBE_WIDTH`
//!   (default 100) `Asset` nodes, each with `PROBE_DEGREE` (default 4)
//!   `DEPENDS_ON` edges to pseudo-random nodes of the next layer, read from
//!   one node of the first layer;
//! - a cyclic graph of 200 `Peer` nodes, each with a `DEPENDS_ON` edge to the
//!   next node and two to pseudo-random nodes;
//! - `PROBE_USERS` (default 20000) `User` nodes, one in twenty with tenant
//!   `t7`, each with two `FOLLOWS` edges to pseudo-random users, for
//!   friends-of-friends repeats read by `limit(10)` or `exists()`.
//!
//! Each case is planned once and executed `PROBE_RUNS` (default 5) times.
//! One line per case reports the result size (rows, or the count), the median
//! milliseconds and a hash of the result, so that runs on two commits can be
//! checked for equal results. `PROBE_CASE` keeps only the cases whose name
//! contains it. `walk_count` returns one row per walk, so it stays
//! exponential in the depth.
//!
//! Uses only public APIs, so it builds on commits before and after a change.
//! Run in release mode:
//! `cargo run --release -p db --example repeat_frontier_bench`.
use db::execution::interpreter::ReturnedValue;
use db::{HelixDB, HelixDbSource};
use helix_ast::prelude::*;
use helix_planner::{context::ParamBindings, planning};
use std::time::Instant;

type Result<T> = std::result::Result<T, Box<dyn std::error::Error + Send + Sync>>;

const EDGE: &str = "DEPENDS_ON";
const CYCLE_NODES: u64 = 200;
const CYCLE_DEGREE: u64 = 3;
const CYCLE_MAX_DEPTH: usize = 10;
const K_HOPS: usize = 4;
const WRITES_PER_BATCH: usize = 500;
const FOLLOWS: &str = "FOLLOWS";
const USER_DEGREE: u64 = 2;

fn main() -> Result<()> {
    std::thread::Builder::new()
        .name("repeat-frontier".into())
        .stack_size(16 * 1024 * 1024)
        .spawn(|| {
            tokio::runtime::Builder::new_current_thread()
                .enable_all()
                .build()?
                .block_on(run())
        })?
        .join()
        .expect("benchmark thread did not panic")
}

/// Reads a positive integer setting, or `default` when it is unset.
fn setting(name: &str, default: u64) -> Result<u64> {
    let Ok(value) = std::env::var(name) else {
        return Ok(default);
    };
    match value.parse::<u64>()? {
        0 => Err(format!("{name} must be positive").into()),
        parsed => Ok(parsed),
    }
}

async fn run() -> Result<()> {
    let layers = setting("PROBE_LAYERS", 10)?;
    let width = setting("PROBE_WIDTH", 100)?;
    let degree = setting("PROBE_DEGREE", 4)?;
    let runs = setting("PROBE_RUNS", 5)?;
    let users = setting("PROBE_USERS", 20_000)?;
    let filter = std::env::var("PROBE_CASE").unwrap_or_default();
    if layers < 2 {
        return Err("PROBE_LAYERS must be at least 2".into());
    }

    // A fresh database hands out node IDs from zero in creation order: the
    // DAG takes `layer * width + index`, then the cycle and the users follow.
    let dag_nodes = layers * width;
    let first_user = dag_nodes + CYCLE_NODES;
    let nodes = (0..dag_nodes)
        .map(|id| ("Asset", format!("asset-{}-{}", id / width, id % width)))
        .chain((0..CYCLE_NODES).map(|index| ("Peer", format!("peer-{index}"))))
        .chain((0..users).map(|index| ("User", format!("user-{index}"))))
        .collect::<Vec<_>>();
    let mut state: u64 = 0x2545_f491_4f6c_dd1d;
    let mut next = |bound: u64| {
        state = state
            .wrapping_mul(6_364_136_223_846_793_005)
            .wrapping_add(1_442_695_040_888_963_407);
        (state >> 33) % bound
    };
    let mut edges = Vec::new();
    for from in 0..dag_nodes - width {
        let next_layer = (from / width + 1) * width;
        edges.extend((0..degree).map(|_| (from, next_layer + next(width), EDGE)));
    }
    for index in 0..CYCLE_NODES {
        edges.push((
            dag_nodes + index,
            dag_nodes + (index + 1) % CYCLE_NODES,
            EDGE,
        ));
        edges.extend(
            (1..CYCLE_DEGREE).map(|_| (dag_nodes + index, dag_nodes + next(CYCLE_NODES), EDGE)),
        );
    }
    for index in 0..users {
        edges.extend(
            (0..USER_DEGREE).map(|_| (first_user + index, first_user + next(users), FOLLOWS)),
        );
    }

    let db = HelixDB::open(HelixDbSource::InMemory {
        database: "repeat-frontier-bench".to_owned(),
    })
    .await?;
    let node_batches = nodes.chunks(WRITES_PER_BATCH).map(|chunk| {
        chunk
            .iter()
            .enumerate()
            .fold(write_batch(), |batch, (offset, (label, name))| {
                let tenant = match name.strip_prefix("user-").map(str::parse::<u64>) {
                    Some(Ok(index)) if index % 20 == 7 => "t7",
                    _ => "other",
                };
                batch.var_as(
                    &format!("node_{offset}"),
                    g().add_n(
                        *label,
                        vec![
                            ("name", PropertyInput::from(name.as_str())),
                            ("tenant", PropertyInput::from(tenant)),
                        ],
                    ),
                )
            })
    });
    let edge_batches = edges.chunks(WRITES_PER_BATCH).map(|chunk| {
        chunk
            .iter()
            .enumerate()
            .fold(write_batch(), |batch, (offset, &(from, to, label))| {
                batch.var_as(
                    &format!("edge_{offset}"),
                    g().n(NodeRef::id(from)).add_e(
                        label,
                        NodeRef::id(to),
                        Vec::<(&str, PropertyInput)>::new(),
                    ),
                )
            })
    });
    // Nodes commit before the edges that name them.
    for batch in node_batches.chain(edge_batches) {
        let plan =
            planning::plan_write_batch(&batch, &db.planner_context(ParamBindings::default()))?;
        db.execute(&plan, ParamBindings::default()).await?;
    }

    let root = 0;
    let target = dag_nodes - width;
    let target_name = nodes[target as usize].1.clone();
    let peer = dag_nodes;
    let hops = usize::try_from(layers - 1)?;
    let depends_on = || sub().out(Some(EDGE));
    let follows = || sub().out(Some(FOLLOWS));
    let cases: Vec<(&str, Traversal<Terminal>)> = vec![
        (
            "id_check",
            g().n(NodeRef::id(target))
                .where_(Predicate::eq("name", target_name.clone()))
                .count(),
        ),
        (
            "dag_closure_values",
            g().n(NodeRef::id(root))
                .repeat(RepeatConfig::new(depends_on()).times(hops).emit_all())
                .dedup()
                .values(vec!["name"]),
        ),
        (
            "dag_exact_depth_count",
            g().n(NodeRef::id(root))
                .repeat(RepeatConfig::new(depends_on()).times(hops))
                .dedup()
                .count(),
        ),
        (
            "dag_until_count",
            g().n(NodeRef::id(root))
                .repeat(RepeatConfig::new(depends_on()).until(Predicate::eq("name", target_name)))
                .dedup()
                .count(),
        ),
        (
            "cycle_until_max_depth_count",
            g().n(NodeRef::id(peer))
                .repeat(
                    RepeatConfig::new(depends_on())
                        .until(Predicate::eq("name", "missing"))
                        .max_depth(CYCLE_MAX_DEPTH),
                )
                .dedup()
                .count(),
        ),
        (
            "cycle_k_hop_count",
            g().n(NodeRef::id(peer))
                .repeat(RepeatConfig::new(depends_on()).times(K_HOPS))
                .dedup()
                .count(),
        ),
        (
            "fof_tenant_limit",
            g().n_with_label_where("User", Predicate::eq("tenant", "t7"))
                .repeat(RepeatConfig::new(follows()).times(2))
                .limit(10usize)
                .values(vec!["name"]),
        ),
        (
            "fof_tenant_exists",
            g().n_with_label_where("User", Predicate::eq("tenant", "t7"))
                .repeat(RepeatConfig::new(follows()).times(2))
                .exists(),
        ),
        (
            "fof_label_limit",
            g().n_with_label("User")
                .repeat(RepeatConfig::new(follows()).times(2))
                .limit(10usize)
                .values(vec!["name"]),
        ),
        (
            "fof_label_emit_after_limit",
            g().n_with_label("User")
                .repeat(RepeatConfig::new(follows()).times(2).emit_after())
                .limit(10usize)
                .values(vec!["name"]),
        ),
        (
            "khop_user_limit",
            g().n(NodeRef::id(first_user))
                .repeat(RepeatConfig::new(follows()).times(14))
                .limit(10usize)
                .values(vec!["name"]),
        ),
        (
            "walk_count",
            g().n(NodeRef::id(root))
                .repeat(RepeatConfig::new(depends_on()).times(hops))
                .count(),
        ),
    ];

    println!(
        "layers={layers} width={width} degree={degree} runs={runs} edges={}",
        edges.len()
    );
    let context = db.planner_context(ParamBindings::default());
    'cases: for (name, traversal) in cases {
        // The ID check always runs: every other case starts from a known ID.
        if name != "id_check" && !name.contains(&filter) {
            continue;
        }
        let batch = read_batch().var_as("rows", traversal).returning(["rows"]);
        let plan = planning::plan_read_batch(&batch, &context)?;
        let mut millis = Vec::new();
        let mut results = Vec::new();
        for _ in 0..runs {
            let started = Instant::now();
            // A case can fail on one commit (a query limit) and not another;
            // report it and go on with the rest.
            let result = match db.execute(&plan, ParamBindings::default()).await {
                Ok(result) => result,
                Err(error) => {
                    println!("case={name} error={error}");
                    continue 'cases;
                }
            };
            millis.push(started.elapsed().as_secs_f64() * 1000.0);
            results.push(result);
        }
        if results.iter().any(|result| *result != results[0]) {
            return Err(format!("{name} returned different results across runs").into());
        }
        let size: usize = results[0]
            .returns
            .values()
            .map(|value| match value {
                ReturnedValue::Present(value) => value.len(),
                ReturnedValue::EmptyList => 0,
            })
            .sum();
        if name == "id_check" && size != 1 {
            return Err(format!(
                "node {target} is not {:?}; node IDs moved",
                nodes[target as usize].1
            )
            .into());
        }
        millis.sort_by(f64::total_cmp);
        let hash = xxhash_rust::xxh3::xxh3_64(format!("{:?}", results[0].returns).as_bytes());
        println!(
            "case={name} size={size} median_ms={:.3} hash={hash:016x}",
            millis[millis.len() / 2]
        );
    }
    db.close().await?;
    Ok(())
}
