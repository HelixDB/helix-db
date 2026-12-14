//! Shortest-path latency when the answer does not need the whole component.
//!
//! The fixture is one strongly connected component of `BENCH_NODES` nodes
//! (a ring plus `i -> 2i`, `i -> 2i + 1` chords, so every node is a few hops
//! from node 0) and three probes:
//!
//! - `isolated_target`: the target has no edge that can enter it;
//! - `separate_component`: the target sits on its own three-node cycle;
//! - `hub_source`: the source links to every component node and the target
//!   hangs off the last of them, two hops away.
//!
//! None of these needs to visit the component: a search that explores only
//! what the answer needs keeps all three flat as `BENCH_NODES` grows, while a
//! one-sided search from the source walks the whole component for the last
//! two. `cargo bench` measures and prints the median of
//! `BENCH_ITERS` runs per probe. Under `cargo test`, which passes no `--bench`
//! flag, it runs a small smoke fixture and checks every answer.

use std::time::Instant;

use db::{HelixDB, HelixDbSource};
use helix_ast::prelude::*;

const EDGE_LABEL: &str = "LINKS";
const WRITE_BATCH: usize = 1_000;
const MAX_DEPTH: usize = 64;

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

/// Creates `count` nodes and returns their ids in creation order.
async fn create_nodes(db: &HelixDB, count: usize) -> Vec<u64> {
    let mut ids = Vec::with_capacity(count);
    for start in (0..count).step_by(WRITE_BATCH) {
        let end = (start + WRITE_BATCH).min(count);
        let entries = (start..end)
            .map(|node| {
                BatchEntry::Query(Box::new(NamedQuery {
                    name: Some(format!("n{node}")),
                    condition: None,
                    root: g()
                        .add_n("PathNode", Vec::<(&str, PropertyValue)>::new())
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
    ids
}

async fn create_edges(db: &HelixDB, edges: &[(u64, u64)]) {
    for chunk in edges.chunks(WRITE_BATCH) {
        let entries = chunk
            .iter()
            .map(|(from, to)| {
                BatchEntry::Query(Box::new(NamedQuery {
                    name: None,
                    condition: None,
                    root: g()
                        .n(NodeRef::id(*from))
                        .add_e(
                            EDGE_LABEL,
                            NodeRef::id(*to),
                            Vec::<(&str, PropertyValue)>::new(),
                        )
                        .into_ast(),
                }))
            })
            .collect();
        db.query(QueryRequest::write(WriteBatch {
            entries,
            returns: Vec::new(),
        }))
        .await
        .expect("edge batch is created");
    }
}

/// Runs one shortest-path query and returns the path's node ids.
async fn shortest_path(db: &HelixDB, source: u64, target: u64) -> Vec<u64> {
    let response = db
        .query(QueryRequest::read(
            read_batch()
                .var_as(
                    "path",
                    g().shortest_path(NodeRef::id(source), NodeRef::id(target), MAX_DEPTH),
                )
                .returning(["path"]),
        ))
        .await
        .expect("shortest path runs");
    let path = &response["path"];
    if path.is_null() {
        return Vec::new();
    }
    path.as_array()
        .unwrap_or_else(|| panic!("path is an array or null, got {path:?}"))
        .iter()
        .map(|id| id.as_u64().expect("path holds node ids"))
        .collect()
}

fn main() {
    let measuring = std::env::args().any(|arg| arg == "--bench");
    let (nodes, iters) = if measuring {
        (
            env_or("BENCH_NODES", 20_000_usize),
            env_or("BENCH_ITERS", 50_usize),
        )
    } else {
        (64, 2)
    };
    assert!(
        nodes > 0 && iters > 0,
        "BENCH_NODES and BENCH_ITERS must be positive"
    );
    let runtime = tokio::runtime::Builder::new_current_thread()
        .enable_all()
        .build()
        .expect("bench runtime starts");
    runtime.block_on(async {
        let db = HelixDB::open(HelixDbSource::InMemory {
            database: "shortest-path-reach".to_string(),
        })
        .await
        .expect("database opens");
        let started = Instant::now();
        let component = create_nodes(&db, nodes).await;
        let [isolated, hub, leaf, island_a, island_b, island_c] = create_nodes(&db, 6).await[..]
        else {
            panic!("six probe nodes");
        };
        let edges = component
            .iter()
            .enumerate()
            .flat_map(|(index, from)| {
                [index + 1, 2 * index, 2 * index + 1].map(|to| (*from, component[to % nodes]))
            })
            .chain(component.iter().map(|to| (hub, *to)))
            .chain([
                (isolated, component[0]),
                (component[nodes - 1], leaf),
                (island_a, island_b),
                (island_b, island_c),
                (island_c, island_a),
            ])
            .collect::<Vec<_>>();
        create_edges(&db, &edges).await;
        println!(
            "setup nodes={nodes} edges={} load_s={:.1}",
            edges.len(),
            started.elapsed().as_secs_f64()
        );

        let probes = [
            ("isolated_target", component[0], isolated, Vec::new()),
            ("separate_component", component[0], island_a, Vec::new()),
            (
                "hub_source",
                hub,
                leaf,
                vec![hub, component[nodes - 1], leaf],
            ),
        ];
        for (name, source, target, expected) in probes {
            assert_eq!(shortest_path(&db, source, target).await, expected, "{name}");
            // Sequential awaits: each sample must run alone to time one query.
            let mut micros = Vec::with_capacity(iters);
            for _ in 0..iters {
                let started = Instant::now();
                shortest_path(&db, source, target).await;
                micros.push(started.elapsed().as_micros());
            }
            micros.sort_unstable();
            println!(
                "probe={name} nodes={nodes} iters={iters} median_us={} p90_us={}",
                micros[iters / 2],
                micros[iters * 9 / 10]
            );
        }
        db.close().await.expect("database closes");
    });
}
