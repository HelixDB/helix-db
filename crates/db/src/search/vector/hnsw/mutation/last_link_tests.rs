//! No serial insert leaves a node of a populated graph without a layer-0
//! link, whatever its neighbors' rows drop, and copies of one vector stay
//! part of the graph they are inserted into, also when nodes of it go.

use std::collections::{BTreeMap, BTreeSet};
use std::num::NonZeroU64;

use rand::rngs::StdRng;
use rand::{RngExt, SeedableRng};
use slatedb::IsolationLevel;

use super::super::session::VectorBuildSession;
use super::*;
use crate::encoding::v2::keys::scope::DataScope;
use crate::search::vector::distance::{Cosine, Euclidean, Manhattan};
use crate::search::vector::hnsw::randomness;
use crate::search::vector::storage::VectorRows;
use crate::search::vector::test_support;
use crate::search::vector::{SearchParams, VectorIndexConfig};

/// Settings of a graph of upper degree `m`: layer-0 rows hold `2 * m` links.
fn config(name: &str, dimension: usize, m: usize) -> VectorIndexConfig {
    VectorIndexConfig::new(name, "embedding", dimension)
        .with_m(m)
        .with_m0(m * 2)
        .with_ef_construction(m * 4)
}

/// The layer-0 rows by node of a serial build of `count` random vectors.
/// `component` draws each component.
async fn serial_layer0_rows<D: Distance>(
    seed: u64,
    count: usize,
    dimension: usize,
    m: usize,
    component: fn(&mut StdRng) -> f32,
) -> Vec<Vec<NodeId>> {
    let config = config("vector-last-link", dimension, m);
    let mut rng = StdRng::seed_from_u64(seed);
    let nodes = (0..NodeId::try_from(count).unwrap())
        .map(|node_id| {
            let vector = (0..dimension).map(|_| component(&mut rng)).collect();
            (
                node_id,
                vector,
                randomness::select_layer(config.ml, &mut rng),
            )
        })
        .collect::<Vec<_>>();
    layer0_rows_of::<D>(config, &nodes, &[]).await
}

/// Inserts `nodes`, which are `0..` in order, one entity at a time as a build
/// does, deletes the nodes `deleted`, and returns the layer-0 rows by node.
async fn layer0_rows_of<D: Distance>(
    config: VectorIndexConfig,
    nodes: &[(NodeId, Vec<f32>, u16)],
    deleted: &[NodeId],
) -> Vec<Vec<NodeId>> {
    let index = test_support::index::<D>(config.index_name.clone(), config.dimension);
    let db = test_support::memory_db(&config.index_name).await;
    let transaction = db.begin(IsolationLevel::Snapshot).unwrap();
    let measured = MeasuredVectorTransaction::new(&transaction);
    test_support::build_serially(&index, &measured, config, nodes)
        .await
        .unwrap();
    for node_id in deleted {
        test_support::delete(&index, &measured, *node_id)
            .await
            .unwrap();
    }
    let stored = VectorRows::new(&transaction, index.row_keyspace());
    let mut rows = Vec::with_capacity(nodes.len());
    for (node_id, ..) in nodes {
        rows.push(stored.layer0_neighbors(*node_id).await.unwrap());
    }
    rows
}

/// A component of a random point, which ties no distance.
fn uniform(rng: &mut StdRng) -> f32 {
    rng.random_range(-1.0_f32..1.0)
}

/// A component of a coarse grid without the origin, which cosine refuses.
/// Points repeat and distances tie often.
fn grid(rng: &mut StdRng) -> f32 {
    f32::from(rng.random_range(-2..=1_i8)) + 0.5
}

/// Nodes of `rows` without a layer-0 link.
fn unlinked(rows: &[Vec<NodeId>]) -> Vec<usize> {
    (0..rows.len())
        .filter(|node| rows[*node].is_empty())
        .collect()
}

/// Node 6's one link is to node 3, whose row is full. Inserting node 12
/// prunes that row, and the diverse selection drops node 6.
#[tokio::test]
async fn a_node_a_full_row_drops_keeps_a_link() {
    let rows = serial_layer0_rows::<Euclidean>(35, 16, 8, 2, uniform).await;
    assert_eq!(unlinked(&rows), [0_usize; 0], "{rows:?}");
}

/// Every row node 14 chooses to link to is full and drops node 14 again.
#[tokio::test]
async fn a_node_every_full_row_refuses_keeps_a_link() {
    let rows = serial_layer0_rows::<Euclidean>(19, 16, 16, 2, uniform).await;
    assert_eq!(unlinked(&rows), [0_usize; 0], "{rows:?}");
}

/// Runs 24 seeded builds under `D` that vary the degree, the dimension, the
/// node count, and whether distances tie, and checks every layer-0 row.
async fn assert_serial_builds_link_every_node<D: Distance>(first_seed: u64) {
    for seed in first_seed..first_seed + 24 {
        let m = [2, 2, 3, 4][(seed % 4) as usize];
        let dimension = [2, 8, 16][(seed % 3) as usize];
        let count = 28 + (seed as usize % 5) * 12;
        let component = if seed % 7 < 5 { uniform } else { grid };
        let rows = serial_layer0_rows::<D>(seed, count, dimension, m, component).await;
        let label = format!(
            "{} seed {seed}, {count} nodes, m {m}, {dimension} dimensions",
            D::SEMANTICS.metric().as_str()
        );
        assert_eq!(unlinked(&rows), [0_usize; 0], "{label}: {rows:?}");
        for (node_id, row) in (0..).zip(&rows) {
            assert!(row.len() <= m * 2, "{label}: node {node_id} links {row:?}");
            for &linked in row {
                assert!(
                    rows[usize::try_from(linked).unwrap()].contains(&node_id),
                    "{label}: node {linked} links node {node_id} back"
                );
            }
        }
    }
}

/// Whatever the vectors, a serial build ends with every node linked, every
/// link reciprocated, and every row within its degree.
///
/// Only inserts promise this. A delete, or the delete half of an upsert, may
/// leave links whose reverse a full row refused, and may empty the row of a
/// node whose one neighbor it removes. A link is also no path to the entry
/// point, which no insert promises.
#[tokio::test(flavor = "multi_thread")]
async fn random_serial_builds_leave_no_node_unlinked() {
    tokio::join!(
        assert_serial_builds_link_every_node::<Euclidean>(1_000),
        assert_serial_builds_link_every_node::<Cosine>(2_000),
        assert_serial_builds_link_every_node::<Manhattan>(3_000),
    );
}

/// Nodes of `rows` a walk along the links from node 0 does not reach.
fn out_of_reach(rows: &[Vec<NodeId>]) -> Vec<usize> {
    let mut reached = vec![false; rows.len()];
    reached[0] = true;
    let mut frontier = vec![0];
    while let Some(node) = frontier.pop() {
        for linked in rows[node].iter().map(|linked| *linked as usize) {
            if !std::mem::replace(&mut reached[linked], true) {
                frontier.push(linked);
            }
        }
    }
    (0..rows.len()).filter(|node| !reached[*node]).collect()
}

/// Copies of one vector on layer 0 alone tie at every distance, so every
/// copy chooses the same few neighbors, and their rows are soon full.
#[tokio::test]
async fn copies_of_one_vector_reach_each_other() {
    for count in [33, 34, 100, 400] {
        let nodes = (0..count)
            .map(|node_id| (node_id, vec![0.5; 16], 0))
            .collect::<Vec<_>>();
        let rows = layer0_rows_of::<Euclidean>(config("vector-copies", 16, 16), &nodes, &[]).await;
        assert_eq!(out_of_reach(&rows), [0_usize; 0], "{count} copies");
    }
}

/// Nodes of which the first `copies` in every ten share the vectors of
/// `groups` points, and the others are random.
fn nodes_with_copies(
    rng: &mut StdRng,
    config: &VectorIndexConfig,
    count: NodeId,
    copies: NodeId,
    groups: usize,
) -> Vec<(NodeId, Vec<f32>, u16)> {
    let point = |rng: &mut StdRng| {
        (0..config.dimension)
            .map(|_| uniform(rng))
            .collect::<Vec<_>>()
    };
    let shared = (0..groups).map(|_| point(rng)).collect::<Vec<_>>();
    (0..count)
        .map(|node_id| {
            let vector = if node_id % 10 < copies {
                shared[rng.random_range(0..groups)].clone()
            } else {
                point(rng)
            };
            (node_id, vector, randomness::select_layer(config.ml, rng))
        })
        .collect()
}

/// Whether copies come in many small groups or in a few far larger than a
/// row, a build leaves its nodes within reach of each other.
///
/// No insert promises that for every node, so one in twenty may be missed.
/// Rows that fill up with copies fall far short of that.
#[tokio::test(flavor = "multi_thread")]
async fn random_builds_with_copies_stay_in_one_piece() {
    async fn assert_in_one_piece<D: Distance>(first_seed: u64) {
        for (seed, (m, copies, groups)) in
            (first_seed..).zip([(8, 3, 5), (8, 3, 1), (16, 5, 1), (8, 9, 2)])
        {
            let config = config("vector-copies-in-one-piece", 8, m).with_ef_construction(100);
            let mut rng = StdRng::seed_from_u64(seed);
            let nodes = nodes_with_copies(&mut rng, &config, 400, copies, groups);
            let rows = layer0_rows_of::<D>(config, &nodes, &[]).await;
            let label = format!(
                "{} seed {seed}, {copies} in ten nodes in {groups} groups, m {m}",
                D::SEMANTICS.metric().as_str()
            );
            assert_eq!(unlinked(&rows), [0_usize; 0], "{label}");
            let lost = out_of_reach(&rows);
            assert!(lost.len() <= nodes.len() / 20, "{label}: {lost:?}");
        }
    }
    tokio::join!(
        assert_in_one_piece::<Euclidean>(4_000),
        assert_in_one_piece::<Cosine>(5_000),
        assert_in_one_piece::<Manhattan>(6_000),
    );
}

/// Deleting one node in ten leaves the copies among the others within reach.
///
/// No delete promises that for every node, so one in twenty may be missed.
#[tokio::test(flavor = "multi_thread")]
async fn copies_stay_within_reach_when_other_nodes_are_deleted() {
    async fn assert_in_reach<D: Distance>(first_seed: u64) {
        for (seed, (m, copies, groups)) in
            (first_seed..).zip([(8, 3, 1), (8, 5, 1), (8, 8, 2), (16, 5, 1)])
        {
            let config = config("vector-copies-through-deletes", 8, m).with_ef_construction(100);
            let mut rng = StdRng::seed_from_u64(seed);
            let nodes = nodes_with_copies(&mut rng, &config, 400, copies, groups);
            let deleted = (1..400)
                .filter(|_| rng.random_range(0..10_u8) == 0)
                .collect::<Vec<_>>();
            let rows = layer0_rows_of::<D>(config, &nodes, &deleted).await;
            let label = format!(
                "{} seed {seed}, {copies} in ten nodes in {groups} groups, m {m}",
                D::SEMANTICS.metric().as_str()
            );
            let lost = out_of_reach(&rows)
                .into_iter()
                .filter(|node| !deleted.contains(&(*node as NodeId)))
                .collect::<Vec<_>>();
            assert!(lost.len() <= nodes.len() / 20, "{label}: {lost:?}");
        }
    }
    tokio::join!(
        assert_in_reach::<Euclidean>(7_000),
        assert_in_reach::<Cosine>(8_000),
        assert_in_reach::<Manhattan>(9_000),
    );
}

/// Three in ten nodes are copies of one vector, far more than a row holds.
/// A search that starts among them returns as many nodes as it was asked for,
/// not only copies.
#[tokio::test]
async fn a_search_among_copies_leads_on_to_other_nodes() {
    let config = config("vector-copies-among-others", 8, 4);
    let nodes = nodes_with_copies(&mut StdRng::seed_from_u64(7), &config, 300, 3, 1);
    let handle = test_support::handle::<Euclidean>(
        config.index_name.clone(),
        DataScope::LegacyUnscoped,
        config.dimension,
    );
    let index = test_support::TestVectorIndex::<Euclidean>::new(test_support::configured_like::<
        Euclidean,
    >(handle, &config));
    let db = test_support::memory_db(&config.index_name).await;
    let transaction = db.begin(IsolationLevel::Snapshot).unwrap();
    let measured = MeasuredVectorTransaction::new(&transaction);
    test_support::build_serially(&index, &measured, config, &nodes)
        .await
        .unwrap();
    let params = SearchParams::new(150).unwrap();
    let found = index
        .search(&transaction, &nodes[0].1, &params)
        .await
        .unwrap();
    assert_eq!(found.len(), 150);
}

/// Rows of one layer by node: an absent node has an empty row.
type Rows = &'static [(NodeId, &'static [NodeId])];

/// One step of an insert of node 3, or of a delete.
#[derive(Clone, Copy)]
enum Step {
    /// Node 3, which links this node, asks it for the link back.
    LinkBack(NodeId),
    /// Node 3 has asked every neighbor it chose. These are its candidates.
    LinkRefused(&'static [NodeId]),
    /// This node leaves the layer, and the nodes it linked or that linked it
    /// are relinked.
    Delete(NodeId),
}

/// Runs `step` in a graph on a line that holds `rows` on `layer`, with room
/// for two links a row, and returns every row that is not empty. Node 5 has a
/// row but no item.
///
/// Asserts that the reverse locators name exactly the stored links.
async fn linked_rows(
    positions: [f32; 5],
    layer: u16,
    rows: Rows,
    step: Step,
) -> BTreeMap<NodeId, Vec<NodeId>> {
    let name = "vector-last-link-prune";
    let index = test_support::index::<Euclidean>(name, 1);
    let db = test_support::memory_db(name).await;
    let transaction = db.begin(IsolationLevel::Snapshot).unwrap();
    let measured = MeasuredVectorTransaction::new(&transaction);
    index
        .stage_create(&measured, config(name, 1, 2))
        .await
        .unwrap();
    for (node_id, position) in (0..).zip(positions) {
        test_support::upsert(&index, &measured, node_id, &[position], Some(1))
            .await
            .unwrap();
    }

    let identity = index.build_session_identity().clone();
    let mut session = VectorBuildSession::<Euclidean>::new(NonZeroU64::new(1 << 20).unwrap());
    let mut cache = session.take_cache(&identity, 4, 2).unwrap();
    for node_id in 0..=5 {
        index
            .load_neighbors_for_mutation(&measured, layer, node_id, &mut cache)
            .await
            .unwrap();
        let row = rows
            .iter()
            .find(|(owner, _)| *owner == node_id)
            .map_or(&[][..], |(_, row)| *row);
        index
            .stage_neighbors_for_mutation(layer, node_id, row, &mut cache)
            .unwrap();
    }
    let item = index.get_item(&measured, 3).await.unwrap().unwrap();
    let mut scratch = MutationScratch::default();
    let mut cx = MutationContext {
        txn: &measured,
        cache: &mut cache,
        scratch: &mut scratch,
    };
    match step {
        Step::LinkBack(to_node) => {
            let from = InsertQuery {
                node_id: 3,
                item: &item,
            };
            index
                .add_bidirectional_link(&mut cx, layer, from, to_node, 2)
                .await
        }
        Step::LinkRefused(candidates) => {
            let candidates = candidates
                .iter()
                .zip(0_u8..)
                .map(|(node_id, rank)| Candidate::try_new(*node_id, f32::from(rank)).unwrap())
                .collect::<Vec<_>>();
            index.link_refused_node(&mut cx, 3, &candidates, 2).await
        }
        Step::Delete(node_id) => {
            let sources = rows
                .iter()
                .filter(|(_, row)| row.contains(&node_id))
                .map(|(source, _)| *source)
                .collect::<Vec<_>>();
            index
                .delete_from_layer(&mut cx, node_id, layer, 2, &sources)
                .await
                .unwrap();
            // The delete drops the node's own row once the layer is done.
            index.stage_neighbors_for_mutation(layer, node_id, &[], cx.cache)
        }
    }
    .unwrap();
    session.restore_cache(identity, cache);
    session.flush_all(&measured).unwrap();

    let mut stored = BTreeMap::new();
    let mut located = BTreeSet::new();
    for node_id in 0..=5 {
        let (links, sources) = index
            .stored_links(&transaction, node_id, 1)
            .await
            .unwrap()
            .remove(&layer)
            .unwrap();
        located.extend(sources.into_iter().map(|source| (source, node_id)));
        if !links.is_empty() {
            stored.insert(node_id, links);
        }
    }
    let links = stored
        .iter()
        .flat_map(|(source, row)| row.iter().map(|target| (*source, *target)))
        .collect::<BTreeSet<_>>();
    assert_eq!(located, links, "one locator per link");
    stored
}

/// What it shows, positions, layer, rows, step, and the rows after it.
type Case = (&'static str, [f32; 5], u16, Rows, Step, Rows);

/// Asserts what each case stores.
async fn assert_steps<const CASES: usize>(cases: [Case; CASES]) {
    for (label, positions, layer, before, step, after) in cases {
        let after = after
            .iter()
            .map(|(node_id, row)| (*node_id, row.to_vec()))
            .collect::<BTreeMap<_, _>>();
        assert_eq!(
            linked_rows(positions, layer, before, step).await,
            after,
            "{label}"
        );
    }
}

/// Positions where the diverse selection for node 0 keeps nodes 1 and 3 and
/// drops node 2, which lies beside node 1.
const DROPS_2: [f32; 5] = [0.0, 1.0, 1.1, -5.0, 50.0];

/// Positions where nodes 1 and 2 are copies of node 0, which has room for one
/// copy, node 1, beside node 3.
const DROPS_COPY_2: [f32; 5] = [0.0, 0.0, 0.0, -5.0, 50.0];

/// Node 0's row holds nodes 1 and 2 when node 3 asks for a link.
#[tokio::test]
async fn a_full_row_never_takes_the_last_layer0_link_of_a_neighbor() {
    const REFUSES_3: [f32; 5] = [0.0, 1.0, -5.0, 1.1, 50.0];
    let ask = Step::LinkBack(0);
    assert_steps([
        (
            "a dropped node with another link loses this one",
            DROPS_2,
            0,
            &[(0, &[1, 2]), (1, &[0]), (2, &[0, 4]), (3, &[0]), (4, &[2])],
            ask,
            &[(0, &[1, 3]), (1, &[0]), (2, &[4]), (3, &[0]), (4, &[2])],
        ),
        (
            "a last link stays and the inserting node is refused",
            DROPS_2,
            0,
            &[(0, &[1, 2]), (1, &[0]), (2, &[0]), (3, &[0, 4]), (4, &[3])],
            ask,
            &[(0, &[1, 2]), (1, &[0]), (2, &[0]), (3, &[4]), (4, &[3])],
        ),
        (
            "a last link stays though the inserting node has no other",
            DROPS_2,
            0,
            &[(0, &[1, 2]), (1, &[0]), (2, &[0]), (3, &[0])],
            ask,
            &[(0, &[1, 2]), (1, &[0]), (2, &[0])],
        ),
        (
            "a copy without another way to the kept nodes stays",
            DROPS_COPY_2,
            0,
            &[(0, &[1, 2]), (1, &[0]), (2, &[0, 4]), (3, &[0]), (4, &[2])],
            ask,
            &[(0, &[1, 2]), (1, &[0]), (2, &[0, 4]), (4, &[2])],
        ),
        (
            "a copy that links a kept node loses this link",
            DROPS_COPY_2,
            0,
            &[(0, &[1, 2]), (1, &[0, 2]), (2, &[0, 1]), (3, &[0])],
            ask,
            &[(0, &[1, 3]), (1, &[0, 2]), (2, &[1]), (3, &[0])],
        ),
        (
            "an upper layer drops the copy",
            DROPS_COPY_2,
            1,
            &[(0, &[1, 2]), (1, &[0]), (2, &[0, 4]), (3, &[0]), (4, &[2])],
            ask,
            &[(0, &[1, 3]), (1, &[0]), (2, &[4]), (3, &[0]), (4, &[2])],
        ),
        (
            "the selection may refuse the inserting node itself",
            REFUSES_3,
            0,
            &[(0, &[1, 2]), (1, &[0]), (2, &[0]), (3, &[0])],
            ask,
            &[(0, &[1, 2]), (1, &[0]), (2, &[0])],
        ),
        (
            "a neighbor without an item is not kept",
            DROPS_2,
            0,
            &[(0, &[1, 5]), (1, &[0]), (3, &[0]), (5, &[0])],
            ask,
            &[(0, &[1, 3]), (1, &[0]), (3, &[0])],
        ),
        (
            "an upper layer keeps the selection",
            DROPS_2,
            1,
            &[(0, &[1, 2]), (1, &[0]), (2, &[0]), (3, &[0])],
            ask,
            &[(0, &[1, 3]), (1, &[0]), (3, &[0])],
        ),
        (
            "a destination without an item is cut by position",
            DROPS_2,
            0,
            &[(1, &[5]), (2, &[5]), (3, &[5]), (5, &[1, 2])],
            Step::LinkBack(5),
            &[(1, &[5]), (2, &[5]), (5, &[1, 2])],
        ),
    ])
    .await;
}

/// Node 3 has asked every neighbor it chose for a link back.
#[tokio::test]
async fn a_node_every_neighbor_refused_is_linked_to_a_candidate() {
    assert_steps([
        (
            "a node with a link is left alone",
            DROPS_2,
            0,
            &[(0, &[3]), (1, &[2]), (2, &[1]), (3, &[0])],
            Step::LinkRefused(&[1, 2]),
            &[(0, &[3]), (1, &[2]), (2, &[1]), (3, &[0])],
        ),
        (
            "without a candidate there is nothing to link",
            DROPS_2,
            0,
            &[(0, &[1]), (1, &[0])],
            Step::LinkRefused(&[]),
            &[(0, &[1]), (1, &[0])],
        ),
        (
            "the two nearest candidates with room take it",
            DROPS_2,
            0,
            &[(0, &[1, 2]), (1, &[0]), (2, &[0])],
            Step::LinkRefused(&[0, 2, 1, 4]),
            &[(0, &[1, 2]), (1, &[0, 3]), (2, &[0, 3]), (3, &[1, 2])],
        ),
        (
            "the only candidate with room takes it alone",
            DROPS_2,
            0,
            &[(0, &[1, 2]), (1, &[0]), (2, &[0, 4]), (4, &[2])],
            Step::LinkRefused(&[0, 2, 1]),
            &[
                (0, &[1, 2]),
                (1, &[0, 3]),
                (2, &[0, 4]),
                (3, &[1]),
                (4, &[2]),
            ],
        ),
        (
            "among full rows it goes between two linked nodes",
            DROPS_2,
            0,
            &[(0, &[1, 2]), (1, &[0, 2]), (2, &[0, 1])],
            Step::LinkRefused(&[1, 0, 2]),
            &[(0, &[1, 2]), (1, &[0, 3]), (2, &[0, 3]), (3, &[1, 2])],
        ),
        (
            "a link only one of the two holds is still replaced",
            DROPS_2,
            0,
            &[(0, &[1, 2]), (1, &[0, 2]), (2, &[0, 4]), (4, &[0, 2])],
            Step::LinkRefused(&[1]),
            &[
                (0, &[1, 2]),
                (1, &[0, 3]),
                (2, &[0, 4]),
                (3, &[1, 2]),
                (4, &[0, 2]),
            ],
        ),
        (
            "a neighbor that links only the refused node keeps its row",
            DROPS_2,
            0,
            &[(0, &[1]), (1, &[0, 2]), (2, &[3, 4]), (4, &[2])],
            Step::LinkRefused(&[1]),
            &[
                (0, &[1]),
                (1, &[0, 3]),
                (2, &[3, 4]),
                (3, &[1, 2]),
                (4, &[2]),
            ],
        ),
        (
            "a full row that already links it needs no room",
            DROPS_2,
            0,
            &[(0, &[1, 3]), (1, &[0])],
            Step::LinkRefused(&[0, 1]),
            &[(0, &[1, 3]), (1, &[0, 3]), (3, &[0, 1])],
        ),
        (
            "a neighbor past the candidate that already links it does so once",
            DROPS_2,
            0,
            &[(0, &[1, 2]), (1, &[0, 4]), (2, &[0, 3]), (4, &[1])],
            Step::LinkRefused(&[0]),
            &[
                (0, &[1, 3]),
                (1, &[0, 4]),
                (2, &[3]),
                (3, &[0, 2]),
                (4, &[1]),
            ],
        ),
    ])
    .await;
}

/// Nodes 0, 1 and 2 are copies, and node 4 is deleted.
#[tokio::test]
async fn a_relink_leaves_the_rows_of_copies_to_the_copies_they_link() {
    let delete = Step::Delete(4);
    assert_steps([
        (
            "a copy whose row is full takes no new link",
            DROPS_COPY_2,
            0,
            &[
                (0, &[4]),
                (1, &[2, 3]),
                (2, &[1]),
                (3, &[1, 4]),
                (4, &[0, 3]),
            ],
            delete,
            &[(0, &[3]), (1, &[2, 3]), (2, &[1]), (3, &[0, 1])],
        ),
        (
            "a copy with room takes one",
            DROPS_COPY_2,
            0,
            &[(0, &[4]), (1, &[3]), (3, &[1, 4]), (4, &[0, 3])],
            delete,
            &[(0, &[1, 3]), (1, &[0, 3]), (3, &[0, 1])],
        ),
        (
            "on an upper layer a full row of a copy is selected again",
            DROPS_COPY_2,
            1,
            &[
                (0, &[4]),
                (1, &[2, 3]),
                (2, &[1]),
                (3, &[1, 4]),
                (4, &[0, 3]),
            ],
            delete,
            &[(0, &[1, 3]), (1, &[0, 3]), (2, &[1]), (3, &[0, 1])],
        ),
        (
            "the relinked row keeps the copy it links",
            DROPS_COPY_2,
            0,
            &[(0, &[2, 3]), (1, &[4]), (2, &[0]), (3, &[0]), (4, &[0, 1])],
            delete,
            &[(0, &[2, 3]), (1, &[2, 3]), (2, &[0, 1]), (3, &[0, 1])],
        ),
        (
            "the relinked row drops a copy that a kept neighbor links",
            DROPS_COPY_2,
            0,
            &[
                (0, &[2, 3]),
                (1, &[4]),
                (2, &[0]),
                (3, &[0, 2]),
                (4, &[0, 1]),
            ],
            delete,
            &[(0, &[1, 3]), (1, &[0, 2]), (2, &[0, 1]), (3, &[0, 2])],
        ),
        (
            "a row asked for a link back keeps the copy it links",
            DROPS_COPY_2,
            0,
            &[(0, &[1, 2]), (1, &[0]), (2, &[0]), (3, &[4]), (4, &[0, 3])],
            delete,
            &[(0, &[1, 2]), (1, &[0, 3]), (2, &[0]), (3, &[0, 1])],
        ),
        (
            "a row asked for a link back drops a copy that a kept neighbor links",
            DROPS_COPY_2,
            0,
            &[
                (0, &[1, 2]),
                (1, &[0, 2]),
                (2, &[0, 1]),
                (3, &[4]),
                (4, &[0, 3]),
            ],
            delete,
            &[(0, &[1, 3]), (1, &[0, 2]), (2, &[0, 1]), (3, &[0, 1])],
        ),
        (
            "on an upper layer a row asked for a link back drops the copy",
            DROPS_COPY_2,
            1,
            &[(0, &[1, 2]), (1, &[0]), (2, &[0]), (3, &[4]), (4, &[0, 3])],
            delete,
            &[(0, &[1, 3]), (1, &[0, 3]), (2, &[0]), (3, &[0, 1])],
        ),
    ])
    .await;
}
