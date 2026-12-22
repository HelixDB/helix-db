//! No serial insert leaves a node of a populated graph without a layer-0
//! link, whatever its neighbors' rows drop.

use std::collections::{BTreeMap, BTreeSet};
use std::num::NonZeroU64;

use rand::rngs::StdRng;
use rand::{RngExt, SeedableRng};
use slatedb::IsolationLevel;

use super::super::session::VectorBuildSession;
use super::super::FreshVectorBuildProof;
use super::*;
use crate::search::vector::distance::{Cosine, Euclidean, Manhattan};
use crate::search::vector::hnsw::randomness;
use crate::search::vector::storage::VectorRows;
use crate::search::vector::test_support;
use crate::search::vector::VectorIndexConfig;

/// Settings of a graph of upper degree `m`: layer-0 rows hold `2 * m` links.
fn config(name: &str, dimension: usize, m: usize) -> VectorIndexConfig {
    VectorIndexConfig::new(name, "embedding", dimension)
        .with_m(m)
        .with_m0(m * 2)
        .with_ef_construction(m * 4)
}

/// Inserts `count` vectors, nodes `0..count` in order, one entity at a time
/// as a build does, and returns their layer-0 rows by node. `component` draws
/// each component.
async fn serial_layer0_rows<D: Distance>(
    seed: u64,
    count: usize,
    dimension: usize,
    m: usize,
    component: fn(&mut StdRng) -> f32,
) -> Vec<Vec<NodeId>> {
    let name = "vector-last-link";
    let config = config(name, dimension, m);
    let ml = config.ml;
    let index = test_support::index::<D>(name, dimension);
    let db = test_support::memory_db(name).await;
    let transaction = db.begin(IsolationLevel::Snapshot).unwrap();
    let measured = MeasuredVectorTransaction::new(&transaction);
    index.stage_create(&measured, config).await.unwrap();
    let mut session = VectorBuildSession::<D>::new(NonZeroU64::new(1 << 26).unwrap());
    let mut rng = StdRng::seed_from_u64(seed);
    let nodes = 0..NodeId::try_from(count).unwrap();
    for node_id in nodes.clone() {
        let vector = (0..dimension)
            .map(|_| component(&mut rng))
            .collect::<Vec<_>>();
        let layer = randomness::select_layer(ml, &mut rng);
        let mut staging = session.begin_entity(None);
        staging
            .insert_known_fresh_at_layer(
                &index,
                &measured,
                node_id,
                &vector,
                layer,
                FreshVectorBuildProof::for_test(),
            )
            .await
            .unwrap();
        staging
            .flush(&measured)
            .unwrap()
            .enforce_limits(&measured)
            .unwrap()
            .admit();
    }
    let stored = VectorRows::new(&transaction, index.row_keyspace());
    let mut rows = Vec::with_capacity(count);
    for node_id in nodes {
        rows.push(stored.layer0_neighbors(node_id).await.unwrap());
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
/// Only inserts promise this. The relink after a delete leaves links whose
/// reverse a full row refused, and a delete empties the row of a node whose
/// one neighbor it removes when that neighbor linked nothing else.
#[tokio::test(flavor = "multi_thread")]
async fn random_serial_builds_leave_no_node_unlinked() {
    tokio::join!(
        assert_serial_builds_link_every_node::<Euclidean>(1_000),
        assert_serial_builds_link_every_node::<Cosine>(2_000),
        assert_serial_builds_link_every_node::<Manhattan>(3_000),
    );
}

/// Rows of one layer by node: an absent node has an empty row.
type Rows = &'static [(NodeId, &'static [NodeId])];

/// Links node 3, the inserting node, to `to_node` in a graph on a line that
/// holds `rows` on `layer`, with room for two links a row, and returns every
/// row that is not empty. Node 5 has a row but no item.
///
/// Asserts that the reverse locators name exactly the stored links.
async fn linked_rows(
    positions: [f32; 5],
    layer: u16,
    rows: Rows,
    to_node: NodeId,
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
    index
        .add_bidirectional_link(
            &mut MutationContext {
                txn: &measured,
                cache: &mut cache,
                scratch: &mut MutationScratch::default(),
            },
            layer,
            InsertQuery {
                node_id: 3,
                item: &item,
            },
            to_node,
            2,
        )
        .await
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

/// Node 0's row holds nodes 1 and 2 when node 3 links it. Nodes 1 and 2 (or,
/// where node 3 is the one refused, nodes 1 and 3) lie side by side, so the
/// diverse selection keeps node 1 and the node across, the farthest.
#[tokio::test]
async fn a_full_row_never_takes_the_last_layer0_link_of_a_neighbor() {
    const DROPS_2: [f32; 5] = [0.0, 1.0, 1.1, -5.0, 50.0];
    const REFUSES_3: [f32; 5] = [0.0, 1.0, -5.0, 1.1, 50.0];
    let cases: [(&str, [f32; 5], u16, Rows, Rows); 7] = [
        (
            "a dropped node with another link loses this one",
            DROPS_2,
            0,
            &[(0, &[1, 2]), (1, &[0]), (2, &[0, 4]), (3, &[0]), (4, &[2])],
            &[(0, &[1, 3]), (1, &[0]), (2, &[4]), (3, &[0]), (4, &[2])],
        ),
        (
            "the farthest kept node gives its slot up",
            DROPS_2,
            0,
            &[
                (0, &[1, 2]),
                (1, &[0, 4]),
                (2, &[0]),
                (3, &[0, 4]),
                (4, &[1, 3]),
            ],
            &[
                (0, &[1, 2]),
                (1, &[0, 4]),
                (2, &[0]),
                (3, &[4]),
                (4, &[1, 3]),
            ],
        ),
        (
            "a kept node that links only this one keeps its slot too",
            DROPS_2,
            0,
            &[(0, &[1, 2]), (1, &[0, 4]), (2, &[0]), (3, &[0]), (4, &[1])],
            &[(0, &[2, 3]), (1, &[4]), (2, &[0]), (3, &[0]), (4, &[1])],
        ),
        (
            "the inserting node is protected like any other",
            REFUSES_3,
            0,
            &[(0, &[1, 2]), (1, &[0]), (2, &[0, 4]), (3, &[0]), (4, &[2])],
            &[(0, &[1, 3]), (1, &[0]), (2, &[4]), (3, &[0]), (4, &[2])],
        ),
        (
            "with no slot to give up, a kept node takes the dropped one",
            DROPS_2,
            0,
            &[(0, &[1, 2]), (1, &[0]), (2, &[0]), (3, &[0])],
            &[(0, &[1, 3]), (1, &[0]), (2, &[3]), (3, &[0, 2])],
        ),
        (
            "a neighbor without an item is not kept",
            DROPS_2,
            0,
            &[(0, &[1, 5]), (1, &[0]), (3, &[0]), (5, &[0])],
            &[(0, &[1, 3]), (1, &[0]), (3, &[0])],
        ),
        (
            "an upper layer keeps the selection",
            DROPS_2,
            1,
            &[(0, &[1, 2]), (1, &[0]), (2, &[0]), (3, &[0])],
            &[(0, &[1, 3]), (1, &[0]), (3, &[0])],
        ),
    ];
    for (label, positions, layer, before, after) in cases {
        let after = after
            .iter()
            .map(|(node_id, row)| (*node_id, row.to_vec()))
            .collect::<BTreeMap<_, _>>();
        assert_eq!(
            linked_rows(positions, layer, before, 0).await,
            after,
            "{label}"
        );
    }
}

/// A destination without an item has no distances to select by, and no
/// search returns it, so its row is cut by position and a node it drops
/// keeps no link to it.
#[tokio::test]
async fn a_destination_without_an_item_protects_no_link() {
    let after = linked_rows(
        [0.0, 1.0, 1.1, -5.0, 50.0],
        0,
        &[(1, &[5]), (2, &[5]), (3, &[5]), (5, &[1, 2])],
        5,
    )
    .await;
    assert_eq!(
        after,
        BTreeMap::from([(1, vec![5]), (2, vec![5]), (5, vec![1, 2])])
    );
}
