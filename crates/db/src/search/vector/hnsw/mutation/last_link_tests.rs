//! No serial insert leaves a node of a populated graph without a layer-0
//! link.

use std::num::NonZeroU64;

use rand::rngs::StdRng;
use rand::{RngExt, SeedableRng};
use slatedb::IsolationLevel;

use super::super::session::VectorBuildSession;
use super::super::FreshVectorBuildProof;
use super::*;
use crate::search::vector::distance::Euclidean;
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

/// Inserts `count` uniform vectors, nodes `0..count` in order, one entity at
/// a time as a build does, and returns their layer-0 rows by node.
async fn serial_layer0_rows<D: Distance>(
    seed: u64,
    count: usize,
    dimension: usize,
    m: usize,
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
            .map(|_| rng.random_range(-1.0_f32..1.0))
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
    let rows = serial_layer0_rows::<Euclidean>(35, 16, 8, 2).await;
    assert_eq!(unlinked(&rows), [0_usize; 0], "{rows:?}");
}

/// Every row node 14 chooses to link to is full and drops node 14 again.
#[tokio::test]
async fn a_node_every_full_row_refuses_keeps_a_link() {
    let rows = serial_layer0_rows::<Euclidean>(19, 16, 16, 2).await;
    assert_eq!(unlinked(&rows), [0_usize; 0], "{rows:?}");
}
