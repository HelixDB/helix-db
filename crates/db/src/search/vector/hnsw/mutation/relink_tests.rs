//! Relinking around deletion sources and candidates that have no item.

use std::collections::HashSet;
use std::sync::Arc;

use slatedb::object_store::memory::InMemory;
use slatedb::IsolationLevel;

use super::*;
use crate::search::vector::distance::Cosine;
use crate::search::vector::VectorIndexConfig;

async fn open_db(name: &str) -> slatedb::Db {
    slatedb::Db::open(name, Arc::new(InMemory::new()))
        .await
        .unwrap()
}

/// Inserts `nodes` at layer 1 and then overwrites their layer-1 rows.
async fn upper_layer_fixture(
    name: &str,
    nodes: &[(NodeId, [f32; 2])],
    rows: &[(NodeId, &[NodeId])],
) -> (slatedb::Db, VectorIndex<Cosine>) {
    let db = open_db(name).await;
    let index = VectorIndex::<Cosine>::new(name);
    let txn = db.begin(IsolationLevel::Snapshot).unwrap();
    index
        .create(
            &txn,
            VectorIndexConfig::new(index.name(), "embedding", 2)
                .with_m(2)
                .with_m0(4)
                .with_ef_construction(8),
        )
        .await
        .unwrap();
    let measured = MeasuredVectorTransaction::new(&txn);
    for (node_id, vector) in nodes {
        index
            .insert_with_measured_transaction(
                &measured,
                *node_id,
                vector,
                VectorInsertContract::Upsert,
                Some(1),
            )
            .await
            .unwrap();
    }
    let writer = VectorWriteRows::new(&measured, index.row_keyspace());
    for (owner, row) in rows {
        writer.put_upper_neighbors(1, *owner, row).unwrap();
    }
    txn.commit().await.unwrap();
    (db, index)
}

#[tokio::test]
async fn relink_reads_no_candidate_when_no_source_has_an_item() {
    // Node 1's only layer-1 neighbor is the itemless node 50, whose row also
    // holds node 3.
    let (db, index) = upper_layer_fixture(
        "relink-itemless-sources",
        &[(1, [1.0, 0.0]), (3, [0.8, 0.2])],
        &[(1, &[50]), (50, &[1, 3])],
    )
    .await;
    let txn = db.begin(IsolationLevel::Snapshot).unwrap();
    let measured = MeasuredVectorTransaction::new(&txn);
    let mut cache = MutationOpCache::<Cosine>::with_degree_limits(4, 2).unwrap();

    let outgoing = index
        .delete_from_layer(
            &measured,
            1,
            1,
            2,
            &[],
            &mut cache,
            &mut MutationScratch::default(),
        )
        .await
        .unwrap();

    assert_eq!(outgoing, vec![50]);
    assert!(cache.item_is_known_absent(1, 50));
    assert!(!cache.items.contains_key(&(1, 3)));
    index
        .flush_mutation_cache(&measured, &mut cache)
        .await
        .unwrap();
    assert_eq!(
        index.load_upper_neighbors(&txn, 1, 50).await.unwrap(),
        Some(vec![3])
    );
}

#[tokio::test]
async fn relink_skips_candidates_without_an_item() {
    // Deleting node 1 relinks nodes 2 and 3 against each other and the
    // dangling node 60.
    let (db, index) = upper_layer_fixture(
        "relink-dangling-candidate",
        &[(1, [1.0, 0.0]), (2, [0.9, 0.1]), (3, [0.0, 1.0])],
        &[(1, &[2, 3]), (2, &[1, 60]), (3, &[1])],
    )
    .await;
    let txn = db.begin(IsolationLevel::Snapshot).unwrap();
    let measured = MeasuredVectorTransaction::new(&txn);
    let mut cache = MutationOpCache::<Cosine>::with_degree_limits(4, 2).unwrap();

    let candidates = index
        .load_relink_candidates(&measured, 1, &HashSet::from([2, 3, 60]), &mut cache)
        .await
        .unwrap();
    assert_eq!(candidates.layer, 1);
    assert!(candidates.items[&2].is_some());
    assert!(candidates.items[&3].is_some());
    assert!(candidates.items[&60].is_none());

    index
        .delete_from_layer(
            &measured,
            1,
            1,
            2,
            &[],
            &mut cache,
            &mut MutationScratch::default(),
        )
        .await
        .unwrap();
    index
        .flush_mutation_cache(&measured, &mut cache)
        .await
        .unwrap();
    // Node 2 keeps its surviving dangling edge but links only node 3 anew.
    assert_eq!(
        index.load_upper_neighbors(&txn, 1, 2).await.unwrap(),
        Some(vec![3, 60])
    );
    assert_eq!(
        index.load_upper_neighbors(&txn, 1, 3).await.unwrap(),
        Some(vec![2])
    );
}
