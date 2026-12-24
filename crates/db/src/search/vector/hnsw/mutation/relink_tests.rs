//! Targeted relink cases of a hydrated delete: sources and candidates whose
//! items are missing.
//!
//! Byte identity of relinking under random deletes is pinned by the golden
//! row digests in `golden_tests.rs`.

use std::collections::HashSet;
use std::num::NonZeroU64;

use slatedb::IsolationLevel;

use super::super::session::VectorBuildSession;
use super::*;
use crate::search::vector::distance::Cosine;
use crate::search::vector::storage::VectorWriteRows;
use crate::search::vector::test_support;
use crate::search::vector::VectorIndexConfig;

/// Inserts `nodes` at layer 1 and then overwrites their layer-1 rows.
async fn upper_layer_fixture(
    name: &str,
    nodes: &[(NodeId, [f32; 2])],
    rows: &[(NodeId, &[NodeId])],
) -> (slatedb::Db, VectorIndex<Cosine>) {
    let db = test_support::memory_db(name).await;
    let index = test_support::index::<Cosine>(name, 2);
    let txn = db.begin(IsolationLevel::Snapshot).unwrap();
    index
        .stage_create(
            &MeasuredVectorTransaction::new(&txn),
            VectorIndexConfig::new(index.name(), "embedding", 2)
                .with_m(2)
                .with_m0(4)
                .with_ef_construction(8),
        )
        .await
        .unwrap();
    let measured = MeasuredVectorTransaction::new(&txn);
    for (node_id, vector) in nodes {
        test_support::upsert(&index, &measured, *node_id, vector, Some(1))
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
    let identity = index.build_session_identity().clone();
    let mut session = VectorBuildSession::<Cosine>::new(NonZeroU64::new(1 << 34).unwrap());
    let mut cache = session.take_cache(&identity, 4, 2).unwrap();

    let outgoing = index
        .delete_from_layer(
            &mut MutationContext {
                txn: &measured,
                cache: &mut cache,
                scratch: &mut MutationScratch::default(),
            },
            1,
            1,
            2,
            &[],
        )
        .await
        .unwrap();

    assert_eq!(outgoing, vec![50]);
    assert!(cache.item_is_known_absent(1, 50));
    assert!(!cache.items.contains_key(&(1, 3)));
    session.restore_cache(identity, cache);
    session.flush_all(&measured).unwrap();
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
    let identity = index.build_session_identity().clone();
    let mut session = VectorBuildSession::<Cosine>::new(NonZeroU64::new(1 << 34).unwrap());
    let mut cache = session.take_cache(&identity, 4, 2).unwrap();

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
            &mut MutationContext {
                txn: &measured,
                cache: &mut cache,
                scratch: &mut MutationScratch::default(),
            },
            1,
            1,
            2,
            &[],
        )
        .await
        .unwrap();
    session.restore_cache(identity, cache);
    session.flush_all(&measured).unwrap();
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

#[tokio::test]
async fn an_overfull_relink_drops_neighbors_without_an_item() {
    // Deleting node 1 leaves node 2 with the dangling node 60 and offers it
    // nodes 3 and 4: three neighbors for a limit of two, so the row is
    // selected again from the neighbors that still have an item.
    let (db, index) = upper_layer_fixture(
        "relink-overfull-dangling",
        &[
            (1, [1.0, 0.0]),
            (2, [0.9, 0.1]),
            (3, [0.0, 1.0]),
            (4, [0.5, 0.5]),
        ],
        &[(1, &[2, 3]), (2, &[1, 60]), (3, &[1, 4])],
    )
    .await;
    let txn = db.begin(IsolationLevel::Snapshot).unwrap();
    let measured = MeasuredVectorTransaction::new(&txn);
    let identity = index.build_session_identity().clone();
    let mut session = VectorBuildSession::<Cosine>::new(NonZeroU64::new(1 << 34).unwrap());
    let mut cache = session.take_cache(&identity, 4, 2).unwrap();

    index
        .delete_from_layer(
            &mut MutationContext {
                txn: &measured,
                cache: &mut cache,
                scratch: &mut MutationScratch::default(),
            },
            1,
            1,
            2,
            &[],
        )
        .await
        .unwrap();
    session.restore_cache(identity, cache);
    session.flush_all(&measured).unwrap();
    let relinked = index
        .load_upper_neighbors(&txn, 1, 2)
        .await
        .unwrap()
        .expect("node 2 keeps a row");
    assert_eq!(
        relinked.iter().copied().collect::<HashSet<_>>(),
        HashSet::from([3, 4]),
        "node 2 relinked to {relinked:?}"
    );
}
