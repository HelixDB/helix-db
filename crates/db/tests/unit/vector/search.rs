//! Contracts of one whole vector search: request validation, empty and
//! populated indexes, the greedy descent and its stale entries, read faults,
//! and the counters a test observes. The layer-0 beam search has its own
//! contracts beside this file.

use std::sync::Arc;

use slatedb::object_store::memory::InMemory;
use slatedb::{Db, IsolationLevel};

use super::*;
use crate::search::vector;
use crate::search::vector::distance::Cosine;
use crate::search::vector::storage::VectorWriteRows;
use crate::search::vector::test_support::read_fault::{FaultingRead, ReadFault};
use crate::search::vector::{
    encode_item, test_support, Item, MeasuredVectorTransaction, VectorIndexConfig,
};

/// Verifies validation, empty state, typed layer reads, and populated search.
#[tokio::test]
async fn session_contracts() {
    let db = Db::open(
        "production-vector-search-contract",
        Arc::new(InMemory::new()),
    )
    .await
    .unwrap();
    let missing = test_support::searchable_index::<Cosine>("production-vector-search-missing", 3);
    let txn = db.begin(IsolationLevel::Snapshot).unwrap();
    assert!(matches!(
        missing
            .search(&txn, &[1.0, 0.0, 0.0], &SearchParams::new(1).unwrap())
            .await,
        Err(HelixDbError::IndexNotFound(_))
    ));
    txn.rollback();

    let index = test_support::TestVectorIndex::<Cosine>::new(test_support::configured::<Cosine>(
        test_support::handle::<Cosine>(
            "production-vector-search-contract-index",
            crate::encoding::keys::scope::DataScope::LegacyUnscoped,
            3,
        ),
        |definition| definition.with_m(4)?.with_m0(16)?.with_ef_construction(16),
    ));
    let txn = db.begin(IsolationLevel::Snapshot).unwrap();
    index
        .stage_create(
            &MeasuredVectorTransaction::new(&txn),
            VectorIndexConfig::new(index.name(), "embedding", 3)
                .with_m(4)
                .with_m0(16)
                .with_ef_construction(16),
        )
        .await
        .unwrap();
    txn.commit().await.unwrap();

    let txn = db.begin(IsolationLevel::Snapshot).unwrap();
    let proven = index.open(&txn).await.unwrap();
    let session = SearchSession::new(&index, &txn);
    assert!(matches!(
        session
            .run_proven(&proven, &[1.0, 0.0], &SearchParams::new(1).unwrap())
            .await,
        Err(HelixDbError::InvalidVector(
            vector::VectorValidationError::DimensionMismatch(_)
        ))
    ));
    assert!(matches!(
        session
            .run_proven(
                &proven,
                &[1.0, f32::NAN, 0.0],
                &SearchParams::new(1).unwrap(),
            )
            .await,
        Err(HelixDbError::InvalidVector(
            vector::VectorValidationError::NonFiniteComponent { index: 1 }
        ))
    ));
    assert!(matches!(
        session
            .run_proven(&proven, &[0.0, 0.0, 0.0], &SearchParams::new(1).unwrap())
            .await,
        Err(HelixDbError::InvalidVector(
            vector::VectorValidationError::ZeroNormCosineVector
        ))
    ));
    assert!(SearchParams::new(0).is_err());
    assert!(session
        .run_proven(&proven, &[1.0, 0.0, 0.0], &SearchParams::new(1).unwrap())
        .await
        .unwrap()
        .is_empty());
    txn.rollback();

    for (node_id, vector, layer) in [
        (1, [1.0, 0.0, 0.0], 2),
        (2, [0.95, 0.05, 0.0], 1),
        (3, [0.9, 0.1, 0.0], 0),
        (4, [0.8, 0.2, 0.0], 0),
        (5, [0.7, 0.3, 0.0], 0),
        (6, [0.6, 0.4, 0.0], 0),
        (7, [0.5, 0.5, 0.0], 0),
        (8, [0.4, 0.6, 0.0], 0),
        (9, [0.2, 0.8, 0.0], 0),
        (10, [0.0, 1.0, 0.0], 0),
        (11, [0.9, 0.0, 0.1], 0),
        (12, [0.8, 0.0, 0.2], 0),
        (13, [0.7, 0.0, 0.3], 0),
        (14, [0.6, 0.0, 0.4], 0),
        (15, [0.5, 0.0, 0.5], 0),
        (16, [0.4, 0.0, 0.6], 0),
        (17, [0.3, 0.0, 0.7], 0),
        (18, [0.2, 0.0, 0.8], 0),
        (19, [0.1, 0.0, 0.9], 0),
        (20, [0.0, 0.0, 1.0], 0),
    ] {
        let txn = db.begin(IsolationLevel::Snapshot).unwrap();
        let measured = MeasuredVectorTransaction::new(&txn);
        test_support::upsert(&index, &measured, node_id, &vector, Some(layer))
            .await
            .unwrap();
        txn.commit().await.unwrap();
    }

    // Pin every greedy-descent branch to an explicit upper-layer graph. The
    // insertion topology is intentionally irrelevant here: node 99 exercises
    // stale-neighbor recovery, node 101 improves the entry, and its backlink
    // forces a second pass that terminates through the visited set.
    let txn = db.begin(IsolationLevel::Snapshot).unwrap();
    let measured = MeasuredVectorTransaction::new(&txn);
    let rows = VectorWriteRows::new(&measured, index.row_keyspace());
    rows.put_upper_vector(100, encode_item(&Item::<Cosine>::new(vec![0.0, 1.0, 0.0])))
        .unwrap();
    rows.put_upper_vector(101, encode_item(&Item::<Cosine>::new(vec![1.0, 0.0, 0.0])))
        .unwrap();
    rows.put_upper_neighbors(1, 100, &[99, 101]).unwrap();
    rows.put_upper_neighbors(1, 101, &[100]).unwrap();
    txn.commit().await.unwrap();

    let txn = db.begin(IsolationLevel::Snapshot).unwrap();
    let entry = index
        .find_live_entry_candidate_readonly(&txn)
        .await
        .unwrap()
        .unwrap();
    let query = Item::<Cosine>::new(vec![1.0, 0.0, 0.0]);
    assert_eq!(
        index
            .search_layer_greedy(&txn, &query, u64::MAX, 0)
            .await
            .unwrap(),
        u64::MAX
    );
    assert!(index
        .search_layer_greedy(&txn, &query, entry, 0)
        .await
        .is_ok());
    assert!(index
        .search_layer_greedy(&txn, &query, entry, 2)
        .await
        .is_ok());
    assert_eq!(
        index
            .search_layer_greedy(&txn, &query, 100, 1)
            .await
            .unwrap(),
        101
    );
    let proven = index.open(&txn).await.unwrap();
    let point = FaultingRead::new(&txn, ReadFault::Point);
    assert!(index.load_neighbors_layer0(&point, entry).await.is_err());
    assert!(index
        .search_layer_greedy(&point, &query, entry, 0)
        .await
        .is_err());
    let point_session = SearchSession::new(&index, &point);
    assert!(point_session
        .run_proven(&proven, &[1.0, 0.0, 0.0], &SearchParams::new(1).unwrap())
        .await
        .is_err());

    let multi_get = FaultingRead::new(&txn, ReadFault::MultiGet);
    assert!(SearchSession::new(&index, &multi_get)
        .run_proven(&proven, &[1.0, 0.0, 0.0], &SearchParams::new(1).unwrap())
        .await
        .is_err());

    let scan = FaultingRead::new(&txn, ReadFault::Scan);
    assert!(index
        .find_live_entry_candidate_readonly(&scan)
        .await
        .is_err());

    // A search returns no more than it is asked for, however wide its beam.
    for k in [1, 4, 20] {
        let (results, stats) = index
            .search_with_stats(&txn, &[1.0, 0.0, 0.0], &SearchParams::new(k).unwrap())
            .await
            .unwrap();
        assert_eq!(results.len(), k);
        assert_eq!(results[0].entity_id(), 1);
        assert!(stats.vector_reads >= 20);
    }
    txn.rollback();

    // A stale upper entry leaves the entry point to layer 0.
    let txn = db.begin(IsolationLevel::Snapshot).unwrap();
    let measured = MeasuredVectorTransaction::new(&txn);
    let metadata = index.get_metadata(&measured).await.unwrap().unwrap();
    let entry = metadata.entry_point.unwrap();
    VectorWriteRows::new(&measured, index.row_keyspace())
        .delete_upper_vector(entry)
        .unwrap();
    assert_eq!(
        index
            .search_layer_greedy(&measured, &query, entry, metadata.max_layer)
            .await
            .unwrap(),
        entry
    );
    txn.rollback();
}

/// A seam keeps a search's counters only while a test observes searches:
/// an unreachable seam and an armed one nobody asked both drop them, and
/// taking the counters stops observing.
#[test]
fn seams_keep_search_counters_only_while_observed() {
    let completed = SearchStats {
        steps: 7,
        ..SearchStats::default()
    };
    crate::search::vector::seam::VectorSeam::default().searched(completed.clone());

    let armed = crate::search::vector::seam::VectorSeam::armed();
    armed.searched(completed.clone());
    armed.observe_searches();
    assert_eq!(armed.clone().take_search_stats(), SearchStats::default());

    armed.searched(completed.clone());
    armed.observe_searches();
    armed.searched(completed.clone());
    assert_eq!(armed.take_search_stats(), completed);
}
