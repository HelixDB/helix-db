//! Production contracts for the single vector-search session.
//!
//! This child module verifies deterministic helper policies,
//! request validation, empty and populated sessions, layer reads, recovery,
//! and optional observation through the real production implementation. It
//! uses only current vector rows in isolated in-memory databases.

use std::collections::{HashMap, HashSet};
use std::sync::Arc;

use bytes::Bytes;
use slatedb::object_store::memory::InMemory;
use slatedb::{Db, IsolationLevel};

use super::*;
use crate::encoding::v2::keys::indexes::vector::{
    VectorEntryCandidateNodeKey, VectorKey, VectorLayer0NeighborsKey, VectorSimHashKey,
};
use crate::encoding::v2::values::indexes::vector::entry_candidate::encode_entry_candidate_layer;
use crate::search::vector;
use crate::search::vector::distance::Cosine;
use crate::search::vector::storage::{VectorRows, VectorWriteRows};
use crate::search::vector::test_support::read_fault::{FaultingRead, ReadFault};
use crate::search::vector::{
    encode_item, test_support, Item, MeasuredVectorTransaction, SimHashMode, VectorIndexConfig,
};

/// Verifies deterministic prefetch ranking and deferred visited-state ownership.
#[test]
fn helper_contracts() {
    assert!(SearchParams::new(1)
        .unwrap()
        .with_simhash_bypass_tuning(0, 1, 0.5, 1)
        .is_err());
    assert!(SearchParams::new(1)
        .unwrap()
        .with_simhash_bypass_tuning(1, 0, 0.5, 1)
        .is_err());
    assert!(SearchParams::new(1)
        .unwrap()
        .with_simhash_bypass_tuning(1, 1, 0.5, 0)
        .is_err());
    assert!(SearchParams::new(1)
        .unwrap()
        .with_simhash_bypass_tuning(1, 1, f32::NAN, 1)
        .is_err());
    assert!(SearchParams::throughput_profile_floor_92(0).is_err());
    assert!(SearchParams::throughput_profile_floor_92(1).is_ok());

    assert!(select_layer0_neighbor_prefetch_targets(
        &[(1, 1.0)],
        &HashMap::new(),
        &HashMap::new(),
        8,
    )
    .is_empty());
    assert!(select_layer0_neighbor_prefetch_targets(
        &[(1, 1.0), (2, 2.0)],
        &HashMap::new(),
        &HashMap::new(),
        0,
    )
    .is_empty());
    let current = HashMap::from([(2, vec![9])]);
    let prefetched = HashMap::from([(3, vec![9])]);
    assert_eq!(
        select_layer0_neighbor_prefetch_targets(
            &[(2, 0.5), (1, 0.25), (1, 0.25), (3, 0.75), (5, 1.0)],
            &current,
            &prefetched,
            2,
        ),
        vec![1, 5]
    );

    let mut visited = HashSet::from([1]);
    assert_eq!(
        mark_sampled_neighbors_visited(&mut visited, vec![(1, 7), (2, 8), (2, 9), (3, 10)]),
        vec![(2, 8), (3, 10)]
    );

    let mut destination = SearchStats::default();
    let completed = SearchStats {
        expansion_steps: 7,
        ..SearchStats::default()
    };
    SearchObserver::disabled().publish(completed.clone());
    SearchObserver::collecting(&mut destination).publish(completed);
    assert_eq!(destination.expansion_steps, 7);
}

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
    let mut session = SearchSession::new(&index, &txn, SearchObserver::disabled());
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
    let (_, reads) = index.load_neighbors_layer0_counted(&txn, 1).await.unwrap();
    assert_eq!(reads, 1);
    let mut prefetched = HashMap::new();
    assert_eq!(
        index
            .prefetch_layer0_neighbors_counted(&txn, &[], &mut prefetched)
            .await
            .unwrap(),
        0
    );
    assert_eq!(
        index
            .prefetch_layer0_neighbors_counted(&txn, &[1, 99], &mut prefetched)
            .await
            .unwrap(),
        2
    );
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
    let metadata = index.get_metadata(&txn).await.unwrap().unwrap();
    let proven = index.open(&txn).await.unwrap();
    let query_simhash = index
        .simhash_cache(3)
        .unwrap()
        .simhasher()
        .hash_from_slice(&[1.0, 0.0, 0.0])
        .unwrap();
    let expected_dimension = VectorDimension::try_new(3).unwrap();
    assert!(matches!(
        index
            .search_layer0_with_simhash::<true>(
                &txn,
                &query,
                || Ok(query_simhash),
                expected_dimension,
                entry,
                &SearchParams::new(1).unwrap(),
                crate::encoding::v2::values::indexes::vector::simhash::SIMHASH_BITS + 1,
                metadata.config.sampling_ratio,
                metadata.config.adaptive_enabled,
                metadata.config.adaptive_failure_prob,
            )
            .await,
        Err(HelixDbError::InvalidVectorConfig(_))
    ));
    assert!(SearchParams::new(1)
        .unwrap()
        .with_pre_simhash_sampling_ratio(f32::NAN)
        .is_err());
    assert!(matches!(
        index
            .search_layer0_with_simhash::<true>(
                &txn,
                &query,
                || Ok(query_simhash),
                expected_dimension,
                entry,
                &SearchParams::new(1).unwrap(),
                metadata.config.simhash_threshold,
                f32::NAN,
                metadata.config.adaptive_enabled,
                metadata.config.adaptive_failure_prob,
            )
            .await,
        Err(HelixDbError::InvalidVectorConfig(_))
    ));
    assert!(matches!(
        index
            .search_layer0_with_simhash::<true>(
                &txn,
                &query,
                || Ok(query_simhash),
                expected_dimension,
                entry,
                &SearchParams::new(1).unwrap(),
                metadata.config.simhash_threshold,
                metadata.config.sampling_ratio,
                metadata.config.adaptive_enabled,
                f32::NAN,
            )
            .await,
        Err(HelixDbError::InvalidVectorConfig(_))
    ));

    let point = FaultingRead::new(&txn, ReadFault::Point);
    assert!(index.load_neighbors_layer0(&point, entry).await.is_err());
    assert!(index
        .search_layer_greedy(&point, &query, entry, 0)
        .await
        .is_err());
    let mut point_session = SearchSession::new(&index, &point, SearchObserver::disabled());
    assert!(point_session
        .run_proven(&proven, &[1.0, 0.0, 0.0], &SearchParams::new(1).unwrap())
        .await
        .is_err());

    let multi_get = FaultingRead::new(&txn, ReadFault::MultiGet);
    assert!(index
        .prefetch_layer0_neighbors_counted(&multi_get, &[entry], &mut HashMap::new())
        .await
        .is_err());
    assert!(index
        .search_layer0_with_simhash::<true>(
            &multi_get,
            &query,
            || Ok(query_simhash),
            expected_dimension,
            entry,
            &SearchParams::new(1).unwrap(),
            metadata.config.simhash_threshold,
            metadata.config.sampling_ratio,
            metadata.config.adaptive_enabled,
            metadata.config.adaptive_failure_prob,
        )
        .await
        .is_err());

    let scan = FaultingRead::new(&txn, ReadFault::Scan);
    assert!(index
        .find_live_entry_candidate_readonly(&scan)
        .await
        .is_err());

    let mut stats = SearchStats::default();
    let mut observed = SearchSession::new(&index, &txn, SearchObserver::collecting(&mut stats));
    let results = observed
        .run_proven(
            &proven,
            &[1.0, 0.0, 0.0],
            &SearchParams::new(4)
                .unwrap()
                .with_ef(8)
                .unwrap()
                .with_simhash_mode(SimHashMode::Always),
        )
        .await
        .unwrap();
    assert!(!results.is_empty());
    assert!(stats.txn_get_total > 0);

    let mut off_stats = SearchStats::default();
    let mut off = SearchSession::new(&index, &txn, SearchObserver::collecting(&mut off_stats));
    assert!(!off
        .run_proven(
            &proven,
            &[1.0, 0.0, 0.0],
            &SearchParams::new(10)
                .unwrap()
                .with_ef(10)
                .unwrap()
                .with_simhash_mode(SimHashMode::Off)
                .with_pre_simhash_sampling_ratio(1.0)
                .unwrap(),
        )
        .await
        .unwrap()
        .is_empty());
    assert_eq!(off_stats.txn_get_simhash_filter, 0);

    let mut disabled_off = SearchSession::new(&index, &txn, SearchObserver::disabled());
    assert!(!disabled_off
        .run_proven(
            &proven,
            &[1.0, 0.0, 0.0],
            &SearchParams::new(10)
                .unwrap()
                .with_ef(10)
                .unwrap()
                .with_simhash_mode(SimHashMode::Off)
                .with_pre_simhash_sampling_ratio(1.0)
                .unwrap(),
        )
        .await
        .unwrap()
        .is_empty());

    let mut disabled_filtered = SearchSession::new(&index, &txn, SearchObserver::disabled());
    assert!(!disabled_filtered
        .run_proven(
            &proven,
            &[1.0, 0.0, 0.0],
            &SearchParams::new(10)
                .unwrap()
                .with_ef(10)
                .unwrap()
                .with_simhash_mode(SimHashMode::Always)
                .with_pre_simhash_sampling_ratio(1.0)
                .unwrap(),
        )
        .await
        .unwrap()
        .is_empty());

    let mut pre_sample_stats = SearchStats::default();
    let mut pre_sample = SearchSession::new(
        &index,
        &txn,
        SearchObserver::collecting(&mut pre_sample_stats),
    );
    assert!(!pre_sample
        .run_proven(
            &proven,
            &[1.0, 0.0, 0.0],
            &SearchParams::new(10)
                .unwrap()
                .with_ef(10)
                .unwrap()
                .with_simhash_mode(SimHashMode::Always)
                .with_pre_simhash_sampling_ratio(0.0)
                .unwrap(),
        )
        .await
        .unwrap()
        .is_empty());
    assert!(pre_sample_stats.pre_simhash_sample_kept > 0);
    assert!(pre_sample_stats.pre_simhash_sample_dropped > 0);

    let mut deferred_stats = SearchStats::default();
    let mut deferred = SearchSession::new(
        &index,
        &txn,
        SearchObserver::collecting(&mut deferred_stats),
    );
    assert!(!deferred
        .run_proven(
            &proven,
            &[1.0, 0.0, 0.0],
            &SearchParams::new(10)
                .unwrap()
                .with_ef(10)
                .unwrap()
                .with_simhash_mode(SimHashMode::Always)
                .with_pre_simhash_sampling_ratio(1.0)
                .unwrap()
                .with_simhash_sampling_ratio(0.000_001)
                .unwrap(),
        )
        .await
        .unwrap()
        .is_empty());
    assert!(deferred_stats.simhash_passed_before_sampling > 0);

    let mut zero_sample_stats = SearchStats::default();
    let mut zero_sample = SearchSession::new(
        &index,
        &txn,
        SearchObserver::collecting(&mut zero_sample_stats),
    );
    assert!(!zero_sample
        .run_proven(
            &proven,
            &[1.0, 0.0, 0.0],
            &SearchParams::new(10)
                .unwrap()
                .with_ef(10)
                .unwrap()
                .with_simhash_mode(SimHashMode::Always)
                .with_pre_simhash_sampling_ratio(1.0)
                .unwrap()
                .with_simhash_sampling_ratio(0.0)
                .unwrap(),
        )
        .await
        .unwrap()
        .is_empty());
    assert!(zero_sample_stats.simhash_passed_before_sampling > 0);
    assert_eq!(zero_sample_stats.simhash_passed_after_sampling, 0);

    let mut adaptive_stats = SearchStats::default();
    let mut adaptive = SearchSession::new(
        &index,
        &txn,
        SearchObserver::collecting(&mut adaptive_stats),
    );
    assert!(!adaptive
        .run_proven(
            &proven,
            &[1.0, 0.0, 0.0],
            &SearchParams::new(10)
                .unwrap()
                .with_ef(10)
                .unwrap()
                .with_simhash_mode(SimHashMode::Adaptive)
                .with_pre_simhash_sampling_ratio(1.0)
                .unwrap()
                .with_simhash_bypass_tuning(1, 3, 0.0, 1)
                .unwrap(),
        )
        .await
        .unwrap()
        .is_empty());
    assert!(adaptive_stats.simhash_bypass_trigger_budget > 0);

    let mut low_yield_stats = SearchStats::default();
    let mut low_yield = SearchSession::new(
        &index,
        &txn,
        SearchObserver::collecting(&mut low_yield_stats),
    );
    assert!(!low_yield
        .run_proven(
            &proven,
            &[1.0, 0.0, 0.0],
            &SearchParams::new(10)
                .unwrap()
                .with_ef(10)
                .unwrap()
                .with_simhash_mode(SimHashMode::Adaptive)
                .with_pre_simhash_sampling_ratio(1.0)
                .unwrap()
                .with_simhash_bypass_tuning(1, 1, 1.0, usize::MAX)
                .unwrap(),
        )
        .await
        .unwrap()
        .is_empty());
    assert!(low_yield_stats.simhash_bypass_trigger_low_yield > 0);

    let exact_query_vector = [0.0, 0.0, 1.0];
    let exact_query = Item::<Cosine>::new(exact_query_vector.to_vec());
    let exact_query_simhash = index
        .simhash_cache(3)
        .unwrap()
        .simhasher()
        .hash_from_slice(&exact_query_vector)
        .unwrap();
    let (_, exact_stats) = index
        .search_layer0_with_simhash::<true>(
            &txn,
            &exact_query,
            || Ok(exact_query_simhash),
            expected_dimension,
            entry,
            &SearchParams::new(10)
                .unwrap()
                .with_ef(10)
                .unwrap()
                .with_simhash_mode(SimHashMode::Always)
                .with_pre_simhash_sampling_ratio(1.0)
                .unwrap(),
            crate::encoding::v2::values::indexes::vector::simhash::SIMHASH_BITS,
            1.0,
            false,
            metadata.config.adaptive_failure_prob,
        )
        .await
        .unwrap();
    assert!(exact_stats.simhash_filtered > 0);

    let mut narrow_stats = SearchStats::default();
    let mut narrow =
        SearchSession::new(&index, &txn, SearchObserver::collecting(&mut narrow_stats));
    assert_eq!(
        narrow
            .run_proven(
                &proven,
                &[1.0, 0.0, 0.0],
                &SearchParams::new(1)
                    .unwrap()
                    .with_ef(1)
                    .unwrap()
                    .with_simhash_mode(SimHashMode::Off),
            )
            .await
            .unwrap()
            .len(),
        1
    );
    assert!(narrow_stats.expansion_steps > 0);
    txn.rollback();

    run_recovery_contracts(&db, &index).await;
    run_corruption_contracts(&db, &index).await;
}

/// Verifies read-only candidate skipping, stale-root fallback, and fail-closed rows.
async fn run_recovery_contracts(db: &Db, index: &test_support::TestVectorIndex<Cosine>) {
    let txn = db.begin(IsolationLevel::Snapshot).unwrap();
    let measured = MeasuredVectorTransaction::new(&txn);
    let rows = VectorWriteRows::new(&measured, index.row_keyspace());
    rows.put_entry_candidate(96, 10).unwrap();
    measured
        .put(
            index.row_keyspace().key(VectorKey::EntryCandidateNode(
                VectorEntryCandidateNodeKey::new(index.id(), 96),
            )),
            Bytes::from_static(b"corrupt"),
        )
        .unwrap();
    rows.put_entry_candidate(95, 9).unwrap();
    rows.delete_entry_candidate_node(95).unwrap();
    rows.put_entry_candidate(94, 8).unwrap();
    measured
        .put(
            index.row_keyspace().key(VectorKey::EntryCandidateNode(
                VectorEntryCandidateNodeKey::new(index.id(), 94),
            )),
            encode_entry_candidate_layer(7),
        )
        .unwrap();
    rows.put_entry_candidate(93, 6).unwrap();
    assert!(index
        .find_live_entry_candidate_readonly(&measured)
        .await
        .unwrap()
        .is_some());

    let metadata = index.get_metadata(&measured).await.unwrap().unwrap();
    let stale_entry = metadata.entry_point.unwrap();
    let (canonical, _) = index
        .resolve_required_canonical_vector_key_counted(
            &measured,
            stale_entry,
            "seeding stale search entry",
        )
        .await
        .unwrap();
    rows.delete_canonical_vector(&canonical).unwrap();
    let query = Item::<Cosine>::new(vec![1.0, 0.0, 0.0]);
    let query_simhash = index
        .simhash_cache(3)
        .unwrap()
        .simhasher()
        .hash_from_slice(&[1.0, 0.0, 0.0])
        .unwrap();
    let expected_dimension = VectorDimension::try_new(3).unwrap();
    let (fallback, fallback_stats) = index
        .search_layer0_with_simhash::<true>(
            &measured,
            &query,
            || Ok(query_simhash),
            expected_dimension,
            stale_entry,
            &SearchParams::new(10)
                .unwrap()
                .with_ef(10)
                .unwrap()
                .with_simhash_mode(SimHashMode::Off)
                .with_pre_simhash_sampling_ratio(1.0)
                .unwrap(),
            metadata.config.simhash_threshold,
            metadata.config.sampling_ratio,
            metadata.config.adaptive_enabled,
            metadata.config.adaptive_failure_prob,
        )
        .await
        .unwrap();
    assert!(!fallback.is_empty());
    assert!(fallback_stats.txn_get_vectors > 1);
    txn.rollback();

    let txn = db.begin(IsolationLevel::Snapshot).unwrap();
    let measured = MeasuredVectorTransaction::new(&txn);
    let neighbors = index
        .load_neighbors_layer0(&measured, stale_entry)
        .await
        .unwrap();
    let Some(&missing_hash_node) = neighbors.first() else {
        panic!("deterministic populated entry has a layer-zero neighbor")
    };
    VectorWriteRows::new(&measured, index.row_keyspace())
        .delete_simhash(missing_hash_node)
        .unwrap();
    assert!(index
        .search_layer0_with_simhash::<true>(
            &measured,
            &query,
            || Ok(query_simhash),
            expected_dimension,
            stale_entry,
            &SearchParams::new(10)
                .unwrap()
                .with_ef(10)
                .unwrap()
                .with_simhash_mode(SimHashMode::Always)
                .with_pre_simhash_sampling_ratio(1.0)
                .unwrap(),
            0,
            1.0,
            true,
            0.1,
        )
        .await
        .is_err());
    let proven = index.open(&measured).await.unwrap();
    let mut session = SearchSession::new(index, &measured, SearchObserver::disabled());
    assert!(session
        .run_proven(
            &proven,
            &[1.0, 0.0, 0.0],
            &SearchParams::new(10)
                .unwrap()
                .with_ef(10)
                .unwrap()
                .with_simhash_mode(SimHashMode::Always)
                .with_pre_simhash_sampling_ratio(1.0)
                .unwrap(),
        )
        .await
        .is_err());
    txn.rollback();

    let empty = crate::search::vector::test_support::index::<Cosine>(
        "production-vector-search-unrecoverable-entry",
        3,
    );
    let txn = db.begin(IsolationLevel::Snapshot).unwrap();
    empty
        .stage_create(
            &MeasuredVectorTransaction::new(&txn),
            VectorIndexConfig::new(empty.name(), "embedding", 3),
        )
        .await
        .unwrap();
    let measured = MeasuredVectorTransaction::new(&txn);
    let mut stale_metadata = empty.get_metadata(&measured).await.unwrap().unwrap();
    stale_metadata.entry_point = Some(999);
    VectorWriteRows::new(&measured, empty.row_keyspace())
        .put_metadata(&stale_metadata)
        .unwrap();
    let (results, stats) = empty
        .search_layer0_with_simhash::<true>(
            &measured,
            &query,
            || Ok(query_simhash),
            expected_dimension,
            999,
            &SearchParams::new(1).unwrap(),
            stale_metadata.config.simhash_threshold,
            stale_metadata.config.sampling_ratio,
            stale_metadata.config.adaptive_enabled,
            stale_metadata.config.adaptive_failure_prob,
        )
        .await
        .unwrap();
    assert!(results.is_empty());
    assert!(stats.txn_get_total > 0);
    assert!(VectorRows::new(&measured, empty.row_keyspace())
        .metadata()
        .await
        .unwrap()
        .is_some());
    txn.rollback();
}

/// Verifies corrupt and missing current rows fail or recover at their owner.
async fn run_corruption_contracts(db: &Db, index: &VectorIndex<Cosine>) {
    let query = Item::<Cosine>::new(vec![1.0, 0.0, 0.0]);
    let query_simhash = index
        .simhash_cache(3)
        .unwrap()
        .simhasher()
        .hash_from_slice(&[1.0, 0.0, 0.0])
        .unwrap();
    let expected_dimension = VectorDimension::try_new(3).unwrap();
    let params = SearchParams::new(10)
        .unwrap()
        .with_ef(10)
        .unwrap()
        .with_simhash_mode(SimHashMode::Off)
        .with_pre_simhash_sampling_ratio(1.0)
        .unwrap();

    let txn = db.begin(IsolationLevel::Snapshot).unwrap();
    let measured = MeasuredVectorTransaction::new(&txn);
    let metadata = index.get_metadata(&measured).await.unwrap().unwrap();
    let entry = metadata.entry_point.unwrap();
    let (entry_key, _) = index
        .resolve_required_canonical_vector_key_counted(
            &measured,
            entry,
            "corrupting the search entry payload",
        )
        .await
        .unwrap();
    VectorWriteRows::new(&measured, index.row_keyspace())
        .put_canonical_vector(&entry_key, Bytes::from_static(b"corrupt"))
        .unwrap();
    assert!(index
        .search_layer0_with_simhash::<true>(
            &measured,
            &query,
            || Ok(query_simhash),
            expected_dimension,
            entry,
            &params,
            metadata.config.simhash_threshold,
            metadata.config.sampling_ratio,
            metadata.config.adaptive_enabled,
            metadata.config.adaptive_failure_prob,
        )
        .await
        .is_err());
    txn.rollback();

    let txn = db.begin(IsolationLevel::Snapshot).unwrap();
    let measured = MeasuredVectorTransaction::new(&txn);
    let metadata = index.get_metadata(&measured).await.unwrap().unwrap();
    let entry = metadata.entry_point.unwrap();
    measured
        .put(
            index
                .row_keyspace()
                .key(VectorKey::Layer0Neighbors(VectorLayer0NeighborsKey::new(
                    index.id(),
                    entry,
                ))),
            Bytes::from_static(b"corrupt-neighbors"),
        )
        .unwrap();
    assert!(index
        .search_layer0_with_simhash::<true>(
            &measured,
            &query,
            || Ok(query_simhash),
            expected_dimension,
            entry,
            &params,
            metadata.config.simhash_threshold,
            metadata.config.sampling_ratio,
            metadata.config.adaptive_enabled,
            metadata.config.adaptive_failure_prob,
        )
        .await
        .is_err());
    txn.rollback();

    let txn = db.begin(IsolationLevel::Snapshot).unwrap();
    let measured = MeasuredVectorTransaction::new(&txn);
    let metadata = index.get_metadata(&measured).await.unwrap().unwrap();
    let entry = metadata.entry_point.unwrap();
    let neighbors = index.load_neighbors_layer0(&measured, entry).await.unwrap();
    let Some(&neighbor) = neighbors.first() else {
        panic!("populated search entry has a layer-zero neighbor")
    };
    measured
        .put(
            index
                .row_keyspace()
                .key(VectorKey::SimHash(VectorSimHashKey::new(
                    index.id(),
                    neighbor,
                ))),
            Bytes::from_static(b"corrupt-simhash"),
        )
        .unwrap();
    assert!(index
        .search_layer0_with_simhash::<true>(
            &measured,
            &query,
            || Ok(query_simhash),
            expected_dimension,
            entry,
            &SearchParams::new(10)
                .unwrap()
                .with_ef(10)
                .unwrap()
                .with_simhash_mode(SimHashMode::Always)
                .with_pre_simhash_sampling_ratio(1.0)
                .unwrap(),
            metadata.config.simhash_threshold,
            metadata.config.sampling_ratio,
            metadata.config.adaptive_enabled,
            metadata.config.adaptive_failure_prob,
        )
        .await
        .is_err());
    txn.rollback();

    let txn = db.begin(IsolationLevel::Snapshot).unwrap();
    let measured = MeasuredVectorTransaction::new(&txn);
    let metadata = index.get_metadata(&measured).await.unwrap().unwrap();
    let entry = metadata.entry_point.unwrap();
    let neighbors = index.load_neighbors_layer0(&measured, entry).await.unwrap();
    let Some(_) = neighbors.first() else {
        panic!("populated search entry has a layer-zero neighbor")
    };
    let rows = VectorWriteRows::new(&measured, index.row_keyspace());
    for neighbor in neighbors {
        rows.delete_simhash(neighbor).unwrap();
    }
    assert!(index
        .search_layer0_with_simhash::<true>(
            &measured,
            &query,
            || Ok(query_simhash),
            expected_dimension,
            entry,
            &params,
            metadata.config.simhash_threshold,
            metadata.config.sampling_ratio,
            metadata.config.adaptive_enabled,
            metadata.config.adaptive_failure_prob,
        )
        .await
        .is_err());
    txn.rollback();

    let txn = db.begin(IsolationLevel::Snapshot).unwrap();
    let measured = MeasuredVectorTransaction::new(&txn);
    let metadata = index.get_metadata(&measured).await.unwrap().unwrap();
    let entry = metadata.entry_point.unwrap();
    let neighbors = index.load_neighbors_layer0(&measured, entry).await.unwrap();
    let rows = VectorWriteRows::new(&measured, index.row_keyspace());
    for neighbor in &neighbors {
        let (key, _) = index
            .resolve_required_canonical_vector_key_counted(
                &measured,
                *neighbor,
                "corrupting a candidate payload",
            )
            .await
            .unwrap();
        rows.put_canonical_vector(&key, Bytes::from_static(b"corrupt-candidate"))
            .unwrap();
    }
    assert!(index
        .search_layer0_with_simhash::<true>(
            &measured,
            &query,
            || Ok(query_simhash),
            expected_dimension,
            entry,
            &params,
            metadata.config.simhash_threshold,
            metadata.config.sampling_ratio,
            metadata.config.adaptive_enabled,
            metadata.config.adaptive_failure_prob,
        )
        .await
        .is_err());
    txn.rollback();

    let txn = db.begin(IsolationLevel::Snapshot).unwrap();
    let measured = MeasuredVectorTransaction::new(&txn);
    let metadata = index.get_metadata(&measured).await.unwrap().unwrap();
    let entry = metadata.entry_point.unwrap();
    let neighbors = index.load_neighbors_layer0(&measured, entry).await.unwrap();
    let rows = VectorWriteRows::new(&measured, index.row_keyspace());
    for neighbor in neighbors {
        let (key, _) = index
            .resolve_required_canonical_vector_key_counted(
                &measured,
                neighbor,
                "removing a candidate payload",
            )
            .await
            .unwrap();
        rows.delete_canonical_vector(&key).unwrap();
    }
    let (results, stats) = index
        .search_layer0_with_simhash::<true>(
            &measured,
            &query,
            || Ok(query_simhash),
            expected_dimension,
            entry,
            &params,
            metadata.config.simhash_threshold,
            metadata.config.sampling_ratio,
            metadata.config.adaptive_enabled,
            metadata.config.adaptive_failure_prob,
        )
        .await
        .unwrap();
    assert_eq!(results.len(), 1);
    assert!(stats.txn_get_vectors > 1);
    txn.rollback();

    let txn = db.begin(IsolationLevel::Snapshot).unwrap();
    let measured = MeasuredVectorTransaction::new(&txn);
    let metadata = index.get_metadata(&measured).await.unwrap().unwrap();
    let entry = metadata.entry_point.unwrap();
    let missing_hash_node = 9_999;
    let rows = VectorWriteRows::new(&measured, index.row_keyspace());
    let missing_hash_key = index.canonical_vector_key_from_simhash(
        missing_hash_node,
        crate::search::vector::simhash::SimHash::from_bits(0xDEAD),
    );
    rows.put_canonical_vector(
        &missing_hash_key,
        encode_item(&Item::<Cosine>::new(vec![0.9, 0.1, 0.0])),
    )
    .unwrap();
    rows.put_layer0_neighbors(entry, &[missing_hash_node])
        .unwrap();
    assert!(index
        .search_layer0_with_simhash::<true>(
            &measured,
            &query,
            || Ok(query_simhash),
            expected_dimension,
            entry,
            &params,
            metadata.config.simhash_threshold,
            metadata.config.sampling_ratio,
            metadata.config.adaptive_enabled,
            metadata.config.adaptive_failure_prob,
        )
        .await
        .is_err());
    txn.rollback();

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

#[test]
fn collecting_observer_publishes_while_disabled_observer_discards() {
    let mut destination = SearchStats::default();
    let completed = SearchStats {
        expansion_steps: 7,
        ..SearchStats::default()
    };

    SearchObserver::disabled().publish(completed.clone());
    assert_eq!(destination.expansion_steps, 0);

    SearchObserver::collecting(&mut destination).publish(completed);
    assert_eq!(destination.expansion_steps, 7);
}

#[test]
fn test_mark_sampled_neighbors_visited_allows_deferred_reconsideration() {
    let mut visited = HashSet::new();
    visited.insert(1);

    // First encounter: neighbor 2 is deferred (not sampled), so it must remain unvisited.
    let first_pass = mark_sampled_neighbors_visited(&mut visited, vec![]);
    assert!(first_pass.is_empty());
    assert!(!visited.contains(&2));

    // Later encounter: neighbor 2 is sampled and should now be accepted.
    let second_pass = mark_sampled_neighbors_visited(&mut visited, vec![(2, 60)]);
    assert_eq!(second_pass, vec![(2, 60)]);
    assert!(visited.contains(&2));
}

#[test]
fn test_mark_sampled_neighbors_visited_deduplicates_with_existing_visited() {
    let mut visited = HashSet::new();
    visited.insert(3);

    let accepted = mark_sampled_neighbors_visited(&mut visited, vec![(3, 58), (4, 59), (4, 59)]);
    assert_eq!(accepted, vec![(4, 59)]);
}

#[test]
fn test_select_layer0_neighbor_prefetch_targets_prefers_closest_uncached_nodes() {
    let admitted = vec![(14u64, 0.05), (12u64, 0.10), (13u64, 0.22), (11u64, 0.31)];

    let mut neighbor_cache = HashMap::new();
    neighbor_cache.insert(14u64, vec![1, 2]);

    let mut prefetched_neighbor_cache = HashMap::new();
    prefetched_neighbor_cache.insert(13u64, vec![3, 4]);

    let targets = select_layer0_neighbor_prefetch_targets(
        &admitted,
        &neighbor_cache,
        &prefetched_neighbor_cache,
        8,
    );

    assert_eq!(targets, vec![12u64, 11u64]);
}

#[test]
fn test_select_layer0_neighbor_prefetch_targets_respects_minimum_and_budget() {
    let single_admitted = vec![(5u64, 0.2)];
    let empty_cache = HashMap::new();
    let empty_prefetched = HashMap::new();

    let skipped = select_layer0_neighbor_prefetch_targets(
        &single_admitted,
        &empty_cache,
        &empty_prefetched,
        8,
    );
    assert!(skipped.is_empty());

    let admitted = vec![(5u64, 0.2), (2u64, 0.1), (8u64, 0.4)];
    let budget_limited =
        select_layer0_neighbor_prefetch_targets(&admitted, &empty_cache, &empty_prefetched, 1);

    assert_eq!(budget_limited, vec![2u64]);
}

/// What searches with the shipped defaults and with each kept measurement
/// dial return and count on one fixed graph per metric.
///
/// Production builds only `SearchParams::new(k)`; tests also turn the beam,
/// the SimHash mode and the pre-filter sampling ratio. Each line is one
/// query and parameter set: the result IDs in order, then every counter the
/// search keeps, except the clock readings.
const COSINE_DEFAULT_AND_DIAL_SEARCHES: &[&str] = &[
    "10001 default [108, 253, 379, 201, 43, 218, 45, 340, 68, 308] steps=101 examined=3045 hashes=378/149/0/229/229 loaded=229 distances=230 reads=709/100/379/378/1/230 multi=117/69/68/1/44 bypass=0/0 pre=0/0 triggers=0/0 averages=33.264706/0.80811614/97.44554",
    "10001 unsampled [108, 253, 379, 201, 43, 218, 45, 340, 68, 308] steps=101 examined=3045 hashes=378/149/0/229/229 loaded=229 distances=230 reads=709/100/379/378/1/230 multi=117/69/68/1/44 bypass=0/0 pre=0/0 triggers=0/0 averages=33.264706/0.80811614/97.44554",
    "10001 narrow [108, 253, 379] steps=42 examined=1249 hashes=303/113/0/190/190 loaded=190 distances=191 reads=536/41/304/303/1/191 multi=84/42/41/1/38 bypass=0/0 pre=174/150 triggers=0/0 averages=34.17073/0.8076487/38.785713",
    "10001 single [108] steps=3 examined=59 hashes=50/10/0/40/40 loaded=40 distances=41 reads=95/3/51/50/1/41 multi=6/3/2/1/2 bypass=0/0 pre=0/0 triggers=0/0 averages=34.5/1.0/1.0",
    "10001 always [108, 253, 201, 43, 45, 340, 68, 237, 145, 374] steps=44 examined=1343 hashes=340/297/0/43/43 loaded=43 distances=44 reads=429/44/341/340/1/44 multi=59/43/42/1/12 bypass=0/0 pre=34/20 triggers=0/0 averages=43.0/0.8/92.52273",
    "10001 exact [108, 253, 379, 201, 43, 218, 45, 340, 68, 308] steps=101 examined=3042 hashes=0/0/0/380/380 loaded=380 distances=381 reads=862/100/381/0/381/381 multi=143/72/0/72/71 bypass=0/0 pre=0/0 triggers=0/0 averages=0.0/1.0/97.44554",
    "10002 default [77, 312, 343, 302, 348, 208, 60, 326, 221, 200] steps=101 examined=3051 hashes=386/190/0/196/196 loaded=196 distances=197 reads=684/100/387/386/1/197 multi=114/74/73/1/36 bypass=0/0 pre=0/0 triggers=0/0 averages=31.534246/0.80530864/97.485146",
    "10002 unsampled [77, 312, 343, 302, 348, 208, 60, 326, 221, 200] steps=101 examined=3051 hashes=386/190/0/196/196 loaded=196 distances=197 reads=684/100/387/386/1/197 multi=114/74/73/1/36 bypass=0/0 pre=0/0 triggers=0/0 averages=31.534246/0.80530864/97.485146",
    "10002 narrow [77, 312, 343] steps=41 examined=1207 hashes=300/160/0/140/140 loaded=140 distances=141 reads=485/43/301/300/1/141 multi=76/41/40/1/31 bypass=0/0 pre=127/113 triggers=0/0 averages=33.025/0.8059328/38.878048",
    "10002 single [77] steps=3 examined=93 hashes=68/25/0/43/43 loaded=43 distances=44 reads=116/3/69/68/1/44 multi=7/4/3/1/3 bypass=0/0 pre=0/0 triggers=0/0 averages=34.0/1.0/1.0",
    "10002 always [208] steps=1 examined=32 hashes=15/15/0/0/0 loaded=0 distances=1 reads=18/1/16/15/1/1 multi=2/2/1/1/0 bypass=0/0 pre=15/17 triggers=0/0 averages=43.0/0.8/1.0",
    "10002 exact [77, 312, 343, 302, 348, 208, 60, 326, 221, 200] steps=101 examined=3058 hashes=0/0/0/385/385 loaded=385 distances=386 reads=872/100/386/0/386/386 multi=145/73/0/73/72 bypass=0/0 pre=0/0 triggers=0/0 averages=0.0/1.0/97.485146",
];

/// [`COSINE_DEFAULT_AND_DIAL_SEARCHES`] for Euclidean, which neither filters
/// nor samples, so every dial but the pre-sampling override and the beam is
/// the exact search.
const EUCLIDEAN_DEFAULT_AND_DIAL_SEARCHES: &[&str] = &[
    "10001 default [108, 253, 218, 374, 43, 145, 134, 308, 318, 40] steps=101 examined=3058 hashes=0/0/0/386/386 loaded=386 distances=387 reads=874/100/387/0/387/387 multi=159/80/0/80/79 bypass=0/0 pre=0/0 triggers=0/0 averages=0.0/1.0/97.66337",
    "10001 unsampled [108, 253, 218, 374, 43, 145, 134, 308, 318, 40] steps=101 examined=3058 hashes=0/0/0/386/386 loaded=386 distances=387 reads=874/100/387/0/387/387 multi=159/80/0/80/79 bypass=0/0 pre=0/0 triggers=0/0 averages=0.0/1.0/97.66337",
    "10001 narrow [108, 253, 218] steps=41 examined=1231 hashes=0/0/0/316/316 loaded=316 distances=317 reads=674/40/317/0/317/317 multi=79/40/0/40/39 bypass=0/0 pre=0/0 triggers=0/0 averages=0.0/1.0/38.878048",
    "10001 single [218] steps=4 examined=96 hashes=0/0/0/77/77 loaded=77 distances=78 reads=159/3/78/0/78/78 multi=7/4/0/4/3 bypass=0/0 pre=0/0 triggers=0/0 averages=0.0/1.0/1.0",
    "10001 always [108, 253, 218, 374, 43, 145, 134, 308, 318, 40] steps=101 examined=3058 hashes=0/0/0/386/386 loaded=386 distances=387 reads=874/100/387/0/387/387 multi=159/80/0/80/79 bypass=0/0 pre=0/0 triggers=0/0 averages=0.0/1.0/97.66337",
    "10001 exact [108, 253, 218, 374, 43, 145, 134, 308, 318, 40] steps=101 examined=3058 hashes=0/0/0/386/386 loaded=386 distances=387 reads=874/100/387/0/387/387 multi=159/80/0/80/79 bypass=0/0 pre=0/0 triggers=0/0 averages=0.0/1.0/97.66337",
    "10002 default [77, 312, 343, 200, 302, 348, 208, 82, 332, 60] steps=101 examined=2978 hashes=0/0/0/387/387 loaded=387 distances=388 reads=876/100/388/0/388/388 multi=153/77/0/77/76 bypass=0/0 pre=0/0 triggers=0/0 averages=0.0/1.0/97.28713",
    "10002 unsampled [77, 312, 343, 200, 302, 348, 208, 82, 332, 60] steps=101 examined=2978 hashes=0/0/0/387/387 loaded=387 distances=388 reads=876/100/388/0/388/388 multi=153/77/0/77/76 bypass=0/0 pre=0/0 triggers=0/0 averages=0.0/1.0/97.28713",
    "10002 narrow [77, 312, 343] steps=41 examined=1192 hashes=0/0/0/323/323 loaded=323 distances=324 reads=688/40/324/0/324/324 multi=79/40/0/40/39 bypass=0/0 pre=0/0 triggers=0/0 averages=0.0/1.0/38.878048",
    "10002 single [343] steps=3 examined=58 hashes=0/0/0/43/43 loaded=43 distances=44 reads=90/2/44/0/44/44 multi=5/3/0/3/2 bypass=0/0 pre=0/0 triggers=0/0 averages=0.0/1.0/1.0",
    "10002 always [77, 312, 343, 200, 302, 348, 208, 82, 332, 60] steps=101 examined=2978 hashes=0/0/0/387/387 loaded=387 distances=388 reads=876/100/388/0/388/388 multi=153/77/0/77/76 bypass=0/0 pre=0/0 triggers=0/0 averages=0.0/1.0/97.28713",
    "10002 exact [77, 312, 343, 200, 302, 348, 208, 82, 332, 60] steps=101 examined=2978 hashes=0/0/0/387/387 loaded=387 distances=388 reads=876/100/388/0/388/388 multi=153/77/0/77/76 bypass=0/0 pre=0/0 triggers=0/0 averages=0.0/1.0/97.28713",
];

/// [`EUCLIDEAN_DEFAULT_AND_DIAL_SEARCHES`] for Manhattan.
const MANHATTAN_DEFAULT_AND_DIAL_SEARCHES: &[&str] = &[
    "10001 default [108, 253, 340, 218, 43, 251, 308, 186, 119, 374] steps=111 examined=3332 hashes=0/0/0/390/390 loaded=390 distances=391 reads=892/110/391/0/391/391 multi=153/77/0/77/76 bypass=0/0 pre=0/0 triggers=0/0 averages=0.0/1.0/97.98198",
    "10001 unsampled [108, 253, 340, 218, 43, 251, 308, 186, 119, 374] steps=111 examined=3332 hashes=0/0/0/390/390 loaded=390 distances=391 reads=892/110/391/0/391/391 multi=153/77/0/77/76 bypass=0/0 pre=0/0 triggers=0/0 averages=0.0/1.0/97.98198",
    "10001 narrow [108, 253, 340] steps=47 examined=1432 hashes=0/0/0/343/343 loaded=343 distances=344 reads=734/46/344/0/344/344 multi=87/44/0/44/43 bypass=0/0 pre=0/0 triggers=0/0 averages=0.0/1.0/39.02128",
    "10001 single [43] steps=2 examined=63 hashes=0/0/0/58/58 loaded=58 distances=59 reads=120/2/59/0/59/59 multi=5/3/0/3/2 bypass=0/0 pre=0/0 triggers=0/0 averages=0.0/1.0/1.0",
    "10001 always [108, 253, 340, 218, 43, 251, 308, 186, 119, 374] steps=111 examined=3332 hashes=0/0/0/390/390 loaded=390 distances=391 reads=892/110/391/0/391/391 multi=153/77/0/77/76 bypass=0/0 pre=0/0 triggers=0/0 averages=0.0/1.0/97.98198",
    "10001 exact [108, 253, 340, 218, 43, 251, 308, 186, 119, 374] steps=111 examined=3332 hashes=0/0/0/390/390 loaded=390 distances=391 reads=892/110/391/0/391/391 multi=153/77/0/77/76 bypass=0/0 pre=0/0 triggers=0/0 averages=0.0/1.0/97.98198",
    "10002 default [302, 343, 312, 348, 77, 208, 82, 53, 58, 156] steps=103 examined=3038 hashes=0/0/0/388/388 loaded=388 distances=389 reads=880/102/389/0/389/389 multi=153/77/0/77/76 bypass=0/0 pre=0/0 triggers=0/0 averages=0.0/1.0/97.62136",
    "10002 unsampled [302, 343, 312, 348, 77, 208, 82, 53, 58, 156] steps=103 examined=3038 hashes=0/0/0/388/388 loaded=388 distances=389 reads=880/102/389/0/389/389 multi=153/77/0/77/76 bypass=0/0 pre=0/0 triggers=0/0 averages=0.0/1.0/97.62136",
    "10002 narrow [302, 343, 312] steps=42 examined=1199 hashes=0/0/0/335/335 loaded=335 distances=336 reads=713/41/336/0/336/336 multi=83/42/0/42/41 bypass=0/0 pre=0/0 triggers=0/0 averages=0.0/1.0/38.904762",
    "10002 single [343] steps=2 examined=59 hashes=0/0/0/49/49 loaded=49 distances=50 reads=102/2/50/0/50/50 multi=5/3/0/3/2 bypass=0/0 pre=0/0 triggers=0/0 averages=0.0/1.0/1.0",
    "10002 always [302, 343, 312, 348, 77, 208, 82, 53, 58, 156] steps=103 examined=3038 hashes=0/0/0/388/388 loaded=388 distances=389 reads=880/102/389/0/389/389 multi=153/77/0/77/76 bypass=0/0 pre=0/0 triggers=0/0 averages=0.0/1.0/97.62136",
    "10002 exact [302, 343, 312, 348, 77, 208, 82, 53, 58, 156] steps=103 examined=3038 hashes=0/0/0/388/388 loaded=388 distances=389 reads=880/102/389/0/389/389 multi=153/77/0/77/76 bypass=0/0 pre=0/0 triggers=0/0 averages=0.0/1.0/97.62136",
];

/// [`COSINE_DEFAULT_AND_DIAL_SEARCHES`] on a wide cosine graph whose stored
/// threshold filters nothing, so the adaptive bypass starts windows on both
/// the read budget and low filter yield.
const WIDE_COSINE_DEFAULT_AND_DIAL_SEARCHES: &[&str] = &[
    "10001 default [108, 253, 379, 201, 43, 218, 45, 340, 68, 308] steps=101 examined=6209 hashes=331/0/0/397/397 loaded=397 distances=398 reads=896/100/398/331/67/398 multi=123/60/55/5/59 bypass=4/66 pre=125/73 triggers=0/1 averages=0.0/0.80722404/98.36633",
    "10001 unsampled [108, 253, 379, 201, 43, 218, 45, 340, 68, 308] steps=101 examined=6209 hashes=401/0/0/401/397 loaded=397 distances=398 reads=896/100/398/397/1/398 multi=121/59/58/1/58 bypass=0/0 pre=0/0 triggers=0/0 averages=0.0/0.8073486/98.485146",
    "10001 narrow [108, 253, 379] steps=42 examined=2532 hashes=267/0/0/366/366 loaded=366 distances=367 reads=777/43/367/267/100/367 multi=81/39/30/9/38 bypass=8/99 pre=226/188 triggers=2/0 averages=0.0/0.80799943/39.07143",
    "10001 single [108] steps=3 examined=118 hashes=54/0/0/93/93 loaded=93 distances=94 reads=191/3/94/54/40/94 multi=6/3/1/2/2 bypass=1/39 pre=0/0 triggers=1/0 averages=0.0/1.0/1.0",
    "10001 always [108, 253, 379, 201, 43, 218, 45, 340, 68, 308] steps=101 examined=6209 hashes=397/0/0/397/397 loaded=397 distances=398 reads=896/100/398/397/1/398 multi=127/62/61/1/61 bypass=0/0 pre=172/141 triggers=0/0 averages=0.0/0.8/97.84158",
    "10001 exact [108, 253, 379, 201, 43, 218, 45, 340, 68, 308] steps=101 examined=6209 hashes=0/0/0/397/397 loaded=397 distances=398 reads=896/100/398/0/398/398 multi=117/59/0/59/58 bypass=0/0 pre=0/0 triggers=0/0 averages=0.0/1.0/98.514854",
    "10002 default [77, 312, 343, 302, 348, 208, 60, 326, 221, 200] steps=101 examined=6230 hashes=394/0/0/394/394 loaded=394 distances=395 reads=890/100/395/394/1/395 multi=101/49/48/1/48 bypass=0/0 pre=85/65 triggers=0/0 averages=0.0/0.80735624/98.52475",
    "10002 unsampled [77, 312, 343, 302, 348, 208, 60, 326, 221, 200] steps=101 examined=6230 hashes=305/0/0/401/394 loaded=394 distances=395 reads=890/100/395/303/92/395 multi=99/48/43/5/47 bypass=4/96 pre=0/0 triggers=0/1 averages=0.0/0.80742776/98.67326",
    "10002 narrow [77, 312, 343] steps=41 examined=2491 hashes=300/0/0/374/374 loaded=374 distances=375 reads=791/41/375/300/75/375 multi=85/41/36/5/40 bypass=4/74 pre=222/199 triggers=0/1 averages=0.0/0.8057684/39.048782",
    "10002 single [77] steps=2 examined=128 hashes=64/0/0/103/103 loaded=103 distances=104 reads=210/2/104/64/40/104 multi=5/3/1/2/2 bypass=1/39 pre=0/0 triggers=1/0 averages=0.0/1.0/1.0",
    "10002 always [77, 312, 343, 302, 348, 208, 60, 326, 221, 200] steps=101 examined=6230 hashes=394/0/0/394/394 loaded=394 distances=395 reads=890/100/395/394/1/395 multi=105/51/50/1/50 bypass=0/0 pre=180/143 triggers=0/0 averages=0.0/0.8/97.80198",
    "10002 exact [77, 312, 343, 302, 348, 208, 60, 326, 221, 200] steps=101 examined=6230 hashes=0/0/0/394/394 loaded=394 distances=395 reads=890/100/395/0/395/395 multi=95/48/0/48/47 bypass=0/0 pre=0/0 triggers=0/0 averages=0.0/1.0/98.67326",
];

/// Pins searches with the shipped defaults and the kept dials on a cosine
/// graph with the shipped definition defaults.
#[tokio::test]
async fn default_and_dial_cosine_searches_keep_their_results_and_counters() {
    assert_default_and_dial_searches::<Cosine>(
        "cosine",
        |config| config,
        COSINE_DEFAULT_AND_DIAL_SEARCHES,
    )
    .await;
}

/// [`default_and_dial_cosine_searches_keep_their_results_and_counters`]
/// for Euclidean.
#[tokio::test]
async fn default_and_dial_euclidean_searches_keep_their_results_and_counters() {
    assert_default_and_dial_searches::<crate::search::vector::distance::Euclidean>(
        "euclidean",
        |config| config,
        EUCLIDEAN_DEFAULT_AND_DIAL_SEARCHES,
    )
    .await;
}

/// [`default_and_dial_cosine_searches_keep_their_results_and_counters`]
/// for Manhattan.
#[tokio::test]
async fn default_and_dial_manhattan_searches_keep_their_results_and_counters() {
    assert_default_and_dial_searches::<crate::search::vector::distance::Manhattan>(
        "manhattan",
        |config| config,
        MANHATTAN_DEFAULT_AND_DIAL_SEARCHES,
    )
    .await;
}

/// Pins searches whose adaptive bypass starts windows: 64 layer-zero links
/// keep frontiers past the bypass minimum, and a zero stored threshold keeps
/// the filter yield low.
#[tokio::test]
async fn default_and_dial_wide_cosine_searches_keep_their_results_and_counters() {
    assert_default_and_dial_searches::<Cosine>(
        "wide-cosine",
        |config| config.with_m(32).with_m0(64).with_simhash_threshold(0),
        WIDE_COSINE_DEFAULT_AND_DIAL_SEARCHES,
    )
    .await;
}

/// Builds one graph of metric `D` from the shipped definition defaults with
/// a smaller construction beam, changed by `configure`, runs each pinned
/// search on it and compares their descriptions with `expected`.
///
/// The points are on an integer grid, so every distance between them is
/// exact in `f32` and the pins hold on every kernel.
async fn assert_default_and_dial_searches<D: Distance>(
    graph: &str,
    configure: fn(VectorIndexConfig) -> VectorIndexConfig,
    expected: &[&str],
) {
    const DIMENSION: usize = 16;
    const NODES: u64 = 400;
    let point = |seed: u64| -> Vec<f32> {
        let mut state = seed.wrapping_mul(0x9E37_79B9_7F4A_7C15).wrapping_add(1);
        (0..DIMENSION)
            .map(|component| {
                state ^= state >> 33;
                state = state.wrapping_mul(0xFF51_AFD7_ED55_8CCD);
                state ^= state >> 29;
                // A positive first component keeps every point valid for cosine.
                match component {
                    0 => (state % 8) as f32 + 1.0,
                    _ => (state % 17) as f32 - 8.0,
                }
            })
            .collect()
    };

    let db = Db::open(
        format!("default-and-dial-searches-{graph}"),
        Arc::new(InMemory::new()),
    )
    .await
    .unwrap();
    let name = format!("default-and-dial-searches-{graph}-index");
    let config =
        configure(VectorIndexConfig::new(&name, "embedding", DIMENSION).with_ef_construction(48));
    let index = test_support::TestVectorIndex::<D>::new(test_support::configured_like::<D>(
        test_support::handle::<D>(
            &name,
            crate::encoding::keys::scope::DataScope::LegacyUnscoped,
            DIMENSION,
        ),
        &config,
    ));
    let txn = db.begin(IsolationLevel::Snapshot).unwrap();
    index
        .stage_create(&MeasuredVectorTransaction::new(&txn), config)
        .await
        .unwrap();
    for node in 1..=NODES {
        let layer = match node {
            1 => 2,
            node if node % 16 == 0 => 1,
            _ => 0,
        };
        test_support::upsert(
            &index,
            &MeasuredVectorTransaction::new(&txn),
            node,
            &point(node),
            Some(layer),
        )
        .await
        .unwrap();
    }
    txn.commit().await.unwrap();

    let dials = [
        ("default", SearchParams::new(10).unwrap()),
        (
            "unsampled",
            SearchParams::new(10)
                .unwrap()
                .with_pre_simhash_sampling_ratio(1.0)
                .unwrap(),
        ),
        ("narrow", SearchParams::new(3).unwrap().with_ef(40).unwrap()),
        ("single", SearchParams::new(1).unwrap().with_ef(1).unwrap()),
        (
            "always",
            SearchParams::new(10)
                .unwrap()
                .with_simhash_mode(SimHashMode::Always),
        ),
        (
            "exact",
            SearchParams::new(10)
                .unwrap()
                .with_simhash_mode(SimHashMode::Off)
                .with_pre_simhash_sampling_ratio(1.0)
                .unwrap(),
        ),
    ];
    let txn = db.begin(IsolationLevel::Snapshot).unwrap();
    let mut lines = Vec::new();
    for query in [10_001, 10_002] {
        for (dial, params) in &dials {
            let (results, stats) = index
                .search_with_stats(&txn, &point(query), params)
                .await
                .unwrap();
            let ids = results
                .iter()
                .map(|result| result.entity_id())
                .collect::<Vec<_>>();
            lines.push(format!(
                "{query} {dial} {ids:?} steps={} examined={} hashes={}/{}/{}/{}/{} \
                 loaded={} distances={} reads={}/{}/{}/{}/{}/{} multi={}/{}/{}/{}/{} \
                 bypass={}/{} pre={}/{} triggers={}/{} averages={:?}/{:?}/{:?}",
                stats.expansion_steps,
                stats.neighbors_examined,
                stats.simhash_examined,
                stats.simhash_filtered,
                stats.simhash_missing_hash,
                stats.simhash_passed_before_sampling,
                stats.simhash_passed_after_sampling,
                stats.vectors_loaded,
                stats.distance_computations,
                stats.txn_get_total,
                stats.txn_get_neighbors,
                stats.txn_get_simhash,
                stats.txn_get_simhash_filter,
                stats.txn_get_simhash_key_derivation,
                stats.txn_get_vectors,
                stats.txn_multi_get_calls_total,
                stats.txn_multi_get_calls_simhash,
                stats.txn_multi_get_calls_simhash_filter,
                stats.txn_multi_get_calls_simhash_key_derivation,
                stats.txn_multi_get_calls_vectors,
                stats.simhash_bypass_expansions,
                stats.simhash_skipped_candidates,
                stats.pre_simhash_sample_kept,
                stats.pre_simhash_sample_dropped,
                stats.simhash_bypass_trigger_budget,
                stats.simhash_bypass_trigger_low_yield,
                stats.avg_active_simhash_threshold,
                stats.avg_active_sampling_ratio,
                stats.avg_effective_beam_len,
            ));
        }
    }
    txn.rollback();
    println!("{}", lines.join("\n"));
    assert_eq!(lines, expected, "{graph}");
}

/// Stored vectors in the layer-zero policy fixture graphs.
const POLICY_FIXTURE_NODES: u64 = 300;
/// Component count of every policy fixture vector.
const POLICY_FIXTURE_DIMENSION: usize = 16;

/// Deterministic xorshift states, one per fixture vector component.
fn policy_fixture_states(seed: u64) -> impl Iterator<Item = u64> {
    let mut state = seed.wrapping_mul(0x9e37_79b9_7f4a_7c15) | 1;
    (0..POLICY_FIXTURE_DIMENSION).map(move |_| {
        state ^= state << 13;
        state ^= state >> 7;
        state ^= state << 17;
        state
    })
}

/// Deterministic xorshift vector whose components are multiples of `2^-7` in
/// `[-1, 1)`: the top 8 bits of each state.
///
/// The coarse grid keeps every kernel's arithmetic exact, so pinned scores do
/// not depend on which distance kernel the CPU selects: a component product,
/// squared difference or absolute difference is a multiple of `2^-14` below 4,
/// so every partial sum of 16 of them is a multiple of `2^-14` below `2^6` and
/// fits the 24-bit f32 significand. Scalar, SSE, AVX, NEON and FMA kernels then
/// all return the exact dot product, squared Euclidean or Manhattan distance,
/// in any summation order. Cosine norms are bit-identical on every kernel by
/// contract (see `Cosine::norm_no_header`), and the remaining cosine steps are
/// single correctly rounded operations.
fn policy_fixture_vector(seed: u64) -> Vec<f32> {
    let vector = policy_fixture_states(seed)
        .map(|state| (state >> 56) as f32 / 128.0 - 1.0)
        .collect::<Vec<_>>();
    assert!(
        vector.iter().any(|component| *component != 0.0),
        "fixture vectors must have a cosine norm"
    );
    vector
}

/// Builds one dense graph whose topology depends only on `D` and the seeds.
///
/// Layers come from the vector seed rather than the random layer selector,
/// so the graph, and therefore every search over it, is reproducible.
async fn policy_fixture_index<D: Distance + 'static>(
    db: &Db,
    name: &str,
) -> test_support::TestVectorIndex<D> {
    let config = VectorIndexConfig::new(name, "embedding", POLICY_FIXTURE_DIMENSION)
        .with_ef_construction(48);
    let index = test_support::TestVectorIndex::<D>::new(test_support::configured_like::<D>(
        test_support::handle::<D>(
            name,
            crate::encoding::keys::scope::DataScope::LegacyUnscoped,
            POLICY_FIXTURE_DIMENSION,
        ),
        &config,
    ));
    let txn = db.begin(IsolationLevel::Snapshot).unwrap();
    index
        .stage_create(&MeasuredVectorTransaction::new(&txn), config)
        .await
        .unwrap();
    txn.commit().await.unwrap();
    let ml = crate::vector_model::parameters::default_ml_for_m(
        crate::search::vector::configuration::DEFAULT_HNSW_M,
    );
    let node_ids = (1..=POLICY_FIXTURE_NODES).collect::<Vec<_>>();
    for chunk in node_ids.chunks(50) {
        let txn = db.begin(IsolationLevel::Snapshot).unwrap();
        let measured = MeasuredVectorTransaction::new(&txn);
        for &node_id in chunk {
            // A 24-bit draw: on the coarse component grid a zero draw, and so a
            // clamped, very tall layer, would be likely across 300 nodes.
            let uniform = policy_fixture_states(node_id + 1_000_000)
                .next()
                .map(|state| (state >> 40) as f32 / (1_u64 << 24) as f32)
                .unwrap();
            test_support::upsert(
                &index,
                &measured,
                node_id,
                &policy_fixture_vector(node_id),
                Some(
                    crate::search::vector::hnsw::randomness::select_layer_from_uniform(ml, uniform),
                ),
            )
            .await
            .unwrap();
        }
        txn.commit().await.unwrap();
    }
    index
}

/// Held-out queries followed by stored vectors that must find themselves.
fn policy_fixture_queries() -> Vec<Vec<f32>> {
    (0..16)
        .map(|query| policy_fixture_vector(10_000 + query))
        .chain([1, 97, 211, 300].map(policy_fixture_vector))
        .collect()
}

/// Exact results and the traversal counters policy changes would move.
#[derive(Debug, PartialEq, Eq)]
struct PolicyFixtureOutcome {
    results: Vec<Vec<(u64, u32)>>,
    distance_computations: usize,
    simhash_filtered: usize,
    pre_simhash_sample_dropped: usize,
    simhash_passed_after_sampling: usize,
    simhash_bypass_expansions: usize,
    /// FNV-1a over every non-timing [`SearchStats`] field of every query.
    counter_digest: u64,
}

/// FNV-1a over every non-timing counter, in declaration order.
///
/// The exhaustive destructuring makes a new counter a compile error here, so
/// the fixture pins cannot silently stop covering it.
fn policy_fixture_counter_digest(hash: u64, stats: &SearchStats) -> u64 {
    let SearchStats {
        expansion_steps,
        neighbors_examined,
        simhash_filtered,
        simhash_examined,
        simhash_missing_hash,
        simhash_passed_before_sampling,
        simhash_passed_after_sampling,
        vectors_loaded,
        txn_get_total,
        txn_get_neighbors,
        txn_get_simhash,
        txn_get_simhash_filter,
        txn_get_simhash_key_derivation,
        txn_get_vectors,
        txn_multi_get_calls_total,
        txn_multi_get_calls_simhash,
        txn_multi_get_calls_simhash_filter,
        txn_multi_get_calls_simhash_key_derivation,
        txn_multi_get_calls_vectors,
        neighbors_fetch_ns: _,
        simhash_fetch_ns: _,
        simhash_fetch_ns_filter: _,
        simhash_fetch_ns_key_derivation: _,
        vector_fetch_ns: _,
        distance_compute_ns: _,
        distance_computations,
        simhash_bypass_expansions,
        simhash_skipped_candidates,
        pre_simhash_sample_kept,
        pre_simhash_sample_dropped,
        simhash_bypass_trigger_budget,
        simhash_bypass_trigger_low_yield,
        avg_active_simhash_threshold,
        avg_active_sampling_ratio,
        avg_effective_beam_len,
    } = stats;
    [
        *expansion_steps,
        *neighbors_examined,
        *simhash_filtered,
        *simhash_examined,
        *simhash_missing_hash,
        *simhash_passed_before_sampling,
        *simhash_passed_after_sampling,
        *vectors_loaded,
        *txn_get_total,
        *txn_get_neighbors,
        *txn_get_simhash,
        *txn_get_simhash_filter,
        *txn_get_simhash_key_derivation,
        *txn_get_vectors,
        *txn_multi_get_calls_total,
        *txn_multi_get_calls_simhash,
        *txn_multi_get_calls_simhash_filter,
        *txn_multi_get_calls_simhash_key_derivation,
        *txn_multi_get_calls_vectors,
        *distance_computations,
        *simhash_bypass_expansions,
        *simhash_skipped_candidates,
        *pre_simhash_sample_kept,
        *pre_simhash_sample_dropped,
        *simhash_bypass_trigger_budget,
        *simhash_bypass_trigger_low_yield,
    ]
    .into_iter()
    .map(|counter| counter as u64)
    .chain(
        [
            avg_active_simhash_threshold,
            avg_active_sampling_ratio,
            avg_effective_beam_len,
        ]
        .map(|average| u64::from(average.to_bits())),
    )
    .flat_map(u64::to_be_bytes)
    .fold(hash, |hash, byte| {
        (hash ^ u64::from(byte)).wrapping_mul(0x0100_0000_01b3)
    })
}

/// Runs every fixture query under `params`, folding results and counters.
async fn policy_fixture_outcome<D: Distance>(
    db: &Db,
    index: &test_support::TestVectorIndex<D>,
    params: &SearchParams,
) -> PolicyFixtureOutcome {
    let txn = db.begin(IsolationLevel::Snapshot).unwrap();
    let mut outcome = PolicyFixtureOutcome {
        results: Vec::new(),
        distance_computations: 0,
        simhash_filtered: 0,
        pre_simhash_sample_dropped: 0,
        simhash_passed_after_sampling: 0,
        simhash_bypass_expansions: 0,
        counter_digest: 0xcbf2_9ce4_8422_2325,
    };
    for query in policy_fixture_queries() {
        let (results, stats) = index.search_with_stats(&txn, &query, params).await.unwrap();
        outcome.results.push(
            results
                .iter()
                .map(|result| (result.entity_id(), result.score().get().to_bits()))
                .collect(),
        );
        outcome.distance_computations += stats.distance_computations;
        outcome.simhash_filtered += stats.simhash_filtered;
        outcome.pre_simhash_sample_dropped += stats.pre_simhash_sample_dropped;
        outcome.simhash_passed_after_sampling += stats.simhash_passed_after_sampling;
        outcome.counter_digest = policy_fixture_counter_digest(outcome.counter_digest, &stats);
        outcome.simhash_bypass_expansions += stats.simhash_bypass_expansions;
    }
    txn.rollback();
    outcome
}

/// FNV-1a over every result identity and exact score bit pattern.
fn policy_fixture_digest(outcome: &PolicyFixtureOutcome) -> u64 {
    outcome
        .results
        .iter()
        .flatten()
        .flat_map(|(entity_id, score)| {
            entity_id
                .to_be_bytes()
                .into_iter()
                .chain(score.to_be_bytes())
        })
        .fold(0xcbf2_9ce4_8422_2325, |hash, byte| {
            (hash ^ u64::from(byte)).wrapping_mul(0x0100_0000_01b3)
        })
}

/// Default-shaped parameters on the fixture's beam.
fn policy_fixture_params() -> SearchParams {
    SearchParams::new(10).unwrap().with_ef(40).unwrap()
}

/// Pins cosine results, order and traversal counters in every SimHash mode.
#[tokio::test]
async fn cosine_layer0_search_is_pinned_in_every_mode() {
    let db = Db::open("policy-fixture-cosine", Arc::new(InMemory::new()))
        .await
        .unwrap();
    let index = policy_fixture_index::<Cosine>(&db, "policy-fixture-cosine-index").await;
    let mut observed = Vec::new();
    for mode in [SimHashMode::Off, SimHashMode::Always, SimHashMode::Adaptive] {
        let outcome = policy_fixture_outcome(
            &db,
            &index,
            &policy_fixture_params().with_simhash_mode(mode),
        )
        .await;
        observed.push((
            mode,
            policy_fixture_digest(&outcome),
            outcome.distance_computations,
            outcome.simhash_filtered,
            outcome.pre_simhash_sample_dropped,
            outcome.simhash_passed_after_sampling,
        ));
    }
    assert_eq!(
        observed,
        [
            (
                SimHashMode::Off,
                5_869_749_692_236_373_293,
                5_282,
                0,
                0,
                5_262
            ),
            (
                SimHashMode::Always,
                24_579_540_848_743_201,
                229,
                1_777,
                1_753,
                209
            ),
            (
                SimHashMode::Adaptive,
                5_869_749_692_236_373_293,
                3_224,
                1_953,
                1_960,
                3_204
            ),
        ]
    );
}

/// Verifies a default-mode search without a SimHash contract is the exhaustive
/// search: same results, order, scores and distance evaluations, nothing sampled.
async fn assert_default_search_is_exhaustive<D: Distance + 'static>(name: &str) {
    let db = Db::open(name, Arc::new(InMemory::new())).await.unwrap();
    let index = policy_fixture_index::<D>(&db, &format!("{name}-index")).await;
    let exhaustive = policy_fixture_outcome(
        &db,
        &index,
        &policy_fixture_params()
            .with_simhash_mode(SimHashMode::Off)
            .with_pre_simhash_sampling_ratio(1.0)
            .unwrap(),
    )
    .await;
    assert_eq!(exhaustive.pre_simhash_sample_dropped, 0, "{name}");
    assert_eq!(exhaustive.simhash_filtered, 0, "{name}");
    for mode in [SimHashMode::Adaptive, SimHashMode::Always] {
        let observed = policy_fixture_outcome(
            &db,
            &index,
            &policy_fixture_params().with_simhash_mode(mode),
        )
        .await;
        assert_eq!(observed, exhaustive, "{name} {mode:?}");
        let dialed_one = policy_fixture_outcome(
            &db,
            &index,
            &policy_fixture_params()
                .with_simhash_mode(mode)
                .with_pre_simhash_sampling_ratio(1.0)
                .unwrap(),
        )
        .await;
        assert_eq!(dialed_one, exhaustive, "{name} {mode:?} dial=1.0");
    }

    let dialed = policy_fixture_outcome(
        &db,
        &index,
        &policy_fixture_params()
            .with_pre_simhash_sampling_ratio(0.5)
            .unwrap(),
    )
    .await;
    assert!(
        dialed.pre_simhash_sample_dropped > 0,
        "{name}: the explicit pre-sampling dial still samples"
    );
}

#[tokio::test]
async fn euclidean_default_search_is_exhaustive() {
    assert_default_search_is_exhaustive::<crate::search::vector::distance::Euclidean>(
        "policy-fixture-euclidean",
    )
    .await;
}

#[tokio::test]
async fn manhattan_default_search_is_exhaustive() {
    assert_default_search_is_exhaustive::<crate::search::vector::distance::Manhattan>(
        "policy-fixture-manhattan",
    )
    .await;
}

/// Fixture parameter sets: every SimHash mode, with and without the explicit
/// pre-sampling dial.
fn policy_fixture_param_table() -> [(&'static str, SearchParams); 6] {
    let dialed = |mode| {
        policy_fixture_params()
            .with_simhash_mode(mode)
            .with_pre_simhash_sampling_ratio(0.5)
            .unwrap()
    };
    [
        (
            "off",
            policy_fixture_params().with_simhash_mode(SimHashMode::Off),
        ),
        (
            "always",
            policy_fixture_params().with_simhash_mode(SimHashMode::Always),
        ),
        ("default", policy_fixture_params()),
        ("off-dial", dialed(SimHashMode::Off)),
        ("always-dial", dialed(SimHashMode::Always)),
        ("default-dial", dialed(SimHashMode::Adaptive)),
    ]
}

/// Results digest, every-counter digest, distance evaluations, pre-sampling
/// drops and adaptive-bypass expansions for each fixture parameter set over one
/// metric's graph.
async fn policy_fixture_pins<D: Distance + 'static>(
    name: &str,
) -> Vec<(&'static str, u64, u64, usize, usize, usize)> {
    let db = Db::open(name, Arc::new(InMemory::new())).await.unwrap();
    let index = policy_fixture_index::<D>(&db, &format!("{name}-index")).await;
    let mut pins = Vec::new();
    for (label, params) in policy_fixture_param_table() {
        let outcome = policy_fixture_outcome(&db, &index, &params).await;
        pins.push((
            label,
            policy_fixture_digest(&outcome),
            outcome.counter_digest,
            outcome.distance_computations,
            outcome.pre_simhash_sample_dropped,
            outcome.simhash_bypass_expansions,
        ));
    }
    pins
}

/// Pins Euclidean results, order, scores and every non-timing counter in every
/// mode, with and without the pre-sampling dial.
#[tokio::test]
async fn euclidean_layer0_search_is_pinned_in_every_mode_and_dial() {
    assert_eq!(
        policy_fixture_pins::<crate::search::vector::distance::Euclidean>("pins-euclidean").await,
        EUCLIDEAN_PINS
    );
}

/// Pins Manhattan results, order, scores and every non-timing counter in every
/// mode, with and without the pre-sampling dial.
#[tokio::test]
async fn manhattan_layer0_search_is_pinned_in_every_mode_and_dial() {
    assert_eq!(
        policy_fixture_pins::<crate::search::vector::distance::Manhattan>("pins-manhattan").await,
        MANHATTAN_PINS
    );
}

/// Pins cosine results, order, scores and every non-timing counter in every
/// mode, with and without the pre-sampling dial.
#[tokio::test]
async fn cosine_layer0_search_is_pinned_in_every_mode_and_dial() {
    assert_eq!(
        policy_fixture_pins::<Cosine>("pins-cosine").await,
        COSINE_PINS
    );
}

/// Euclidean pins: exhaustive layer zero, sampled only by the explicit dial.
const EUCLIDEAN_PINS: [(&str, u64, u64, usize, usize, usize); 6] = [
    (
        "off",
        3_174_486_334_564_820_607,
        9_416_647_019_151_772_293,
        5_266,
        0,
        0,
    ),
    (
        "always",
        3_174_486_334_564_820_607,
        9_416_647_019_151_772_293,
        5_266,
        0,
        0,
    ),
    (
        "default",
        3_174_486_334_564_820_607,
        9_416_647_019_151_772_293,
        5_266,
        0,
        0,
    ),
    (
        "off-dial",
        3_174_486_334_564_820_607,
        3_163_556_754_385_402_486,
        4_746,
        6_006,
        0,
    ),
    (
        "always-dial",
        3_174_486_334_564_820_607,
        3_163_556_754_385_402_486,
        4_746,
        6_006,
        0,
    ),
    (
        "default-dial",
        3_174_486_334_564_820_607,
        3_163_556_754_385_402_486,
        4_746,
        6_006,
        0,
    ),
];

/// Manhattan pins: exhaustive layer zero, sampled only by the explicit dial.
const MANHATTAN_PINS: [(&str, u64, u64, usize, usize, usize); 6] = [
    (
        "off",
        17_297_090_838_744_619_760,
        6_559_334_465_792_163_031,
        5_356,
        0,
        0,
    ),
    (
        "always",
        17_297_090_838_744_619_760,
        6_559_334_465_792_163_031,
        5_356,
        0,
        0,
    ),
    (
        "default",
        17_297_090_838_744_619_760,
        6_559_334_465_792_163_031,
        5_356,
        0,
        0,
    ),
    (
        "off-dial",
        6_170_440_264_143_580_292,
        16_723_626_722_957_227_142,
        4_890,
        5_988,
        0,
    ),
    (
        "always-dial",
        6_170_440_264_143_580_292,
        16_723_626_722_957_227_142,
        4_890,
        5_988,
        0,
    ),
    (
        "default-dial",
        6_170_440_264_143_580_292,
        16_723_626_722_957_227_142,
        4_890,
        5_988,
        0,
    ),
];

/// Cosine pins: filtering, sampling, pre-sampling and adaptive bypass, unchanged
/// by the commit that made Euclidean/Manhattan layer zero exhaustive.
const COSINE_PINS: [(&str, u64, u64, usize, usize, usize); 6] = [
    (
        "off",
        5_869_749_692_236_373_293,
        11_642_411_915_487_379_414,
        5_282,
        0,
        0,
    ),
    (
        "always",
        24_579_540_848_743_201,
        14_796_898_677_081_069_916,
        229,
        1_753,
        0,
    ),
    (
        "default",
        5_869_749_692_236_373_293,
        14_784_895_287_178_163_399,
        3_224,
        1_960,
        0,
    ),
    (
        "off-dial",
        5_869_749_692_236_373_293,
        9_690_833_078_599_215_322,
        4_860,
        6_151,
        0,
    ),
    (
        "always-dial",
        6_087_855_683_718_727_986,
        17_521_742_134_651_651_186,
        151,
        2_038,
        0,
    ),
    (
        "default-dial",
        2_620_889_950_058_353_434,
        12_315_069_497_045_937_349,
        3_208,
        6_161,
        48,
    ),
];

/// Counts query fingerprint computations of one production layer-zero search
/// per fixture parameter set, through the traversal's fingerprint seam.
async fn policy_fixture_fingerprint_calls<D: Distance + 'static>(
    name: &str,
) -> Vec<(&'static str, usize)> {
    let db = Db::open(name, Arc::new(InMemory::new())).await.unwrap();
    let index = policy_fixture_index::<D>(&db, &format!("{name}-index")).await;
    let txn = db.begin(IsolationLevel::Snapshot).unwrap();
    let metadata = index.get_metadata(&txn).await.unwrap().unwrap();
    let query = policy_fixture_vector(10_000);
    let item = Item::<D>::new(query.clone());
    let hasher = index
        .simhash_cache(POLICY_FIXTURE_DIMENSION)
        .unwrap()
        .simhasher();
    let mut observed = Vec::new();
    for (label, params) in policy_fixture_param_table() {
        let calls = std::cell::Cell::new(0usize);
        let (results, _) = index
            .search_layer0_with_simhash::<false>(
                &txn,
                &item,
                || {
                    calls.set(calls.get() + 1);
                    hasher
                        .hash_from_slice(&query)
                        .map_err(|error| HelixDbError::InvariantViolation(error.to_string()))
                },
                VectorDimension::try_new(POLICY_FIXTURE_DIMENSION).unwrap(),
                metadata.entry_point.unwrap(),
                &params,
                metadata.config.simhash_threshold,
                metadata.config.sampling_ratio,
                metadata.config.adaptive_enabled,
                metadata.config.adaptive_failure_prob,
            )
            .await
            .unwrap();
        assert!(!results.is_empty(), "{name} {label}");
        observed.push((label, calls.get()));
    }
    txn.rollback();
    observed
}

/// Verifies Euclidean and Manhattan search never hashes the query unless the
/// explicit pre-sampling dial needs it to seed sampling draws.
#[tokio::test]
async fn euclidean_and_manhattan_search_hash_the_query_only_for_the_dial() {
    let expected = [
        ("off", 0),
        ("always", 0),
        ("default", 0),
        ("off-dial", 1),
        ("always-dial", 1),
        ("default-dial", 1),
    ];
    assert_eq!(
        policy_fixture_fingerprint_calls::<crate::search::vector::distance::Euclidean>(
            "fingerprint-euclidean"
        )
        .await,
        expected
    );
    assert_eq!(
        policy_fixture_fingerprint_calls::<crate::search::vector::distance::Manhattan>(
            "fingerprint-manhattan"
        )
        .await,
        expected
    );
}

/// Verifies cosine search hashes the query exactly once whenever it filters or
/// samples, and never in the exhaustive `Off` mode.
#[tokio::test]
async fn cosine_search_hashes_the_query_whenever_it_filters_or_samples() {
    assert_eq!(
        policy_fixture_fingerprint_calls::<Cosine>("fingerprint-cosine").await,
        [
            ("off", 0),
            ("always", 1),
            ("default", 1),
            ("off-dial", 1),
            ("always-dial", 1),
            ("default-dial", 1),
        ]
    );
}
