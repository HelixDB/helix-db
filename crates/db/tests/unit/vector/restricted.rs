use std::collections::HashSet;
use std::sync::Arc;

use slatedb::object_store::memory::InMemory;
use slatedb::IsolationLevel;

use super::*;
use crate::encoding::v2::keys::indexes::vector::{
    VectorIndexMetadataKey, VectorItemKey, VectorKey, VectorLayer0NeighborsKey,
    VectorSimHashDirectoryKey, VectorSimHashKey,
};
use crate::encoding::v2::values::indexes::vector::encode_layer0_neighbors;
use crate::encoding::v2::values::indexes::vector::markers::encode_simhash_directory_marker_v1;
use crate::encoding::v2::values::indexes::vector::simhash::encode_simhash;
use crate::search::vector::distance::{Cosine, Euclidean, Manhattan};
use crate::search::vector::simhash::{order_code_from_simhash_bits, SimHashCache};
use crate::search::vector::unbound_distance::UnboundDistance;
use crate::search::vector::{encode_item, encode_metadata, VectorIndexConfig, VectorIndexMetadata};

fn vector_for(entity_id: u64, entity_count: u64, dimension: usize) -> Vec<f32> {
    let angle = std::f64::consts::TAU * entity_id as f64 / entity_count as f64;
    let mut vector = vec![0.0; dimension];
    vector[0] = angle.cos() as f32;
    vector[1] = angle.sin() as f32;
    vector
}

fn skip_neighbors(entity_id: u64, entity_count: u64) -> Vec<u64> {
    let mut neighbors = Vec::new();
    let mut offset = 1_u64;
    while offset < entity_count {
        neighbors.push((entity_id - 1 + offset) % entity_count + 1);
        neighbors.push((entity_id - 1 + entity_count - offset % entity_count) % entity_count + 1);
        let Some(next) = offset.checked_mul(2) else {
            break;
        };
        offset = next;
    }
    neighbors.retain(|neighbor| *neighbor != entity_id);
    neighbors.sort_unstable();
    neighbors.dedup();
    neighbors
}

async fn seed_index(
    name: &str,
    entity_count: u64,
    dimension: usize,
) -> (Arc<slatedb::Db>, VectorIndex<Cosine>) {
    let db = Arc::new(
        slatedb::Db::open(name, Arc::new(InMemory::new()))
            .await
            .unwrap(),
    );
    let index = VectorIndex::<Cosine>::new(name).with_simhash_directory();
    let simhash = SimHashCache::new(index.id(), dimension);
    const WRITE_BATCH: u64 = 5_000;
    let mut first = 1_u64;
    while first <= entity_count {
        let last = entity_count.min(first + WRITE_BATCH - 1);
        let txn = db.begin(IsolationLevel::Snapshot).unwrap();
        for entity_id in first..=last {
            let vector = vector_for(entity_id, entity_count, dimension);
            let hash = simhash.compute_and_cache(&txn, entity_id, &vector).unwrap();
            let order_code = order_code_from_simhash_bits(hash.bits());
            txn.put(
                index
                    .row_keyspace()
                    .key(VectorKey::Vector(VectorItemKey::new(
                        index.id(),
                        order_code,
                        entity_id,
                    ))),
                encode_item(&Item::<Cosine>::new(vector)),
            )
            .unwrap();
            txn.put(
                index.row_keyspace().key(VectorKey::SimHashDirectory(
                    VectorSimHashDirectoryKey::new(index.id(), order_code, entity_id),
                )),
                encode_simhash_directory_marker_v1(),
            )
            .unwrap();
            txn.put(
                index.row_keyspace().key(VectorKey::Layer0Neighbors(
                    VectorLayer0NeighborsKey::new(index.id(), entity_id),
                )),
                encode_layer0_neighbors(&skip_neighbors(entity_id, entity_count)),
            )
            .unwrap();
        }
        txn.commit().await.unwrap();
        first = last + 1;
    }

    let txn = db.begin(IsolationLevel::Snapshot).unwrap();
    let mut metadata =
        VectorIndexMetadata::new(VectorIndexConfig::new(name, "embedding", dimension));
    metadata.entry_point = Some(1);
    metadata.count = entity_count;
    txn.put(
        index
            .row_keyspace()
            .key(VectorKey::IndexMetadata(VectorIndexMetadataKey::new(
                index.id(),
            ))),
        encode_metadata(&metadata),
    )
    .unwrap();
    txn.commit().await.unwrap();
    (db, index)
}

async fn seed_empty_graph_directory(
    name: &str,
    entity_count: u64,
    dimension: usize,
) -> (Arc<slatedb::Db>, VectorIndex<Cosine>) {
    let db = Arc::new(
        slatedb::Db::open(name, Arc::new(InMemory::new()))
            .await
            .unwrap(),
    );
    let index = VectorIndex::<Cosine>::new(name).with_simhash_directory();
    let simhash = SimHashCache::new(index.id(), dimension);
    let txn = db.begin(IsolationLevel::Snapshot).unwrap();
    for entity_id in 1..=entity_count {
        let mut vector = vec![0.0; dimension];
        vector[0] = 1.0;
        let hash = simhash.compute_and_cache(&txn, entity_id, &vector).unwrap();
        let order_code = order_code_from_simhash_bits(hash.bits());
        txn.put(
            index
                .row_keyspace()
                .key(VectorKey::Vector(VectorItemKey::new(
                    index.id(),
                    order_code,
                    entity_id,
                ))),
            encode_item(&Item::<Cosine>::new(vector)),
        )
        .unwrap();
        txn.put(
            index
                .row_keyspace()
                .key(VectorKey::SimHashDirectory(VectorSimHashDirectoryKey::new(
                    index.id(),
                    order_code,
                    entity_id,
                ))),
            encode_simhash_directory_marker_v1(),
        )
        .unwrap();
        txn.put(
            index
                .row_keyspace()
                .key(VectorKey::Layer0Neighbors(VectorLayer0NeighborsKey::new(
                    index.id(),
                    entity_id,
                ))),
            encode_layer0_neighbors(&[]),
        )
        .unwrap();
    }
    let mut metadata =
        VectorIndexMetadata::new(VectorIndexConfig::new(name, "embedding", dimension));
    metadata.entry_point = Some(1);
    metadata.count = entity_count;
    txn.put(
        index
            .row_keyspace()
            .key(VectorKey::IndexMetadata(VectorIndexMetadataKey::new(
                index.id(),
            ))),
        encode_metadata(&metadata),
    )
    .unwrap();
    txn.commit().await.unwrap();
    (db, index)
}

/// Seeds an explicit directoryless layer-zero graph of `(id, vector, neighbors)` rows.
async fn seed_filtered_graph<D: Distance>(
    name: &str,
    entry_point: NodeId,
    rows: &[(NodeId, Vec<f32>, Vec<NodeId>)],
) -> (Arc<slatedb::Db>, VectorIndex<D>) {
    let db = Arc::new(
        slatedb::Db::open(name, Arc::new(InMemory::new()))
            .await
            .unwrap(),
    );
    let index = VectorIndex::<D>::new(name);
    let simhash = SimHashCache::new(index.id(), 2);
    let txn = db.begin(IsolationLevel::Snapshot).unwrap();
    for (entity_id, vector, neighbors) in rows {
        let hash = simhash.compute_and_cache(&txn, *entity_id, vector).unwrap();
        txn.put(
            index
                .row_keyspace()
                .key(VectorKey::Vector(VectorItemKey::new(
                    index.id(),
                    order_code_from_simhash_bits(hash.bits()),
                    *entity_id,
                ))),
            encode_item(&Item::<D>::new(vector.clone())),
        )
        .unwrap();
        txn.put(
            index
                .row_keyspace()
                .key(VectorKey::Layer0Neighbors(VectorLayer0NeighborsKey::new(
                    index.id(),
                    *entity_id,
                ))),
            encode_layer0_neighbors(neighbors),
        )
        .unwrap();
    }
    let mut metadata = VectorIndexMetadata::new(VectorIndexConfig::new(name, "embedding", 2));
    metadata.entry_point = Some(entry_point);
    metadata.count = rows.len() as u64;
    txn.put(
        index
            .row_keyspace()
            .key(VectorKey::IndexMetadata(VectorIndexMetadataKey::new(
                index.id(),
            ))),
        encode_metadata(&metadata),
    )
    .unwrap();
    txn.commit().await.unwrap();
    (db, index)
}

async fn seed_three_edge_filtered_gulf<D: Distance>(
    name: &str,
) -> (Arc<slatedb::Db>, VectorIndex<D>) {
    seed_filtered_graph::<D>(
        name,
        1,
        &[
            (1, vec![0.0, 1.0], vec![2]),
            (2, vec![0.0, 1.0], vec![3]),
            (3, vec![0.0, 1.0], vec![1_001]),
            (1_001, vec![1.0, 0.0], Vec::new()),
        ],
    )
    .await
}

/// Runs the production filtered walk over `allowed`, bypassing exact admission.
async fn filtered_search<D: Distance>(
    index: &VectorIndex<D>,
    read: &(impl DbReadOps + Send + Sync),
    query: &[f32],
    params: &SearchParams,
    allowed: &RestrictedVectorCandidates,
) -> Result<(Vec<SearchResult>, RestrictedSearchStats), HelixDbError> {
    let RestrictedVectorCandidates::NonEmpty(allowed) = allowed else {
        panic!("filtered walks run over non-empty candidates");
    };
    let metadata = index
        .get_metadata(read)
        .await?
        .expect("seeded index has metadata");
    let k = RestrictedResultCount::try_new(params.k(), allowed.len()).unwrap();
    let budgets =
        FilteredGraphBudgets::with_beam_percent(params, k, allowed.len(), FILTERED_BEAM_PERCENT);
    let vector = UnalignedVector::<D::VectorCodec>::from_slice(query);
    let item = Item::<D> {
        header: D::new_header(&vector),
        vector,
    };
    let mut stats = RestrictedSearchStats {
        strategy: Some(RestrictedSearchStrategy::FilteredGraph),
        ef_filtered: budgets.ef_filtered,
        ..RestrictedSearchStats::default()
    };
    let results = index
        .restricted_filter_aware_search(
            read,
            RestrictedQuery {
                vector: query,
                item: &item,
                dimension: VectorDimension::try_new(metadata.config.dimension).unwrap(),
            },
            FilteredGraphPlan {
                state: metadata.validated_state()?,
                k,
                budgets,
                allowed,
            },
            &mut stats,
        )
        .await?;
    Ok((results, stats))
}

fn exact_ids(
    query: &[f32],
    entity_count: u64,
    dimension: usize,
    allowed: &RestrictedVectorCandidates,
    k: usize,
) -> Vec<u64> {
    let query_vector = UnalignedVector::from_slice(query);
    let query_item = Item::<Cosine> {
        header: Cosine::new_header(&query_vector),
        vector: query_vector,
    };
    let mut distances = allowed
        .iter()
        .filter(|entity_id| *entity_id <= entity_count)
        .map(|entity_id| {
            let vector = vector_for(entity_id, entity_count, dimension);
            let item = Item::<Cosine>::new(vector);
            (entity_id, Cosine::distance(&query_item, &item))
        })
        .collect::<Vec<_>>();
    distances.sort_unstable_by(|left, right| {
        left.1
            .partial_cmp(&right.1)
            .unwrap()
            .then_with(|| left.0.cmp(&right.0))
    });
    distances
        .into_iter()
        .take(k)
        .map(|(entity_id, _)| entity_id)
        .collect()
}

#[test]
fn admission_scans_exactly_by_candidate_cardinality_and_bytes() {
    let params = SearchParams::new(10).unwrap();
    let candidates = |count: u64| {
        let RestrictedVectorCandidates::NonEmpty(candidates) =
            RestrictedVectorCandidates::from_ids(1..=count).unwrap()
        else {
            panic!("non-empty input must produce a non-empty candidate set");
        };
        candidates
    };
    let is_exact = |count: u64, dimension: usize| {
        matches!(
            restricted_execution_plan(&candidates(count), dimension, &params),
            RestrictedExecutionPlan::Exact { .. }
        )
    };
    // Sets the walk could read entirely are exact at any dimension.
    let payload_sized = FILTERED_VECTOR_PAYLOAD_LIMIT as u64;
    assert!(is_exact(payload_sized, 16_384));
    assert!(!is_exact(payload_sized + 1, 16_384));
    // At 768-d the byte budget and the cardinality cap coincide: 8,192
    // vectors fill 24 MiB exactly.
    let vector_bytes = 768 * core::mem::size_of::<f32>() as u64;
    assert_eq!(EXACT_VECTOR_BYTES_THRESHOLD / vector_bytes, 8_192);
    assert!(is_exact(8_192, 768));
    assert!(!is_exact(8_193, 768));
    // Higher dimensions reach the byte budget sooner.
    assert!(is_exact(4_096, 1_536));
    assert!(!is_exact(4_097, 1_536));
    // Below 768-d only the 8,192-candidate cap binds; 8,193 vectors at 128-d
    // are 4 MiB, far under the byte budget.
    assert!(8_193 * 128 * (core::mem::size_of::<f32>() as u64) < EXACT_VECTOR_BYTES_THRESHOLD);
    for dimension in [2, 128] {
        assert!(is_exact(8_192, dimension));
        assert!(!is_exact(8_193, dimension));
    }

    let benchmark = candidates(20_000);
    assert_eq!(params.ef(), 100);
    let RestrictedExecutionPlan::FilteredGraph { budgets, .. } =
        restricted_execution_plan(&benchmark, 1_536, &params)
    else {
        panic!("20,000 DBpedia vectors use the bounded filtered graph");
    };
    assert_eq!(budgets.ef_filtered, 150);
    assert_eq!(budgets.sampled_seeds, FILTERED_SAMPLED_SEEDS);
    assert_eq!(budgets.directory_seeds, FILTERED_DIRECTORY_SEEDS);
    assert_eq!(budgets.vector_payloads, FILTERED_VECTOR_PAYLOAD_LIMIT);

    for (beam_multiplier, expected_ef) in [(2, 200), (4, 400)] {
        let RestrictedExecutionPlan::FilteredGraph { budgets, .. } =
            restricted_execution_plan_with_beam_multiplier(
                &benchmark,
                1_536,
                &params,
                beam_multiplier,
            )
        else {
            panic!("20,000 DBpedia vectors use the bounded filtered graph");
        };
        assert_eq!(budgets.ef_filtered, expected_ef);
        assert_eq!(budgets.sampled_seeds, FILTERED_SAMPLED_SEEDS);
        assert_eq!(budgets.directory_seeds, FILTERED_DIRECTORY_SEEDS);
        assert_eq!(budgets.vector_payloads, FILTERED_VECTOR_PAYLOAD_LIMIT);
    }
    for (beam_percent, expected_ef) in [(100, 100), (150, 150), (200, 200)] {
        let k = RestrictedResultCount::try_new(params.k(), benchmark.len()).unwrap();
        let RestrictedExecutionPlan::FilteredGraph { budgets, .. } =
            restricted_execution_plan_with_beam_percent(
                &benchmark,
                1_536,
                &params,
                k,
                beam_percent,
            )
        else {
            panic!("20,000 DBpedia vectors use the bounded filtered graph");
        };
        assert_eq!(budgets.ef_filtered, expected_ef);
        assert_eq!(budgets.sampled_seeds, FILTERED_SAMPLED_SEEDS);
        assert_eq!(budgets.directory_seeds, FILTERED_DIRECTORY_SEEDS);
        assert_eq!(budgets.vector_payloads, FILTERED_VECTOR_PAYLOAD_LIMIT);
    }

    let candidates = RestrictedVectorCandidates::from_ids(1..=100_000).unwrap();
    let RestrictedVectorCandidates::NonEmpty(candidates) = candidates else {
        panic!("non-empty input must produce a non-empty candidate set");
    };
    let sample = candidates.deterministic_sample_ids(256);
    assert_eq!(sample.len(), 256);
    assert!(sample.windows(2).all(|ids| ids[0] < ids[1]));
    let RestrictedVectorCandidates::NonEmpty(one) =
        RestrictedVectorCandidates::from_ids([7]).unwrap()
    else {
        panic!("one candidate is non-empty");
    };
    assert_eq!(one.deterministic_sample_ids(1), vec![7]);
    let RestrictedVectorCandidates::NonEmpty(two) =
        RestrictedVectorCandidates::from_ids([3, 7]).unwrap()
    else {
        panic!("two candidates are non-empty");
    };
    assert_eq!(two.deterministic_sample_ids(1), vec![3]);
    assert_eq!(two.deterministic_sample_ids(8), vec![3, 7]);
}

#[test]
fn restricted_result_count_clamps_before_enforcing_the_payload_limit() {
    assert_eq!(
        RestrictedResultCount::try_new(MAX_RESTRICTED_RESULT_COUNT, 1_000)
            .unwrap()
            .get(),
        MAX_RESTRICTED_RESULT_COUNT
    );
    assert_eq!(
        RestrictedResultCount::try_new(MAX_RESTRICTED_RESULT_COUNT + 200, 800)
            .unwrap()
            .get(),
        800
    );
    assert_eq!(
        RestrictedResultCount::try_new(MAX_RESTRICTED_RESULT_COUNT + 1, 1_000),
        Err(VectorParameterError::AboveMaximum {
            parameter: "restricted vector search result count",
            maximum: MAX_RESTRICTED_RESULT_COUNT,
            actual: MAX_RESTRICTED_RESULT_COUNT + 1,
        })
    );

    let params = SearchParams::new(MAX_RESTRICTED_RESULT_COUNT).unwrap();
    let candidates = RestrictedVectorCandidates::from_ids(1..=20_000).unwrap();
    let RestrictedVectorCandidates::NonEmpty(candidates) = candidates else {
        panic!("non-empty input must produce a non-empty candidate set");
    };
    let RestrictedExecutionPlan::FilteredGraph { k, budgets, .. } =
        restricted_execution_plan(&candidates, 1_536, &params)
    else {
        panic!("20,000 candidates use the bounded filtered graph");
    };
    assert_eq!(k.get(), MAX_RESTRICTED_RESULT_COUNT);
    assert_eq!(budgets.vector_payloads, MAX_RESTRICTED_RESULT_COUNT);
    assert!(budgets.vector_payloads >= k.get());
}

#[test]
fn candidate_states_deduplicate_reject_overflow_and_keep_empty_explicit() {
    assert!(matches!(
        RestrictedVectorCandidates::from_ids([]).unwrap(),
        RestrictedVectorCandidates::Empty
    ));
    let candidates = RestrictedVectorCandidates::from_ids([7, 7, 3]).unwrap();
    let RestrictedVectorCandidates::NonEmpty(candidates) = candidates else {
        panic!("non-empty input must produce a non-empty candidate set");
    };
    assert_eq!(candidates.len(), 2);
    assert!(candidates.contains(3));
    assert!(candidates.contains(7));

    let error = RestrictedVectorCandidates::from_ids(0..=MAX_RESTRICTED_CANDIDATES)
        .expect_err("one million and one unique candidates must be rejected");
    assert!(error.to_string().contains("at most 1000000"));
}

#[test]
fn empty_candidates_accept_any_result_count_and_absorb_exclusions() {
    let empty = RestrictedVectorCandidates::from_ids([]).unwrap();
    empty.validate_result_count(1).unwrap();
    empty
        .validate_result_count(MAX_RESTRICTED_RESULT_COUNT + 1)
        .expect("an empty set yields no results, so no count exceeds the cap");
    assert!(matches!(
        empty.without(&RoaringTreemap::from_iter([1])),
        RestrictedVectorCandidates::Empty
    ));

    let candidates = RestrictedVectorCandidates::from_ids([2, 4, 9]).unwrap();
    assert!(matches!(
        candidates.without(&RoaringTreemap::from_iter([2, 4, 9, 11])),
        RestrictedVectorCandidates::Empty
    ));
    let remaining = candidates.without(&RoaringTreemap::from_iter([4]));
    assert!(remaining.contains(2));
    assert!(!remaining.contains(4));
    assert!(remaining.contains(9));
    assert!(
        candidates.contains(4),
        "exclusion leaves the original set intact"
    );
}

/// An exact bitmap becomes the same candidate set as its IDs would, and is
/// held to the same unique-candidate limit.
#[test]
fn bitmap_candidates_match_id_candidates_and_their_limit() {
    assert!(matches!(
        RestrictedVectorCandidates::from_bitmap(RoaringTreemap::new()),
        Ok(RestrictedVectorCandidates::Empty)
    ));

    let ids = [2, 4, 9, u64::MAX];
    let from_bitmap =
        RestrictedVectorCandidates::from_bitmap(RoaringTreemap::from_iter(ids)).unwrap();
    let from_ids = RestrictedVectorCandidates::from_ids(ids).unwrap();
    assert_eq!(
        from_bitmap.iter().collect::<Vec<_>>(),
        from_ids.iter().collect::<Vec<_>>()
    );
    assert!(!from_bitmap.contains(3));

    let mut at_limit = RoaringTreemap::new();
    at_limit.insert_range(0..MAX_RESTRICTED_CANDIDATES);
    let RestrictedVectorCandidates::NonEmpty(candidates) =
        RestrictedVectorCandidates::from_bitmap(at_limit.clone()).unwrap()
    else {
        panic!("a set at the limit is accepted");
    };
    assert_eq!(candidates.len(), MAX_RESTRICTED_CANDIDATES);

    at_limit.insert(MAX_RESTRICTED_CANDIDATES);
    let over_limit = RestrictedVectorCandidates::from_bitmap(at_limit.clone())
        .expect_err("one candidate past the limit fails");
    let id_error = RestrictedVectorCandidates::from_ids(at_limit)
        .expect_err("the ID path rejects the same set");
    assert!(matches!(&over_limit, HelixDbError::Query(_)));
    assert_eq!(over_limit.to_string(), id_error.to_string());
}

#[tokio::test]
async fn oversized_result_count_rejects_before_index_metadata_io() {
    let db = Arc::new(
        slatedb::Db::open(
            "restricted-result-count-short-circuit",
            Arc::new(InMemory::new()),
        )
        .await
        .unwrap(),
    );
    let txn = db.begin(IsolationLevel::Snapshot).unwrap();
    let index = VectorIndex::<Cosine>::new("missing-index");
    let candidates =
        RestrictedVectorCandidates::from_ids(1..=MAX_RESTRICTED_RESULT_COUNT as u64 + 1).unwrap();
    let error = index
        .search_restricted_with_stats(
            &txn,
            &[1.0, 0.0],
            &SearchParams::new(MAX_RESTRICTED_RESULT_COUNT + 1).unwrap(),
            &candidates,
        )
        .await
        .expect_err("oversized result count fails before missing metadata is read");

    assert_eq!(
        error.to_string(),
        "Query error: restricted vector search result count must be at most 800, got 801"
    );
}

#[tokio::test]
async fn empty_candidates_short_circuit_before_index_metadata_io() {
    let db = Arc::new(
        slatedb::Db::open("restricted-empty-short-circuit", Arc::new(InMemory::new()))
            .await
            .unwrap(),
    );
    let txn = db.begin(IsolationLevel::Snapshot).unwrap();
    let index = VectorIndex::<Cosine>::new("missing-index");
    let candidates = RestrictedVectorCandidates::from_ids([]).unwrap();
    let (results, stats) = index
        .search_restricted_with_stats(
            &txn,
            &[1.0, 0.0],
            &SearchParams::new(10).unwrap(),
            &candidates,
        )
        .await
        .unwrap();
    assert!(results.is_empty());
    assert!(stats.strategy.is_none());
    assert_eq!(stats.vector_payload_requests, 0);

    let (results, observed) = observe_restricted_search(index.search_restricted(
        &txn,
        &[1.0, 0.0],
        &SearchParams::new(10).unwrap(),
        &candidates,
    ))
    .await;
    assert!(results.unwrap().is_empty());
    let observed = observed.expect("task-local restricted observation is recorded");
    assert!(observed.strategy.is_none());
    assert_eq!(observed.distance_computations, 0);
}

#[tokio::test]
async fn unbound_metric_rejects_after_metadata_without_vector_reads() {
    let db = Arc::new(
        slatedb::Db::open("restricted-unbound-metric", Arc::new(InMemory::new()))
            .await
            .unwrap(),
    );
    let index_name = "restricted-unbound-metric-index";
    let bound = VectorIndex::<Cosine>::new(index_name);
    let txn = db.begin(IsolationLevel::Snapshot).unwrap();
    bound
        .create(&txn, VectorIndexConfig::new(index_name, "embedding", 2))
        .await
        .unwrap();
    txn.commit().await.unwrap();

    let txn = db.begin(IsolationLevel::Snapshot).unwrap();
    let unbound = VectorIndex::<UnboundDistance>::new(index_name);
    let candidates = RestrictedVectorCandidates::from_ids([1]).unwrap();
    assert!(matches!(
        unbound
            .search_restricted_with_stats(
                &txn,
                &[1.0, 0.0],
                &SearchParams::new(1).unwrap(),
                &candidates,
            )
            .await,
        Err(HelixDbError::Config(_))
    ));
    txn.rollback();
}

async fn assert_exact_metric<D: Distance>(name: &str) {
    let db = Arc::new(
        slatedb::Db::open(name, Arc::new(InMemory::new()))
            .await
            .unwrap(),
    );
    let index = VectorIndex::<D>::new(name);
    let simhash = SimHashCache::new(index.id(), 2);
    let txn = db.begin(IsolationLevel::Snapshot).unwrap();
    for (entity_id, vector) in [
        (2, vec![1.0, 0.0]),
        (1, vec![1.0, 0.0]),
        (3, vec![-1.0, 0.0]),
    ] {
        let hash = simhash.compute_and_cache(&txn, entity_id, &vector).unwrap();
        txn.put(
            index
                .row_keyspace()
                .key(VectorKey::Vector(VectorItemKey::new(
                    index.id(),
                    order_code_from_simhash_bits(hash.bits()),
                    entity_id,
                ))),
            encode_item(&Item::<D>::new(vector)),
        )
        .unwrap();
        txn.put(
            index
                .row_keyspace()
                .key(VectorKey::Layer0Neighbors(VectorLayer0NeighborsKey::new(
                    index.id(),
                    entity_id,
                ))),
            encode_layer0_neighbors(&[]),
        )
        .unwrap();
    }
    let mut metadata = VectorIndexMetadata::new(VectorIndexConfig::new(name, "embedding", 2));
    metadata.entry_point = Some(1);
    metadata.count = 3;
    txn.put(
        index
            .row_keyspace()
            .key(VectorKey::IndexMetadata(VectorIndexMetadataKey::new(
                index.id(),
            ))),
        encode_metadata(&metadata),
    )
    .unwrap();
    txn.commit().await.unwrap();

    let txn = db.begin(IsolationLevel::Snapshot).unwrap();
    let candidates = RestrictedVectorCandidates::from_ids([3, 2, 1]).unwrap();
    let results = index
        .search_restricted(
            &txn,
            &[1.0, 0.0],
            &SearchParams::new(10).unwrap(),
            &candidates,
        )
        .await
        .unwrap();
    assert_eq!(
        results
            .iter()
            .map(|result| result.entity_id())
            .collect::<Vec<_>>(),
        vec![1, 2, 3]
    );
}

#[tokio::test]
async fn exact_scan_is_correct_and_tie_stable_for_every_active_metric() {
    assert_exact_metric::<Cosine>("restricted-exact-cosine").await;
    assert_exact_metric::<Euclidean>("restricted-exact-euclidean").await;
    assert_exact_metric::<Manhattan>("restricted-exact-manhattan").await;
}

#[tokio::test]
async fn exact_scan_omits_absent_ids_but_rejects_missing_companion_rows() {
    const ENTITY_COUNT: u64 = 32;
    let (db, index) = seed_index("restricted-corruption", ENTITY_COUNT, 8).await;
    let candidates = RestrictedVectorCandidates::from_ids([1, 9_999]).unwrap();
    let query = vector_for(1, ENTITY_COUNT, 8);
    let txn = db.begin(IsolationLevel::Snapshot).unwrap();
    let results = index
        .search_restricted(&txn, &query, &SearchParams::new(10).unwrap(), &candidates)
        .await
        .unwrap();
    assert_eq!(results.len(), 1);
    assert_eq!(results[0].entity_id(), 1);
    drop(txn);

    let txn = db.begin(IsolationLevel::Snapshot).unwrap();
    txn.delete(
        index
            .row_keyspace()
            .key(VectorKey::SimHash(VectorSimHashKey::new(index.id(), 1))),
    )
    .unwrap();
    txn.commit().await.unwrap();
    let txn = db.begin(IsolationLevel::Snapshot).unwrap();
    let error = index
        .search_restricted(&txn, &query, &SearchParams::new(10).unwrap(), &candidates)
        .await
        .expect_err("a present vector entry without its SimHash must fail closed");
    assert!(error.to_string().contains("missing simhash for node 1"));
    drop(txn);

    let txn = db.begin(IsolationLevel::Snapshot).unwrap();
    let simhash = index
        .simhash_cache(8)
        .unwrap()
        .get(&txn, 2)
        .await
        .unwrap()
        .unwrap();
    txn.delete(
        index
            .row_keyspace()
            .key(VectorKey::Vector(VectorItemKey::new(
                index.id(),
                order_code_from_simhash_bits(simhash.bits()),
                2,
            ))),
    )
    .unwrap();
    txn.commit().await.unwrap();
    let txn = db.begin(IsolationLevel::Snapshot).unwrap();
    let candidates = RestrictedVectorCandidates::from_ids([2]).unwrap();
    let error = index
        .search_restricted(&txn, &query, &SearchParams::new(10).unwrap(), &candidates)
        .await
        .expect_err("a SimHash without its canonical payload must fail closed");
    assert!(error
        .to_string()
        .contains("missing canonical vector payload for node 2"));
}

#[tokio::test]
async fn exact_scan_spans_fetch_batches_and_fails_closed_in_later_batches() {
    const ENTITY_COUNT: u64 = 2 * FETCH_BATCH_SIZE as u64 + 1;
    const DIMENSION: usize = 8;
    const K: usize = 10;
    let candidates = RestrictedVectorCandidates::from_ids(1..=ENTITY_COUNT).unwrap();
    let params = SearchParams::new(K).unwrap();
    let ids = |results: &[SearchResult]| {
        results
            .iter()
            .map(|result| result.entity_id())
            .collect::<Vec<_>>()
    };

    let (db, index) = seed_index("restricted-multi-batch-exact", ENTITY_COUNT, DIMENSION).await;
    let txn = db.begin(IsolationLevel::Snapshot).unwrap();
    // Queries whose true neighbours sit in the first, second, and last batch.
    for query_id in [1, FETCH_BATCH_SIZE as u64 + 7, ENTITY_COUNT] {
        let query = vector_for(query_id, ENTITY_COUNT, DIMENSION);
        let (results, stats) = index
            .search_restricted_with_stats(&txn, &query, &params, &candidates)
            .await
            .unwrap();
        assert_eq!(stats.strategy, Some(RestrictedSearchStrategy::Exact));
        assert_eq!(stats.vector_payload_requests, ENTITY_COUNT as usize);
        assert_eq!(stats.vector_multi_get_calls, 3);
        assert_eq!(
            ids(&results),
            exact_ids(&query, ENTITY_COUNT, DIMENSION, &candidates, K)
        );
    }
    drop(txn);

    // A SimHash row missing from the second batch fails the scan closed.
    let missing_simhash = FETCH_BATCH_SIZE as u64 + 5;
    let txn = db.begin(IsolationLevel::Snapshot).unwrap();
    txn.delete(
        index
            .row_keyspace()
            .key(VectorKey::SimHash(VectorSimHashKey::new(
                index.id(),
                missing_simhash,
            ))),
    )
    .unwrap();
    txn.commit().await.unwrap();
    let txn = db.begin(IsolationLevel::Snapshot).unwrap();
    let error = index
        .search_restricted_with_stats(
            &txn,
            &vector_for(1, ENTITY_COUNT, DIMENSION),
            &params,
            &candidates,
        )
        .await
        .expect_err("a second-batch SimHash gap must fail closed");
    assert!(error
        .to_string()
        .contains(&format!("missing simhash for node {missing_simhash}")));
    drop(txn);

    // A canonical payload missing from the last batch also fails closed.
    let (db, index) = seed_index(
        "restricted-multi-batch-exact-payload",
        ENTITY_COUNT,
        DIMENSION,
    )
    .await;
    let txn = db.begin(IsolationLevel::Snapshot).unwrap();
    let simhash = index
        .simhash_cache(DIMENSION)
        .unwrap()
        .get(&txn, ENTITY_COUNT)
        .await
        .unwrap()
        .unwrap();
    txn.delete(
        index
            .row_keyspace()
            .key(VectorKey::Vector(VectorItemKey::new(
                index.id(),
                order_code_from_simhash_bits(simhash.bits()),
                ENTITY_COUNT,
            ))),
    )
    .unwrap();
    txn.commit().await.unwrap();
    let txn = db.begin(IsolationLevel::Snapshot).unwrap();
    let error = index
        .search_restricted_with_stats(
            &txn,
            &vector_for(1, ENTITY_COUNT, DIMENSION),
            &params,
            &candidates,
        )
        .await
        .expect_err("a last-batch payload gap must fail closed");
    assert!(error.to_string().contains(&format!(
        "missing canonical vector payload for node {ENTITY_COUNT}"
    )));
}

#[tokio::test]
async fn wide_payload_sized_exact_scans_fetch_within_the_byte_budget() {
    // Payload-sized scopes are exact at any width. At 16,384-d the byte budget
    // holds 384 vectors, so a 385-candidate scope needs a second fetch instead
    // of holding every payload in one.
    const DIMENSION: usize = 16_384;
    const K: usize = 10;
    const NAME: &str = "restricted-wide-exact-fetch";
    let per_fetch = EXACT_VECTOR_BYTES_THRESHOLD / (DIMENSION * core::mem::size_of::<f32>()) as u64;
    assert_eq!(per_fetch, 384);
    let entity_count = per_fetch + 1;
    assert!(entity_count <= FILTERED_VECTOR_PAYLOAD_LIMIT as u64);

    let db = Arc::new(
        slatedb::Db::open(NAME, Arc::new(InMemory::new()))
            .await
            .unwrap(),
    );
    let index = VectorIndex::<Cosine>::new(NAME);
    for first in (1..=entity_count).step_by(64) {
        let txn = db.begin(IsolationLevel::Snapshot).unwrap();
        for entity_id in first..=entity_count.min(first + 63) {
            // An exact scan only needs each SimHash row to locate its payload,
            // so a synthetic rank avoids hashing 16,384-d vectors.
            txn.put(
                index
                    .row_keyspace()
                    .key(VectorKey::SimHash(VectorSimHashKey::new(
                        index.id(),
                        entity_id,
                    ))),
                encode_simhash(entity_id),
            )
            .unwrap();
            txn.put(
                index
                    .row_keyspace()
                    .key(VectorKey::Vector(VectorItemKey::new(
                        index.id(),
                        order_code_from_simhash_bits(entity_id),
                        entity_id,
                    ))),
                encode_item(&Item::<Cosine>::new(vector_for(
                    entity_id,
                    entity_count,
                    DIMENSION,
                ))),
            )
            .unwrap();
        }
        txn.commit().await.unwrap();
    }
    let txn = db.begin(IsolationLevel::Snapshot).unwrap();
    let mut metadata =
        VectorIndexMetadata::new(VectorIndexConfig::new(NAME, "embedding", DIMENSION));
    metadata.entry_point = Some(1);
    metadata.count = entity_count;
    txn.put(
        index
            .row_keyspace()
            .key(VectorKey::IndexMetadata(VectorIndexMetadataKey::new(
                index.id(),
            ))),
        encode_metadata(&metadata),
    )
    .unwrap();
    txn.commit().await.unwrap();

    let txn = db.begin(IsolationLevel::Snapshot).unwrap();
    let query = vector_for(entity_count / 2, entity_count, DIMENSION);
    let params = SearchParams::new(K).unwrap();
    for (candidate_count, fetches) in [(per_fetch, 1), (entity_count, 2)] {
        let candidates = RestrictedVectorCandidates::from_ids(1..=candidate_count).unwrap();
        let (results, stats) = index
            .search_restricted_with_stats(&txn, &query, &params, &candidates)
            .await
            .unwrap();
        assert_eq!(stats.strategy, Some(RestrictedSearchStrategy::Exact));
        assert_eq!(stats.vector_payload_requests, candidate_count as usize);
        assert_eq!(stats.vector_multi_get_calls, fetches);
        assert_eq!(
            results
                .iter()
                .map(|result| result.entity_id())
                .collect::<Vec<_>>(),
            exact_ids(&query, entity_count, DIMENSION, &candidates, K)
        );
    }
}

#[tokio::test]
async fn directory_lifecycle_tracks_insert_upsert_and_delete() {
    let db = Arc::new(
        slatedb::Db::open("restricted-directory-lifecycle", Arc::new(InMemory::new()))
            .await
            .unwrap(),
    );
    let index =
        VectorIndex::<Cosine>::new("restricted-directory-lifecycle").with_simhash_directory();
    let txn = db.begin(IsolationLevel::Snapshot).unwrap();
    index
        .create(&txn, VectorIndexConfig::new(index.name(), "embedding", 2))
        .await
        .unwrap();
    index.insert(&txn, 7, &[1.0, 0.0]).await.unwrap();
    txn.commit().await.unwrap();

    let txn = db.begin(IsolationLevel::Snapshot).unwrap();
    assert_eq!(
        VectorRows::new(&txn, index.row_keyspace())
            .simhash_directory_window(0, u64::MAX, 10)
            .await
            .unwrap()
            .iter()
            .map(|entry| entry.node_id())
            .collect::<Vec<_>>(),
        vec![7]
    );
    drop(txn);

    let txn = db.begin(IsolationLevel::Snapshot).unwrap();
    index.insert(&txn, 8, &[0.5, 0.5]).await.unwrap();
    txn.rollback();
    let txn = db.begin(IsolationLevel::Snapshot).unwrap();
    assert_eq!(
        VectorRows::new(&txn, index.row_keyspace())
            .simhash_directory_window(0, u64::MAX, 10)
            .await
            .unwrap()
            .iter()
            .map(|entry| entry.node_id())
            .collect::<Vec<_>>(),
        vec![7]
    );
    drop(txn);

    let txn = db.begin(IsolationLevel::Snapshot).unwrap();
    index.delete(&txn, 7).await.unwrap();
    txn.rollback();
    let txn = db.begin(IsolationLevel::Snapshot).unwrap();
    assert_eq!(
        VectorRows::new(&txn, index.row_keyspace())
            .simhash_directory_window(0, u64::MAX, 10)
            .await
            .unwrap()
            .len(),
        1
    );
    drop(txn);

    let txn = db.begin(IsolationLevel::Snapshot).unwrap();
    index.insert(&txn, 7, &[0.0, 1.0]).await.unwrap();
    txn.commit().await.unwrap();
    let txn = db.begin(IsolationLevel::Snapshot).unwrap();
    assert_eq!(
        VectorRows::new(&txn, index.row_keyspace())
            .simhash_directory_window(0, u64::MAX, 10)
            .await
            .unwrap()
            .len(),
        1
    );
    drop(txn);

    let txn = db.begin(IsolationLevel::Snapshot).unwrap();
    index.delete(&txn, 7).await.unwrap();
    txn.commit().await.unwrap();
    let txn = db.begin(IsolationLevel::Snapshot).unwrap();
    assert!(VectorRows::new(&txn, index.row_keyspace())
        .simhash_directory_window(0, u64::MAX, 10)
        .await
        .unwrap()
        .is_empty());
}

#[tokio::test]
async fn directory_entries_seed_vectors_without_re_reading_point_simhash_rows() {
    const ENTITY_COUNT: u64 = 300;
    let (db, index) =
        seed_empty_graph_directory("restricted-directory-direct-token", ENTITY_COUNT, 8).await;
    let txn = db.begin(IsolationLevel::Snapshot).unwrap();
    let candidates = RestrictedVectorCandidates::from_ids(1..=ENTITY_COUNT).unwrap();
    let (results, stats) = filtered_search(
        &index,
        &txn,
        &vector_for(7, ENTITY_COUNT, 8),
        &SearchParams::new(10).unwrap(),
        &candidates,
    )
    .await
    .unwrap();

    assert!(!results.is_empty());
    assert!(stats.directory_hits >= FILTERED_DIRECTORY_SEEDS);
    assert_eq!(stats.simhash_row_requests, FILTERED_SAMPLED_SEEDS);
    assert!(stats.directory_scan_calls <= DIRECTORY_MAX_PROBES);
    assert_eq!(
        stats.directory_scan_calls % DIRECTORY_MAX_CONCURRENT_SCANS,
        0
    );
    assert!(stats.directory_rows <= DIRECTORY_MAX_ROWS);
    assert!(stats.directory_decoded_bytes <= DIRECTORY_MAX_DECODED_BYTES);
}

#[tokio::test]
async fn directoryless_acorn_crosses_a_three_edge_filtered_gulf_without_nonmember_vectors() {
    let (db, index) = seed_three_edge_filtered_gulf::<Cosine>("restricted-three-edge-gulf").await;
    let txn = db.begin(IsolationLevel::Snapshot).unwrap();
    // One past the exact-scan cap routes production dispatch to the walk.
    let candidates =
        RestrictedVectorCandidates::from_ids(1_000..=1_000 + EXACT_CARDINALITY_THRESHOLD).unwrap();
    let (results, stats) = index
        .search_restricted_with_stats(
            &txn,
            &[1.0, 0.0],
            &SearchParams::new(10).unwrap(),
            &candidates,
        )
        .await
        .unwrap();

    assert_eq!(results.len(), 1);
    assert_eq!(results[0].entity_id(), 1_001);
    assert_eq!(stats.directory_scan_calls, 0);
    assert_eq!(stats.bridge_rows, 3);
    assert!(stats.bridge_frontier_pushes >= stats.bridge_rows);
    assert_eq!(stats.vector_payload_requests, 1);
    assert_eq!(stats.distance_computations, 1);
    assert!(results
        .iter()
        .all(|result| candidates.contains(result.entity_id())));
    assert_directoryless_filtered_metric::<Euclidean>("restricted-three-edge-gulf-test-euclidean")
        .await;
    assert_directoryless_filtered_metric::<Manhattan>("restricted-three-edge-gulf-test-manhattan")
        .await;
}

#[tokio::test]
async fn directoryless_bridge_missing_simhash_fails_closed() {
    let (db, index) =
        seed_three_edge_filtered_gulf::<Cosine>("restricted-bridge-missing-simhash").await;
    let transaction = db.begin(IsolationLevel::Snapshot).unwrap();
    transaction
        .delete(
            index
                .row_keyspace()
                .key(VectorKey::SimHash(VectorSimHashKey::new(index.id(), 2))),
        )
        .unwrap();
    transaction.commit().await.unwrap();

    let transaction = db.begin(IsolationLevel::Snapshot).unwrap();
    let candidates =
        RestrictedVectorCandidates::from_ids(1_000..=1_000 + EXACT_CARDINALITY_THRESHOLD).unwrap();
    let error = index
        .search_restricted_with_stats(
            &transaction,
            &[1.0, 0.0],
            &SearchParams::new(10).unwrap(),
            &candidates,
        )
        .await
        .expect_err("a bridge neighbor without its SimHash must fail closed");
    assert!(error.to_string().contains("missing simhash for node 2"));
}

#[tokio::test]
async fn directoryless_bridge_corrupt_simhash_fails_closed() {
    let (db, index) =
        seed_three_edge_filtered_gulf::<Cosine>("restricted-bridge-corrupt-simhash").await;
    let transaction = db.begin(IsolationLevel::Snapshot).unwrap();
    transaction
        .put(
            index
                .row_keyspace()
                .key(VectorKey::SimHash(VectorSimHashKey::new(index.id(), 2))),
            b"corrupt",
        )
        .unwrap();
    transaction.commit().await.unwrap();

    let transaction = db.begin(IsolationLevel::Snapshot).unwrap();
    let candidates =
        RestrictedVectorCandidates::from_ids(1_000..=1_000 + EXACT_CARDINALITY_THRESHOLD).unwrap();
    let error = index
        .search_restricted_with_stats(
            &transaction,
            &[1.0, 0.0],
            &SearchParams::new(10).unwrap(),
            &candidates,
        )
        .await
        .expect_err("ranking a bridge with a corrupt SimHash row must fail closed");
    assert!(error.to_string().contains("invalid simhash row for node 2"));
}

#[test]
fn bridge_enqueue_prefers_known_ranks_and_queues_each_node_once() {
    let query_hash = crate::search::vector::SimHash::from_bits(0);
    let mut bridge_state = RestrictedBridgeState {
        simhash_cache: HashMap::from([
            (1, Some(crate::search::vector::SimHash::from_bits(0b111))),
            (2, None),
        ]),
        known_hamming: HashMap::from([(2, 5)]),
        queue: BridgeQueue::default(),
    };
    let mut stats = RestrictedSearchStats::default();

    bridge_state.enqueue(query_hash, [(1, 60), (2, 61), (3, 62), (1, 0)], &mut stats);

    assert_eq!(stats.bridge_frontier_pushes, 3);
    assert_eq!(bridge_state.queue.len(), 3);
    let ranked = std::iter::from_fn(|| bridge_state.queue.pop_ranked_ahead_of_estimates())
        .collect::<Vec<_>>();
    assert_eq!(
        ranked,
        vec![
            RankedBridge {
                hamming: 3,
                node_id: 1,
            },
            RankedBridge {
                hamming: 5,
                node_id: 2,
            },
        ]
    );
    assert_eq!(bridge_state.queue.pop_estimated(usize::MAX), vec![3]);
    assert!(bridge_state.queue.is_empty());
}

#[test]
fn estimated_bridges_keep_their_lowest_rediscovered_estimate() {
    // Node 1 has rank 4. Node 7 is first reached from a far row and node 8
    // from a row whose estimate ties node 1's rank.
    let query_hash = crate::search::vector::SimHash::from_bits(0);
    let mut bridge_state = RestrictedBridgeState {
        simhash_cache: HashMap::from([(
            1,
            Some(crate::search::vector::SimHash::from_bits(0b1111)),
        )]),
        known_hamming: HashMap::new(),
        queue: BridgeQueue::default(),
    };
    let mut stats = RestrictedSearchStats::default();
    bridge_state.enqueue(query_hash, [(1, 60), (7, 36), (8, 4)], &mut stats);

    // A close row rediscovers 7 and lowers its estimate; a farther row cannot
    // raise 8's, and a ranked bridge ignores estimates.
    bridge_state.enqueue(query_hash, [(7, 3), (8, 30), (1, 0)], &mut stats);
    assert_eq!(stats.bridge_frontier_pushes, 4);
    assert_eq!(bridge_state.queue.len(), 3);

    // Estimate 3 undercuts rank 4, so the ranked bridge waits for 7.
    assert_eq!(bridge_state.queue.pop_ranked_ahead_of_estimates(), None);
    assert_eq!(bridge_state.queue.pop_estimated(1), vec![7]);
    // A ranked bridge wins a tie with an estimate.
    assert_eq!(
        bridge_state.queue.pop_ranked_ahead_of_estimates(),
        Some(RankedBridge {
            hamming: 4,
            node_id: 1,
        })
    );
    assert_eq!(bridge_state.queue.pop_ranked_ahead_of_estimates(), None);
    // 7's superseded estimate of 36 is skipped rather than popped twice.
    assert_eq!(bridge_state.queue.pop_estimated(usize::MAX), vec![8]);
    assert!(bridge_state.queue.is_empty());
    assert_eq!(bridge_state.queue.best_estimate(), None);

    // Popped bridges are never queued again.
    bridge_state.enqueue(query_hash, [(1, 0), (7, 0), (8, 0)], &mut stats);
    assert!(bridge_state.queue.is_empty());
    assert_eq!(stats.bridge_frontier_pushes, 4);
}

#[tokio::test]
async fn bridges_beyond_the_rank_window_are_ranked_before_expansion() {
    // Entry 5 faces the query, so bridges 100, 101, and 102 all inherit a low
    // estimate. The rank window ranks 100 and 101 as orthogonal; 102 still
    // holds the lowest estimate but faces away. Only one more bridge row is
    // affordable: expanding 102 on its estimate would reach only 1003.
    let rows = [
        (5, vec![1.0, 0.05], vec![100, 101, 102]),
        (100, vec![0.0, 1.0], vec![1_002]),
        (101, vec![0.0, 1.0], Vec::new()),
        (102, vec![-1.0, 0.0], vec![1_003]),
        (1_002, vec![1.0, 0.0], Vec::new()),
        (1_003, vec![-1.0, 0.0], Vec::new()),
    ];
    let (results, stats) = explicit_budget_search(
        "restricted-bridge-ranked-before-expansion",
        5,
        &rows,
        [1_002, 1_003],
        FilteredGraphBudgets {
            ef_filtered: 1,
            routing_rows: 100,
            bridge_rows: 2,
            vector_payloads: 10,
            sampled_seeds: 0,
            directory_seeds: 0,
        },
    )
    .await;

    assert_eq!(results, vec![1_002]);
    assert_eq!(stats.bridge_rows, 2);
    assert_eq!(stats.vector_payload_requests, 1);
    // Entry 5, the window of 100 and 101, the open slot for 102, and the
    // payload key of 1002.
    assert_eq!(stats.simhash_row_requests, 5);
    assert_eq!(
        stats.termination,
        Some(RestrictedSearchTermination::BridgeBudget)
    );
}

#[tokio::test]
async fn later_rank_reads_rank_one_bridge_per_slot_still_open() {
    // Bridges 10 to 13 hold the lowest estimate and fill the first read's
    // window of two per slot, but only 10 faces the query. Bridges 14 and 15
    // also face it and wait behind a higher estimate.
    let rows = [
        (10, vec![1.0, 0.0], Vec::new()),
        (11, vec![-1.0, 0.0], Vec::new()),
        (12, vec![-1.0, 0.0], Vec::new()),
        (13, vec![-1.0, 0.0], Vec::new()),
        (14, vec![1.0, 0.0], Vec::new()),
        (15, vec![1.0, 0.0], Vec::new()),
    ];
    let (db, index) =
        seed_filtered_graph::<Cosine>("restricted-later-rank-read-window", 10, &rows).await;
    let txn = db.begin(IsolationLevel::Snapshot).unwrap();
    let query_hash = index
        .simhash_cache(2)
        .unwrap()
        .simhasher()
        .hash_from_slice(&[1.0, 0.0])
        .unwrap();
    let mut bridge_state = RestrictedBridgeState {
        simhash_cache: HashMap::new(),
        known_hamming: HashMap::new(),
        queue: BridgeQueue::default(),
    };
    let mut stats = RestrictedSearchStats::default();
    bridge_state.enqueue(
        query_hash,
        [(10, 0), (11, 0), (12, 0), (13, 0), (14, 5), (15, 5)],
        &mut stats,
    );

    let selected = index
        .restricted_select_bridges(&txn, query_hash, 2, &mut bridge_state, &mut stats)
        .await
        .unwrap();

    assert_eq!(
        selected,
        vec![
            RankedBridge {
                hamming: 0,
                node_id: 10,
            },
            RankedBridge {
                hamming: 0,
                node_id: 14,
            },
        ]
    );
    // The first read ranks 10 to 13 and 10 takes a slot, so the second read
    // ranks only 14 for the one slot still open; 15 keeps its estimate.
    assert_eq!(stats.simhash_multi_get_calls, 2);
    assert_eq!(stats.simhash_row_requests, 2 * BRIDGE_RANK_WINDOW + 1);
    assert_eq!(bridge_state.queue.best_estimate(), Some(5));
    assert_eq!(bridge_state.queue.len(), 4);
}

async fn assert_directoryless_filtered_metric<D: Distance>(name: &str) {
    let (db, index) = seed_three_edge_filtered_gulf::<D>(name).await;
    let txn = db.begin(IsolationLevel::Snapshot).unwrap();
    // One past the exact-scan cap routes production dispatch to the walk.
    let candidates =
        RestrictedVectorCandidates::from_ids(1_000..=1_000 + EXACT_CARDINALITY_THRESHOLD).unwrap();
    let (results, stats) = index
        .search_restricted_with_stats(
            &txn,
            &[1.0, 0.0],
            &SearchParams::new(10).unwrap(),
            &candidates,
        )
        .await
        .unwrap();
    assert_eq!(results.len(), 1);
    assert_eq!(results[0].entity_id(), 1_001);
    assert_eq!(
        stats.strategy,
        Some(RestrictedSearchStrategy::FilteredGraph)
    );
    assert!(results
        .iter()
        .all(|result| candidates.contains(result.entity_id())));
}

#[tokio::test]
async fn simhash_guides_one_bounded_bridge_toward_the_relevant_disconnected_region() {
    let (db, index) = seed_filtered_graph::<Cosine>(
        "restricted-guided-bridge",
        1,
        &[
            (1, vec![0.0, 1.0], vec![2, 3]),
            (2, vec![1.0, 0.0], vec![1_001]),
            (3, vec![-1.0, 0.0], vec![1_002]),
            (1_001, vec![1.0, 0.0], Vec::new()),
            (1_002, vec![1.0, 0.0], Vec::new()),
        ],
    )
    .await;
    let txn = db.begin(IsolationLevel::Snapshot).unwrap();
    let candidates = RestrictedVectorCandidates::from_ids(1_001..=1_257).unwrap();
    let RestrictedVectorCandidates::NonEmpty(candidates) = candidates else {
        panic!("non-empty input must produce a non-empty candidate set");
    };
    let vector = UnalignedVector::from_slice(&[1.0, 0.0]);
    let item = Item::<Cosine> {
        header: Cosine::new_header(&vector),
        vector,
    };
    let mut stats = RestrictedSearchStats::default();
    let results = index
        .restricted_filter_aware_search(
            &txn,
            RestrictedQuery {
                vector: &[1.0, 0.0],
                item: &item,
                dimension: VectorDimension::try_new(2).unwrap(),
            },
            FilteredGraphPlan {
                state: VectorIndexState::Populated {
                    entry_point: 1,
                    max_layer: 0,
                },
                k: RestrictedResultCount::try_new(1, candidates.len()).unwrap(),
                budgets: FilteredGraphBudgets {
                    ef_filtered: 1,
                    routing_rows: 2,
                    bridge_rows: 2,
                    vector_payloads: 1,
                    sampled_seeds: 0,
                    directory_seeds: 0,
                },
                allowed: &candidates,
            },
            &mut stats,
        )
        .await
        .unwrap();

    assert_eq!(
        results
            .iter()
            .map(|result| result.entity_id())
            .collect::<Vec<_>>(),
        vec![1_001]
    );
    assert_eq!(stats.bridge_rows, 2);
    assert_eq!(stats.vector_payload_requests, 1);
    assert_eq!(stats.distance_computations, 1);
    assert!(stats.bridge_frontier_pushes >= 3);
}

#[tokio::test]
async fn simhash_ranks_bridges_even_when_the_nearer_bridge_has_the_higher_id() {
    // Both bridges inherit the same rank from node 1; only their own SimHash
    // rows can put node 3 (towards the query) ahead of node 2.
    let (db, index) = seed_filtered_graph::<Cosine>(
        "restricted-guided-bridge-reversed",
        1,
        &[
            (1, vec![0.0, 1.0], vec![2, 3]),
            (2, vec![-1.0, 0.0], vec![1_002]),
            (3, vec![1.0, 0.0], vec![1_001]),
            (1_001, vec![1.0, 0.0], Vec::new()),
            (1_002, vec![-1.0, 0.0], Vec::new()),
        ],
    )
    .await;
    let txn = db.begin(IsolationLevel::Snapshot).unwrap();
    let RestrictedVectorCandidates::NonEmpty(candidates) =
        RestrictedVectorCandidates::from_ids(1_001..=1_257).unwrap()
    else {
        panic!("non-empty input must produce a non-empty candidate set");
    };
    let vector = UnalignedVector::from_slice(&[1.0, 0.0]);
    let item = Item::<Cosine> {
        header: Cosine::new_header(&vector),
        vector,
    };
    let mut stats = RestrictedSearchStats::default();
    let results = index
        .restricted_filter_aware_search(
            &txn,
            RestrictedQuery {
                vector: &[1.0, 0.0],
                item: &item,
                dimension: VectorDimension::try_new(2).unwrap(),
            },
            FilteredGraphPlan {
                state: VectorIndexState::Populated {
                    entry_point: 1,
                    max_layer: 0,
                },
                k: RestrictedResultCount::try_new(1, candidates.len()).unwrap(),
                budgets: FilteredGraphBudgets {
                    ef_filtered: 1,
                    routing_rows: 2,
                    bridge_rows: 2,
                    vector_payloads: 1,
                    sampled_seeds: 0,
                    directory_seeds: 0,
                },
                allowed: &candidates,
            },
            &mut stats,
        )
        .await
        .unwrap();

    assert_eq!(
        results
            .iter()
            .map(|result| result.entity_id())
            .collect::<Vec<_>>(),
        vec![1_001]
    );
    assert_eq!(stats.bridge_rows, 2);
    assert_eq!(stats.vector_payload_requests, 1);
}

#[tokio::test]
async fn bridge_simhash_reads_stay_within_the_rank_window() {
    // Every seventh ring node is allowed and no power-of-two skip is a
    // multiple of seven, so allowed nodes are only reachable through bridges.
    let entity_count = 2_048;
    let (db, index) = seed_index("restricted-bridge-read-bound", entity_count, 8).await;
    let txn = db.begin(IsolationLevel::Snapshot).unwrap();
    let candidates = RestrictedVectorCandidates::from_ids((1..=entity_count).step_by(7)).unwrap();
    let (results, stats) = filtered_search(
        &index,
        &txn,
        &vector_for(1_000, entity_count, 8),
        &SearchParams::new(10).unwrap(),
        &candidates,
    )
    .await
    .unwrap();

    assert_eq!(results.len(), 10);
    assert!(stats.bridge_rows > 0);
    // Candidate key resolution reads at most one SimHash per scored payload,
    // sampled seed, and the entry point; bridges read only their rank window.
    assert!(
        stats.simhash_row_requests
            <= (BRIDGE_RANK_WINDOW + 1) * stats.bridge_rows
                + stats.vector_payload_requests
                + FILTERED_SAMPLED_SEEDS
                + 1,
        "{stats:?}"
    );
    assert!(results
        .iter()
        .all(|result| candidates.contains(result.entity_id())));
}

#[test]
fn bridge_batches_grow_from_the_expanded_batch_and_halve_back_to_the_floor() {
    let floor = BridgeBatchSize::FLOOR;
    assert_eq!(floor.get(), BRIDGE_BATCH_SIZE);
    // Rounds that find fewer candidates than their quota double the batch they
    // expanded, so short rounds grow it geometrically from the floor.
    let grown = [0, 149].into_iter().fold(floor, |size, eligible| {
        BridgeBatchSize::after_round(size.get(), eligible, 150)
    });
    assert_eq!(grown.get(), 4 * BRIDGE_BATCH_SIZE);
    // A round the queue or the budgets cut short grows from its own length,
    // not from the size it was allowed.
    assert_eq!(BridgeBatchSize::after_round(21, 0, 150).get(), 42);
    assert_eq!(BridgeBatchSize::after_round(1, 0, 150), floor);
    // Rounds that fill their quota halve it, never below the floor.
    assert_eq!(
        BridgeBatchSize::after_round(grown.get(), 150, 150).get(),
        2 * BRIDGE_BATCH_SIZE
    );
    assert_eq!(
        [150, 151, 1_000].into_iter().fold(grown, |size, eligible| {
            BridgeBatchSize::after_round(size.get(), eligible, 150)
        }),
        floor
    );
    // No batch exceeds twice the one expanded before it, or the floor.
    for expanded in 0..=8 * BRIDGE_BATCH_SIZE {
        for eligible in [0, 149, 150, 151] {
            let next = BridgeBatchSize::after_round(expanded, eligible, 150).get();
            assert!(next >= BRIDGE_BATCH_SIZE);
            assert!(next <= (2 * expanded).max(BRIDGE_BATCH_SIZE));
        }
    }
}

#[tokio::test]
async fn disconnected_walks_spend_the_bridge_budget_in_logarithmic_rounds() {
    // No allowed node is in the graph, so every bridge round finds nothing and
    // the walk can only spend its bridge budget. A fixed 32-bridge batch would
    // need one dependent round per 32 bridge rows.
    const ENTITY_COUNT: u64 = 2_048;
    let (db, index) = seed_index("restricted-disconnected-bridges", ENTITY_COUNT, 8).await;
    let txn = db.begin(IsolationLevel::Snapshot).unwrap();
    let candidates =
        RestrictedVectorCandidates::from_ids(ENTITY_COUNT + 1..=ENTITY_COUNT + 1_000).unwrap();
    let (results, stats) = filtered_search(
        &index,
        &txn,
        &vector_for(1, ENTITY_COUNT, 8),
        &SearchParams::new(10).unwrap(),
        &candidates,
    )
    .await
    .unwrap();

    assert!(results.is_empty());
    assert_eq!(stats.vector_payload_requests, 0);
    let bridge_budget = stats.ef_filtered * 8;
    assert_eq!(stats.bridge_rows, bridge_budget);
    assert_eq!(
        stats.termination,
        Some(RestrictedSearchTermination::BridgeBudget)
    );
    // One companion-row check for the absent sampled seeds, then bridge rounds
    // of 1 (the entry) and 21 (its whole row). Each later round doubles the one
    // it follows, so the short second round leads to 42 rather than to a size
    // inflated by the rounds the queue cut short: 42, 84, 168, 336, and the
    // last 548 of the budget.
    assert_eq!(bridge_budget, 1 + 21 + 42 + 84 + 168 + 336 + 548);
    assert_eq!(stats.neighbor_multi_get_calls, 1 + 7);
    assert!(stats.neighbor_multi_get_calls < bridge_budget / BRIDGE_BATCH_SIZE);
}

/// Seeds a full cosine-close beam behind a chain of opposite-direction bridges.
async fn early_exit_search<D: Distance>(name: &str) -> (Vec<SearchResult>, RestrictedSearchStats) {
    let (db, index) = seed_filtered_graph::<D>(
        name,
        5,
        &[
            (5, vec![-1.0, 0.0], vec![7]),
            (7, vec![-1.0, 0.0], vec![9]),
            (9, vec![-1.0, 0.0], Vec::new()),
            (1_001, vec![1.0, 0.0], Vec::new()),
            (1_002, vec![0.9, 0.1], Vec::new()),
        ],
    )
    .await;
    let txn = db.begin(IsolationLevel::Snapshot).unwrap();
    let RestrictedVectorCandidates::NonEmpty(candidates) =
        RestrictedVectorCandidates::from_ids([1_001, 1_002]).unwrap()
    else {
        panic!("non-empty input must produce a non-empty candidate set");
    };
    let vector = UnalignedVector::from_slice(&[1.0, 0.0]);
    let item = Item::<D> {
        header: D::new_header(&vector),
        vector,
    };
    let mut stats = RestrictedSearchStats::default();
    let results = index
        .restricted_filter_aware_search(
            &txn,
            RestrictedQuery {
                vector: &[1.0, 0.0],
                item: &item,
                dimension: VectorDimension::try_new(2).unwrap(),
            },
            FilteredGraphPlan {
                state: VectorIndexState::Populated {
                    entry_point: 5,
                    max_layer: 0,
                },
                k: RestrictedResultCount::try_new(1, candidates.len()).unwrap(),
                budgets: FilteredGraphBudgets {
                    ef_filtered: 2,
                    routing_rows: 100,
                    bridge_rows: 100,
                    vector_payloads: 10,
                    sampled_seeds: 2,
                    directory_seeds: 0,
                },
                allowed: &candidates,
            },
            &mut stats,
        )
        .await
        .unwrap();
    (results, stats)
}

#[tokio::test]
async fn beam_completion_waits_for_every_queued_bridge_for_every_metric() {
    // SimHash ranks do not bound distance for any metric, so the walk expands
    // the whole opposite-facing bridge chain before stopping.
    for (results, stats) in [
        early_exit_search::<Cosine>("restricted-cosine-bridge-chain").await,
        early_exit_search::<Euclidean>("restricted-euclidean-bridge-chain").await,
    ] {
        assert_eq!(
            results
                .iter()
                .map(|result| result.entity_id())
                .collect::<Vec<_>>(),
            vec![1_001]
        );
        assert_eq!(
            stats.termination,
            Some(RestrictedSearchTermination::Exhausted)
        );
        assert_eq!(stats.bridge_rows, 3);
    }
}

#[tokio::test]
async fn queued_bridges_are_expanded_whatever_their_rank_estimate() {
    // Entry 5 faces away from the query. Its 32 far neighbours resolve to high
    // SimHash ranks and bridge 200 inherits a high rank from 5, yet 200 lies
    // next to the query and is the only path to the best allowed node.
    const FAR_BRIDGES: std::ops::RangeInclusive<NodeId> = 100..=131;
    let rows = [
        (5, vec![-1.0, 0.0], FAR_BRIDGES.chain([200]).collect()),
        (200, vec![1.0, 0.05], vec![1_002]),
        (1_001, vec![0.9, 0.3], Vec::new()),
        (1_002, vec![1.0, 0.0], Vec::new()),
        (1_003, vec![0.8, 0.4], Vec::new()),
    ]
    .into_iter()
    .chain(FAR_BRIDGES.map(|node_id| (node_id, vec![-1.0, 0.01], Vec::new())))
    .collect::<Vec<_>>();
    let (db, index) =
        seed_filtered_graph::<Cosine>("restricted-bridge-rank-estimates", 5, &rows).await;
    let txn = db.begin(IsolationLevel::Snapshot).unwrap();
    let RestrictedVectorCandidates::NonEmpty(candidates) =
        RestrictedVectorCandidates::from_ids([1_001, 1_002, 1_003]).unwrap()
    else {
        panic!("non-empty input must produce a non-empty candidate set");
    };
    // Two sampled seeds are the first and last candidate, filling the beam
    // without the hidden best node.
    assert_eq!(candidates.deterministic_sample_ids(2), vec![1_001, 1_003]);
    let vector = UnalignedVector::from_slice(&[1.0, 0.0]);
    let item = Item::<Cosine> {
        header: Cosine::new_header(&vector),
        vector,
    };
    let mut stats = RestrictedSearchStats::default();
    let results = index
        .restricted_filter_aware_search(
            &txn,
            RestrictedQuery {
                vector: &[1.0, 0.0],
                item: &item,
                dimension: VectorDimension::try_new(2).unwrap(),
            },
            FilteredGraphPlan {
                state: VectorIndexState::Populated {
                    entry_point: 5,
                    max_layer: 0,
                },
                k: RestrictedResultCount::try_new(1, candidates.len()).unwrap(),
                budgets: FilteredGraphBudgets {
                    ef_filtered: 2,
                    routing_rows: 100,
                    bridge_rows: 100,
                    vector_payloads: 10,
                    sampled_seeds: 2,
                    directory_seeds: 0,
                },
                allowed: &candidates,
            },
            &mut stats,
        )
        .await
        .unwrap();

    assert_eq!(
        results
            .iter()
            .map(|result| result.entity_id())
            .collect::<Vec<_>>(),
        vec![1_002]
    );
    // The entry point, every far bridge, and bridge 200.
    assert_eq!(stats.bridge_rows, 34);
    assert_eq!(
        stats.termination,
        Some(RestrictedSearchTermination::Exhausted)
    );
}

/// Runs a directoryless cosine k=1 walk towards `[1, 0]` with explicit budgets.
async fn explicit_budget_search(
    name: &str,
    entry_point: NodeId,
    rows: &[(NodeId, Vec<f32>, Vec<NodeId>)],
    allowed: impl IntoIterator<Item = u64>,
    budgets: FilteredGraphBudgets,
) -> (Vec<NodeId>, RestrictedSearchStats) {
    let (db, index) = seed_filtered_graph::<Cosine>(name, entry_point, rows).await;
    let txn = db.begin(IsolationLevel::Snapshot).unwrap();
    let RestrictedVectorCandidates::NonEmpty(candidates) =
        RestrictedVectorCandidates::from_ids(allowed).unwrap()
    else {
        panic!("non-empty input must produce a non-empty candidate set");
    };
    let vector = UnalignedVector::from_slice(&[1.0, 0.0]);
    let item = Item::<Cosine> {
        header: Cosine::new_header(&vector),
        vector,
    };
    let mut stats = RestrictedSearchStats::default();
    let results = index
        .restricted_filter_aware_search(
            &txn,
            RestrictedQuery {
                vector: &[1.0, 0.0],
                item: &item,
                dimension: VectorDimension::try_new(2).unwrap(),
            },
            FilteredGraphPlan {
                state: VectorIndexState::Populated {
                    entry_point,
                    max_layer: 0,
                },
                k: RestrictedResultCount::try_new(1, candidates.len()).unwrap(),
                budgets,
                allowed: &candidates,
            },
            &mut stats,
        )
        .await
        .unwrap();
    (
        results.iter().map(|result| result.entity_id()).collect(),
        stats,
    )
}

/// A full beam {1001, 1004} whose seed 1001 reveals the far allowed node 1003,
/// while the nearest node 1002 is reachable only through bridges 5 -> 200.
fn beam_behind_bridge_rows() -> Vec<(NodeId, Vec<f32>, Vec<NodeId>)> {
    vec![
        (5, vec![-1.0, 0.0], vec![200]),
        (200, vec![1.0, 0.05], vec![1_002]),
        (1_001, vec![0.9, 0.3], vec![1_003]),
        (1_002, vec![1.0, 0.0], Vec::new()),
        (1_003, vec![0.0, 1.0], Vec::new()),
        (1_004, vec![0.8, 0.4], Vec::new()),
    ]
}

const BEAM_BEHIND_BRIDGE_BUDGETS: FilteredGraphBudgets = FilteredGraphBudgets {
    ef_filtered: 2,
    routing_rows: 100,
    bridge_rows: 100,
    vector_payloads: 10,
    sampled_seeds: 2,
    directory_seeds: 0,
};

#[tokio::test]
async fn beam_completion_waits_for_a_queued_bridge_to_the_nearest_node() {
    let allowed = [1_001, 1_002, 1_003, 1_004];
    let RestrictedVectorCandidates::NonEmpty(candidates) =
        RestrictedVectorCandidates::from_ids(allowed).unwrap()
    else {
        panic!("non-empty input must produce a non-empty candidate set");
    };
    assert_eq!(candidates.deterministic_sample_ids(2), vec![1_001, 1_004]);
    // After round one the beam is full, the frontier head 1003 is worse than
    // its worst member, and bridge 200 is still queued: only the bridge-queue
    // guard keeps the walk going until 200 reveals 1002.
    let (results, stats) = explicit_budget_search(
        "restricted-beam-behind-bridge",
        5,
        &beam_behind_bridge_rows(),
        allowed,
        BEAM_BEHIND_BRIDGE_BUDGETS,
    )
    .await;

    assert_eq!(results, vec![1_002]);
    assert_eq!(stats.bridge_rows, 2);
    assert_eq!(
        stats.termination,
        Some(RestrictedSearchTermination::Exhausted)
    );
}

#[tokio::test]
async fn spent_bridge_budget_lets_a_complete_beam_stop_the_walk() {
    // With only the entry bridge affordable, bridge 200 can never be
    // expanded, so the queued bridge no longer holds the beam open.
    let (results, stats) = explicit_budget_search(
        "restricted-spent-bridge-budget",
        5,
        &beam_behind_bridge_rows(),
        [1_001, 1_002, 1_003, 1_004],
        FilteredGraphBudgets {
            bridge_rows: 1,
            ..BEAM_BEHIND_BRIDGE_BUDGETS
        },
    )
    .await;

    assert_eq!(results, vec![1_001]);
    assert_eq!(stats.bridge_rows, 1);
    assert_eq!(stats.vector_payload_requests, 3);
    assert_eq!(
        stats.termination,
        Some(RestrictedSearchTermination::BeamComplete)
    );
}

#[tokio::test]
async fn routing_budget_stops_before_popping_unreadable_frontier_candidates() {
    // Thirty-two allowed seeds with empty rows fill the beam. A 20-row routing
    // budget expands 16 and then 4 of them, and the 12 left unexpanded must
    // end the walk on the routing budget rather than be dropped.
    let rows = (1..=32_u64)
        .map(|node_id| {
            let angle = node_id as f32 * 0.01;
            (node_id, vec![angle.cos(), angle.sin()], Vec::new())
        })
        .collect::<Vec<_>>();
    let (results, stats) = explicit_budget_search(
        "restricted-routing-budget-pop",
        1,
        &rows,
        1..=32,
        FilteredGraphBudgets {
            ef_filtered: 32,
            routing_rows: 20,
            bridge_rows: 100,
            vector_payloads: 100,
            sampled_seeds: 32,
            directory_seeds: 0,
        },
    )
    .await;

    assert_eq!(results, vec![1]);
    assert_eq!(stats.routing_rows, 20);
    assert_eq!(stats.neighbor_multi_get_calls, 2);
    assert_eq!(
        stats.termination,
        Some(RestrictedSearchTermination::RoutingBudget)
    );
}

#[tokio::test]
async fn explicit_filtered_budgets_record_the_exact_termination_reason() {
    let (db, index) =
        seed_three_edge_filtered_gulf::<Cosine>("restricted-budget-termination").await;
    let txn = db.begin(IsolationLevel::Snapshot).unwrap();
    let candidates = RestrictedVectorCandidates::from_ids(1_000..=1_256).unwrap();
    let RestrictedVectorCandidates::NonEmpty(candidates) = candidates else {
        panic!("non-empty input must produce a non-empty candidate set");
    };
    let vector = UnalignedVector::from_slice(&[1.0, 0.0]);
    let item = Item::<Cosine> {
        header: Cosine::new_header(&vector),
        vector,
    };
    let query = RestrictedQuery {
        vector: &[1.0, 0.0],
        item: &item,
        dimension: VectorDimension::try_new(2).unwrap(),
    };
    let state = VectorIndexState::Populated {
        entry_point: 1,
        max_layer: 0,
    };

    for (budgets, expected) in [
        (
            FilteredGraphBudgets {
                ef_filtered: 1,
                routing_rows: 0,
                bridge_rows: 1,
                vector_payloads: 1,
                sampled_seeds: 0,
                directory_seeds: 0,
            },
            RestrictedSearchTermination::RoutingBudget,
        ),
        (
            FilteredGraphBudgets {
                ef_filtered: 1,
                routing_rows: 4,
                bridge_rows: 0,
                vector_payloads: 1,
                sampled_seeds: 0,
                directory_seeds: 0,
            },
            RestrictedSearchTermination::BridgeBudget,
        ),
        (
            FilteredGraphBudgets {
                ef_filtered: 1,
                routing_rows: 4,
                bridge_rows: 2,
                vector_payloads: 0,
                sampled_seeds: 0,
                directory_seeds: 0,
            },
            RestrictedSearchTermination::VectorBudget,
        ),
    ] {
        let mut stats = RestrictedSearchStats::default();
        let results = index
            .restricted_filter_aware_search(
                &txn,
                RestrictedQuery {
                    vector: query.vector,
                    item: query.item,
                    dimension: query.dimension,
                },
                FilteredGraphPlan {
                    state,
                    k: RestrictedResultCount::try_new(1, candidates.len()).unwrap(),
                    budgets,
                    allowed: &candidates,
                },
                &mut stats,
            )
            .await
            .unwrap();
        assert!(results.is_empty());
        assert_eq!(stats.termination, Some(expected));
        assert!(stats.routing_rows <= budgets.routing_rows);
        assert!(stats.bridge_rows <= budgets.bridge_rows);
        assert!(stats.vector_payload_requests <= budgets.vector_payloads);
    }

    let direct = RestrictedVectorCandidates::from_ids(1..=257).unwrap();
    let RestrictedVectorCandidates::NonEmpty(direct) = direct else {
        panic!("non-empty input must produce a non-empty candidate set");
    };
    let budgets = FilteredGraphBudgets {
        ef_filtered: 1,
        routing_rows: 4,
        bridge_rows: 2,
        vector_payloads: 0,
        sampled_seeds: 0,
        directory_seeds: 0,
    };
    let mut stats = RestrictedSearchStats::default();
    let results = index
        .restricted_filter_aware_search(
            &txn,
            RestrictedQuery {
                vector: query.vector,
                item: query.item,
                dimension: query.dimension,
            },
            FilteredGraphPlan {
                state,
                k: RestrictedResultCount::try_new(1, direct.len()).unwrap(),
                budgets,
                allowed: &direct,
            },
            &mut stats,
        )
        .await
        .unwrap();
    assert!(results.is_empty());
    assert_eq!(
        stats.termination,
        Some(RestrictedSearchTermination::VectorBudget)
    );
}

#[tokio::test]
async fn exact_and_filter_aware_paths_enforce_membership_and_recall_budgets() {
    const ENTITY_COUNT: u64 = 2_048;
    const DIMENSION: usize = 8;
    const K: usize = 10;
    let (db, index) =
        seed_index("restricted-correctness-and-recall", ENTITY_COUNT, DIMENSION).await;
    let txn = db.begin(IsolationLevel::Snapshot).unwrap();
    let params = SearchParams::new(K).unwrap().with_ef(64).unwrap();

    let small = RestrictedVectorCandidates::from_ids((1..=64).chain([10, 10, 9_999])).unwrap();
    let query = vector_for(17, ENTITY_COUNT, DIMENSION);
    let (exact, exact_stats) = index
        .search_restricted_with_stats(&txn, &query, &params, &small)
        .await
        .unwrap();
    assert_eq!(exact_stats.strategy, Some(RestrictedSearchStrategy::Exact));
    assert!(exact
        .iter()
        .all(|result| small.contains(result.entity_id())));
    assert_eq!(
        exact
            .iter()
            .map(|result| result.entity_id())
            .collect::<Vec<_>>(),
        exact_ids(&query, ENTITY_COUNT, DIMENSION, &small, K)
    );

    let allowed = RestrictedVectorCandidates::from_ids(
        (1..=ENTITY_COUNT).filter(|entity_id| entity_id % 3 != 0),
    )
    .unwrap();
    let mut matched = 0_usize;
    let mut observed = 0_usize;
    for query_id in [1, 43, 87, 129, 211, 307, 401, 509] {
        let query = vector_for(query_id, ENTITY_COUNT, DIMENSION);
        let (results, stats) = filtered_search(&index, &txn, &query, &params, &allowed)
            .await
            .unwrap();
        let exact = exact_ids(&query, ENTITY_COUNT, DIMENSION, &allowed, K);
        let exact = exact.into_iter().collect::<HashSet<_>>();
        matched += results
            .iter()
            .filter(|result| exact.contains(&result.entity_id()))
            .count();
        observed += K;
        assert!(results
            .iter()
            .all(|result| allowed.contains(result.entity_id())));
        assert!(stats.directory_scan_calls <= DIRECTORY_MAX_PROBES);
        assert!(stats.directory_rows <= DIRECTORY_MAX_ROWS);
        assert!(stats.directory_decoded_bytes <= DIRECTORY_MAX_DECODED_BYTES);
        assert!(stats.routing_rows <= stats.ef_filtered * 16);
        assert!(stats.bridge_rows <= stats.ef_filtered * 8);
        assert!(stats.vector_payload_requests <= FILTERED_VECTOR_PAYLOAD_LIMIT);
        assert_eq!(stats.distance_computations, stats.vector_payload_requests);
    }
    let recall_at_10 = matched as f64 / observed as f64;
    assert!(recall_at_10 >= 0.95, "recall@10 was {recall_at_10}");
}

/// Covers a full exact fetch batch, request validation, missing and empty
/// indexes, and the remaining restricted-search entry-point boundaries.
#[tokio::test]
async fn full_batch_exact_scan_and_entry_point_validation() {
    const FULL_BATCH: u64 = FETCH_BATCH_SIZE as u64;
    let (exact_db, exact_index) =
        seed_index("restricted-production-full-exact-batch", FULL_BATCH, 8).await;
    let exact_txn = exact_db.begin(IsolationLevel::Snapshot).unwrap();
    let exact_candidates = RestrictedVectorCandidates::from_ids(1..=FULL_BATCH).unwrap();
    let (exact_results, exact_stats) = exact_index
        .search_restricted_with_stats(
            &exact_txn,
            &vector_for(1, FULL_BATCH, 8),
            &SearchParams::new(10).unwrap(),
            &exact_candidates,
        )
        .await
        .unwrap();
    assert_eq!(exact_results.len(), 10);
    assert_eq!(exact_stats.strategy, Some(RestrictedSearchStrategy::Exact));
    // One full fetch batch, flushed inside the scan loop.
    assert_eq!(exact_stats.vector_payload_requests, FULL_BATCH as usize);
    assert_eq!(exact_stats.vector_multi_get_calls, 1);
    // The deployed entry point reports the same ranking through its diagnostics.
    let traced = exact_index
        .search_restricted(
            &exact_txn,
            &vector_for(1, FULL_BATCH, 8),
            &SearchParams::new(10).unwrap(),
            &exact_candidates,
        )
        .await
        .unwrap();
    assert_eq!(
        traced
            .iter()
            .map(|result| result.entity_id())
            .collect::<Vec<_>>(),
        exact_results
            .iter()
            .map(|result| result.entity_id())
            .collect::<Vec<_>>()
    );

    assert!(!RestrictedVectorCandidates::Empty.contains(1));
    assert_eq!(RestrictedVectorCandidates::Empty.iter().count(), 0);
    let validation_candidates = RestrictedVectorCandidates::from_ids([1]).unwrap();
    assert!(matches!(
        exact_index
            .search_restricted_with_stats(
                &exact_txn,
                &[1.0, 0.0],
                &SearchParams::new(1).unwrap(),
                &validation_candidates,
            )
            .await,
        Err(HelixDbError::InvalidDimension { .. })
    ));
    let mut non_finite = vec![0.0; 8];
    non_finite[3] = f32::INFINITY;
    assert!(matches!(
        exact_index
            .search_restricted_with_stats(
                &exact_txn,
                &non_finite,
                &SearchParams::new(1).unwrap(),
                &validation_candidates,
            )
            .await,
        Err(HelixDbError::InvalidVectorComponent { index: 3 })
    ));
    assert!(matches!(
        exact_index
            .search_restricted_with_stats(
                &exact_txn,
                &[0.0; 8],
                &SearchParams::new(1).unwrap(),
                &validation_candidates,
            )
            .await,
        Err(HelixDbError::ZeroNormCosineVector)
    ));

    let db = Arc::new(
        slatedb::Db::open(
            "restricted-production-beam-multiplier",
            Arc::new(InMemory::new()),
        )
        .await
        .unwrap(),
    );
    let txn = db.begin(IsolationLevel::Snapshot).unwrap();
    let index = VectorIndex::<Cosine>::new("missing-index");
    let present_candidates = RestrictedVectorCandidates::from_ids([1]).unwrap();
    assert!(matches!(
        index
            .search_restricted_with_stats(
                &txn,
                &[1.0, 0.0],
                &SearchParams::new(1).unwrap(),
                &present_candidates,
            )
            .await,
        Err(HelixDbError::IndexNotFound(_))
    ));
    let empty_index = VectorIndex::<Cosine>::new("restricted-production-empty-index");
    let empty_txn = db.begin(IsolationLevel::Snapshot).unwrap();
    empty_index
        .create(
            &empty_txn,
            VectorIndexConfig::new(empty_index.name(), "embedding", 2),
        )
        .await
        .unwrap();
    empty_txn.commit().await.unwrap();
    let empty_txn = db.begin(IsolationLevel::Snapshot).unwrap();
    let (results, stats) = empty_index
        .search_restricted_with_stats(
            &empty_txn,
            &[1.0, 0.0],
            &SearchParams::new(1).unwrap(),
            &present_candidates,
        )
        .await
        .unwrap();
    assert!(results.is_empty());
    assert!(stats.strategy.is_none());

    let RestrictedVectorCandidates::NonEmpty(present_candidates) = present_candidates else {
        panic!("one candidate is non-empty");
    };
    let query_vector = UnalignedVector::from_slice(&[1.0, 0.0]);
    let query_item = Item::<Cosine> {
        header: Cosine::new_header(&query_vector),
        vector: query_vector,
    };
    let mut direct_stats = RestrictedSearchStats::default();
    let direct = empty_index
        .restricted_filter_aware_search(
            &empty_txn,
            RestrictedQuery {
                vector: &[1.0, 0.0],
                item: &query_item,
                dimension: VectorDimension::try_new(2).unwrap(),
            },
            FilteredGraphPlan {
                state: VectorIndexState::Empty,
                k: RestrictedResultCount::try_new(1, present_candidates.len()).unwrap(),
                budgets: FilteredGraphBudgets {
                    ef_filtered: 1,
                    routing_rows: 1,
                    bridge_rows: 1,
                    vector_payloads: 1,
                    sampled_seeds: 0,
                    directory_seeds: 0,
                },
                allowed: &present_candidates,
            },
            &mut direct_stats,
        )
        .await
        .unwrap();
    assert!(direct.is_empty());
}
