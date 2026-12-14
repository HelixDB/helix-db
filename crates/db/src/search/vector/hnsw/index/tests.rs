use std::sync::Arc;

use slatedb::object_store::memory::InMemory;

use super::*;
use crate::encoding::v2::values::indexes::vector::encode_layer0_neighbors;
use crate::search::vector::cache::store::VectorMemoryDirtyRows;
use crate::search::vector::distance::{Cosine, Euclidean};
use crate::search::vector::{VectorConfigError, VectorDimensionError};

async fn test_inner_db(name: &str) -> Arc<slatedb::Db> {
    let object_store = Arc::new(InMemory::new());
    Arc::new(slatedb::Db::open(name, object_store).await.unwrap())
}

async fn create_test_vector_index(db: &Arc<slatedb::Db>, index_name: &str) -> VectorIndex<Cosine> {
    let index = VectorIndex::<Cosine>::new(index_name);
    let txn = db.begin(IsolationLevel::Snapshot).unwrap();
    index
        .create(&txn, VectorIndexConfig::new(index_name, "embedding", 2))
        .await
        .unwrap();
    txn.commit().await.unwrap();
    index
}

/// Builds canonical test cache state under the cache's configured layer limit.
fn cached_neighbor_set<D: Distance>(
    cache: &MutationOpCache<D>,
    layer: u16,
    owner: NodeId,
    nodes: Vec<NodeId>,
) -> NeighborSet {
    NeighborSet::try_from_canonical(owner, cache.degree_limit(layer), nodes).unwrap()
}

/// Builds a canonical standalone set for delta-planning unit tests.
fn canonical_neighbor_set(owner: NodeId, nodes: Vec<NodeId>) -> NeighborSet {
    let degree_limit = NeighborDegreeLimit::try_new(nodes.len().max(1)).unwrap();
    NeighborSet::try_from_canonical(owner, degree_limit, nodes).unwrap()
}

fn cached_current_neighbors<D: Distance>(
    cache: &MutationOpCache<D>,
    layer: u16,
    node_id: NodeId,
) -> Option<&[NodeId]> {
    cache
        .neighbor(MutationOpCache::<D>::node_row_id(layer, node_id))
        .map(|cached| match cached.current() {
            NeighborRowValue::KnownAbsent => &[][..],
            NeighborRowValue::Present(neighbors) => neighbors.as_slice(),
        })
}

fn cached_original_neighbors<D: Distance>(
    cache: &MutationOpCache<D>,
    layer: u16,
    node_id: NodeId,
) -> Option<&[NodeId]> {
    cache
        .neighbor(MutationOpCache::<D>::node_row_id(layer, node_id))
        .and_then(|cached| cached.original())
        .map(|original| match original {
            NeighborRowValue::KnownAbsent => &[][..],
            NeighborRowValue::Present(neighbors) => neighbors.as_slice(),
        })
}

fn install_clean_test_neighbors<D: Distance>(
    cache: &mut MutationOpCache<D>,
    layer: u16,
    node_id: NodeId,
    nodes: Vec<NodeId>,
) {
    let neighbors = cached_neighbor_set(cache, layer, node_id, nodes);
    cache.install_loaded_neighbor(
        MutationOpCache::<D>::node_row_id(layer, node_id),
        NeighborRowValue::Present(neighbors),
    );
}

fn install_dirty_test_neighbors<D: Distance>(
    cache: &mut MutationOpCache<D>,
    layer: u16,
    node_id: NodeId,
    original: Vec<NodeId>,
    current: Vec<NodeId>,
) {
    install_clean_test_neighbors(cache, layer, node_id, original);
    let current = cached_neighbor_set(cache, layer, node_id, current);
    cache
        .stage_loaded_neighbor(
            MutationOpCache::<D>::node_row_id(layer, node_id),
            NeighborRowValue::Present(current),
        )
        .unwrap();
}

#[test]
fn simhash_cache_is_bound_once_to_the_handle_dimension() {
    let index = VectorIndex::<Cosine>::new("cached-simhasher");
    let first = index.simhash_cache(32).unwrap();
    let second = index.simhash_cache(32).unwrap();

    assert!(std::ptr::eq(first, second));
    assert!(std::ptr::eq(first.simhasher(), second.simhasher()));
    assert!(matches!(
        index.simhash_cache(64),
        Err(HelixDbError::InvariantViolation(message))
            if message.contains("dimension changed within one handle")
    ));
}

#[tokio::test]
async fn create_and_reopen_reject_invalid_physical_config_before_index_work() {
    let db = test_inner_db("invalid_physical_vector_config").await;
    let index = VectorIndex::<Cosine>::new("invalid-config");

    let txn = db.begin(IsolationLevel::Snapshot).unwrap();
    let error = index
        .create(
            &txn,
            VectorIndexConfig::new("invalid-config", "embedding", 0),
        )
        .await
        .unwrap_err();
    assert!(matches!(
        error,
        HelixDbError::InvalidVectorConfig(VectorConfigError::Dimension(
            VectorDimensionError::ZeroDimension
        ))
    ));
    let metadata_key = index.vector_key(VectorKey::IndexMetadata(VectorIndexMetadataKey::new(
        index.id(),
    )));
    assert!(txn.get(&metadata_key).await.unwrap().is_none());

    let corrupt_metadata =
        VectorIndexMetadata::new(VectorIndexConfig::new("invalid-config", "embedding", 0));
    txn.put(metadata_key, encode_metadata(&corrupt_metadata))
        .unwrap();
    txn.commit().await.unwrap();

    let read_txn = db.begin(IsolationLevel::Snapshot).unwrap();
    assert!(matches!(
        index.get_metadata(&read_txn).await,
        Err(HelixDbError::InvalidVectorConfig(
            VectorConfigError::Dimension(VectorDimensionError::ZeroDimension)
        ))
    ));
    drop(read_txn);

    let contradictory_index = VectorIndex::<Cosine>::new("contradictory-metadata");
    let mut contradictory_metadata = VectorIndexMetadata::new(VectorIndexConfig::new(
        contradictory_index.name(),
        "embedding",
        2,
    ));
    contradictory_metadata.max_layer = 1;
    let contradictory_key = contradictory_index.vector_key(VectorKey::IndexMetadata(
        VectorIndexMetadataKey::new(contradictory_index.id()),
    ));
    let write_txn = db.begin(IsolationLevel::Snapshot).unwrap();
    write_txn
        .put(contradictory_key, encode_metadata(&contradictory_metadata))
        .unwrap();
    write_txn.commit().await.unwrap();

    let read_txn = db.begin(IsolationLevel::Snapshot).unwrap();
    assert!(matches!(
        contradictory_index.get_metadata(&read_txn).await,
        Err(HelixDbError::InvalidVectorConfig(
            VectorConfigError::MissingEntryPointForPopulatedLayer { max_layer: 1 }
        ))
    ));
}

async fn insert_test_vector(
    db: &Arc<slatedb::Db>,
    index: &VectorIndex<Cosine>,
    node_id: NodeId,
    vector: &[f32],
) {
    let txn = db.begin(IsolationLevel::Snapshot).unwrap();
    index.insert(&txn, node_id, vector).await.unwrap();
    txn.commit().await.unwrap();
}

fn cosine_test_item(vector: &[f32]) -> Item<'_, Cosine> {
    let vector = UnalignedVector::from_slice(vector);
    Item::<Cosine> {
        header: Cosine::new_header(&vector),
        vector,
    }
}

#[tokio::test]
async fn get_item_rejects_a_stored_row_outside_the_validated_dimension() {
    let db = test_inner_db("stored_vector_dimension_mismatch").await;
    let index = create_test_vector_index(&db, "dimension-bound").await;
    insert_test_vector(&db, &index, 1, &[1.0, 2.0]).await;

    let txn = db.begin(IsolationLevel::Snapshot).unwrap();
    let (vector_key, _) = index
        .resolve_required_canonical_vector_key_counted(
            &txn,
            1,
            "corrupting a vector row in a decoder regression test",
        )
        .await
        .unwrap();
    let measured = MeasuredVectorTransaction::new(&txn);
    VectorWriteRows::new(&measured, index.row_keyspace())
        .put_canonical_vector(
            &vector_key,
            encode_item(&cosine_test_item(&[1.0, 2.0, 3.0])),
        )
        .unwrap();

    assert!(matches!(
        index.get_item(&txn, 1).await,
        Err(HelixDbError::InvalidVectorItem(
            crate::search::vector::VectorItemDecodeError::DimensionMismatch {
                expected: 2,
                actual: 3,
            }
        ))
    ));
}

fn assert_cosine_items_match(expected: &Item<'_, Cosine>, actual: &Item<'_, Cosine>) {
    assert!(
        Cosine::distance(expected, actual) < 1e-6,
        "expected matching item, distance was {}",
        Cosine::distance(expected, actual)
    );
}

#[tokio::test]
async fn test_scripted_layers_drive_exact_inserted_graph_levels() {
    let db = test_inner_db("scripted_layers_drive_exact_inserted_graph_levels").await;
    let index = VectorIndex::<Cosine>::new("scripted_layers_drive_exact_inserted_graph_levels")
        .with_scripted_layers(vec![0, 1, 3])
        .unwrap();

    let txn = db.begin(IsolationLevel::Snapshot).unwrap();
    index
        .create(&txn, VectorIndexConfig::new(index.name(), "embedding", 2))
        .await
        .unwrap();
    txn.commit().await.unwrap();

    insert_test_vector(&db, &index, 10, &[1.0, 0.0]).await;
    insert_test_vector(&db, &index, 11, &[0.0, 1.0]).await;
    insert_test_vector(&db, &index, 12, &[0.5, 0.5]).await;

    let txn = db.begin(IsolationLevel::Snapshot).unwrap();
    let measured = MeasuredVectorTransaction::new(&txn);
    let metadata = index.get_metadata(&txn).await.unwrap().unwrap();
    assert_eq!(metadata.entry_point, Some(12));
    assert_eq!(metadata.max_layer, 3);

    for node_id in [10, 11, 12] {
        let upper_vector_key = index.vector_key(VectorKey::UpperVector(VectorUpperVectorKey::new(
            index.id(),
            node_id,
        )));
        assert_eq!(
            txn.get(upper_vector_key).await.unwrap().is_some(),
            node_id > 10
        );
    }

    assert_eq!(
        index
            .get_entry_candidate_layer(&measured, 10)
            .await
            .unwrap(),
        Some(0)
    );
    assert_eq!(
        index
            .get_entry_candidate_layer(&measured, 11)
            .await
            .unwrap(),
        Some(1)
    );
    assert_eq!(
        index
            .get_entry_candidate_layer(&measured, 12)
            .await
            .unwrap(),
        Some(3)
    );
}

#[tokio::test]
async fn measured_known_fresh_insert_reports_a_complete_hnsw_write_set() {
    let db = test_inner_db("measured_known_fresh_insert_replays_write_set").await;
    let index =
        create_test_vector_index(&db, "measured_known_fresh_insert_replays_write_set_idx").await;

    let seed_txn = db.begin(IsolationLevel::Snapshot).unwrap();
    let seed = index
        .insert_known_fresh_at_layer_measured(&seed_txn, 1, &[1.0, 0.0], 0)
        .await
        .unwrap();
    assert!(seed.operations() > 0);
    assert!(seed.encoded_bytes() > 0);
    seed_txn.commit().await.unwrap();
    let planning_txn = db.begin(IsolationLevel::Snapshot).unwrap();
    let planned = index
        .insert_known_fresh_at_layer_measured(&planning_txn, 2, &[0.0, 1.0], 2)
        .await
        .unwrap();
    assert!(planned.operations() > seed.operations());
    assert!(planned.encoded_bytes() > seed.encoded_bytes());
    planning_txn.rollback();

    let replay_txn = db.begin(IsolationLevel::Snapshot).unwrap();
    let replayed = index
        .insert_known_fresh_at_layer_measured(&replay_txn, 2, &[0.0, 1.0], 2)
        .await
        .unwrap();
    assert_eq!(replayed, planned);
    replay_txn.commit().await.unwrap();

    let read = db.begin(IsolationLevel::Snapshot).unwrap();
    assert!(index.get_item(&read, 1).await.unwrap().is_some());
    assert!(index.get_item(&read, 2).await.unwrap().is_some());
    assert_eq!(
        index.get_metadata(&read).await.unwrap().unwrap().max_layer,
        2
    );
}

/// Proves an upsert commits what an explicit delete then insert commits,
/// in one write set that skips the rows the replacement restores: the
/// node's layer-0 row ends empty, as it began, so only the composition,
/// whose delete flushed before its insert, writes it.
#[tokio::test]
async fn measured_upsert_commits_what_delete_then_insert_commits() {
    let mut committed = Vec::new();
    let mut measurements = Vec::new();
    for compose in [false, true] {
        let db = test_inner_db(&format!("measured_upsert_composition_{compose}")).await;
        let index = create_test_vector_index(&db, "measured_upsert_composition_idx").await;
        let seed_txn = db.begin(IsolationLevel::Snapshot).unwrap();
        index
            .stage_known_fresh_at_layer(
                &MeasuredVectorTransaction::new(&seed_txn),
                1,
                &[1.0, 0.0],
                2,
                crate::search::vector::hnsw::mutation::FreshVectorBuildProof::for_test(),
            )
            .await
            .unwrap();
        seed_txn.commit().await.unwrap();

        let txn = db.begin(IsolationLevel::Snapshot).unwrap();
        let measured = MeasuredVectorTransaction::new(&txn);
        if compose {
            index.stage_delete(&measured, 1).await.unwrap();
            index
                .stage_known_fresh_at_layer(
                    &measured,
                    1,
                    &[0.0, 1.0],
                    0,
                    crate::search::vector::hnsw::mutation::FreshVectorBuildProof::for_test(),
                )
                .await
                .unwrap();
        } else {
            index
                .stage_upsert_at_layer(&measured, 1, &[0.0, 1.0], 0)
                .await
                .unwrap();
        }
        measurements.push(measured.measurement().unwrap());
        txn.commit().await.unwrap();

        let mut rows = Vec::new();
        let mut scan = db.scan::<std::ops::RangeFull>(..).await.unwrap();
        while let Some(row) = scan.next().await.unwrap() {
            rows.push((row.key, row.value));
        }
        committed.push(rows);
    }
    assert_eq!(committed[0], committed[1]);
    assert_eq!(
        measurements[0].operations() + 1,
        measurements[1].operations(),
        "{measurements:?}"
    );
}

#[test]
fn test_handle_modes_scopes_and_candidate_ordering_contracts() {
    let scope = DataScope::Tenant(
        crate::encoding::keys::scope::TenantId::from_ulid_str("0000000000000000000000000A")
            .unwrap(),
    );
    let scoped = VectorIndex::<Cosine>::new_scoped("scoped", scope);
    let physical = scoped.vector_key(VectorKey::TxnGuard(VectorTxnGuardKey::new(scoped.id())));
    assert!(scoped.strip_physical_key(&physical).is_ok());
    assert!(scoped.strip_physical_key(b"outside-tenant").is_err());

    let store = Arc::new(VectorMemoryStore::new(
        DataScope::LegacyUnscoped,
        index_id_from_name("modes"),
        u64::MAX,
    ));
    let managed_read = VectorIndex::<Cosine>::new("modes")
        .with_managed_read_cache(
            Arc::clone(&store),
            Arc::new(VectorMemoryPendingDirtyRows::default()),
        )
        .unwrap();
    assert!(!managed_read.is_memory_node_dirty(1));
    assert!(!managed_read.is_memory_upper_neighbors_dirty(1, 1));
    let wrong_store = Arc::new(VectorMemoryStore::new(
        scope,
        index_id_from_name("modes"),
        u64::MAX,
    ));
    assert!(matches!(
        VectorIndex::<Cosine>::new("modes").with_managed_read_cache(
            wrong_store,
            Arc::new(VectorMemoryPendingDirtyRows::default()),
        ),
        Err(crate::search::vector::VectorGenerationValidationError::CacheIdentityMismatch)
    ));

    let close = Candidate::try_new(1, 1.0).unwrap();
    let far = Candidate::try_new(2, 2.0).unwrap();
    let same_distance = Candidate::try_new(3, 1.0).unwrap();
    assert!(far > close);
    assert!(same_distance > close);
    assert_eq!(close.partial_cmp(&far), Some(std::cmp::Ordering::Less));
    assert!(Candidate::try_new(4, f32::NAN).is_err());
    assert!(Candidate::try_new(4, f32::INFINITY).is_err());
    assert!(Candidate::try_new(4, -1.0).is_err());
    assert_eq!(
        VectorFetchReadStats {
            simhash_reads: 2,
            vector_reads: 3,
            simhash_multi_get_calls: 1,
            simhash_fetch_ns: 4,
        }
        .total_reads(),
        5
    );
}

#[tokio::test]
async fn test_public_index_lifecycle_covers_errors_search_stats_and_drop() {
    let db = test_inner_db("public_vector_index_lifecycle").await;
    let index = VectorIndex::<Cosine>::new("public_vector_index_lifecycle_idx");
    let params = SearchParams::new(3).unwrap().with_ef(8).unwrap();

    let txn = db.begin(IsolationLevel::Snapshot).unwrap();
    assert!(index.get_metadata(&txn).await.unwrap().is_none());
    assert!(matches!(
        index.search(&txn, &[1.0, 0.0], &params).await,
        Err(HelixDbError::IndexNotFound(_))
    ));
    assert!(matches!(
        index.search_with_stats(&txn, &[1.0, 0.0], &params).await,
        Err(HelixDbError::IndexNotFound(_))
    ));
    assert!(matches!(
        index.insert(&txn, 1, &[1.0, 0.0]).await,
        Err(HelixDbError::IndexNotFound(_))
    ));
    assert!(matches!(
        index.delete(&txn, 1).await,
        Err(HelixDbError::IndexNotFound(_))
    ));
    assert!(index
        .create(
            &txn,
            VectorIndexConfig::new("different-name", "embedding", 2),
        )
        .await
        .is_err());
    index
        .create(&txn, VectorIndexConfig::new(index.name(), "embedding", 2))
        .await
        .unwrap();
    assert!(matches!(
        index
            .create(&txn, VectorIndexConfig::new(index.name(), "embedding", 2),)
            .await,
        Err(HelixDbError::IndexAlreadyExists(_))
    ));
    assert!(index
        .search(&txn, &[1.0, 0.0], &params)
        .await
        .unwrap()
        .is_empty());
    let (empty, empty_stats) = index
        .search_with_stats(&txn, &[1.0, 0.0], &params)
        .await
        .unwrap();
    assert!(empty.is_empty());
    assert_eq!(empty_stats.expansion_steps, 0);
    assert_eq!(empty_stats.txn_get_total, 0);
    assert!(matches!(
        index.search(&txn, &[1.0], &params).await,
        Err(HelixDbError::InvalidDimension {
            expected: 2,
            got: 1,
        })
    ));
    assert!(matches!(
        index.search_with_stats(&txn, &[1.0], &params).await,
        Err(HelixDbError::InvalidDimension {
            expected: 2,
            got: 1,
        })
    ));
    assert!(matches!(
        index.insert(&txn, 1, &[1.0]).await,
        Err(HelixDbError::InvalidDimension {
            expected: 2,
            got: 1,
        })
    ));
    assert!(matches!(
        index.insert(&txn, 1, &[f32::NAN, 0.0]).await,
        Err(HelixDbError::InvalidVectorComponent { index: 0 })
    ));
    assert!(matches!(
        index.search(&txn, &[0.0, f32::INFINITY], &params).await,
        Err(HelixDbError::InvalidVectorComponent { index: 1 })
    ));
    assert!(matches!(
        index
            .search_with_stats(&txn, &[f32::NEG_INFINITY, 0.0], &params)
            .await,
        Err(HelixDbError::InvalidVectorComponent { index: 0 })
    ));
    assert!(matches!(
        index.insert(&txn, 1, &[0.0, 0.0]).await,
        Err(HelixDbError::ZeroNormCosineVector)
    ));
    assert!(matches!(
        index.search(&txn, &[0.0, 0.0], &params).await,
        Err(HelixDbError::ZeroNormCosineVector)
    ));
    index.delete(&txn, 999).await.unwrap();
    txn.commit().await.unwrap();

    insert_test_vector(&db, &index, 1, &[1.0, 0.0]).await;
    insert_test_vector(&db, &index, 2, &[0.0, 1.0]).await;
    insert_test_vector(&db, &index, 3, &[0.8, 0.2]).await;
    let txn = db.begin(IsolationLevel::Snapshot).unwrap();
    assert!(index.get_item(&txn, 999).await.unwrap().is_none());
    let (results, stats) = index
        .search_with_stats(&txn, &[1.0, 0.0], &params)
        .await
        .unwrap();
    assert!(!results.is_empty());
    assert_eq!(results[0].entity_id(), 1);
    assert!(stats.expansion_steps > 0);
    assert!(SearchParams::new(0).is_err());
    drop(txn);

    let txn = db.begin(IsolationLevel::Snapshot).unwrap();
    let metadata_key = index.vector_key(VectorKey::IndexMetadata(VectorIndexMetadataKey::new(
        index.id(),
    )));
    txn.put(&metadata_key, bytes::Bytes::from_static(b"malformed"))
        .unwrap();
    assert!(matches!(
        index.get_metadata(&txn).await,
        Err(HelixDbError::Encoding(_))
    ));
    drop(txn);

    let txn = db.begin(IsolationLevel::Snapshot).unwrap();
    index.delete(&txn, 2).await.unwrap();
    index.delete(&txn, 2).await.unwrap();
    txn.put(
        index.vector_key(VectorKey::MemoryPrefix(VectorMemoryPrefixKey::new(
            index.id(),
        ))),
        bytes::Bytes::from_static(b"hot"),
    )
    .unwrap();
    txn.put(
        index.vector_key(VectorKey::L0Prefix(VectorL0PrefixKey::new(index.id()))),
        bytes::Bytes::from_static(b"l0"),
    )
    .unwrap();
    index.drop(&txn).await.unwrap();
    index.drop(&txn).await.unwrap();
    txn.commit().await.unwrap();

    let txn = db.begin(IsolationLevel::Snapshot).unwrap();
    assert!(index.get_metadata(&txn).await.unwrap().is_none());
    assert!(index.get_item(&txn, 1).await.unwrap().is_none());
}

#[tokio::test]
async fn test_phase0_public_result_and_io_baseline() {
    let db = test_inner_db("phase0_public_result_and_io_baseline").await;
    let index = VectorIndex::<Cosine>::new("phase0_public_result_and_io_baseline_idx")
        .with_scripted_layers(vec![0, 1, 2, 0])
        .unwrap()
        .with_search_seed(0x5EED);
    let txn = db.begin(IsolationLevel::Snapshot).unwrap();
    index
        .create(
            &txn,
            VectorIndexConfig::new(index.name(), "embedding", 2)
                .with_m(4)
                .with_m0(8)
                .with_ef_construction(16),
        )
        .await
        .unwrap();
    txn.commit().await.unwrap();

    for (node_id, vector) in [
        (1, [1.0, 0.0]),
        (2, [0.0, 1.0]),
        (3, [-1.0, 0.0]),
        (4, [0.0, -1.0]),
    ] {
        insert_test_vector(&db, &index, node_id, &vector).await;
    }

    let txn = db.begin(IsolationLevel::Snapshot).unwrap();
    let params = SearchParams::new(4)
        .unwrap()
        .with_ef(16)
        .unwrap()
        .with_simhash_mode(SimHashMode::Off)
        .with_pre_simhash_sampling_ratio(1.0)
        .unwrap();
    let (results, stats) = index
        .search_with_stats(&txn, &[1.0, 0.0], &params)
        .await
        .unwrap();
    let plain_results = index.search(&txn, &[1.0, 0.0], &params).await.unwrap();

    assert_eq!(
        plain_results
            .iter()
            .map(|result| (result.entity_id(), result.score().get().to_bits()))
            .collect::<Vec<_>>(),
        results
            .iter()
            .map(|result| (result.entity_id(), result.score().get().to_bits()))
            .collect::<Vec<_>>()
    );

    assert_eq!(
        results
            .iter()
            .map(|result| (result.entity_id(), result.score().get().to_bits()))
            .collect::<Vec<_>>(),
        vec![
            (1, 0.0f32.to_bits()),
            (2, 0.5f32.to_bits()),
            (4, 0.5f32.to_bits()),
            (3, 1.0f32.to_bits()),
        ]
    );
    assert_eq!(stats.expansion_steps, 4);
    assert_eq!(stats.neighbors_examined, 12);
    assert_eq!(stats.vectors_loaded, 3);
    assert_eq!(stats.distance_computations, 4);
    assert_eq!(stats.txn_get_total, 12);
    assert_eq!(stats.txn_get_neighbors, 4);
    assert_eq!(stats.txn_get_simhash_filter, 0);
    assert_eq!(stats.txn_get_simhash_key_derivation, 4);
    assert_eq!(stats.txn_get_simhash, 4);
    assert_eq!(stats.txn_get_vectors, 4);
    assert_eq!(stats.txn_multi_get_calls_total, 3);
    assert_eq!(stats.txn_multi_get_calls_simhash_filter, 0);
    assert_eq!(stats.txn_multi_get_calls_simhash_key_derivation, 2);
    assert_eq!(stats.txn_multi_get_calls_simhash, 2);
    assert_eq!(stats.txn_multi_get_calls_vectors, 1);
    assert_eq!(
        stats.txn_get_total,
        stats
            .txn_get_neighbors
            .saturating_add(stats.txn_get_simhash)
            .saturating_add(stats.txn_get_vectors)
    );
    assert_eq!(
        stats.txn_multi_get_calls_total,
        stats
            .txn_multi_get_calls_simhash
            .saturating_add(stats.txn_multi_get_calls_vectors)
    );
}

#[tokio::test]
async fn test_layer0_search_modes_cover_sampling_filtering_and_adaptive_bypass() {
    let db = test_inner_db("layer0_search_modes").await;
    let index = VectorIndex::<Cosine>::new("layer0_search_modes_idx");
    let txn = db.begin(IsolationLevel::Snapshot).unwrap();
    index
        .create(
            &txn,
            VectorIndexConfig::new(index.name(), "embedding", 2)
                .with_m(8)
                .with_m0(16)
                .with_ef_construction(32)
                .with_simhash_threshold(0)
                .with_sampling_ratio(0.5),
        )
        .await
        .unwrap();
    for offset in 0..32u64 {
        let angle = (offset as f32) * std::f32::consts::TAU / 32.0;
        index
            .insert_with_contract(
                &txn,
                offset + 1,
                &[angle.cos(), angle.sin()],
                VectorInsertContract::ProvenFresh(
                    crate::search::vector::hnsw::mutation::FreshVectorBuildProof::for_test(),
                ),
            )
            .await
            .unwrap();
    }
    txn.commit().await.unwrap();

    let txn = db.begin(IsolationLevel::Snapshot).unwrap();
    let (off_results, off_stats) = index
        .search_with_stats(
            &txn,
            &[1.0, 0.0],
            &SearchParams::new(5)
                .unwrap()
                .with_ef(16)
                .unwrap()
                .with_simhash_mode(SimHashMode::Off)
                .with_pre_simhash_sampling_ratio(1.0)
                .unwrap(),
        )
        .await
        .unwrap();
    assert!(!off_results.is_empty());
    assert_eq!(off_stats.simhash_examined, 0);
    assert_eq!(off_stats.txn_get_simhash_filter, 0);
    assert_eq!(off_stats.simhash_filtered, 0);
    assert!(off_stats.expansion_steps > 0);

    let (always_results, always_stats) = index
        .search_with_stats(
            &txn,
            &[1.0, 0.0],
            &SearchParams::new(5)
                .unwrap()
                .with_ef(16)
                .unwrap()
                .with_simhash_mode(SimHashMode::Always)
                .with_pre_simhash_sampling_ratio(1.0)
                .unwrap()
                .with_simhash_sampling_ratio(0.0)
                .unwrap(),
        )
        .await
        .unwrap();
    assert!(!always_results.is_empty());
    assert!(always_stats.simhash_examined > 0);
    assert!(always_stats.simhash_passed_before_sampling > 0);
    assert_eq!(always_stats.avg_active_simhash_threshold, 0.0);

    let (fixed_exhaustive_results, fixed_exhaustive_stats) = index
        .search_with_stats(
            &txn,
            &[1.0, 0.0],
            &SearchParams::new(5)
                .unwrap()
                .with_ef(16)
                .unwrap()
                .with_simhash_mode(SimHashMode::Always)
                .with_pre_simhash_sampling_ratio(1.0)
                .unwrap()
                .with_simhash_sampling_ratio(1.0)
                .unwrap(),
        )
        .await
        .unwrap();
    assert_eq!(
        fixed_exhaustive_results
            .iter()
            .map(|result| result.entity_id())
            .collect::<Vec<_>>(),
        off_results
            .iter()
            .map(|result| result.entity_id())
            .collect::<Vec<_>>()
    );

    let (adaptive_results, adaptive_stats) = index
        .search_with_stats(
            &txn,
            &[0.0, 1.0],
            &SearchParams::new(5)
                .unwrap()
                .with_ef(16)
                .unwrap()
                .with_simhash_mode(SimHashMode::Adaptive)
                .with_pre_simhash_sampling_ratio(0.25)
                .unwrap()
                .with_simhash_sampling_ratio(0.5)
                .unwrap()
                .with_simhash_failure_prob(0.5)
                .unwrap()
                .with_simhash_bypass_tuning(1, 1, 1.0, 1)
                .unwrap(),
        )
        .await
        .unwrap();
    assert!(!adaptive_results.is_empty());
    assert!(adaptive_stats.expansion_steps > 0);
    assert!(adaptive_stats.txn_get_total > 0);
    assert!(adaptive_stats.avg_effective_beam_len >= 1.0);
    assert!(adaptive_stats.simhash_bypass_expansions > 0);

    for stats in [
        &off_stats,
        &always_stats,
        &fixed_exhaustive_stats,
        &adaptive_stats,
    ] {
        assert_eq!(
            stats.txn_get_simhash,
            stats
                .txn_get_simhash_filter
                .saturating_add(stats.txn_get_simhash_key_derivation)
        );
        assert_eq!(
            stats.txn_multi_get_calls_simhash,
            stats
                .txn_multi_get_calls_simhash_filter
                .saturating_add(stats.txn_multi_get_calls_simhash_key_derivation)
        );
        assert_eq!(
            stats.simhash_fetch_ns,
            stats
                .simhash_fetch_ns_filter
                .saturating_add(stats.simhash_fetch_ns_key_derivation)
        );
    }
}

#[tokio::test]
async fn non_angular_metric_disables_filter_phase_without_disabling_sampling_policy() {
    let db = test_inner_db("euclidean_filter_policy_disabled").await;
    let index = VectorIndex::<Euclidean>::new("euclidean_filter_policy_disabled_idx");
    let txn = db.begin(IsolationLevel::Snapshot).unwrap();
    index
        .create(
            &txn,
            VectorIndexConfig::new(index.name(), "embedding", 2)
                .with_simhash_threshold(64)
                .with_sampling_ratio(0.5),
        )
        .await
        .unwrap();
    for node_id in 1..=24 {
        index
            .insert(&txn, node_id, &[node_id as f32, 1.0])
            .await
            .unwrap();
    }
    txn.commit().await.unwrap();

    let txn = db.begin(IsolationLevel::Snapshot).unwrap();
    let (results, stats) = index
        .search_with_stats(
            &txn,
            &[1.0, 1.0],
            &SearchParams::new(5)
                .unwrap()
                .with_ef(16)
                .unwrap()
                .with_simhash_mode(SimHashMode::Always)
                .with_pre_simhash_sampling_ratio(1.0)
                .unwrap(),
        )
        .await
        .unwrap();
    assert!(!results.is_empty());
    assert_eq!(stats.txn_get_simhash_filter, 0);
    assert_eq!(stats.simhash_examined, 0);
    assert_eq!(stats.simhash_filtered, 0);
    assert_eq!(stats.avg_active_sampling_ratio, 0.5);
}

#[tokio::test]
async fn unchanged_canonical_neighbors_flush_without_row_or_reverse_writes() {
    let db = test_inner_db("unchanged_neighbors_have_no_writes").await;
    let txn = db.begin(IsolationLevel::Snapshot).unwrap();
    let measured = MeasuredVectorTransaction::new(&txn);
    let index = VectorIndex::<Cosine>::new("embeddings");
    let key = (0, 99);
    let neighbors = canonical_neighbor_set(key.1, vec![2, 4, 8]);
    let mut mutation_cache = MutationOpCache::<Cosine>::default();
    let row = MutationOpCache::<Cosine>::node_row_id(key.0, key.1);
    mutation_cache.install_loaded_neighbor(row, NeighborRowValue::Present(neighbors.clone()));
    mutation_cache
        .stage_loaded_neighbor(row, NeighborRowValue::Present(neighbors))
        .unwrap();

    index
        .flush_one_cached_neighbor(&measured, &mut mutation_cache, row, false)
        .await
        .unwrap();

    assert_eq!(measured.measurement().unwrap().operations(), 0);
    assert_eq!(measured.measurement().unwrap().encoded_bytes(), 0);
}

#[tokio::test]
async fn failed_neighbor_flush_retains_dirty_state_for_exact_retry() {
    let db = test_inner_db("failed_neighbor_flush_retries_exactly").await;
    let txn = db.begin(IsolationLevel::Snapshot).unwrap();
    let measured = MeasuredVectorTransaction::new(&txn);
    let index = VectorIndex::<Cosine>::new("embeddings");
    let row = MutationOpCache::<Cosine>::node_row_id(0, 99);
    let mut mutation_cache = MutationOpCache::<Cosine>::default();
    install_dirty_test_neighbors(&mut mutation_cache, 0, 99, vec![2], vec![3]);

    measured.fail_next_write();
    assert!(index
        .flush_one_cached_neighbor(&measured, &mut mutation_cache, row, false)
        .await
        .is_err());
    assert_eq!(
        cached_original_neighbors(&mutation_cache, 0, 99),
        Some(&[2][..])
    );
    assert_eq!(
        cached_current_neighbors(&mutation_cache, 0, 99),
        Some(&[3][..])
    );
    assert_eq!(mutation_cache.oldest_dirty_neighbor(), Some(row));
    assert_eq!(measured.measurement().unwrap().operations(), 0);

    index
        .flush_one_cached_neighbor(&measured, &mut mutation_cache, row, false)
        .await
        .unwrap();
    assert_eq!(mutation_cache.oldest_dirty_neighbor(), None);
    assert_eq!(measured.measurement().unwrap().operations(), 3);

    index
        .flush_one_cached_neighbor(&measured, &mut mutation_cache, row, false)
        .await
        .unwrap();
    assert_eq!(measured.measurement().unwrap().operations(), 3);
}

#[tokio::test]
async fn test_stage_neighbors_preserves_first_original_snapshot() {
    let db = test_inner_db("stage_neighbors_preserves_original").await;
    let txn = db.begin(IsolationLevel::Snapshot).unwrap();
    let measured = MeasuredVectorTransaction::new(&txn);
    let index = VectorIndex::<Cosine>::new("embeddings");
    let key = (0, 42);
    let mut mutation_cache = MutationOpCache::<Cosine>::default();
    install_clean_test_neighbors(&mut mutation_cache, key.0, key.1, vec![1, 2]);

    index
        .stage_neighbors_for_mutation(&measured, key.0, key.1, &[1, 2, 3], &mut mutation_cache)
        .await
        .unwrap();
    index
        .stage_neighbors_for_mutation(&measured, key.0, key.1, &[3, 4], &mut mutation_cache)
        .await
        .unwrap();

    assert_eq!(
        cached_original_neighbors(&mutation_cache, key.0, key.1),
        Some([1, 2].as_slice())
    );
    assert_eq!(
        cached_current_neighbors(&mutation_cache, key.0, key.1),
        Some([3, 4].as_slice())
    );
}

#[tokio::test]
async fn staging_neighbors_canonicalizes_order_and_rejects_invalid_sets_without_writes() {
    let db = test_inner_db("stage_neighbors_validates_canonical_set").await;
    let txn = db.begin(IsolationLevel::Snapshot).unwrap();
    let measured = MeasuredVectorTransaction::new(&txn);
    let index = VectorIndex::<Cosine>::new("embeddings");
    let mut mutation_cache = MutationOpCache::<Cosine>::with_degree_limits(2, 1).unwrap();

    let unloaded = index
        .stage_neighbors_for_mutation(&measured, 0, 42, &[3, 2], &mut mutation_cache)
        .await
        .unwrap_err();
    assert!(
        matches!(unloaded, HelixDbError::InvariantViolation(message) if message.contains("unloaded"))
    );

    index
        .stage_new_neighbors_for_mutation(&measured, 0, 42, &[3, 2], &mut mutation_cache)
        .await
        .unwrap();
    assert_eq!(
        cached_current_neighbors(&mutation_cache, 0, 42),
        Some([2, 3].as_slice())
    );

    for (layer, owner, invalid) in [(0, 42, vec![2, 2]), (0, 42, vec![42]), (1, 42, vec![2, 3])] {
        let error = index
            .stage_neighbors_for_mutation(&measured, layer, owner, &invalid, &mut mutation_cache)
            .await
            .unwrap_err();
        assert!(matches!(error, HelixDbError::InvariantViolation(_)));
    }

    assert_eq!(measured.measurement().unwrap().operations(), 0);
    assert_eq!(measured.measurement().unwrap().encoded_bytes(), 0);
}

#[test]
fn test_clean_neighbor_cache_entry_evicts_without_original_snapshot() {
    let index = VectorIndex::<Cosine>::new("embeddings");
    let key = (0, 42);
    let mut mutation_cache = MutationOpCache::<Cosine>::default();
    install_clean_test_neighbors(&mut mutation_cache, key.0, key.1, vec![1, 2]);

    assert!(index.evict_oldest_clean_neighbor(&mut mutation_cache));
    let row = MutationOpCache::<Cosine>::node_row_id(key.0, key.1);
    assert!(!mutation_cache.contains_neighbor(row));
    assert_eq!(mutation_cache.oldest_dirty_neighbor(), None);
}

#[test]
fn test_select_layer0_neighbor_prefetch_targets_respects_minimum_and_budget() {
    let single_admitted = vec![(5u64, 0.2)];
    let empty_cache = HashMap::new();
    let empty_prefetched = HashMap::new();

    let skipped = search::select_layer0_neighbor_prefetch_targets(
        &single_admitted,
        &empty_cache,
        &empty_prefetched,
        8,
    );
    assert!(skipped.is_empty());

    let admitted = vec![(5u64, 0.2), (2u64, 0.1), (8u64, 0.4)];
    let budget_limited = search::select_layer0_neighbor_prefetch_targets(
        &admitted,
        &empty_cache,
        &empty_prefetched,
        1,
    );

    assert_eq!(budget_limited, vec![2u64]);
}

#[tokio::test]
async fn test_resolve_canonical_key_missing_simhash_is_invariant_violation() {
    let db = test_inner_db("resolve_missing_simhash_invariant").await;
    let index = VectorIndex::<Cosine>::new("resolve_missing_simhash_invariant_idx");
    let node_id = 91u64;
    let layer0_key =
        VectorKey::Layer0Neighbors(VectorLayer0NeighborsKey::new(index.id(), node_id)).to_bytes();

    let txn = db.begin(IsolationLevel::Snapshot).unwrap();
    txn.put(&layer0_key, bytes::Bytes::from_static(b"malformed"))
        .unwrap();
    txn.commit().await.unwrap();

    let txn = db.begin(IsolationLevel::Snapshot).unwrap();
    let err = index
        .resolve_canonical_vector_key_counted::<true>(
            &txn,
            node_id,
            "resolving canonical vector key in test",
        )
        .await
        .expect_err("expected missing simhash to fail when node exists");

    let err_debug = format!("{err:?}");
    let HelixDbError::InvariantViolation(message) = err else {
        panic!("expected InvariantViolation, got {err_debug}");
    };
    assert!(message.contains("missing simhash"));
    assert!(message.contains("node 91"));
}

#[tokio::test]
async fn test_insert_repairs_stale_metadata_entry_point() {
    let db = test_inner_db("insert_repairs_stale_metadata_entry_point").await;
    let index =
        create_test_vector_index(&db, "insert_repairs_stale_metadata_entry_point_idx").await;

    insert_test_vector(&db, &index, 1, &[1.0, 0.0]).await;
    insert_test_vector(&db, &index, 2, &[0.0, 1.0]).await;

    let txn = db.begin(IsolationLevel::Snapshot).unwrap();
    let mut metadata = index.get_metadata(&txn).await.unwrap().unwrap();
    metadata.entry_point = Some(9_999);
    metadata.max_layer = metadata.max_layer.max(1);
    {
        let measured = MeasuredVectorTransaction::new(&txn);
        index.update_metadata(&measured, &metadata).await.unwrap();
    }
    txn.commit().await.unwrap();

    insert_test_vector(&db, &index, 3, &[0.5, 0.5]).await;

    let txn = db.begin(IsolationLevel::Snapshot).unwrap();
    let repaired = index.get_metadata(&txn).await.unwrap().unwrap();
    let entry_point = repaired
        .entry_point
        .expect("entry point should be repaired");
    assert!(index.get_item(&txn, entry_point).await.unwrap().is_some());
    assert_eq!(repaired.count, 3);
}

#[tokio::test]
async fn test_insert_multiple_vectors_in_one_transaction_with_pending_write() {
    let db = test_inner_db("insert_multi_vectors_one_txn_pending_write").await;
    let index =
        create_test_vector_index(&db, "insert_multi_vectors_one_txn_pending_write_idx").await;

    let vectors = [
        [1.0f32, 0.0f32],
        [0.0f32, 1.0f32],
        [0.7f32, 0.3f32],
        [0.3f32, 0.7f32],
        [0.9f32, 0.1f32],
        [0.1f32, 0.9f32],
    ];

    let txn = db.begin(IsolationLevel::Snapshot).unwrap();
    txn.put(
        b"unrelated_pending_write",
        bytes::Bytes::from_static(b"value"),
    )
    .unwrap();
    for (idx, vector) in vectors.iter().enumerate() {
        index
            .insert(&txn, (idx + 1) as NodeId, vector)
            .await
            .unwrap();
    }
    txn.commit().await.unwrap();

    let txn = db.begin(IsolationLevel::Snapshot).unwrap();
    for node_id in 1..=vectors.len() as NodeId {
        assert!(index.get_item(&txn, node_id).await.unwrap().is_some());
    }

    let results = index
        .search(
            &txn,
            &[0.8, 0.2],
            &SearchParams::new(3).unwrap().with_ef(8).unwrap(),
        )
        .await
        .unwrap();
    assert!(!results.is_empty());
}

#[tokio::test]
async fn test_known_fresh_insert_adds_new_vector() {
    let db = test_inner_db("known_fresh_insert_adds_new_vector").await;
    let index = create_test_vector_index(&db, "known_fresh_insert_adds_new_vector_idx")
        .await
        .with_scripted_layers(vec![0])
        .expect("known-fresh contract uses one deterministic layer");

    let txn = db.begin(IsolationLevel::Snapshot).unwrap();
    index
        .insert_with_contract(
            &txn,
            1,
            &[1.0, 0.0],
            VectorInsertContract::ProvenFresh(
                crate::search::vector::hnsw::mutation::FreshVectorBuildProof::for_test(),
            ),
        )
        .await
        .unwrap();
    txn.commit().await.unwrap();

    let txn = db.begin(IsolationLevel::Snapshot).unwrap();
    let item = index
        .get_item(&txn, 1)
        .await
        .unwrap()
        .expect("known-fresh insert should persist the vector");
    assert_eq!(item.vector.to_vec(), vec![1.0, 0.0]);
    assert_eq!(index.get_metadata(&txn).await.unwrap().unwrap().count, 1);
    let measured = MeasuredVectorTransaction::new(&txn);
    assert_eq!(
        index.get_entry_candidate_layer(&measured, 1).await.unwrap(),
        Some(0)
    );
    assert_eq!(
        index.find_best_entry_candidate(&measured).await.unwrap(),
        Some((1, 0))
    );
}

#[tokio::test]
async fn test_upsert_insert_replaces_existing_vector() {
    let db = test_inner_db("upsert_insert_replaces_existing_vector").await;
    let index = create_test_vector_index(&db, "upsert_insert_replaces_existing_vector_idx").await;

    insert_test_vector(&db, &index, 1, &[1.0, 0.0]).await;
    insert_test_vector(&db, &index, 1, &[0.0, 1.0]).await;

    let txn = db.begin(IsolationLevel::Snapshot).unwrap();
    let item = index
        .get_item(&txn, 1)
        .await
        .unwrap()
        .expect("upsert should keep the replacement vector");
    assert_eq!(item.vector.to_vec(), vec![0.0, 1.0]);
    assert_eq!(index.get_metadata(&txn).await.unwrap().unwrap().count, 1);
}

/// Exhausts small layer assignments for entry deletion plus reinsertion.
#[tokio::test]
async fn test_upsert_entry_reconnects_layer0_for_every_layer_assignment() {
    let db = test_inner_db("upsert_entry_reconnects_layer0").await;
    for first_layer in 0..=2 {
        for fallback_layer in 0..=2 {
            for replacement_layer in 0..=2 {
                let name = format!(
                    "upsert-entry-reconnect-{first_layer}-{fallback_layer}-{replacement_layer}"
                );
                let index = VectorIndex::<Cosine>::new(&name)
                    .with_scripted_layers(vec![first_layer, fallback_layer, replacement_layer])
                    .unwrap();
                let create = db.begin(IsolationLevel::Snapshot).unwrap();
                index
                    .create(&create, VectorIndexConfig::new(&name, "embedding", 2))
                    .await
                    .unwrap();
                index.insert(&create, 0, &[1.0, 0.0]).await.unwrap();
                index.insert(&create, 1, &[0.0, 1.0]).await.unwrap();
                create.commit().await.unwrap();

                let replace = db.begin(IsolationLevel::Snapshot).unwrap();
                index.delete(&replace, 0).await.unwrap();
                index.insert(&replace, 0, &[-1.0, 0.0]).await.unwrap();
                replace.commit().await.unwrap();

                let read = db.snapshot().unwrap();
                let replacement_neighbors =
                    index.load_neighbors_layer0(read.as_ref(), 0).await.unwrap();
                let fallback_neighbors =
                    index.load_neighbors_layer0(read.as_ref(), 1).await.unwrap();
                assert!(
                    replacement_neighbors.contains(&1) && fallback_neighbors.contains(&0),
                    "entry replacement did not restore bidirectional layer-0 links for layers {first_layer}/{fallback_layer}/{replacement_layer}: replacement={replacement_neighbors:?}, fallback={fallback_neighbors:?}"
                );
                let results = index
                    .search(read.as_ref(), &[1.0, 0.0], &SearchParams::new(1).unwrap())
                    .await
                    .unwrap();
                assert_eq!(
                    results.first().map(|result| result.entity_id()),
                    Some(1),
                    "entry replacement lost the closer fallback for layers {first_layer}/{fallback_layer}/{replacement_layer}"
                );
            }
        }
    }
}

#[tokio::test]
async fn test_batch_item_fetch_matches_single_fetch_for_layer0_duplicates_and_missing() {
    let db = test_inner_db("batch_fetch_layer0_parity").await;
    let index = create_test_vector_index(&db, "batch_fetch_layer0_parity_idx").await;

    insert_test_vector(&db, &index, 1, &[1.0, 0.0]).await;
    insert_test_vector(&db, &index, 2, &[0.0, 1.0]).await;
    insert_test_vector(&db, &index, 3, &[0.7, 0.3]).await;

    let txn = db.begin(IsolationLevel::Snapshot).unwrap();
    let node_ids = [1, 2, 999, 2, 3];
    let mut batch_cache = MutationOpCache::<Cosine>::default();
    let mut batch_items = ItemBatch::default();
    index
        .get_items_for_layer_cached_batch(&txn, 0, &node_ids, &mut batch_cache, &mut batch_items)
        .await
        .unwrap();

    let mut single_cache = MutationOpCache::<Cosine>::default();
    assert_eq!(batch_items.found.len(), node_ids.len());
    for (node_id, batch_item) in node_ids.into_iter().zip(&batch_items.found) {
        let single = index
            .get_item_for_layer_cached(&txn, 0, node_id, &mut single_cache)
            .await
            .unwrap();

        match single {
            Some(single_item) => {
                let batch_item = batch_item
                    .as_deref()
                    .expect("batch fetch should return every item returned by single fetch");
                assert_cosine_items_match(single_item.as_ref(), batch_item);
            }
            None => {
                assert!(
                    batch_item.is_none(),
                    "batch fetch should omit missing node {node_id}"
                );
                assert!(
                    batch_cache.item_is_known_absent(0, node_id),
                    "batch fetch should cache missing node {node_id} as a transaction-local miss"
                );
            }
        }
    }
}

#[tokio::test]
async fn test_layer0_neighbor_prefetch_loads_missing_rows_into_mutation_cache() {
    let db = test_inner_db("layer0_neighbor_prefetch_loads_rows").await;
    let index = create_test_vector_index(&db, "layer0_neighbor_prefetch_loads_rows_idx").await;

    let txn = db.begin(IsolationLevel::Snapshot).unwrap();
    {
        let measured = MeasuredVectorTransaction::new(&txn);
        index
            .store_neighbors_layer0(&measured, 3, &[30, 31])
            .await
            .unwrap();
        index
            .store_neighbors_layer0(&measured, 1, &[10])
            .await
            .unwrap();
    }
    txn.commit().await.unwrap();

    let txn = db.begin(IsolationLevel::Snapshot).unwrap();
    let measured = MeasuredVectorTransaction::new(&txn);
    let mut mutation_cache = MutationOpCache::<Cosine>::default();
    let fetched = index
        .prefetch_layer0_neighbors_for_mutation(&measured, &[3, 2, 1, 3], &mut mutation_cache)
        .await
        .unwrap();

    assert_eq!(fetched, 3);
    assert_eq!(
        cached_current_neighbors(&mutation_cache, 0, 1),
        Some([10].as_slice())
    );
    assert_eq!(
        cached_current_neighbors(&mutation_cache, 0, 2),
        Some([].as_slice())
    );
    assert!(matches!(
        mutation_cache
            .neighbor(MutationOpCache::<Cosine>::node_row_id(0, 2))
            .map(|cached| cached.current()),
        Some(NeighborRowValue::KnownAbsent)
    ));
    assert_eq!(
        cached_current_neighbors(&mutation_cache, 0, 3),
        Some([30, 31].as_slice())
    );
    assert_eq!(cached_original_neighbors(&mutation_cache, 0, 3), None);

    index
        .stage_neighbors_for_mutation(&measured, 0, 3, &[30, 31, 32], &mut mutation_cache)
        .await
        .unwrap();
    assert_eq!(
        cached_original_neighbors(&mutation_cache, 0, 3),
        Some([30, 31].as_slice())
    );
    assert_eq!(
        cached_current_neighbors(&mutation_cache, 0, 3),
        Some([30, 31, 32].as_slice())
    );
}

#[tokio::test]
async fn test_layer0_neighbor_prefetch_does_not_overwrite_staged_rows() {
    let db = test_inner_db("layer0_neighbor_prefetch_preserves_staged").await;
    let index =
        create_test_vector_index(&db, "layer0_neighbor_prefetch_preserves_staged_idx").await;

    let txn = db.begin(IsolationLevel::Snapshot).unwrap();
    {
        let measured = MeasuredVectorTransaction::new(&txn);
        index
            .store_neighbors_layer0(&measured, 1, &[10])
            .await
            .unwrap();
        index
            .store_neighbors_layer0(&measured, 2, &[20])
            .await
            .unwrap();
    }
    txn.commit().await.unwrap();

    let txn = db.begin(IsolationLevel::Snapshot).unwrap();
    let measured = MeasuredVectorTransaction::new(&txn);
    let mut mutation_cache = MutationOpCache::<Cosine>::default();
    install_dirty_test_neighbors(&mut mutation_cache, 0, 1, vec![98], vec![99]);
    install_dirty_test_neighbors(&mut mutation_cache, 0, 2, vec![87], vec![88]);

    let fetched = index
        .prefetch_layer0_neighbors_for_mutation(&measured, &[1, 2, 3], &mut mutation_cache)
        .await
        .unwrap();

    assert_eq!(fetched, 1);
    assert_eq!(
        cached_current_neighbors(&mutation_cache, 0, 1),
        Some([99].as_slice())
    );
    assert_eq!(
        cached_original_neighbors(&mutation_cache, 0, 1),
        Some([98].as_slice())
    );
    assert_eq!(
        cached_current_neighbors(&mutation_cache, 0, 2),
        Some([88].as_slice())
    );
    assert_eq!(
        cached_original_neighbors(&mutation_cache, 0, 2),
        Some([87].as_slice())
    );
    assert_eq!(
        cached_current_neighbors(&mutation_cache, 0, 3),
        Some([].as_slice())
    );
    assert_eq!(cached_original_neighbors(&mutation_cache, 0, 3), None);
}

#[tokio::test]
async fn test_batch_item_fetch_matches_single_fetch_for_upper_cache_db_and_missing() {
    let db = test_inner_db("batch_fetch_upper_parity").await;
    let base_index = VectorIndex::<Cosine>::new("batch_fetch_upper_parity_idx");
    let store = Arc::new(VectorMemoryStore::new(
        DataScope::LegacyUnscoped,
        base_index.id(),
        u64::MAX,
    ));
    let index = base_index
        .with_managed_read_cache(
            Arc::clone(&store),
            Arc::new(VectorMemoryPendingDirtyRows::default()),
        )
        .unwrap();
    index.remember_dimension(2).unwrap();

    let cached_item = cosine_test_item(&[1.0, 0.0]);
    let pending_item = cosine_test_item(&[0.0, 1.0]);
    store.insert_upper_vector(11, encode_item(&cached_item));

    let txn = db.begin(IsolationLevel::Snapshot).unwrap();
    txn.put(
        VectorKey::UpperVector(VectorUpperVectorKey::new(index.id(), 12)).to_bytes(),
        encode_item(&pending_item),
    )
    .unwrap();

    let node_ids = [11, 12, 13, 12, 11];
    let mut batch_cache = MutationOpCache::<Cosine>::default();
    let mut batch_items = ItemBatch::default();
    index
        .get_items_for_layer_cached_batch(&txn, 2, &node_ids, &mut batch_cache, &mut batch_items)
        .await
        .unwrap();

    let mut single_cache = MutationOpCache::<Cosine>::default();
    assert_eq!(batch_items.found.len(), node_ids.len());
    for (node_id, batch_item) in node_ids.into_iter().zip(&batch_items.found) {
        let single = index
            .get_item_for_layer_cached(&txn, 2, node_id, &mut single_cache)
            .await
            .unwrap();

        match single {
            Some(single_item) => {
                let batch_item = batch_item
                    .as_deref()
                    .expect("batch fetch should return every upper item returned by single fetch");
                assert_cosine_items_match(single_item.as_ref(), batch_item);
            }
            None => {
                assert!(
                    batch_item.is_none(),
                    "batch fetch should omit missing upper node {node_id}"
                );
                assert!(
                    batch_cache.item_is_known_absent(2, node_id),
                    "batch fetch should cache missing upper node {node_id} as a transaction-local miss"
                );
            }
        }
    }

    // Requested as `[11, 12, 13, 12, 11]`.
    assert_cosine_items_match(&cached_item, batch_items.found[0].as_deref().unwrap());
    assert_cosine_items_match(&pending_item, batch_items.found[1].as_deref().unwrap());
}

#[tokio::test]
async fn test_pending_dirty_rows_bypass_stale_upper_vector_cache() {
    let db = test_inner_db("pending_dirty_bypasses_upper_vector_cache").await;
    let base_index = VectorIndex::<Cosine>::new("pending_dirty_bypasses_upper_vector_cache_idx");
    let store = Arc::new(VectorMemoryStore::new(
        DataScope::LegacyUnscoped,
        base_index.id(),
        u64::MAX,
    ));
    let pending_rows = Arc::new(VectorMemoryPendingDirtyRows::default());
    let index = base_index
        .with_managed_read_cache(Arc::clone(&store), Arc::clone(&pending_rows))
        .unwrap();
    index.remember_dimension(2).unwrap();

    let node_id = 42;
    let stale_item = cosine_test_item(&[1.0, 0.0]);
    let fresh_item = cosine_test_item(&[0.0, 1.0]);
    store.insert_upper_vector(node_id, encode_item(&stale_item));

    let txn = db.begin(IsolationLevel::Snapshot).unwrap();
    txn.put(
        VectorKey::UpperVector(VectorUpperVectorKey::new(index.id(), node_id)).to_bytes(),
        encode_item(&fresh_item),
    )
    .unwrap();

    let dirty_rows = VectorMemoryDirtyRows::default();
    dirty_rows.mark_node_dirty(node_id);
    let _guard = pending_rows.acquire(&dirty_rows);

    let loaded = index
        .get_item_for_layer(&txn, 2, node_id)
        .await
        .unwrap()
        .expect("fresh upper vector should load from DB while pending dirty");

    assert_cosine_items_match(&fresh_item, &loaded);
}

#[test]
fn test_pending_dirty_rows_are_reference_counted_until_guard_release() {
    let pending_rows = Arc::new(VectorMemoryPendingDirtyRows::default());
    let dirty_rows = VectorMemoryDirtyRows::default();
    dirty_rows.mark_node_dirty(7);
    dirty_rows.mark_upper_neighbors_dirty(2, 11);

    let first_guard = pending_rows.acquire(&dirty_rows);
    let second_guard = pending_rows.acquire(&dirty_rows);
    assert!(pending_rows.is_node_dirty(7));
    assert!(pending_rows.is_upper_neighbors_dirty(2, 11));

    drop(first_guard);
    assert!(
        pending_rows.is_node_dirty(7),
        "second guard should keep node dirty"
    );
    assert!(
        pending_rows.is_upper_neighbors_dirty(2, 11),
        "second guard should keep upper-neighbor row dirty"
    );

    drop(second_guard);
    assert!(!pending_rows.is_node_dirty(7));
    assert!(!pending_rows.is_upper_neighbors_dirty(2, 11));
}

#[tokio::test]
async fn test_delete_repairs_preexisting_stale_metadata_entry_point() {
    let db = test_inner_db("delete_repairs_stale_metadata_entry_point").await;
    let index =
        create_test_vector_index(&db, "delete_repairs_stale_metadata_entry_point_idx").await;

    insert_test_vector(&db, &index, 1, &[1.0, 0.0]).await;
    insert_test_vector(&db, &index, 2, &[0.0, 1.0]).await;

    let txn = db.begin(IsolationLevel::Snapshot).unwrap();
    let mut metadata = index.get_metadata(&txn).await.unwrap().unwrap();
    metadata.entry_point = Some(8_888);
    metadata.max_layer = metadata.max_layer.max(1);
    {
        let measured = MeasuredVectorTransaction::new(&txn);
        index.update_metadata(&measured, &metadata).await.unwrap();
    }
    txn.commit().await.unwrap();

    let txn = db.begin(IsolationLevel::Snapshot).unwrap();
    index.delete(&txn, 2).await.unwrap();
    txn.commit().await.unwrap();

    let txn = db.begin(IsolationLevel::Snapshot).unwrap();
    let repaired = index.get_metadata(&txn).await.unwrap().unwrap();
    let entry_point = repaired
        .entry_point
        .expect("entry point should be repaired");
    assert!(index.get_item(&txn, entry_point).await.unwrap().is_some());
}

#[tokio::test]
async fn test_delete_removes_reverse_locator_rows_from_single_scan() {
    let db = test_inner_db("delete_removes_reverse_locator_rows").await;
    let index = create_test_vector_index(&db, "delete_removes_reverse_locator_rows_idx").await;

    insert_test_vector(&db, &index, 1, &[1.0, 0.0]).await;
    insert_test_vector(&db, &index, 2, &[0.0, 1.0]).await;

    let locator_key =
        VectorKey::ReverseEdge(VectorReverseEdgeKey::new(index.id(), 2, 0, 1)).to_bytes();
    let txn = db.begin(IsolationLevel::Snapshot).unwrap();
    txn.put(&locator_key, bytes::Bytes::new()).unwrap();
    txn.commit().await.unwrap();

    let txn = db.begin(IsolationLevel::Snapshot).unwrap();
    index.delete(&txn, 2).await.unwrap();
    txn.commit().await.unwrap();

    let txn = db.begin(IsolationLevel::Snapshot).unwrap();
    let prefix =
        VectorKey::ReverseEdgePrefix(VectorReverseEdgePrefixKey::new(index.id(), 2)).to_bytes();
    let mut iter = txn.scan_prefix(prefix, ..).await.unwrap();
    assert!(
        iter.next().await.unwrap().is_none(),
        "reverse locator rows for deleted node should be removed"
    );

    let results = index
        .search(&txn, &[0.0, 1.0], &SearchParams::new(10).unwrap())
        .await
        .unwrap();
    assert!(results.iter().all(|result| result.entity_id() != 2));
}

/// Builds a stable finite vector whose components vary by node and dimension.
fn invariant_matrix_vector(node_id: NodeId, dimension: usize) -> Vec<f32> {
    (0..dimension)
        .map(|component| {
            let mixed = node_id
                .wrapping_mul(31)
                .wrapping_add((component as u64).wrapping_mul(17))
                % 101;
            mixed as f32 / 50.0 - 1.0
        })
        .collect()
}

#[tokio::test]
async fn degree_pruning_and_reverse_locators_hold_across_m_and_beam_matrix() {
    const DIMENSION: usize = 8;
    const ENTITY_COUNT: NodeId = 160;

    for connections in [16usize, 32, 64] {
        for construction_beam in [64usize, 200, 512] {
            let layer0_connections = connections.checked_mul(2).unwrap();
            let db = test_inner_db(&format!(
                "neighbor-invariants-m{connections}-beam{construction_beam}"
            ))
            .await;
            let index = VectorIndex::<Cosine>::new(format!(
                "neighbor-invariants-m{connections}-beam{construction_beam}"
            ));
            let txn = db.begin(IsolationLevel::Snapshot).unwrap();
            index
                .create(
                    &txn,
                    VectorIndexConfig::new(index.name(), "embedding", DIMENSION)
                        .with_m(connections)
                        .with_m0(layer0_connections)
                        .with_ef_construction(construction_beam)
                        .with_ml(f32::MIN_POSITIVE),
                )
                .await
                .unwrap();
            for node_id in 1..=ENTITY_COUNT {
                index
                    .insert(&txn, node_id, &invariant_matrix_vector(node_id, DIMENSION))
                    .await
                    .unwrap();
            }
            txn.commit().await.unwrap();

            let txn = db.begin(IsolationLevel::Snapshot).unwrap();
            let mut adjacency = BTreeMap::<NodeId, BTreeSet<NodeId>>::new();
            for node_id in 1..=ENTITY_COUNT {
                let neighbors = index.load_neighbors_layer0(&txn, node_id).await.unwrap();
                assert!(
                    neighbors.len() <= layer0_connections,
                    "m={connections}, beam={construction_beam}, node={node_id} exceeded m0"
                );
                assert!(!neighbors.contains(&node_id));
                assert!(neighbors.windows(2).all(|pair| pair[0] < pair[1]));
                adjacency.insert(node_id, neighbors.into_iter().collect());
            }

            for (&source, targets) in &adjacency {
                for target in targets {
                    assert!(
                        adjacency
                            .get(target)
                            .is_some_and(|neighbors| neighbors.contains(&source)),
                        "m={connections}, beam={construction_beam}: {source}->{target} was not bidirectional"
                    );
                }
            }

            for target in 1..=ENTITY_COUNT {
                let reverse = index
                    .load_reverse_sources_for_target(&txn, target)
                    .await
                    .unwrap();
                let actual = reverse
                    .sources_by_layer()
                    .get(&0)
                    .cloned()
                    .unwrap_or_default()
                    .into_iter()
                    .collect::<BTreeSet<_>>();
                let expected = adjacency
                    .iter()
                    .filter_map(|(&source, targets)| targets.contains(&target).then_some(source))
                    .collect::<BTreeSet<_>>();
                assert_eq!(
                    actual, expected,
                    "m={connections}, beam={construction_beam}, target={target} locator mismatch"
                );
            }
        }
    }
}

#[tokio::test]
async fn test_delete_missing_canonical_item_still_removes_all_residue() {
    let db = test_inner_db("delete_missing_canonical_item_residue").await;
    let index = create_test_vector_index(&db, "delete_missing_canonical_item_residue_idx").await;

    insert_test_vector(&db, &index, 1, &[1.0, 0.0]).await;
    insert_test_vector(&db, &index, 2, &[0.0, 1.0]).await;

    let txn = db.begin(IsolationLevel::Snapshot).unwrap();
    let (canonical_key, _) = index
        .resolve_required_canonical_vector_key_counted(
            &txn,
            2,
            "seeding a missing canonical delete fixture",
        )
        .await
        .unwrap();
    let candidate_layer = {
        let measured = MeasuredVectorTransaction::new(&txn);
        index
            .get_entry_candidate_layer(&measured, 2)
            .await
            .unwrap()
            .expect("inserted vector has an entry candidate")
    };
    let mut source_neighbors = index.load_neighbors_layer0(&txn, 1).await.unwrap();
    if !source_neighbors.contains(&2) {
        source_neighbors.push(2);
    }
    txn.put(
        index.vector_key(VectorKey::Layer0Neighbors(VectorLayer0NeighborsKey::new(
            index.id(),
            1,
        ))),
        encode_layer0_neighbors(&source_neighbors),
    )
    .unwrap();
    txn.put(
        index.vector_key(VectorKey::ReverseEdge(VectorReverseEdgeKey::new(
            index.id(),
            2,
            0,
            1,
        ))),
        bytes::Bytes::new(),
    )
    .unwrap();
    txn.put(
        index.vector_key(VectorKey::UpperVector(VectorUpperVectorKey::new(
            index.id(),
            2,
        ))),
        bytes::Bytes::from_static(b"orphan-hot-row"),
    )
    .unwrap();
    let measured = MeasuredVectorTransaction::new(&txn);
    VectorWriteRows::new(&measured, index.row_keyspace())
        .delete_canonical_vector(&canonical_key)
        .unwrap();
    txn.commit().await.unwrap();

    let txn = db.begin(IsolationLevel::Snapshot).unwrap();
    index.delete(&txn, 2).await.unwrap();
    txn.commit().await.unwrap();

    let txn = db.begin(IsolationLevel::Snapshot).unwrap();
    for key in [
        index.vector_key(VectorKey::Layer0Neighbors(VectorLayer0NeighborsKey::new(
            index.id(),
            2,
        ))),
        index.vector_key(VectorKey::UpperVector(VectorUpperVectorKey::new(
            index.id(),
            2,
        ))),
        index.vector_key(VectorKey::SimHash(VectorSimHashKey::new(index.id(), 2))),
        index.vector_key(VectorKey::EntryCandidateNode(
            VectorEntryCandidateNodeKey::new(index.id(), 2),
        )),
        index.vector_key(VectorKey::EntryCandidateSorted(
            VectorEntryCandidateKey::new(index.id(), candidate_layer, 2),
        )),
    ] {
        assert!(txn.get(key).await.unwrap().is_none());
    }
    let source_neighbors = index.load_neighbors_layer0(&txn, 1).await.unwrap();
    assert!(!source_neighbors.contains(&2));
    let reverse_prefix = index.vector_key(VectorKey::ReverseEdgePrefix(
        VectorReverseEdgePrefixKey::new(index.id(), 2),
    ));
    let mut reverse_rows = txn.scan_prefix(reverse_prefix, ..).await.unwrap();
    assert!(reverse_rows.next().await.unwrap().is_none());
    let metadata = index.get_metadata(&txn).await.unwrap().unwrap();
    assert_ne!(metadata.entry_point, Some(2));
}

#[tokio::test]
async fn test_search_layer_beam_recovers_missing_entry_point() {
    let db = test_inner_db("search_layer_beam_recovers_missing_entry_point").await;
    let index =
        create_test_vector_index(&db, "search_layer_beam_recovers_missing_entry_point_idx").await;

    insert_test_vector(&db, &index, 1, &[1.0, 0.0]).await;
    insert_test_vector(&db, &index, 2, &[0.0, 1.0]).await;

    let txn = db.begin(IsolationLevel::Snapshot).unwrap();
    let metadata = index.get_metadata(&txn).await.unwrap().unwrap();
    let stale_entry = metadata.entry_point.expect("index should have entry point");
    let (vec_key_opt, _) = index
        .resolve_required_canonical_vector_key_counted(
            &txn,
            stale_entry,
            "test stale beam entry point",
        )
        .await
        .unwrap();
    let vec_key = vec_key_opt;
    let measured = MeasuredVectorTransaction::new(&txn);
    VectorWriteRows::new(&measured, index.row_keyspace())
        .delete_canonical_vector(&vec_key)
        .unwrap();
    txn.commit().await.unwrap();

    let query_vec = [0.25f32, 0.75f32];
    let vector = UnalignedVector::from_slice(&query_vec);
    let query_item = Item::<Cosine> {
        header: Cosine::new_header(&vector),
        vector,
    };

    let txn = db.begin(IsolationLevel::Snapshot).unwrap();
    let measured = MeasuredVectorTransaction::new(&txn);
    let mut mutation_cache = MutationOpCache::<Cosine>::default();
    let results = index
        .search_layer_beam(
            &measured,
            &query_item,
            &[stale_entry],
            0,
            8,
            42,
            &mut mutation_cache,
            &mut MutationScratch::default(),
        )
        .await
        .unwrap();
    assert!(
        !results.is_empty(),
        "beam search should fall back to a live candidate instead of failing"
    );
}
