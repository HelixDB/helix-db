//! Production contracts for the vector-index facade.
//!
//! This child module exercises descriptor-bound projection
//! identity, write-once dimension proof, DDL validation, current typed row
//! lookup, operation-local caching, fail-closed corruption handling,
//! search diagnostics, and exhaustive drop. Fixtures use only the deployed
//! `encoding::v2` vector keys and values in isolated in-memory databases.

//! Opt-in recall and throughput evidence for the 10k/100k vector scale gate.
//!
//! The fixture writes only the deployed f32 metadata, SimHash, canonical item,
//! and layer-zero neighbor codecs, then calls the production search façade.
//! Graph construction is intentionally outside the measurement: deterministic
//! logarithmic skip links make setup practical while retaining a real
//! storage-backed traversal. Run this ignored contract in release mode on both
//! the reviewed baseline and the implementation revision, on the same host.
//! Supplying `HELIX_VECTOR_SCALE_BASELINE_NS_10000` and
//! `HELIX_VECTOR_SCALE_BASELINE_NS_100000` on the implementation run turns the
//! reported baseline medians into an enforced 95% throughput floor.

//! Contracts of the index handle: construction, item reads, canonical
//! tokens, managed cache attachment, and the mutations and searches run
//! through it.

use std::collections::HashMap;
use std::num::{NonZeroU64, NonZeroUsize};
use std::sync::Arc;
use std::time::Instant;

use bytes::Bytes;
use slatedb::object_store::memory::InMemory;
use slatedb::{Db, IsolationLevel};

use super::{scale_result_id, *};
use crate::config::VectorIndexDefinition;
use crate::encoding::v2::keys::indexes::vector::{
    order_code_from_simhash_bits, VectorIndexMetadataKey, VectorItemKey, VectorKey,
    VectorLayer0NeighborsKey, VectorSimHashKey, VectorStorageLane, VectorUpperNeighborsKey,
};
use crate::encoding::v2::values::indexes::vector::encode_layer0_neighbors;
use crate::encoding::v2::values::indexes::vector::metadata::encode_metadata;
use crate::index_lifecycle::ValidatedVectorIndexDefinition;
use crate::search::vector;
use crate::search::vector::cache::store::{VectorMemoryDirtyRows, VectorMemoryStoreBuilder};
use crate::search::vector::distance::{Cosine, Distance, Euclidean};
use crate::search::vector::hnsw::mutation::{InsertQuery, MutationContext};
use crate::search::vector::simhash::{SimHash, SimHashCache, SimHasherRegistryLimits};
use crate::search::vector::test_support::read_fault::{FaultingRead, ReadFault};
use crate::search::vector::test_support::{create_test_vector_index, test_inner_db};
use crate::search::vector::{
    distance, encode_item, test_support, CanonicalVectorDirectoryBackfillOutcome, Item,
    LegacyVectorValidationMode, LegacyVectorValidationOutcome, SearchParams,
    SimHashDirectoryValidationMode, SimHashDirectoryValidationOutcome, SimHashMode,
    SimHasherRegistry, VectorBuildSession, VectorConfigError, VectorDimensionError,
    VectorDistanceMetric, VectorIndexConfig, VectorIndexMetadata, VectorMetadataEncoding,
    VectorMetadataOpen,
};

/// Verifies handle identity, projection binding, and the fixed dimension.
#[test]
fn handle_contracts() {
    let index = test_support::index::<Cosine>("production-vector-index-handle", 3);
    assert_eq!(index.name(), "production-vector-index-handle");
    assert_eq!(index.id(), index.row_keyspace().index_id());
    assert_eq!(index.row_keyspace().physical_name(), index.name());
    assert_eq!(index.build_session_identity().physical_name(), index.name());

    // A handle serves the dimension of its generation and no other.
    assert_eq!(index.dimension().get(), 3);
    assert!(index.require_dimension(3).is_ok());
    assert!(matches!(
        index.require_dimension(4),
        Err(HelixDbError::InvariantViolation(message))
            if message.contains("dimension changed within one handle: 3 -> 4")
    ));

    let cache = index.simhash_cache(3).unwrap();
    assert!(cache.simhasher().hash_from_slice(&[1.0, 0.0, 0.0]).is_ok());
    let reused_cache = index.simhash_cache(3).unwrap();
    assert!(std::ptr::eq(cache, reused_cache));
    assert!(std::ptr::eq(cache.simhasher(), reused_cache.simhasher()));
    for other in [4, usize::MAX] {
        assert!(matches!(
            index.simhash_cache(other),
            Err(HelixDbError::InvariantViolation(message))
                if message == format!(
                    "descriptor SimHash dimension 3 disagrees with metadata dimension {other}"
                )
        ));
    }

    // The handle hashes through the registry it was given: one that admits
    // nothing refuses the projection, and nothing is memoized from a refusal.
    let constrained = VectorIndex::<Cosine>::from_generation(
        &test_support::handle::<Cosine>(
            "production-vector-index-constrained",
            DataScope::LegacyUnscoped,
            3,
        ),
        Arc::new(SimHasherRegistry::new(
            SimHasherRegistryLimits::try_new(1, 1).unwrap(),
        )),
    );
    for _ in 0..2 {
        assert!(matches!(
            constrained.simhash_cache(3),
            Err(HelixDbError::Config(_))
        ));
    }

    // Handles of one registry share a projection table per identity.
    let shared = Arc::new(SimHasherRegistry::default());
    let [first, second] = ["first", "second"].map(|name| {
        VectorIndex::<Cosine>::from_generation(
            &test_support::handle::<Cosine>(name, DataScope::LegacyUnscoped, 3),
            Arc::clone(&shared),
        )
    });
    assert!(std::ptr::eq(
        first.simhash_cache(3).unwrap().simhasher(),
        second.simhash_cache(3).unwrap().simhasher()
    ));

    let fetch = VectorFetchReadStats {
        simhash_reads: usize::MAX,
        vector_reads: 1,
        simhash_multi_get_calls: 2,
        simhash_fetch_ns: 3,
    };
    assert_eq!(fetch.total_reads(), usize::MAX);
}

/// Verifies creation validation and exact current metadata accounting.
async fn run_ddl_contracts(db: &Db) {
    let missing = test_support::index::<Cosine>("production-vector-index-missing", 3);
    let txn = db.begin(IsolationLevel::Snapshot).unwrap();
    assert!(missing.get_metadata(&txn).await.unwrap().is_none());
    assert!(missing.measure_metadata_input(&txn).await.unwrap() > 0);
    // Metadata of another dimension than the handle's is never created.
    assert!(matches!(
        missing
            .stage_create(
                &MeasuredVectorTransaction::new(&txn),
                VectorIndexConfig::new(missing.name(), "embedding", 4)
            )
            .await,
        Err(HelixDbError::InvariantViolation(message))
            if message.contains("dimension changed within one handle: 3 -> 4")
    ));
    assert!(missing.get_metadata(&txn).await.unwrap().is_none());
    txn.rollback();

    let invalid = test_support::index::<Cosine>("production-vector-index-invalid", 3);
    let txn = db.begin(IsolationLevel::Snapshot).unwrap();
    assert!(matches!(
        invalid
            .stage_create(
                &MeasuredVectorTransaction::new(&txn),
                VectorIndexConfig::new(invalid.name(), "embedding", 0)
            )
            .await,
        Err(HelixDbError::InvalidVectorConfig(_))
    ));
    txn.rollback();

    let mismatch = test_support::index::<Cosine>("production-vector-index-name", 3);
    let txn = db.begin(IsolationLevel::Snapshot).unwrap();
    assert!(matches!(
        mismatch.stage_create(&MeasuredVectorTransaction::new(&txn), VectorIndexConfig::new("different-vector-index-name", "embedding", 3))
            .await,
        Err(HelixDbError::Config(message)) if message.contains("name mismatch")
    ));
    txn.rollback();

    let overflow = test_support::index::<Cosine>("production-vector-index-count-overflow", 3);
    let txn = db.begin(IsolationLevel::Snapshot).unwrap();
    overflow
        .stage_create(
            &MeasuredVectorTransaction::new(&txn),
            VectorIndexConfig::new(overflow.name(), "embedding", 3),
        )
        .await
        .unwrap();
    test_support::upsert(
        &overflow,
        &MeasuredVectorTransaction::new(&txn),
        1,
        &[1.0, 0.0, 0.0],
        None,
    )
    .await
    .unwrap();
    txn.commit().await.unwrap();

    let txn = db.begin(IsolationLevel::Snapshot).unwrap();
    let measured = MeasuredVectorTransaction::new(&txn);
    let mut metadata = overflow.get_metadata(&measured).await.unwrap().unwrap();
    metadata.count = u64::MAX;
    overflow
        .update_metadata(&measured, &metadata)
        .await
        .unwrap();
    assert!(matches!(
        test_support::upsert(&overflow, &measured, 2, &[0.0, 1.0, 0.0], Some(0))
            .await,
        Err(HelixDbError::InvariantViolation(message))
            if message.contains("count overflowed during insert")
    ));
    txn.rollback();

    let runtime_definition =
        VectorIndexDefinition::new_node("Document", "embedding", 3, VectorDistanceMetric::Cosine)
            .unwrap();
    let definition = ValidatedVectorIndexDefinition::try_from_runtime(&runtime_definition).unwrap();
    // The handle writes the fixture; the legacy checks read the same rows
    // through the namespace the name hashes to.
    let legacy = test_support::index::<Cosine>("production-vector-index-legacy", 3);
    let legacy_keyspace =
        VectorRowKeyspace::from_legacy_name(legacy.name().to_string(), DataScope::LegacyUnscoped);
    let legacy_metadata = VectorIndexMetadata {
        config: VectorIndexConfig::from_v2_definition(&definition, legacy.name()),
        entry_point: Some(1),
        max_layer: 0,
        count: 1,
    };
    let txn = db.begin(IsolationLevel::Snapshot).unwrap();
    let measured = MeasuredVectorTransaction::new(&txn);
    measured
        .put(
            legacy
                .row_keyspace()
                .key(VectorKey::IndexMetadata(VectorIndexMetadataKey::new(
                    legacy.id(),
                ))),
            Bytes::copy_from_slice(
                &crate::encoding::v2::legacy::vector::metadata::encode_legacy_metadata_for_contract(
                    &legacy_metadata,
                ),
            ),
        )
        .unwrap();
    let vector = [1.0, 0.0, 0.0];
    let validated_vector = crate::search::vector::ValidatedMetricVector::try_from_slice(
        &vector,
        VectorDistanceMetric::Cosine,
        crate::search::vector::VectorDimension::try_new(vector.len()).unwrap(),
    )
    .unwrap();
    let simhash = legacy
        .simhash_cache(vector.len())
        .unwrap()
        .compute_and_cache_measured(&measured, 1, &validated_vector)
        .unwrap();
    VectorWriteRows::new(&measured, legacy.row_keyspace())
        .put_canonical_vector(
            &legacy.canonical_vector_key_from_simhash(1, simhash),
            encode_item(&Item::<Cosine>::new(vector.to_vec())),
        )
        .unwrap();
    txn.commit().await.unwrap();
    let migrated = VectorRows::new(db, &legacy_keyspace)
        .legacy_vector_for_migration::<Cosine>(1, &definition)
        .await
        .unwrap();
    assert!(migrated.input_bytes() > 0);
    assert_eq!(migrated.into_vector(), Some(vector.to_vec()));

    assert!(matches!(
        VectorRows::new(db, &legacy_keyspace)
            .validate_legacy_physical::<Cosine>(
                VectorStorageLane::Layer0,
                None,
                &definition,
                LegacyVectorValidationMode::BackfillSimHashDirectory {
                    max_output_operations: NonZeroU64::new(u64::MAX).unwrap(),
                    max_output_bytes: NonZeroU64::new(u64::MAX).unwrap(),
                },
                usize::MAX,
                u64::MAX,
            )
            .await
            .unwrap(),
        LegacyVectorValidationOutcome::Valid {
            rows: 1,
            exhausted: true,
            ..
        }
    ));
    let limits = crate::config::SearchIndexBatchLimits::try_new(
        NonZeroUsize::new(8).unwrap(),
        NonZeroU64::new(u64::MAX).unwrap(),
        NonZeroU64::new(8).unwrap(),
        NonZeroU64::new(u64::MAX).unwrap(),
        NonZeroU64::new(u64::MAX).unwrap(),
    )
    .unwrap();
    let CanonicalVectorDirectoryBackfillOutcome::Valid {
        directory_entries,
        predicted_directory_writes,
        ..
    } = VectorRows::new(db, &legacy_keyspace)
        .backfill_missing_simhash_directory::<Cosine>(
            None,
            &definition,
            limits.max_entities().get(),
            limits.max_input_bytes().get(),
            limits.max_output_operations(),
            limits.max_output_bytes(),
        )
        .await
        .unwrap()
    else {
        panic!("legacy facade backfill must return its missing marker token")
    };
    assert_eq!(directory_entries.len(), 1);
    let txn = db.begin(IsolationLevel::Snapshot).unwrap();
    let measured = MeasuredVectorTransaction::new(&txn);
    VectorWriteRows::new(&measured, &legacy_keyspace)
        .put_simhash_directory_entry(&directory_entries[0])
        .unwrap();
    assert_eq!(measured.measurement().unwrap(), predicted_directory_writes);
    txn.commit().await.unwrap();
    assert!(matches!(
        VectorRows::new(db, &legacy_keyspace)
            .validate_simhash_directory::<Cosine>(
                None,
                &definition,
                SimHashDirectoryValidationMode::FinalLegacyWithEntryPoint,
                usize::MAX,
                u64::MAX,
            )
            .await
            .unwrap(),
        SimHashDirectoryValidationOutcome::Valid {
            markers: 1,
            exhausted: true,
            ..
        }
    ));
    let mut cleanup = VectorRows::new(db, &legacy_keyspace)
        .simhash_directory_cleanup_scan()
        .await
        .unwrap();
    assert!(cleanup.next().await.unwrap().is_some());
    assert!(cleanup.next().await.unwrap().is_none());

    let absent_keyspace = VectorRowKeyspace::from_legacy_name(
        "production-vector-index-legacy-absent".to_string(),
        DataScope::LegacyUnscoped,
    );
    assert!(VectorRows::new(db, &absent_keyspace)
        .legacy_vector_for_migration::<Cosine>(1, &definition)
        .await
        .unwrap()
        .into_vector()
        .is_none());
    let conflicting_runtime =
        VectorIndexDefinition::new_node("Document", "embedding", 2, VectorDistanceMetric::Cosine)
            .unwrap();
    let conflicting =
        ValidatedVectorIndexDefinition::try_from_runtime(&conflicting_runtime).unwrap();
    assert!(matches!(
        VectorRows::new(db, &legacy_keyspace)
            .legacy_vector_for_migration::<Cosine>(1, &conflicting)
            .await,
        Err(HelixDbError::IndexCatalogCorruption(message))
            if message.contains("conflicts with its persisted definition")
    ));
    assert!(matches!(
        VectorRows::new(db, &legacy_keyspace)
            .open(&definition, VectorMetadataEncoding::Legacy)
            .await
            .unwrap(),
        VectorMetadataOpen::Proven(_)
    ));
    assert!(matches!(
        VectorRows::new(db, &absent_keyspace)
            .open(&definition, VectorMetadataEncoding::Legacy)
            .await
            .unwrap(),
        VectorMetadataOpen::Missing
    ));
    assert!(matches!(
        VectorRows::new(db, &legacy_keyspace)
            .open(&conflicting, VectorMetadataEncoding::Legacy)
            .await
            .unwrap(),
        VectorMetadataOpen::AnotherContract { .. }
    ));

    let txn = db.begin(IsolationLevel::Snapshot).unwrap();
    assert!(matches!(
        VectorRows::new(&txn, &absent_keyspace)
            .transcode_legacy_metadata(&definition, absent_keyspace.physical_name())
            .await,
        Err(HelixDbError::InvariantViolation(message))
            if message.contains("disappeared before adoption activation")
    ));
    txn.rollback();
    let txn = db.begin(IsolationLevel::Snapshot).unwrap();
    assert!(matches!(
        VectorRows::new(&txn, &legacy_keyspace)
            .transcode_legacy_metadata(&conflicting, legacy.name())
            .await,
        Err(HelixDbError::InvariantViolation(message))
            if message.contains("changed before adoption activation")
    ));
    txn.rollback();
}

/// Verifies typed item reads, cache behavior, corruption rejection, and cleanup.
async fn run_row_contracts(db: &Db) {
    let index = test_support::TestVectorIndex::<Cosine>::new(test_support::configured::<Cosine>(
        test_support::handle::<Cosine>(
            "production-vector-index-rows",
            DataScope::LegacyUnscoped,
            3,
        ),
        |definition| definition.with_m(4)?.with_m0(8)?.with_ef_construction(16),
    ));
    let txn = db.begin(IsolationLevel::Snapshot).unwrap();
    index
        .stage_create(
            &MeasuredVectorTransaction::new(&txn),
            VectorIndexConfig::new(index.name(), "embedding", 3)
                .with_m(4)
                .with_m0(8)
                .with_ef_construction(16),
        )
        .await
        .unwrap();
    assert!(matches!(
        index
            .stage_create(
                &MeasuredVectorTransaction::new(&txn),
                VectorIndexConfig::new(index.name(), "embedding", 3)
            )
            .await,
        Err(HelixDbError::IndexAlreadyExists(_))
    ));
    assert_eq!(
        index
            .get_metadata(&txn)
            .await
            .unwrap()
            .unwrap()
            .config
            .dimension,
        3
    );
    assert!(index.measure_metadata_input(&txn).await.unwrap() > 0);
    txn.commit().await.unwrap();

    let txn = db.begin(IsolationLevel::Snapshot).unwrap();
    assert!(index.get_item(&txn, 99).await.unwrap().is_none());
    let (missing, missing_reads) = index
        .get_canonical_vector_bytes_counted::<true>(&txn, 99)
        .await
        .unwrap();
    assert!(missing.is_none());
    assert_eq!(missing_reads.vector_reads, 0);
    assert!(missing_reads.simhash_reads > 0);
    txn.rollback();

    for (node_id, vector) in [
        (1, [1.0, 0.0, 0.0]),
        (2, [0.9, 0.1, 0.0]),
        (3, [0.0, 1.0, 0.0]),
    ] {
        let txn = db.begin(IsolationLevel::Snapshot).unwrap();
        test_support::upsert(
            &index,
            &MeasuredVectorTransaction::new(&txn),
            node_id,
            &vector,
            None,
        )
        .await
        .unwrap();
        txn.commit().await.unwrap();
    }

    let txn = db.begin(IsolationLevel::Snapshot).unwrap();
    let uncached_handle = test_support::index::<Cosine>(index.name(), 3);
    assert_eq!(
        uncached_handle
            .get_metadata(&txn)
            .await
            .unwrap()
            .unwrap()
            .config
            .dimension,
        uncached_handle.dimension().get()
    );
    let point = FaultingRead::new(&txn, ReadFault::Point);
    assert!(uncached_handle.get_metadata(&point).await.is_err());
    assert!(index
        .search_with_stats(&point, &[1.0, 0.0, 0.0], &SearchParams::new(1).unwrap(),)
        .await
        .is_err());

    assert!(matches!(
        test_support::index::<Cosine>(index.name(), 3).with_managed_read_cache(
            Arc::new(
                VectorMemoryStoreBuilder::new(
                    index.row_keyspace().scope(),
                    index.id().saturating_add(1),
                    1,
                )
                .build()
            ),
            Arc::new(VectorMemoryPendingDirtyRows::default()),
        ),
        Err(crate::search::vector::VectorGenerationValidationError::CacheIdentityMismatch)
    ));
    let simhash = index
        .simhash_cache(3)
        .unwrap()
        .get(&txn, 1)
        .await
        .unwrap()
        .unwrap();
    let mut managed_store =
        VectorMemoryStoreBuilder::new(index.row_keyspace().scope(), index.id(), 1);
    managed_store.insert_simhash(1, simhash);
    let managed_read = test_support::index::<Cosine>(index.name(), 3)
        .with_managed_read_cache(
            Arc::new(managed_store.build()),
            Arc::new(VectorMemoryPendingDirtyRows::default()),
        )
        .unwrap();
    assert!(managed_read
        .get_canonical_vector_bytes_counted::<true>(&point, 1)
        .await
        .is_err());

    let item = index.get_item(&txn, 1).await.unwrap().unwrap();
    assert_eq!(item.vector.to_vec(), vec![1.0, 0.0, 0.0]);
    let (bytes, reads) = index
        .get_canonical_vector_bytes_counted::<true>(&txn, 1)
        .await
        .unwrap();
    assert!(bytes.is_some());
    assert_eq!(reads.vector_reads, 1);
    assert!(reads.total_reads() >= 2);

    let mut cache = MutationOpCache::<Cosine>::default();
    let mut batch = ItemBatch::default();
    index
        .get_items_for_layer_cached_batch(&txn, 0, &[], &mut cache, &mut batch)
        .await
        .unwrap();
    assert!(batch.found.is_empty());
    let mut absent_only = MutationOpCache::<Cosine>::default();
    index
        .get_items_for_layer_cached_batch(&txn, 0, &[99], &mut absent_only, &mut batch)
        .await
        .unwrap();
    assert!(matches!(batch.found.as_slice(), [None]));
    assert!(absent_only.item_is_known_absent(0, 99));
    index
        .get_items_for_layer_cached_batch(&txn, 0, &[1, 1, 99], &mut cache, &mut batch)
        .await
        .unwrap();
    // One entry per requested node, in request order.
    let [Some(first), Some(repeated), None] = batch.found.as_slice() else {
        panic!("a batch pairs each requested node with its item by position");
    };
    assert!(Arc::ptr_eq(first, repeated));
    // A reused batch holds exactly the latest lookup's items.
    index
        .get_items_for_layer_cached_batch(&txn, 0, &[99], &mut cache, &mut batch)
        .await
        .unwrap();
    assert!(matches!(batch.found.as_slice(), [None]));
    assert!(index
        .get_item_for_layer_cached(&txn, 0, 1, &mut cache)
        .await
        .unwrap()
        .is_some());
    assert!(index
        .get_item_for_layer_cached(&txn, 0, 99, &mut cache)
        .await
        .unwrap()
        .is_none());

    let mut cached_batch = MutationOpCache::<Cosine>::default();
    let cached_item = Arc::new(Item::<Cosine>::new(vec![1.0, 0.0, 0.0]));
    let cached_item_bytes = encode_item(cached_item.as_ref()).len();
    cached_batch.put_item(0, 1, Some(cached_item), cached_item_bytes);
    cached_batch.put_item(0, 99, None, 0);
    index
        .get_items_for_layer_cached_batch(&txn, 0, &[1, 99], &mut cached_batch, &mut batch)
        .await
        .unwrap();
    assert!(matches!(batch.found.as_slice(), [Some(_), None]));

    let (results, stats) = index
        .search_with_stats(
            &txn,
            &[1.0, 0.0, 0.0],
            &SearchParams::new(3).unwrap().with_ef(8).unwrap(),
        )
        .await
        .unwrap();
    assert!(!results.is_empty());
    assert!(stats.expansion_steps > 0);
    txn.rollback();

    let txn = db.begin(IsolationLevel::Snapshot).unwrap();
    let measured = MeasuredVectorTransaction::new(&txn);
    VectorWriteRows::new(&measured, index.row_keyspace())
        .put_upper_vector(1, encode_item(&Item::<Cosine>::new(vec![0.0, 0.0, 1.0])))
        .unwrap();
    txn.commit().await.unwrap();
    let txn = db.begin(IsolationLevel::Snapshot).unwrap();
    let upper = index.get_item_for_layer(&txn, 1, 1).await.unwrap().unwrap();
    assert_eq!(upper.vector.to_vec(), vec![0.0, 0.0, 1.0]);
    let mut upper_batch = MutationOpCache::<Cosine>::default();
    let mut loaded = ItemBatch::default();
    index
        .get_items_for_layer_cached_batch(&txn, 1, &[1, 2, 99], &mut upper_batch, &mut loaded)
        .await
        .unwrap();
    assert!(matches!(loaded.found.as_slice(), [Some(_), Some(_), None]));
    txn.rollback();

    let snapshot = db.snapshot().unwrap();
    let read_view = snapshot.as_ref();
    assert_eq!(
        index
            .search_layer_greedy(read_view, &Item::<Cosine>::new(vec![0.0, 0.0, 1.0]), 1, 1,)
            .await
            .unwrap(),
        1
    );
    assert!(!index
        .search_with_stats(
            read_view,
            &[1.0, 0.0, 0.0],
            &SearchParams::new(3).unwrap().with_ef(8).unwrap(),
        )
        .await
        .unwrap()
        .0
        .is_empty());

    // A corrupt typed upper-neighbor row must fail at the greedy traversal's
    // storage boundary after the current upper item has been resolved.
    let txn = db.begin(IsolationLevel::Snapshot).unwrap();
    let measured = MeasuredVectorTransaction::new(&txn);
    measured
        .put(
            index
                .row_keyspace()
                .key(VectorKey::UpperNeighbors(VectorUpperNeighborsKey::new(
                    index.id(),
                    1,
                    1,
                ))),
            Bytes::from_static(b"corrupt-upper-neighbors"),
        )
        .unwrap();
    assert!(index
        .search_layer_greedy(&measured, &Item::<Cosine>::new(vec![0.0, 0.0, 1.0]), 1, 1,)
        .await
        .is_err());
    txn.rollback();

    let mut managed_store =
        VectorMemoryStoreBuilder::new(index.row_keyspace().scope(), index.id(), 1);
    managed_store.insert_upper_vector(88, Bytes::from_static(b"stale"));
    let managed_store = Arc::new(managed_store.build());
    let managed = test_support::index::<Cosine>(index.name(), 3)
        .with_managed_read_cache(
            Arc::clone(&managed_store),
            Arc::new(VectorMemoryPendingDirtyRows::default()),
        )
        .unwrap();
    let txn = db.begin(IsolationLevel::Snapshot).unwrap();
    let measured = MeasuredVectorTransaction::new(&txn);
    test_support::insert_fresh(&managed, &measured, 88, &[1.0, 0.0, 0.0], Some(0))
        .await
        .unwrap();
    assert!(managed_store.get_upper_vector(88).is_some());
    txn.rollback();

    let txn = db.begin(IsolationLevel::Snapshot).unwrap();
    let measured = MeasuredVectorTransaction::new(&txn);
    let rows = VectorWriteRows::new(&measured, index.row_keyspace());
    rows.put_layer0_neighbors(77, &[]).unwrap();
    let mut missing_simhash = MutationOpCache::<Cosine>::default();
    assert!(index
        .resolve_canonical_vector_key_cached(
            &measured,
            77,
            &mut missing_simhash,
            "checking cached missing SimHash corruption",
        )
        .await
        .is_err());
    assert!(index
        .get_items_for_layer_cached_batch(
            &txn,
            0,
            &[77],
            &mut missing_simhash,
            &mut ItemBatch::default()
        )
        .await
        .is_err());
    txn.rollback();

    // A failed SimHash batch read crosses the cached resolver unchanged.
    let txn = db.begin(IsolationLevel::Snapshot).unwrap();
    let measured = MeasuredVectorTransaction::with_hooks(
        &txn,
        crate::search::vector::seam::VectorSeam::armed(),
    );
    measured.fail_read_after(0);
    let mut unread = MutationOpCache::<Cosine>::default();
    assert!(index
        .resolve_canonical_vector_key_cached(
            &measured,
            1,
            &mut unread,
            "checking a failed SimHash batch read",
        )
        .await
        .is_err());
    txn.rollback();

    let txn = db.begin(IsolationLevel::Snapshot).unwrap();
    index
        .simhash_cache(3)
        .unwrap()
        .set(
            &txn,
            78,
            crate::search::vector::simhash::SimHash::from_bits(0x77),
        )
        .unwrap();
    let mut missing_payload = MutationOpCache::<Cosine>::default();
    let mut missing = ItemBatch::default();
    index
        .get_items_for_layer_cached_batch(&txn, 0, &[78], &mut missing_payload, &mut missing)
        .await
        .unwrap();
    assert!(missing.is_empty());
    assert!(missing_payload.item_is_known_absent(0, 78));
    txn.rollback();

    let txn = db.begin(IsolationLevel::Snapshot).unwrap();
    let simhash_cache = index.simhash_cache(3).unwrap();
    let saved_simhash = simhash_cache.get(&txn, 2).await.unwrap().unwrap();
    let measured = MeasuredVectorTransaction::new(&txn);
    VectorWriteRows::new(&measured, index.row_keyspace())
        .delete_simhash(2)
        .unwrap();
    txn.commit().await.unwrap();
    let txn = db.begin(IsolationLevel::Snapshot).unwrap();
    assert!(matches!(
        index
            .resolve_canonical_vector_key_counted::<true>(&txn, 2, "checking layer-zero residue",)
            .await,
        Err(HelixDbError::InvariantViolation(_))
    ));
    assert!(matches!(
        index
            .resolve_required_canonical_vector_key_counted(&txn, 2, "requiring canonical identity",)
            .await,
        Err(HelixDbError::InvariantViolation(_))
    ));
    txn.rollback();

    let txn = db.begin(IsolationLevel::Snapshot).unwrap();
    simhash_cache.set(&txn, 2, saved_simhash).unwrap();
    txn.commit().await.unwrap();

    let txn = db.begin(IsolationLevel::Snapshot).unwrap();
    let measured = MeasuredVectorTransaction::new(&txn);
    measured
        .put(
            index
                .row_keyspace()
                .key(VectorKey::SimHash(VectorSimHashKey::new(index.id(), 77))),
            Bytes::from_static(b"corrupt"),
        )
        .unwrap();
    txn.commit().await.unwrap();
    let txn = db.begin(IsolationLevel::Snapshot).unwrap();
    let mut local = HashMap::new();
    assert!(index
        .fill_simhash_cache_for_nodes_counted::<true>(
            &txn,
            &[77],
            &mut local,
            "reading corrupt row",
        )
        .await
        .is_err());
    txn.rollback();

    let txn = db.begin(IsolationLevel::Snapshot).unwrap();
    let (canonical, _) = index
        .resolve_required_canonical_vector_key_counted(&txn, 1, "locating dimension fixture")
        .await
        .unwrap();
    let measured = MeasuredVectorTransaction::new(&txn);
    VectorWriteRows::new(&measured, index.row_keyspace())
        .put_canonical_vector(
            &canonical,
            encode_item(&Item::<Cosine>::new(vec![1.0, 0.0])),
        )
        .unwrap();
    assert!(matches!(
        index.get_item(&txn, 1).await,
        Err(HelixDbError::InvalidVectorItem(_))
    ));
    txn.rollback();

    let txn = db.begin(IsolationLevel::Snapshot).unwrap();
    test_support::delete(&index, &MeasuredVectorTransaction::new(&txn), 3)
        .await
        .unwrap();
    index.drop(&txn).await.unwrap();
    txn.commit().await.unwrap();
    assert!(index.get_metadata(db).await.unwrap().is_none());
}

/// Runs the complete current-format facade lifecycle for another active metric.
async fn run_additional_metric_contract<D>(db: &Db, physical_name: &str)
where
    D: Distance + 'static,
{
    let index = test_support::TestVectorIndex::<D>::new(test_support::configured::<D>(
        test_support::handle::<D>(physical_name, DataScope::LegacyUnscoped, 3),
        |definition| definition.with_m(2)?.with_m0(2)?.with_ef_construction(8),
    ));
    let config = VectorIndexConfig::new(index.name(), "embedding", 3)
        .with_m(2)
        .with_m0(2)
        .with_ef_construction(8);
    let txn = db.begin(IsolationLevel::Snapshot).unwrap();
    let measured = MeasuredVectorTransaction::with_hooks(
        &txn,
        crate::search::vector::seam::VectorSeam::armed(),
    );
    measured.fail_read_after(0);
    assert!(index.stage_create(&measured, config.clone()).await.is_err());
    txn.rollback();

    let failed_index = test_support::index::<D>(format!("{physical_name}-write-failure"), 3);
    let failed_config = VectorIndexConfig::new(failed_index.name(), "embedding", 3)
        .with_m(2)
        .with_m0(4)
        .with_ef_construction(8);
    let txn = db.begin(IsolationLevel::Snapshot).unwrap();
    let measured = MeasuredVectorTransaction::with_hooks(
        &txn,
        crate::search::vector::seam::VectorSeam::armed(),
    );
    measured.fail_next_write();
    assert!(failed_index
        .stage_create(&measured, failed_config)
        .await
        .is_err());
    txn.rollback();

    let txn = db.begin(IsolationLevel::Snapshot).unwrap();
    index
        .stage_create(&MeasuredVectorTransaction::new(&txn), config)
        .await
        .unwrap();
    txn.commit().await.unwrap();

    for (node_id, vector, layer) in [
        (1, [1.0, 0.0, 0.0], 1),
        (2, [0.9, 0.1, 0.0], 0),
        (3, [0.0, 1.0, 0.0], 0),
    ] {
        let txn = db.begin(IsolationLevel::Snapshot).unwrap();
        let measured = MeasuredVectorTransaction::new(&txn);
        test_support::upsert(&index, &measured, node_id, &vector, Some(layer))
            .await
            .unwrap();
        txn.commit().await.unwrap();
    }

    let txn = db.begin(IsolationLevel::Snapshot).unwrap();
    let (results, stats) = index
        .search_with_stats(
            &txn,
            &[1.0, 0.0, 0.0],
            &SearchParams::new(3)
                .unwrap()
                .with_ef(4)
                .unwrap()
                .with_simhash_mode(SimHashMode::Off)
                .with_pre_simhash_sampling_ratio(1.0)
                .unwrap(),
        )
        .await
        .unwrap();
    assert_eq!(results.len(), 3);
    assert!(stats.distance_computations >= 3);
    txn.rollback();

    // Exercise greedy upper traversal through an explicit graph so coverage
    // does not depend on the production level selector used by public inserts.
    let txn = db.begin(IsolationLevel::Snapshot).unwrap();
    let measured = MeasuredVectorTransaction::new(&txn);
    let rows = VectorWriteRows::new(&measured, index.row_keyspace());
    rows.put_upper_vector(100, encode_item(&Item::<D>::new(vec![0.0, 1.0, 0.0])))
        .unwrap();
    rows.put_upper_vector(101, encode_item(&Item::<D>::new(vec![1.0, 0.0, 0.0])))
        .unwrap();
    rows.put_upper_neighbors(1, 100, &[99, 101]).unwrap();
    rows.put_upper_neighbors(1, 101, &[100]).unwrap();
    txn.commit().await.unwrap();

    let txn = db.begin(IsolationLevel::Snapshot).unwrap();
    assert_eq!(
        index
            .search_layer_greedy(&txn, &Item::<D>::new(vec![1.0, 0.0, 0.0]), 100, 1,)
            .await
            .unwrap(),
        101
    );
    txn.rollback();

    let snapshot = db.snapshot().unwrap();
    let read_view = snapshot.as_ref();
    assert_eq!(
        index
            .search_layer_greedy(read_view, &Item::<D>::new(vec![1.0, 0.0, 0.0]), 100, 1,)
            .await
            .unwrap(),
        101
    );
    assert_eq!(
        index
            .search_with_stats(
                read_view,
                &[1.0, 0.0, 0.0],
                &SearchParams::new(3)
                    .unwrap()
                    .with_ef(4)
                    .unwrap()
                    .with_simhash_mode(SimHashMode::Off)
                    .with_pre_simhash_sampling_ratio(1.0)
                    .unwrap(),
            )
            .await
            .unwrap()
            .0
            .len(),
        3
    );

    // Run the complete relink/prune path for every active metric. The fixed
    // rows make both forward diversity pruning and reciprocal overflow
    // pruning deterministic instead of relying on insertion history.
    let txn = db.begin(IsolationLevel::Snapshot).unwrap();
    let measured = MeasuredVectorTransaction::new(&txn);
    let rows = VectorWriteRows::new(&measured, index.row_keyspace());
    rows.put_layer0_neighbors(2, &[3]).unwrap();
    rows.put_layer0_neighbors(1, &[3]).unwrap();
    rows.put_layer0_neighbors(3, &[1]).unwrap();
    let identity = index.build_session_identity().clone();
    let mut session = VectorBuildSession::<D>::new(NonZeroU64::new(1 << 20).unwrap());
    let mut relink_cache = session.take_cache(&identity, 4, 2).unwrap();
    let candidates = index
        .load_relink_candidates(
            &measured,
            0,
            &std::collections::HashSet::from([1]),
            &mut relink_cache,
        )
        .await
        .unwrap();
    index
        .relink_neighbor(
            &measured,
            2,
            &candidates,
            1,
            &mut relink_cache,
            &mut MutationScratch::default(),
        )
        .await
        .unwrap();
    session.restore_cache(identity, relink_cache);
    let _ = session.begin_entity(None).flush(&measured).unwrap();
    txn.rollback();

    // Growing beyond the current maximum covers metadata promotion, empty
    // upper-row staging, and upper-neighbor flush for every active metric.
    let txn = db.begin(IsolationLevel::Snapshot).unwrap();
    let measured = MeasuredVectorTransaction::new(&txn);
    test_support::upsert(&index, &measured, 4, &[0.0, 0.0, 1.0], Some(2))
        .await
        .unwrap();
    txn.commit().await.unwrap();

    let txn = db.begin(IsolationLevel::Snapshot).unwrap();
    let measured = MeasuredVectorTransaction::new(&txn);
    test_support::insert_fresh(&index, &measured, 5, &[0.1, 0.1, 0.8], Some(1))
        .await
        .unwrap();
    txn.commit().await.unwrap();

    let txn = db.begin(IsolationLevel::Snapshot).unwrap();
    let measured = MeasuredVectorTransaction::new(&txn);
    test_support::upsert(&index, &measured, 2, &[0.8, 0.2, 0.0], Some(0))
        .await
        .unwrap();
    txn.commit().await.unwrap();

    let txn = db.begin(IsolationLevel::Snapshot).unwrap();
    let measured = MeasuredVectorTransaction::new(&txn);
    test_support::delete(&index, &measured, 1).await.unwrap();
    txn.commit().await.unwrap();
    assert!(index.get_item(db, 1).await.unwrap().is_none());

    let txn = db.begin(IsolationLevel::Snapshot).unwrap();
    index.drop(&txn).await.unwrap();
    txn.commit().await.unwrap();
    assert!(index.get_metadata(db).await.unwrap().is_none());
}

/// Exercises vector facade identity, DDL, typed row, and corruption contracts.
#[tokio::test]
async fn facade_ddl_row_and_metric_contracts() {
    let db = Db::open(
        "production-vector-index-contracts",
        Arc::new(InMemory::new()),
    )
    .await
    .unwrap();
    run_ddl_contracts(&db).await;
    run_row_contracts(&db).await;
    run_additional_metric_contract::<distance::Euclidean>(&db, "production-vector-index-euclidean")
        .await;
    run_additional_metric_contract::<distance::Manhattan>(&db, "production-vector-index-manhattan")
        .await;
}

const DIMENSION: usize = 2;
const RESULT_COUNT: usize = 10;
const QUERY_COUNT: usize = 24;
const MEASUREMENT_ROUNDS: usize = 7;
const WRITE_BATCH_SIZE: u64 = 5_000;

/// One deterministic scale-gate observation emitted for baseline comparison.
#[derive(Debug)]
struct ScaleObservation {
    entity_count: u64,
    recall_at_10: f64,
    median_search_ns: u128,
}

/// Places an entity on a unit circle without retaining the complete fixture.
fn vector_for(entity_id: u64, entity_count: u64) -> [f32; DIMENSION] {
    let angle = std::f64::consts::TAU * entity_id as f64 / entity_count as f64;
    [angle.cos() as f32, angle.sin() as f32]
}

/// Builds sorted, unique, self-free logarithmic links around the circular ID space.
fn skip_neighbors(entity_id: u64, entity_count: u64) -> Vec<u64> {
    let mut neighbors = Vec::new();
    let mut offset = 1_u64;
    while offset < entity_count {
        let forward = (entity_id - 1 + offset) % entity_count + 1;
        let backward = (entity_id - 1 + entity_count - offset % entity_count) % entity_count + 1;
        if forward != entity_id {
            neighbors.push(forward);
        }
        if backward != entity_id {
            neighbors.push(backward);
        }
        let Some(next) = offset.checked_mul(2) else {
            break;
        };
        offset = next;
    }
    neighbors.sort_unstable();
    neighbors.dedup();
    neighbors
}

/// Computes exact current cosine ordering for one deterministic query.
fn exact_neighbors(query: [f32; DIMENSION], entity_count: u64) -> Vec<u64> {
    let query = Item::<Cosine>::new(query.to_vec());
    let mut distances = (1..=entity_count)
        .map(|entity_id| {
            let vector = Item::<Cosine>::new(vector_for(entity_id, entity_count).to_vec());
            (entity_id, Cosine::distance(&query, &vector))
        })
        .collect::<Vec<_>>();
    distances.sort_unstable_by(|left, right| {
        left.1
            .partial_cmp(&right.1)
            .expect("finite scale vectors produce finite distances")
            .then_with(|| left.0.cmp(&right.0))
    });
    distances
        .into_iter()
        .take(RESULT_COUNT)
        .map(|(entity_id, _)| entity_id)
        .collect()
}

/// Seeds current-format rows without measuring graph construction time.
async fn seed_scale_index(
    entity_count: u64,
) -> (
    std::sync::Arc<slatedb::Db>,
    crate::search::vector::test_support::TestVectorIndex<Cosine>,
) {
    let physical_name = format!("vector-scale-{entity_count}");
    let db = std::sync::Arc::new(
        slatedb::Db::open(physical_name.as_str(), std::sync::Arc::new(InMemory::new()))
            .await
            .expect("scale database opens"),
    );
    let index = crate::search::vector::test_support::TestVectorIndex::<Cosine>::new(
        crate::search::vector::test_support::configured::<Cosine>(
            crate::search::vector::test_support::handle::<Cosine>(
                &physical_name,
                crate::encoding::keys::scope::DataScope::LegacyUnscoped,
                DIMENSION,
            ),
            |definition| {
                definition
                    .with_m(32)?
                    .with_m0(64)?
                    .with_ef_construction(200)
            },
        ),
    );
    let config = VectorIndexConfig::new(&physical_name, "embedding", DIMENSION)
        .with_m(32)
        .with_m0(64)
        .with_ef_construction(200);
    let simhash = SimHashCache::try_new_scoped_in(
        index.scale_index_id(),
        DIMENSION,
        crate::encoding::keys::scope::DataScope::LegacyUnscoped,
        &crate::search::vector::SimHasherRegistry::default(),
    )
    .expect("the scale dimension fits the default registry");

    let mut first_entity = 1_u64;
    while first_entity <= entity_count {
        let last_entity = entity_count.min(first_entity + WRITE_BATCH_SIZE - 1);
        let txn = db
            .begin(IsolationLevel::Snapshot)
            .expect("scale seed transaction begins");
        for entity_id in first_entity..=last_entity {
            let vector = vector_for(entity_id, entity_count);
            let hash = simhash
                .compute_and_cache(&txn, entity_id, &vector)
                .expect("scale SimHash is encoded");
            let item_key = index.vector_key(VectorKey::Vector(VectorItemKey::new(
                index.scale_index_id(),
                order_code_from_simhash_bits(hash.bits()),
                entity_id,
            )));
            txn.put(item_key, encode_item(&Item::<Cosine>::new(vector.to_vec())))
                .expect("scale item row is staged");

            let neighbor_key = index.vector_key(VectorKey::Layer0Neighbors(
                VectorLayer0NeighborsKey::new(index.scale_index_id(), entity_id),
            ));
            txn.put(
                neighbor_key,
                encode_layer0_neighbors(&skip_neighbors(entity_id, entity_count)),
            )
            .expect("scale neighbor row is staged");
        }
        txn.commit().await.expect("scale seed batch commits");
        first_entity = last_entity + 1;
    }

    let metadata_txn = db
        .begin(IsolationLevel::Snapshot)
        .expect("scale metadata transaction begins");
    let mut metadata = VectorIndexMetadata::new(config);
    metadata.entry_point = Some(1);
    metadata.count = entity_count;
    let metadata_key = index.vector_key(VectorKey::IndexMetadata(VectorIndexMetadataKey::new(
        index.scale_index_id(),
    )));
    metadata_txn
        .put(metadata_key, encode_metadata(&metadata))
        .expect("scale metadata is staged");
    metadata_txn.commit().await.expect("scale metadata commits");
    (db, index)
}

/// Runs exact recall and median production-search latency for one fixture size.
async fn observe_scale(entity_count: u64) -> ScaleObservation {
    let (db, index) = seed_scale_index(entity_count).await;
    let txn = db
        .begin(IsolationLevel::Snapshot)
        .expect("scale read transaction begins");
    let params = SearchParams::new(RESULT_COUNT)
        .expect("scale result count is nonzero")
        .with_ef(64)
        .expect("scale search beam covers the result count")
        .with_simhash_mode(SimHashMode::Off)
        .with_pre_simhash_sampling_ratio(1.0)
        .expect("scale sampling ratio is valid");
    let queries = (0..QUERY_COUNT)
        .map(|query_index| {
            let entity_id = 1 + query_index as u64 * (entity_count / QUERY_COUNT as u64);
            vector_for(entity_id, entity_count)
        })
        .collect::<Vec<_>>();

    for query in &queries {
        index
            .search(&txn, query, &params)
            .await
            .expect("scale warm-up search succeeds");
    }

    let mut matched = 0_usize;
    let mut observed = 0_usize;
    let mut round_latencies = Vec::with_capacity(MEASUREMENT_ROUNDS);
    for round in 0..MEASUREMENT_ROUNDS {
        let started = Instant::now();
        for query in &queries {
            let results = index
                .search(&txn, query, &params)
                .await
                .expect("scale measured search succeeds");
            if round == 0 {
                let exact = exact_neighbors(*query, entity_count);
                matched += results
                    .iter()
                    .filter(|result| exact.contains(&scale_result_id(result)))
                    .count();
                observed += RESULT_COUNT;
            }
        }
        round_latencies.push(started.elapsed().as_nanos() / QUERY_COUNT as u128);
    }
    round_latencies.sort_unstable();

    ScaleObservation {
        entity_count,
        recall_at_10: matched as f64 / observed as f64,
        median_search_ns: round_latencies[MEASUREMENT_ROUNDS / 2],
    }
}

/// Produces the deterministic 10k/100k evidence used for the VS-15 aggregate gate.
#[tokio::test(flavor = "multi_thread")]
#[ignore = "release-only 10k/100k recall and throughput gate"]
async fn vector_search_scale_gate_reports_recall_and_median_throughput() {
    for entity_count in [10_000_u64, 100_000] {
        let observation = observe_scale(entity_count).await;
        assert!(
            observation.recall_at_10 >= 0.995,
            "{}-entity recall@10 {} is below the 99.5% floor implied by a perfect baseline",
            observation.entity_count,
            observation.recall_at_10,
        );
        let baseline_variable = format!("HELIX_VECTOR_SCALE_BASELINE_NS_{entity_count}");
        let baseline_median_ns = std::env::var(&baseline_variable).ok().map(|value| {
            value
                .parse::<u128>()
                .expect("scale baseline median is an integer number of nanoseconds")
        });
        let throughput_ratio = baseline_median_ns
            .map(|baseline| baseline as f64 / observation.median_search_ns as f64);
        if let Some(throughput_ratio) = throughput_ratio {
            assert!(
                throughput_ratio >= 0.95,
                "{}-entity throughput ratio {throughput_ratio:.6} is below 95% of baseline",
                observation.entity_count,
            );
        }
        eprintln!(
            "VECTOR_SCALE entity_count={} recall_at_10={:.6} median_search_ns={} throughput_ratio={}",
            observation.entity_count,
            observation.recall_at_10,
            observation.median_search_ns,
            throughput_ratio
                .map_or_else(|| "not-supplied".to_string(), |ratio| format!("{ratio:.6}")),
        );
    }
}

#[tokio::test]
async fn vector_search_scale_fixture_is_valid_at_the_smallest_query_complete_size() {
    let observation = observe_scale(QUERY_COUNT as u64).await;
    assert_eq!(observation.entity_count, QUERY_COUNT as u64);
    assert_eq!(observation.recall_at_10, 1.0);
    assert!(observation.median_search_ns > 0);

    let neighbors = skip_neighbors(1, QUERY_COUNT as u64);
    assert!(!neighbors.contains(&1));
    assert!(neighbors.windows(2).all(|pair| pair[0] < pair[1]));
    assert_eq!(
        exact_neighbors(vector_for(1, QUERY_COUNT as u64), QUERY_COUNT as u64)[0],
        1
    );
}

#[test]
fn simhash_cache_is_bound_once_to_the_handle_dimension() {
    let index = test_support::index::<Cosine>("cached-simhasher", 32);
    let first = index.simhash_cache(32).unwrap();
    let second = index.simhash_cache(32).unwrap();

    assert!(std::ptr::eq(first, second));
    assert!(std::ptr::eq(first.simhasher(), second.simhasher()));
    assert!(matches!(
        index.simhash_cache(64),
        Err(HelixDbError::InvariantViolation(message))
            if message
                == "descriptor SimHash dimension 32 disagrees with metadata dimension 64"
    ));
}

#[tokio::test]
async fn create_and_reopen_reject_invalid_physical_config_before_index_work() {
    let db = test_inner_db("invalid_physical_vector_config").await;
    let index = test_support::index::<Cosine>("invalid-config", 2);

    let txn = db.begin(IsolationLevel::Snapshot).unwrap();
    let error = index
        .stage_create(
            &MeasuredVectorTransaction::new(&txn),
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

    let contradictory_index = test_support::index::<Cosine>("contradictory-metadata", 2);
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
    test_support::upsert(
        index,
        &MeasuredVectorTransaction::new(&txn),
        node_id,
        vector,
        None,
    )
    .await
    .unwrap();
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
            vector::VectorItemDecodeError::InvalidVector(
                vector::VectorValidationError::DimensionMismatch(vector::VectorDimensionMismatch {
                    expected: 2,
                    actual: 3,
                })
            )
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
    let index =
        test_support::index::<Cosine>("scripted_layers_drive_exact_inserted_graph_levels", 2)
            .with_scripted_layers(vec![0, 1, 3])
            .unwrap();

    let txn = db.begin(IsolationLevel::Snapshot).unwrap();
    index
        .stage_create(
            &MeasuredVectorTransaction::new(&txn),
            VectorIndexConfig::new(index.name(), "embedding", 2),
        )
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
    let seed_write = MeasuredVectorTransaction::new(&seed_txn);
    test_support::insert_fresh(&index, &seed_write, 1, &[1.0, 0.0], Some(0))
        .await
        .unwrap();
    let seed = seed_write.measurement().unwrap();
    assert!(seed.operations() > 0);
    assert!(seed.encoded_bytes() > 0);
    seed_txn.commit().await.unwrap();
    let planning_txn = db.begin(IsolationLevel::Snapshot).unwrap();
    let planned_write = MeasuredVectorTransaction::new(&planning_txn);
    test_support::insert_fresh(&index, &planned_write, 2, &[0.0, 1.0], Some(2))
        .await
        .unwrap();
    let planned = planned_write.measurement().unwrap();
    assert!(planned.operations() > seed.operations());
    assert!(planned.encoded_bytes() > seed.encoded_bytes());
    planning_txn.rollback();

    let replay_txn = db.begin(IsolationLevel::Snapshot).unwrap();
    let replayed_write = MeasuredVectorTransaction::new(&replay_txn);
    test_support::insert_fresh(&index, &replayed_write, 2, &[0.0, 1.0], Some(2))
        .await
        .unwrap();
    let replayed = replayed_write.measurement().unwrap();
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
        test_support::insert_fresh(
            &index,
            &MeasuredVectorTransaction::new(&seed_txn),
            1,
            &[1.0, 0.0],
            Some(2),
        )
        .await
        .unwrap();
        seed_txn.commit().await.unwrap();

        let txn = db.begin(IsolationLevel::Snapshot).unwrap();
        let measured = MeasuredVectorTransaction::new(&txn);
        if compose {
            test_support::delete(&index, &measured, 1).await.unwrap();
            test_support::insert_fresh(&index, &measured, 1, &[0.0, 1.0], Some(0))
                .await
                .unwrap();
        } else {
            test_support::upsert(&index, &measured, 1, &[0.0, 1.0], Some(0))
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
    let scoped = VectorIndex::<Cosine>::from_generation(
        &test_support::handle::<Cosine>("scoped", scope, 2),
        Arc::default(),
    );
    let physical = scoped.vector_key(VectorKey::TxnGuard(VectorTxnGuardKey::new(scoped.id())));
    assert!(scoped.strip_physical_key(&physical).is_ok());
    assert!(scoped.strip_physical_key(b"outside-tenant").is_err());

    let store = Arc::new(
        VectorMemoryStoreBuilder::new(
            DataScope::LegacyUnscoped,
            index_id_from_name("modes"),
            u64::MAX,
        )
        .build(),
    );
    let managed_read = test_support::index::<Cosine>("modes", 2)
        .with_managed_read_cache(
            Arc::clone(&store),
            Arc::new(VectorMemoryPendingDirtyRows::default()),
        )
        .unwrap();
    assert!(!managed_read.is_memory_node_dirty(1));
    assert!(!managed_read.is_memory_upper_neighbors_dirty(1, 1));
    let wrong_store = Arc::new(
        VectorMemoryStoreBuilder::new(scope, index_id_from_name("modes"), u64::MAX).build(),
    );
    assert!(matches!(
        test_support::index::<Cosine>("modes", 2).with_managed_read_cache(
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
async fn current_mutations_never_write_legacy_guard_and_drop_scrubs_it() {
    let db = test_inner_db("current_mutations_without_legacy_guard").await;
    let index = create_test_vector_index(&db, "current_mutations_without_legacy_guard_idx").await;
    let guard_key = index.vector_key(VectorKey::TxnGuard(VectorTxnGuardKey::new(index.id())));

    assert!(db.get(&guard_key).await.unwrap().is_none());
    insert_test_vector(&db, &index, 1, &[1.0, 0.0]).await;
    assert!(db.get(&guard_key).await.unwrap().is_none());
    let txn = db.begin(IsolationLevel::Snapshot).unwrap();
    test_support::delete(&index, &MeasuredVectorTransaction::new(&txn), 1)
        .await
        .unwrap();
    txn.commit().await.unwrap();
    assert!(db.get(&guard_key).await.unwrap().is_none());

    let txn = db.begin(IsolationLevel::Snapshot).unwrap();
    txn.put(
        &guard_key,
        crate::encoding::v2::legacy::vector::transaction_guard::encode_active_txn_guard(),
    )
    .unwrap();
    txn.commit().await.unwrap();
    assert!(db.get(&guard_key).await.unwrap().is_some());

    let txn = db.begin(IsolationLevel::Snapshot).unwrap();
    index.drop(&txn).await.unwrap();
    txn.commit().await.unwrap();
    assert!(db.get(&guard_key).await.unwrap().is_none());
    assert!(index.get_metadata(db.as_ref()).await.unwrap().is_none());
}

#[tokio::test]
async fn test_public_index_lifecycle_covers_errors_search_stats_and_drop() {
    let db = test_inner_db("public_vector_index_lifecycle").await;
    let index = test_support::searchable_index::<Cosine>("public_vector_index_lifecycle_idx", 2);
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
        test_support::upsert(
            &index,
            &MeasuredVectorTransaction::new(&txn),
            1,
            &[1.0, 0.0],
            None
        )
        .await,
        Err(HelixDbError::IndexNotFound(_))
    ));
    assert!(matches!(
        test_support::delete(&index, &MeasuredVectorTransaction::new(&txn), 1).await,
        Err(HelixDbError::IndexNotFound(_))
    ));
    assert!(index
        .stage_create(
            &MeasuredVectorTransaction::new(&txn),
            VectorIndexConfig::new("different-name", "embedding", 2)
        )
        .await
        .is_err());
    index
        .stage_create(
            &MeasuredVectorTransaction::new(&txn),
            VectorIndexConfig::new(index.name(), "embedding", 2),
        )
        .await
        .unwrap();
    assert!(matches!(
        index
            .stage_create(
                &MeasuredVectorTransaction::new(&txn),
                VectorIndexConfig::new(index.name(), "embedding", 2)
            )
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
        Err(HelixDbError::InvalidVector(
            vector::VectorValidationError::DimensionMismatch(vector::VectorDimensionMismatch {
                expected: 2,
                actual: 1,
            })
        ))
    ));
    assert!(matches!(
        index.search_with_stats(&txn, &[1.0], &params).await,
        Err(HelixDbError::InvalidVector(
            vector::VectorValidationError::DimensionMismatch(vector::VectorDimensionMismatch {
                expected: 2,
                actual: 1,
            })
        ))
    ));
    assert!(matches!(
        test_support::upsert(
            &index,
            &MeasuredVectorTransaction::new(&txn),
            1,
            &[1.0],
            None
        )
        .await,
        Err(HelixDbError::InvalidVector(
            vector::VectorValidationError::DimensionMismatch(vector::VectorDimensionMismatch {
                expected: 2,
                actual: 1,
            })
        ))
    ));
    assert!(matches!(
        test_support::upsert(
            &index,
            &MeasuredVectorTransaction::new(&txn),
            1,
            &[f32::NAN, 0.0],
            None
        )
        .await,
        Err(HelixDbError::InvalidVector(
            vector::VectorValidationError::NonFiniteComponent { index: 0 }
        ))
    ));
    assert!(matches!(
        index.search(&txn, &[0.0, f32::INFINITY], &params).await,
        Err(HelixDbError::InvalidVector(
            vector::VectorValidationError::NonFiniteComponent { index: 1 }
        ))
    ));
    assert!(matches!(
        index
            .search_with_stats(&txn, &[f32::NEG_INFINITY, 0.0], &params)
            .await,
        Err(HelixDbError::InvalidVector(
            vector::VectorValidationError::NonFiniteComponent { index: 0 }
        ))
    ));
    assert!(matches!(
        test_support::upsert(
            &index,
            &MeasuredVectorTransaction::new(&txn),
            1,
            &[0.0, 0.0],
            None
        )
        .await,
        Err(HelixDbError::InvalidVector(
            vector::VectorValidationError::ZeroNormCosineVector
        ))
    ));
    assert!(matches!(
        index.search(&txn, &[0.0, 0.0], &params).await,
        Err(HelixDbError::InvalidVector(
            vector::VectorValidationError::ZeroNormCosineVector
        ))
    ));
    test_support::delete(&index, &MeasuredVectorTransaction::new(&txn), 999)
        .await
        .unwrap();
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
    test_support::delete(&index, &MeasuredVectorTransaction::new(&txn), 2)
        .await
        .unwrap();
    test_support::delete(&index, &MeasuredVectorTransaction::new(&txn), 2)
        .await
        .unwrap();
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
    let index = test_support::TestVectorIndex::<Cosine>::new(test_support::configured::<Cosine>(
        test_support::handle::<Cosine>(
            "phase0_public_result_and_io_baseline_idx",
            crate::encoding::keys::scope::DataScope::LegacyUnscoped,
            2,
        ),
        |definition| definition.with_m(4)?.with_m0(8)?.with_ef_construction(16),
    ))
    .map(|index| {
        index
            .with_scripted_layers(vec![0, 1, 2, 0])
            .unwrap()
            .with_search_seed(0x5EED)
    });
    let txn = db.begin(IsolationLevel::Snapshot).unwrap();
    index
        .stage_create(
            &MeasuredVectorTransaction::new(&txn),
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
async fn test_layer0_search_modes_cover_sampling_and_filtering() {
    let db = test_inner_db("layer0_search_modes").await;
    let index = test_support::TestVectorIndex::<Cosine>::new(test_support::configured::<Cosine>(
        test_support::handle::<Cosine>(
            "layer0_search_modes_idx",
            crate::encoding::keys::scope::DataScope::LegacyUnscoped,
            2,
        ),
        |definition| {
            definition
                .with_m(8)?
                .with_m0(16)?
                .with_ef_construction(32)?
                .with_simhash_threshold(0)?
                .with_sampling_ratio(0.5)
        },
    ));
    let txn = db.begin(IsolationLevel::Snapshot).unwrap();
    index
        .stage_create(
            &MeasuredVectorTransaction::new(&txn),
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
        test_support::insert_fresh(
            &index,
            &MeasuredVectorTransaction::new(&txn),
            offset + 1,
            &[angle.cos(), angle.sin()],
            None,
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
                .unwrap(),
        )
        .await
        .unwrap();
    assert!(!always_results.is_empty());
    assert!(always_stats.simhash_examined > 0);
    assert!(always_stats.simhash_passed_before_sampling > 0);
    assert_eq!(always_stats.avg_active_simhash_threshold, 0.0);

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
                .unwrap(),
        )
        .await
        .unwrap();
    assert!(!adaptive_results.is_empty());
    assert!(adaptive_stats.expansion_steps > 0);
    assert!(adaptive_stats.txn_get_total > 0);
    assert!(adaptive_stats.avg_effective_beam_len >= 1.0);

    for stats in [&off_stats, &always_stats, &adaptive_stats] {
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

/// An index that stores full sampling and a zero threshold makes `Always`
/// filter nothing and sample everything, so it finds what the exact search
/// finds.
#[tokio::test]
async fn always_mode_at_full_sampling_and_zero_threshold_matches_the_exact_search() {
    let db = test_inner_db("layer0_full_sampling").await;
    let index = test_support::TestVectorIndex::<Cosine>::new(test_support::configured::<Cosine>(
        test_support::handle::<Cosine>(
            "layer0_full_sampling_idx",
            crate::encoding::keys::scope::DataScope::LegacyUnscoped,
            2,
        ),
        |definition| {
            definition
                .with_m(8)?
                .with_m0(16)?
                .with_ef_construction(32)?
                .with_simhash_threshold(0)?
                .with_sampling_ratio(1.0)
        },
    ));
    let txn = db.begin(IsolationLevel::Snapshot).unwrap();
    index
        .stage_create(
            &MeasuredVectorTransaction::new(&txn),
            VectorIndexConfig::new(index.name(), "embedding", 2)
                .with_m(8)
                .with_m0(16)
                .with_ef_construction(32)
                .with_simhash_threshold(0)
                .with_sampling_ratio(1.0),
        )
        .await
        .unwrap();
    for offset in 0..32u64 {
        let angle = (offset as f32) * std::f32::consts::TAU / 32.0;
        test_support::insert_fresh(
            &index,
            &MeasuredVectorTransaction::new(&txn),
            offset + 1,
            &[angle.cos(), angle.sin()],
            None,
        )
        .await
        .unwrap();
    }
    txn.commit().await.unwrap();

    let txn = db.begin(IsolationLevel::Snapshot).unwrap();
    let search = |mode| {
        SearchParams::new(5)
            .unwrap()
            .with_ef(16)
            .unwrap()
            .with_simhash_mode(mode)
            .with_pre_simhash_sampling_ratio(1.0)
            .unwrap()
    };
    let ids = |results: Vec<SearchResult>| {
        results
            .into_iter()
            .map(|result| result.entity_id())
            .collect::<Vec<_>>()
    };
    let exact = index
        .search(&txn, &[1.0, 0.0], &search(SimHashMode::Off))
        .await
        .unwrap();
    assert_eq!(exact.len(), 5);
    assert_eq!(
        ids(index
            .search(&txn, &[1.0, 0.0], &search(SimHashMode::Always))
            .await
            .unwrap()),
        ids(exact)
    );
}

#[tokio::test]
async fn non_angular_metric_disables_filter_and_sampling_phases() {
    let db = test_inner_db("euclidean_filter_policy_disabled").await;
    let index =
        test_support::TestVectorIndex::<Euclidean>::new(test_support::configured::<Euclidean>(
            test_support::handle::<Euclidean>(
                "euclidean_filter_policy_disabled_idx",
                crate::encoding::keys::scope::DataScope::LegacyUnscoped,
                2,
            ),
            |definition| {
                definition
                    .with_simhash_threshold(64)?
                    .with_sampling_ratio(0.5)
            },
        ));
    let txn = db.begin(IsolationLevel::Snapshot).unwrap();
    index
        .stage_create(
            &MeasuredVectorTransaction::new(&txn),
            VectorIndexConfig::new(index.name(), "embedding", 2)
                .with_simhash_threshold(64)
                .with_sampling_ratio(0.5),
        )
        .await
        .unwrap();
    for node_id in 1..=24 {
        test_support::upsert(
            &index,
            &MeasuredVectorTransaction::new(&txn),
            node_id,
            &[node_id as f32, 1.0],
            None,
        )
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
    assert_eq!(stats.avg_active_sampling_ratio, 1.0);
    assert_eq!(stats.pre_simhash_sample_dropped, 0);
}

/// A handle no test seeded derives each search's seed from the query's
/// SimHash, the entry point and the beam width, as shipped.
#[test]
fn unseeded_handles_derive_every_search_seed_from_the_query() {
    let index = test_support::index::<Cosine>("query_derived_search_seed", 2);
    for (bits, entry_point, ef) in [
        (0x0123_4567_89AB_CDEF_u64, 42_u64, 128_usize),
        (1, 2, 3),
        (u64::MAX, u64::MAX, usize::MAX),
    ] {
        let simhash = SimHash::from_bits(bits);
        let seed = bits ^ entry_point.rotate_left(17) ^ (ef as u64).rotate_left(7);
        let mut actual = index.start_search_randomness(&simhash, entry_point, ef);
        let mut expected = super::super::randomness::SearchSession::seeded(seed);
        for _ in 0..64 {
            assert_eq!(actual.should_sample(0.37), expected.should_sample(0.37));
            assert_eq!(actual.choose_index(11), expected.choose_index(11));
        }
    }
}

/// A layer script must hold a layer, and a scripted handle cycles through
/// it instead of drawing layers.
#[test]
fn scripted_layers_require_a_layer_and_cycle() {
    assert!(matches!(
        test_support::index::<Cosine>("empty_layer_script", 2).with_scripted_layers(Vec::new()),
        Err(ScriptedLayerSelectorError::Empty)
    ));
    let index = test_support::index::<Cosine>("layer_script", 2)
        .with_scripted_layers(vec![0, 1, 7])
        .unwrap();
    let picked: Vec<u16> = (0..4).map(|_| index.select_mutation_layer(0.0)).collect();
    assert_eq!(picked, [0, 1, 7, 0]);
}

#[test]
fn test_fixed_search_seed_replays_independently_of_query_inputs() {
    let index = test_support::index::<Cosine>("fixed_search_seed", 2).with_search_seed(7);
    let mut first = index.start_search_randomness(&SimHash::from_bits(1), 2, 3);
    let mut second =
        index.start_search_randomness(&SimHash::from_bits(u64::MAX), u64::MAX, usize::MAX);

    for _ in 0..100 {
        assert_eq!(first.should_sample(0.37), second.should_sample(0.37));
        assert_eq!(first.choose_index(11), second.choose_index(11));
    }
}

#[tokio::test]
async fn test_resolve_canonical_key_missing_simhash_is_invariant_violation() {
    let db = test_inner_db("resolve_missing_simhash_invariant").await;
    let index = test_support::index::<Cosine>("resolve_missing_simhash_invariant_idx", 2);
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
        test_support::upsert(
            &index,
            &MeasuredVectorTransaction::new(&txn),
            (idx + 1) as NodeId,
            vector,
            None,
        )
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
        .map(|index| {
            index
                .with_scripted_layers(vec![0])
                .expect("known-fresh contract uses one deterministic layer")
        });

    let txn = db.begin(IsolationLevel::Snapshot).unwrap();
    test_support::insert_fresh(
        &index,
        &MeasuredVectorTransaction::new(&txn),
        1,
        &[1.0, 0.0],
        None,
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
                let index = test_support::searchable_index::<Cosine>(&name, 2).map(|index| {
                    index
                        .with_scripted_layers(vec![first_layer, fallback_layer, replacement_layer])
                        .unwrap()
                });
                let create = db.begin(IsolationLevel::Snapshot).unwrap();
                index
                    .stage_create(
                        &MeasuredVectorTransaction::new(&create),
                        VectorIndexConfig::new(&name, "embedding", 2),
                    )
                    .await
                    .unwrap();
                test_support::upsert(
                    &index,
                    &MeasuredVectorTransaction::new(&create),
                    0,
                    &[1.0, 0.0],
                    None,
                )
                .await
                .unwrap();
                test_support::upsert(
                    &index,
                    &MeasuredVectorTransaction::new(&create),
                    1,
                    &[0.0, 1.0],
                    None,
                )
                .await
                .unwrap();
                create.commit().await.unwrap();

                let replace = db.begin(IsolationLevel::Snapshot).unwrap();
                test_support::delete(&index, &MeasuredVectorTransaction::new(&replace), 0)
                    .await
                    .unwrap();
                test_support::upsert(
                    &index,
                    &MeasuredVectorTransaction::new(&replace),
                    0,
                    &[-1.0, 0.0],
                    None,
                )
                .await
                .unwrap();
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
async fn test_batch_item_fetch_matches_single_fetch_for_upper_cache_db_and_missing() {
    let db = test_inner_db("batch_fetch_upper_parity").await;
    let base_index = test_support::index::<Cosine>("batch_fetch_upper_parity_idx", 2);
    let cached_item = cosine_test_item(&[1.0, 0.0]);
    let pending_item = cosine_test_item(&[0.0, 1.0]);
    let mut store =
        VectorMemoryStoreBuilder::new(DataScope::LegacyUnscoped, base_index.id(), u64::MAX);
    store.insert_upper_vector(11, encode_item(&cached_item));
    let index = base_index
        .with_managed_read_cache(
            Arc::new(store.build()),
            Arc::new(VectorMemoryPendingDirtyRows::default()),
        )
        .unwrap();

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

#[test]
fn managed_read_attachment_validates_identity() {
    let base_index = test_support::index::<Cosine>("snapshot_lookup_only_idx", 2);
    let store = Arc::new(
        VectorMemoryStoreBuilder::new(DataScope::LegacyUnscoped, base_index.id(), u64::MAX).build(),
    );

    let read_index = base_index
        .with_managed_read_cache(store, Arc::new(VectorMemoryPendingDirtyRows::default()))
        .unwrap();
    assert!(!read_index.is_memory_node_dirty(1));
}

#[tokio::test]
async fn test_pending_dirty_rows_bypass_stale_upper_vector_cache() {
    let db = test_inner_db("pending_dirty_bypasses_upper_vector_cache").await;
    let base_index =
        test_support::index::<Cosine>("pending_dirty_bypasses_upper_vector_cache_idx", 2);
    let node_id = 42;
    let stale_item = cosine_test_item(&[1.0, 0.0]);
    let fresh_item = cosine_test_item(&[0.0, 1.0]);
    let mut store =
        VectorMemoryStoreBuilder::new(DataScope::LegacyUnscoped, base_index.id(), u64::MAX);
    store.insert_upper_vector(node_id, encode_item(&stale_item));
    let store = Arc::new(store.build());
    let pending_rows = Arc::new(VectorMemoryPendingDirtyRows::default());
    let index = base_index
        .with_managed_read_cache(Arc::clone(&store), Arc::clone(&pending_rows))
        .unwrap();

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
    test_support::delete(&index, &MeasuredVectorTransaction::new(&txn), 2)
        .await
        .unwrap();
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
    test_support::delete(&index, &MeasuredVectorTransaction::new(&txn), 2)
        .await
        .unwrap();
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
            let index = test_support::index::<Cosine>(
                format!("neighbor-invariants-m{connections}-beam{construction_beam}"),
                DIMENSION,
            );
            let txn = db.begin(IsolationLevel::Snapshot).unwrap();
            index
                .stage_create(
                    &MeasuredVectorTransaction::new(&txn),
                    VectorIndexConfig::new(index.name(), "embedding", DIMENSION)
                        .with_m(connections)
                        .with_m0(layer0_connections)
                        .with_ef_construction(construction_beam)
                        .with_ml(f32::MIN_POSITIVE),
                )
                .await
                .unwrap();
            for node_id in 1..=ENTITY_COUNT {
                test_support::upsert(
                    &index,
                    &MeasuredVectorTransaction::new(&txn),
                    node_id,
                    &invariant_matrix_vector(node_id, DIMENSION),
                    None,
                )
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
    test_support::delete(&index, &MeasuredVectorTransaction::new(&txn), 2)
        .await
        .unwrap();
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
            &mut MutationContext {
                txn: &measured,
                cache: &mut mutation_cache,
                scratch: &mut MutationScratch::default(),
            },
            InsertQuery {
                node_id: 42,
                item: &query_item,
            },
            &[stale_entry],
            0,
            8,
        )
        .await
        .unwrap();
    assert!(
        !results.is_empty(),
        "beam search should fall back to a live candidate instead of failing"
    );
}
