//! Production contracts for the vector-index facade.
//!
//! This child module exercises descriptor-bound projection
//! identity, write-once dimension proof, DDL validation, current typed row
//! lookup, operation-local caching, fail-closed corruption handling,
//! search diagnostics, and exhaustive drop. Fixtures use only the deployed
//! `encoding::v2` vector keys and values in isolated in-memory databases.

use std::collections::HashMap;
use std::num::{NonZeroU64, NonZeroUsize};
use std::sync::Arc;

use bytes::Bytes;
use slatedb::object_store::memory::InMemory;
use slatedb::{Db, IsolationLevel};

use super::*;
use crate::config::VectorIndexDefinition;
use crate::encoding::v2::keys::indexes::vector::{
    VectorIndexMetadataKey, VectorKey, VectorSimHashKey, VectorStorageLane, VectorUpperNeighborsKey,
};
use crate::index_lifecycle::ValidatedVectorIndexDefinition;
use crate::search::vector::cache::store::VectorMemoryStoreBuilder;
use crate::search::vector::distance::{self, Cosine};
use crate::search::vector::read_fault::{FaultingRead, ReadFault};
use crate::search::vector::simhash::SimHasherRegistryLimits;
use crate::search::vector::test_support;
use crate::search::vector::VectorBuildSession;
use crate::search::vector::{
    encode_item, CanonicalVectorDirectoryBackfillOutcome, Item, LegacyVectorValidationMode,
    LegacyVectorValidationOutcome, SimHashDirectoryValidationMode,
    SimHashDirectoryValidationOutcome, SimHashMode, SimHasherRegistry, VectorDistanceMetric,
    VectorMetadataEncoding, VectorMetadataOpen,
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
    assert_eq!(fetch.simhash_multi_get_calls, 2);
    assert_eq!(fetch.simhash_fetch_ns, 3);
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
