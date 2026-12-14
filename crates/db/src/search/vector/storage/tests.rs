use std::sync::Arc;

use slatedb::object_store::memory::InMemory;
use slatedb::IsolationLevel;

use super::*;
use crate::config::VectorIndexDefinition;
use crate::encoding::keys::scope::TenantId;
use crate::encoding::v2::keys::indexes::vector::VectorIndexMetadataKey;
use crate::encoding::v2::values::indexes::vector::simhash::encode_simhash;
use crate::index_lifecycle::ValidatedDynamicIndexDefinition;
use crate::search::vector::{distance, Item, VectorDistanceMetric};

fn legacy_definition() -> ValidatedVectorIndexDefinition {
    let definition: ValidatedDynamicIndexDefinition =
        VectorIndexDefinition::new_node("Document", "embedding", 3, VectorDistanceMetric::Cosine)
            .unwrap()
            .try_into()
            .unwrap();
    let ValidatedDynamicIndexDefinition::Vector(definition) = definition else {
        unreachable!("vector definition validates as vector")
    };
    definition
}

async fn database(label: &str) -> slatedb::Db {
    slatedb::Db::open(
        format!("vector-storage-{label}-{}", uuid::Uuid::new_v4()),
        Arc::new(InMemory::new()),
    )
    .await
    .expect("vector storage test database opens")
}

fn legacy_metadata_bytes(
    definition: &ValidatedVectorIndexDefinition,
    physical_name: &str,
    entry_point: Option<NodeId>,
) -> Bytes {
    let mut metadata = VectorIndexMetadata::new(VectorIndexConfig::from_v2_definition(
        definition,
        physical_name,
    ));
    metadata.entry_point = entry_point;
    Bytes::copy_from_slice(
        &crate::encoding::v2::legacy::vector::metadata::encode_legacy_metadata_for_contract(
            &metadata,
        ),
    )
}

fn current_metadata_bytes(
    definition: &ValidatedVectorIndexDefinition,
    physical_name: &str,
    entry_point: Option<NodeId>,
) -> Bytes {
    let mut metadata = VectorIndexMetadata::new(VectorIndexConfig::from_v2_definition(
        definition,
        physical_name,
    ));
    metadata.entry_point = entry_point;
    Bytes::copy_from_slice(&encode_metadata(&metadata))
}

#[tokio::test]
async fn legacy_layer_zero_emits_exact_bounded_directory_tokens() {
    let db = slatedb::Db::open(
        "legacy-validation-directory-tokens",
        Arc::new(InMemory::new()),
    )
    .await
    .unwrap();
    let physical_name = "legacy-validation-directory-tokens";
    let definition = legacy_definition();
    let keyspace =
        VectorRowKeyspace::from_legacy_name(physical_name.into(), DataScope::LegacyUnscoped);
    let metadata = VectorIndexMetadata::new(VectorIndexConfig::from_v2_definition(
        &definition,
        physical_name,
    ));
    let order_code = 17;
    let node_id = 23;
    let vector_key = keyspace.key(VectorKey::Vector(VectorItemKey::new(
        keyspace.index_id(),
        order_code,
        node_id,
    )));
    let vector_value =
        crate::search::vector::encode_item(&Item::<distance::Cosine>::new(vec![1.0, 0.0, 0.0]));
    let transaction = db.begin(IsolationLevel::Snapshot).unwrap();
    transaction
        .put(
            keyspace.key(VectorKey::IndexMetadata(VectorIndexMetadataKey::new(
                keyspace.index_id(),
            ))),
            Bytes::copy_from_slice(
                &crate::encoding::v2::legacy::vector::metadata::encode_legacy_metadata_for_contract(
                    &metadata,
                ),
            ),
        )
        .unwrap();
    transaction.put(&vector_key, &vector_value).unwrap();
    transaction.commit().await.unwrap();

    let transaction = db.begin(IsolationLevel::Snapshot).unwrap();
    let rows = VectorRows::new(&transaction, &keyspace);
    assert!(matches!(
        rows.validate_legacy_physical::<distance::Cosine>(
            VectorStorageLane::Layer0,
            None,
            &definition,
            LegacyVectorValidationMode::BackfillSimHashDirectory {
                max_output_operations: NonZeroU64::MIN,
                max_output_bytes: NonZeroU64::MIN,
            },
            usize::MAX,
            u64::MAX,
        )
        .await
        .unwrap(),
        LegacyVectorValidationOutcome::Oversized { limit: 1, .. }
    ));
    let outcome = rows
        .validate_legacy_physical::<distance::Cosine>(
            VectorStorageLane::Layer0,
            None,
            &definition,
            LegacyVectorValidationMode::BackfillSimHashDirectory {
                max_output_operations: NonZeroU64::MIN,
                max_output_bytes: NonZeroU64::new(u64::MAX).unwrap(),
            },
            usize::MAX,
            u64::MAX,
        )
        .await
        .unwrap();
    let LegacyVectorValidationOutcome::Valid {
        directory_entries,
        predicted_directory_writes,
        rows: 1,
        exhausted: true,
        ..
    } = outcome
    else {
        panic!("one canonical vector must emit one complete marker token");
    };
    assert_eq!(directory_entries.len(), 1);
    assert_eq!(predicted_directory_writes.operations(), 1);
    let expected_marker_key = keyspace.key(VectorKey::SimHashDirectory(
        VectorSimHashDirectoryKey::new(keyspace.index_id(), order_code, node_id),
    ));
    assert_eq!(
        predicted_directory_writes.encoded_bytes(),
        u64::try_from(expected_marker_key.len() + encode_simhash_directory_marker_v1().len())
            .unwrap()
    );
    let recorder = super::super::VectorWriteRecorder::new();
    let measured = recorder.bind(&transaction);
    VectorWriteRows::new(&measured, &keyspace)
        .put_simhash_directory_entry(&directory_entries[0])
        .unwrap();
    assert_eq!(measured.measurement().unwrap(), predicted_directory_writes);
    transaction.commit().await.unwrap();
    assert_eq!(
        db.get(expected_marker_key).await.unwrap().unwrap(),
        Bytes::copy_from_slice(&encode_simhash_directory_marker_v1())
    );
    db.close().await.unwrap();
}

#[test]
fn keyspace_preserves_legacy_bytes_and_rejects_cross_tenant_scan_keys() {
    let physical_name = "typed-row-keyspace";
    let index_id = index_id_from_name(physical_name);
    let logical_key = VectorKey::IndexMetadata(VectorIndexMetadataKey::new(index_id));
    let legacy = VectorRowKeyspace::new(physical_name.to_string(), DataScope::LegacyUnscoped);
    assert_eq!(legacy.physical_name(), physical_name);
    assert_eq!(legacy.index_id(), index_id);
    assert_eq!(legacy.key(logical_key), logical_key.to_bytes());

    let first_scope = DataScope::Tenant(TenantId::from_u128(1));
    let second_scope = DataScope::Tenant(TenantId::from_u128(2));
    let first = VectorRowKeyspace::new(physical_name.to_string(), first_scope);
    let second = VectorRowKeyspace::new(physical_name.to_string(), second_scope);
    let first_key = first.key(logical_key);
    let second_key = second.key(logical_key);

    assert_eq!(
        first.strip_physical_key(&first_key).unwrap(),
        logical_key.to_bytes()
    );
    assert!(first.strip_physical_key(&second_key).is_err());
}

#[test]
fn canonical_keyspace_uses_allocated_id_without_name_hashing() {
    let physical_index_id = VectorPhysicalIndexId::new(42).unwrap();
    let keyspace = VectorRowKeyspace::from_allocated(
        "diagnostic-name-is-not-row-identity".to_string(),
        physical_index_id,
        DataScope::LegacyUnscoped,
    );
    assert_eq!(keyspace.index_id(), 42);
    assert_ne!(
        keyspace.index_id(),
        index_id_from_name(keyspace.physical_name())
    );
    assert_eq!(
        keyspace.key(VectorKey::IndexMetadata(VectorIndexMetadataKey::new(42))),
        VectorKey::IndexMetadata(VectorIndexMetadataKey::new(42)).to_bytes()
    );
}

#[test]
fn canonical_vector_tokens_preserve_deployed_bytes_and_physical_order() {
    let physical_name = "typed-row-keyspace";
    let keyspace = VectorRowKeyspace::new(physical_name.to_string(), DataScope::LegacyUnscoped);
    let first_node_id = 7;
    let first_order_code = 11;
    let second_node_id = 3;
    let second_order_code = 12;

    let first = keyspace.canonical_vector_row_key(first_node_id, first_order_code);
    let second = keyspace.canonical_vector_row_key(second_node_id, second_order_code);
    let deployed_first = keyspace.key(VectorKey::Vector(VectorItemKey::new(
        keyspace.index_id(),
        first_order_code,
        first_node_id,
    )));

    assert_eq!(first.physical_key, deployed_first);
    assert_eq!(
        first.physical_order(&second),
        first.physical_key.cmp(&second.physical_key)
    );
    assert_eq!(first.physical_order(&second), std::cmp::Ordering::Less);
}

/// Proves typed reads preserve absence and reject malformed row state.
#[tokio::test]
async fn typed_hot_rows_decode_without_exposing_physical_keys() {
    let db = slatedb::Db::open("typed-hot-vector-rows", Arc::new(InMemory::new()))
        .await
        .unwrap();
    let keyspace =
        VectorRowKeyspace::new("typed-hot-vector-rows".into(), DataScope::LegacyUnscoped);
    let txn = db.begin(IsolationLevel::Snapshot).unwrap();
    let valid_simhash = SimHash::from_bits(0x1234_5678_9abc_def0);
    txn.put(
        keyspace.key(VectorKey::SimHash(VectorSimHashKey::new(
            keyspace.index_id(),
            2,
        ))),
        encode_simhash(valid_simhash.bits()),
    )
    .unwrap();
    txn.put(
        keyspace.key(VectorKey::SimHash(VectorSimHashKey::new(
            keyspace.index_id(),
            3,
        ))),
        Bytes::from_static(b"invalid"),
    )
    .unwrap();
    txn.put(
        keyspace.key(VectorKey::UpperNeighbors(VectorUpperNeighborsKey::new(
            keyspace.index_id(),
            2,
            7,
        ))),
        encode_upper_neighbors(&[4, 9]).unwrap(),
    )
    .unwrap();
    txn.put(
        keyspace.key(VectorKey::UpperVector(VectorUpperVectorKey::new(
            keyspace.index_id(),
            7,
        ))),
        Bytes::from_static(b"item-payload"),
    )
    .unwrap();

    let rows = VectorRows::new(&txn, &keyspace);
    assert_eq!(
        rows.simhash_rows(&[1, 2, 3]).await.unwrap(),
        vec![
            SimHashRow::Missing,
            SimHashRow::Present(valid_simhash),
            SimHashRow::Corrupt,
        ]
    );
    assert_eq!(rows.upper_neighbors(2, 7).await.unwrap(), Some(vec![4, 9]));
    assert_eq!(rows.upper_neighbors(2, 8).await.unwrap(), None);
    assert_eq!(
        rows.upper_vector_rows(&[7, 8]).await.unwrap(),
        vec![Some(Bytes::from_static(b"item-payload")), None]
    );
    assert_eq!(
        rows.upper_vector_row(7).await.unwrap(),
        Some(Bytes::from_static(b"item-payload"))
    );
    txn.rollback();
}

/// Transaction reader that counts the `multi_get` calls one batch issues.
struct CountingMultiGet<'a> {
    transaction: &'a slatedb::DbTransaction,
    multi_gets: std::sync::atomic::AtomicUsize,
}

#[async_trait::async_trait]
impl DbReadOps for CountingMultiGet<'_> {
    async fn get_with_options<K: AsRef<[u8]> + Send>(
        &self,
        key: K,
        options: &slatedb::config::ReadOptions,
    ) -> Result<Option<Bytes>, slatedb::Error> {
        self.transaction.get_with_options(key, options).await
    }

    async fn multi_get_with_options<K>(
        &self,
        keys: &[K],
        options: &slatedb::config::ReadOptions,
    ) -> Result<Vec<Option<Bytes>>, slatedb::Error>
    where
        K: AsRef<[u8]> + Send + Sync,
    {
        self.multi_gets
            .fetch_add(1, std::sync::atomic::Ordering::Relaxed);
        self.transaction.multi_get_with_options(keys, options).await
    }

    async fn get_key_value_with_options<K: AsRef<[u8]> + Send>(
        &self,
        key: K,
        options: &slatedb::config::ReadOptions,
    ) -> Result<Option<slatedb::KeyValue>, slatedb::Error> {
        self.transaction
            .get_key_value_with_options(key, options)
            .await
    }

    async fn scan_with_options<T>(
        &self,
        range: T,
        options: &slatedb::config::ScanOptions,
    ) -> Result<slatedb::DbIterator, slatedb::Error>
    where
        T: slatedb::ByteRangeBounds + Send,
    {
        self.transaction.scan_with_options(range, options).await
    }
}

/// Proves the keyspace's batch policy alone decides how many `multi_get`
/// calls one batch issues: a keyspace without a block cache reads SST
/// filters and indexes once, while concurrent runs split a batch of HNSW
/// size as well as a large one, and keep caller order and absence across
/// run boundaries.
#[tokio::test]
async fn batch_read_policy_bounds_multi_gets_and_preserves_caller_order() {
    let db = slatedb::Db::open("concurrent-vector-rows", Arc::new(InMemory::new()))
        .await
        .unwrap();
    let keyspace =
        VectorRowKeyspace::new("concurrent-vector-rows".into(), DataScope::LegacyUnscoped);
    let txn = db.begin(IsolationLevel::Snapshot).unwrap();
    let present = |node_id: NodeId| !node_id.is_multiple_of(3);
    (1..=1_031)
        .filter(|node_id| present(*node_id))
        .for_each(|node_id| {
            txn.put(
                keyspace.key(VectorKey::SimHash(VectorSimHashKey::new(
                    keyspace.index_id(),
                    node_id,
                ))),
                encode_simhash(node_id),
            )
            .unwrap();
        });

    // (batch length, most concurrent calls): 4-key runs up to 64 keys,
    // then runs that spread the batch over 16, capped at 32 keys.
    for (batch_len, concurrent_calls) in [(3, 1), (20, 5), (32, 8), (1_031, 33)] {
        // Descending order is the opposite of physical key order.
        let node_ids = (1..=batch_len).rev().collect::<Vec<NodeId>>();
        let expected = node_ids
            .iter()
            .map(|node_id| match present(*node_id) {
                true => SimHashRow::Present(SimHash::from_bits(*node_id)),
                false => SimHashRow::Missing,
            })
            .collect::<Vec<_>>();
        for (batch_reads, multi_gets) in [
            (BatchReads::Single, 1),
            (BatchReads::Concurrent, concurrent_calls),
        ] {
            let keyspace = keyspace.clone().with_batch_reads(batch_reads);
            let read = CountingMultiGet {
                transaction: &txn,
                multi_gets: std::sync::atomic::AtomicUsize::new(0),
            };
            let rows = VectorRows::new(&read, &keyspace)
                .simhash_rows(&node_ids)
                .await
                .unwrap();
            assert_eq!(rows, expected, "{batch_reads:?} {batch_len}");
            // Concurrent runs are sized to the share of the process-wide
            // allowance free at the time, so tests running alongside can
            // only lower the count.
            let calls = read.multi_gets.load(std::sync::atomic::Ordering::Relaxed);
            assert!(
                (1..=multi_gets).contains(&calls),
                "{batch_reads:?} {batch_len}: {calls} calls"
            );
        }
    }
    txn.rollback();
}

/// Proves the batch-read policy never distinguishes namespaces: a cleanup
/// token scanned through a concurrent handle is deleted through a
/// single-fetch handle of the same namespace, while another scope's
/// handle still rejects it.
#[tokio::test]
async fn batch_read_policy_is_not_part_of_keyspace_identity() {
    let db = database("keyspace-identity").await;
    let single = VectorRowKeyspace::new("keyspace-identity".into(), DataScope::LegacyUnscoped);
    let concurrent = single.clone().with_batch_reads(BatchReads::Concurrent);
    let foreign = VectorRowKeyspace::new(
        "keyspace-identity".into(),
        DataScope::Tenant(TenantId::from_u128(1)),
    );
    assert_eq!(single, concurrent);
    assert_ne!(single, foreign);
    db.put(
        single.key(VectorKey::SimHash(VectorSimHashKey::new(
            single.index_id(),
            1,
        ))),
        encode_simhash(1),
    )
    .await
    .unwrap();

    let transaction = db.begin(IsolationLevel::Snapshot).unwrap();
    let row = VectorRows::new(&transaction, &concurrent)
        .cleanup_scan(VectorCleanupFrom::Start)
        .await
        .unwrap()
        .next()
        .await
        .unwrap()
        .expect("the namespace holds one row");
    let write = MeasuredVectorTransaction::new(&transaction);
    assert!(matches!(
        VectorWriteRows::new(&write, &foreign).delete_cleanup_row(&row),
        Err(HelixDbError::InvariantViolation(_))
    ));
    VectorWriteRows::new(&write, &single)
        .delete_cleanup_row(&row)
        .expect("a token is valid for every handle of its namespace");
    transaction.commit().await.unwrap();

    assert!(VectorRows::new(&db, &single)
        .cleanup_scan(VectorCleanupFrom::Start)
        .await
        .unwrap()
        .next()
        .await
        .unwrap()
        .is_none());
    db.close().await.unwrap();
}

#[tokio::test]
async fn legacy_migration_read_classifies_every_persisted_row_state() {
    let db = database("migration-read").await;
    let physical_name = "legacy-migration-read";
    let definition = legacy_definition();
    let keyspace =
        VectorRowKeyspace::from_legacy_name(physical_name.into(), DataScope::LegacyUnscoped);
    let rows = VectorRows::new(&db, &keyspace);
    let metadata_key = keyspace.key(VectorKey::IndexMetadata(VectorIndexMetadataKey::new(
        keyspace.index_id(),
    )));

    assert!(matches!(
        rows.legacy_vector_for_migration::<distance::Cosine>(1, &definition)
            .await
            .unwrap(),
        LegacyVectorMigrationRead::Absent { input_bytes } if input_bytes > 0
    ));
    db.put(
        &metadata_key,
        legacy_metadata_bytes(&definition, physical_name, None),
    )
    .await
    .unwrap();
    assert!(matches!(
        rows.legacy_vector_for_migration::<distance::Cosine>(1, &definition)
            .await
            .unwrap(),
        LegacyVectorMigrationRead::Absent { input_bytes } if input_bytes > 0
    ));

    let orphan_layer0 = keyspace.key(VectorKey::Layer0Neighbors(VectorLayer0NeighborsKey::new(
        keyspace.index_id(),
        2,
    )));
    db.put(&orphan_layer0, encode_layer0_neighbors(&[]))
        .await
        .unwrap();
    assert!(matches!(
        rows.legacy_vector_for_migration::<distance::Cosine>(2, &definition)
            .await,
        Err(HelixDbError::InvariantViolation(_))
    ));

    let simhash_bits = 17;
    for entity_id in [3, 4] {
        db.put(
            keyspace.key(VectorKey::SimHash(VectorSimHashKey::new(
                keyspace.index_id(),
                entity_id,
            ))),
            encode_simhash(simhash_bits),
        )
        .await
        .unwrap();
    }
    assert!(matches!(
        rows.legacy_vector_for_migration::<distance::Cosine>(3, &definition)
            .await
            .unwrap(),
        LegacyVectorMigrationRead::Absent { input_bytes } if input_bytes > 0
    ));

    let vector = vec![1.0, 0.0, 0.0];
    db.put(
        keyspace.key(VectorKey::Vector(VectorItemKey::new(
            keyspace.index_id(),
            super::super::simhash::order_code_from_simhash_bits(simhash_bits),
            4,
        ))),
        crate::search::vector::encode_item(&Item::<distance::Cosine>::new(vector.clone())),
    )
    .await
    .unwrap();
    assert!(matches!(
        rows.legacy_vector_for_migration::<distance::Cosine>(4, &definition)
            .await
            .unwrap(),
        LegacyVectorMigrationRead::Present { vector: observed, input_bytes }
            if observed == vector && input_bytes > 0
    ));

    db.put(
        keyspace.key(VectorKey::SimHash(VectorSimHashKey::new(
            keyspace.index_id(),
            5,
        ))),
        Bytes::from_static(b"malformed"),
    )
    .await
    .unwrap();
    assert!(rows
        .legacy_vector_for_migration::<distance::Cosine>(5, &definition)
        .await
        .is_err());

    db.put(
        &metadata_key,
        legacy_metadata_bytes(&definition, "different-physical-name", None),
    )
    .await
    .unwrap();
    assert!(matches!(
        rows.legacy_vector_for_migration::<distance::Cosine>(1, &definition)
            .await,
        Err(HelixDbError::IndexCatalogCorruption(_))
    ));
    db.put(&metadata_key, Bytes::from_static(b"malformed"))
        .await
        .unwrap();
    assert!(rows
        .legacy_vector_for_migration::<distance::Cosine>(1, &definition)
        .await
        .is_err());
    db.close().await.unwrap();
}

#[tokio::test]
async fn simhash_directory_validation_covers_preflight_and_terminal_proofs() {
    let db = database("directory-validation").await;
    let physical_name = "directory-validation";
    let definition = legacy_definition();
    let keyspace =
        VectorRowKeyspace::from_legacy_name(physical_name.into(), DataScope::LegacyUnscoped);
    let rows = VectorRows::new(&db, &keyspace);
    let entity_id = 7;
    let simhash_bits = 17;
    let order_code = super::super::simhash::order_code_from_simhash_bits(simhash_bits);
    let marker_key = keyspace.key(VectorKey::SimHashDirectory(VectorSimHashDirectoryKey::new(
        keyspace.index_id(),
        order_code,
        entity_id,
    )));
    let canonical_key = keyspace.key(VectorKey::Vector(VectorItemKey::new(
        keyspace.index_id(),
        order_code,
        entity_id,
    )));
    let metadata_key = keyspace.key(VectorKey::IndexMetadata(VectorIndexMetadataKey::new(
        keyspace.index_id(),
    )));
    let simhash_key = keyspace.key(VectorKey::SimHash(VectorSimHashKey::new(
        keyspace.index_id(),
        entity_id,
    )));
    let valid_marker = encode_simhash_directory_marker_v1();
    let valid_vector =
        crate::search::vector::encode_item(&Item::<distance::Cosine>::new(vec![1.0, 0.0, 0.0]));

    assert!(matches!(
        rows.validate_simhash_directory::<distance::Cosine>(
            None,
            &definition,
            SimHashDirectoryValidationMode::PreflightCanonicalCorrespondence,
            usize::MAX,
            u64::MAX,
        )
        .await
        .unwrap(),
        SimHashDirectoryValidationOutcome::Valid {
            markers: 0,
            exhausted: true,
            ..
        }
    ));
    assert!(matches!(
        rows.validate_simhash_directory::<distance::Cosine>(
            Some(b"foreign-cursor"),
            &definition,
            SimHashDirectoryValidationMode::PreflightCanonicalCorrespondence,
            usize::MAX,
            u64::MAX,
        )
        .await
        .unwrap(),
        SimHashDirectoryValidationOutcome::Invalid { .. }
    ));

    db.put(&marker_key, valid_marker).await.unwrap();
    assert!(matches!(
        rows.validate_simhash_directory::<distance::Cosine>(
            None,
            &definition,
            SimHashDirectoryValidationMode::PreflightCanonicalCorrespondence,
            usize::MAX,
            u64::MAX,
        )
        .await
        .unwrap(),
        SimHashDirectoryValidationOutcome::Invalid { .. }
    ));
    db.put(&canonical_key, &valid_vector).await.unwrap();
    assert!(matches!(
        rows.validate_simhash_directory::<distance::Cosine>(
            None,
            &definition,
            SimHashDirectoryValidationMode::PreflightCanonicalCorrespondence,
            usize::MAX,
            1,
        )
        .await
        .unwrap(),
        SimHashDirectoryValidationOutcome::Oversized { limit: 1, .. }
    ));
    assert!(matches!(
        rows.validate_simhash_directory::<distance::Cosine>(
            None,
            &definition,
            SimHashDirectoryValidationMode::PreflightCanonicalCorrespondence,
            1,
            u64::MAX,
        )
        .await
        .unwrap(),
        SimHashDirectoryValidationOutcome::Valid {
            markers: 1,
            exhausted: false,
            ..
        }
    ));
    db.put(&canonical_key, Bytes::from_static(b"malformed"))
        .await
        .unwrap();
    assert!(matches!(
        rows.validate_simhash_directory::<distance::Cosine>(
            None,
            &definition,
            SimHashDirectoryValidationMode::PreflightCanonicalCorrespondence,
            usize::MAX,
            u64::MAX,
        )
        .await
        .unwrap(),
        SimHashDirectoryValidationOutcome::Invalid { .. }
    ));
    db.put(&canonical_key, valid_vector).await.unwrap();
    db.put(&marker_key, Bytes::from_static(b"malformed"))
        .await
        .unwrap();
    assert!(matches!(
        rows.validate_simhash_directory::<distance::Cosine>(
            None,
            &definition,
            SimHashDirectoryValidationMode::PreflightCanonicalCorrespondence,
            usize::MAX,
            u64::MAX,
        )
        .await
        .unwrap(),
        SimHashDirectoryValidationOutcome::Invalid { .. }
    ));
    db.put(&marker_key, encode_simhash_directory_marker_v1())
        .await
        .unwrap();

    assert!(matches!(
        rows.validate_simhash_directory::<distance::Cosine>(
            None,
            &definition,
            SimHashDirectoryValidationMode::FinalLegacyWithEntryPoint,
            usize::MAX,
            u64::MAX,
        )
        .await
        .unwrap(),
        SimHashDirectoryValidationOutcome::Invalid { .. }
    ));
    db.put(&metadata_key, Bytes::from_static(b"malformed"))
        .await
        .unwrap();
    assert!(matches!(
        rows.validate_simhash_directory::<distance::Cosine>(
            None,
            &definition,
            SimHashDirectoryValidationMode::FinalLegacyWithEntryPoint,
            usize::MAX,
            u64::MAX,
        )
        .await
        .unwrap(),
        SimHashDirectoryValidationOutcome::Invalid { .. }
    ));
    db.put(
        &metadata_key,
        legacy_metadata_bytes(&definition, physical_name, Some(entity_id)),
    )
    .await
    .unwrap();
    assert!(matches!(
        rows.validate_simhash_directory::<distance::Cosine>(
            None,
            &definition,
            SimHashDirectoryValidationMode::FinalLegacyWithEntryPoint,
            usize::MAX,
            u64::MAX,
        )
        .await
        .unwrap(),
        SimHashDirectoryValidationOutcome::Invalid { .. }
    ));
    db.put(&simhash_key, Bytes::from_static(b"malformed"))
        .await
        .unwrap();
    assert!(matches!(
        rows.validate_simhash_directory::<distance::Cosine>(
            None,
            &definition,
            SimHashDirectoryValidationMode::FinalLegacyWithEntryPoint,
            usize::MAX,
            u64::MAX,
        )
        .await
        .unwrap(),
        SimHashDirectoryValidationOutcome::Invalid { .. }
    ));
    db.put(&simhash_key, encode_simhash(simhash_bits))
        .await
        .unwrap();
    db.delete(&marker_key).await.unwrap();
    assert!(matches!(
        rows.validate_simhash_directory::<distance::Cosine>(
            None,
            &definition,
            SimHashDirectoryValidationMode::FinalLegacyWithEntryPoint,
            usize::MAX,
            u64::MAX,
        )
        .await
        .unwrap(),
        SimHashDirectoryValidationOutcome::Invalid { .. }
    ));
    db.put(&marker_key, Bytes::from_static(b"malformed"))
        .await
        .unwrap();
    assert!(matches!(
        rows.validate_simhash_directory::<distance::Cosine>(
            None,
            &definition,
            SimHashDirectoryValidationMode::FinalLegacyWithEntryPoint,
            usize::MAX,
            u64::MAX,
        )
        .await
        .unwrap(),
        SimHashDirectoryValidationOutcome::Invalid { .. }
    ));
    db.put(&marker_key, encode_simhash_directory_marker_v1())
        .await
        .unwrap();
    assert!(matches!(
        rows.validate_simhash_directory::<distance::Cosine>(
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

    db.put(
        &metadata_key,
        current_metadata_bytes(&definition, physical_name, Some(entity_id)),
    )
    .await
    .unwrap();
    assert!(matches!(
        rows.validate_simhash_directory::<distance::Cosine>(
            None,
            &definition,
            SimHashDirectoryValidationMode::FinalCurrentWithEntryPoint,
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
    db.close().await.unwrap();
}
