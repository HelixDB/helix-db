//! Unit contracts of the migration pagers: legacy row validation, lane
//! paging and directory tokens, the legacy payload lookup and SimHash-
//! directory validation.

use std::num::NonZeroU64;
use std::sync::Arc;

use slatedb::object_store::memory::InMemory;
use slatedb::IsolationLevel;

use super::super::tests::database;
use super::super::VectorRowKeyspace;
use super::*;
use crate::config::VectorIndexDefinition;
use crate::encoding::keys::scope::DataScope;
use crate::encoding::v2::keys::indexes::vector::names::index_id_from_name;
use crate::encoding::v2::keys::indexes::vector::{
    VectorEntryCandidateKey, VectorEntryCandidateNodeKey, VectorEntryCandidatePrefixKey,
    VectorReverseEdgeKey, VectorReverseEdgePrefixKey, VectorUpperNeighborsKey,
    VectorUpperVectorKey,
};
use crate::encoding::v2::values::indexes::vector::{
    encode_layer0_neighbors, entry_candidate::encode_entry_candidate_layer,
    markers::encode_empty_marker, metadata::encode_metadata, neighbors::encode_upper_neighbors,
    simhash::encode_simhash,
};
use crate::index_lifecycle::ValidatedDynamicIndexDefinition;
use crate::search::vector::{
    distance, Item, VectorDistanceMetric, VectorIndexConfig, VectorIndexMetadata,
};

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

#[test]
fn legacy_validation_dispatches_every_physical_value_codec() {
    let physical_name = "legacy-validation-codecs";
    let index_id = index_id_from_name(physical_name);
    let definition = legacy_definition();
    let config = VectorIndexConfig::from_v2_definition(&definition, physical_name);
    let dimension = VectorDimension::try_new(3).unwrap();
    let metadata = VectorIndexMetadata::new(config.clone());
    let item =
        crate::search::vector::encode_item(&Item::<distance::Cosine>::new(vec![1.0, 0.0, 0.0]));
    let rows = [
        (
            VectorKey::IndexMetadata(VectorIndexMetadataKey::new(index_id)),
            Bytes::copy_from_slice(
                &crate::encoding::v2::legacy::vector::metadata::encode_legacy_metadata_for_contract(
                    &metadata,
                ),
            ),
        ),
        (
            VectorKey::TxnGuard(
                crate::encoding::v2::legacy::vector::transaction_guard::LegacyVectorTxnGuardKey::new(index_id),
            ),
            crate::encoding::v2::legacy::vector::transaction_guard::encode_active_txn_guard(),
        ),
        (
            VectorKey::Layer0Neighbors(VectorLayer0NeighborsKey::new(index_id, 1)),
            encode_layer0_neighbors(&[2, 3]),
        ),
        (
            VectorKey::UpperNeighbors(VectorUpperNeighborsKey::new(index_id, 2, 1)),
            encode_upper_neighbors(&[2, 3]).unwrap(),
        ),
        (
            VectorKey::SimHash(VectorSimHashKey::new(index_id, 1)),
            Bytes::copy_from_slice(&encode_simhash(17)),
        ),
        (
            VectorKey::UpperVector(VectorUpperVectorKey::new(index_id, 1)),
            item.clone(),
        ),
        (
            VectorKey::Vector(VectorItemKey::new(index_id, 17, 1)),
            item,
        ),
        (
            VectorKey::EntryCandidateSorted(VectorEntryCandidateKey::new(index_id, 2, 1)),
            encode_empty_marker(),
        ),
        (
            VectorKey::EntryCandidateNode(VectorEntryCandidateNodeKey::new(index_id, 1)),
            encode_entry_candidate_layer(2),
        ),
        (
            VectorKey::ReverseEdge(VectorReverseEdgeKey::new(index_id, 2, 1, 3)),
            encode_empty_marker(),
        ),
    ];

    for (key, value) in rows {
        assert!(
            validate_legacy_row::<distance::Cosine>(
                &key,
                &value,
                &definition,
                physical_name,
                dimension
            )
            .is_ok(),
            "valid {key:?} value must decode"
        );
        assert!(
            validate_legacy_row::<distance::Cosine>(
                &key,
                b"malformed",
                &definition,
                physical_name,
                dimension,
            )
            .is_err(),
            "malformed {key:?} value must fail closed"
        );
    }

    for prefix in [
        VectorStorageLane::Core.prefix_key(index_id),
        VectorStorageLane::Hot.prefix_key(index_id),
        VectorStorageLane::Layer0.prefix_key(index_id),
        VectorKey::EntryCandidatePrefix(VectorEntryCandidatePrefixKey::new(index_id)),
        VectorKey::ReverseEdgePrefix(VectorReverseEdgePrefixKey::new(index_id, 1)),
    ] {
        assert!(
            validate_legacy_row::<distance::Cosine>(
                &prefix,
                &[],
                &definition,
                physical_name,
                dimension,
            )
            .is_err(),
            "persisted prefix {prefix:?} must fail closed"
        );
    }
}

#[test]
fn legacy_validation_rejects_zero_norm_cosine_payloads_only() {
    let physical_name = "legacy-validation-zero-norm";
    let index_id = index_id_from_name(physical_name);
    let definition = legacy_definition();
    let dimension = VectorDimension::try_new(3).unwrap();
    let key = VectorKey::Vector(VectorItemKey::new(index_id, 0, 1));
    let cosine =
        crate::search::vector::encode_item(&Item::<distance::Cosine>::new(vec![0.0, 0.0, 0.0]));
    let euclidean =
        crate::search::vector::encode_item(&Item::<distance::Euclidean>::new(vec![0.0, 0.0, 0.0]));

    assert_eq!(
        validate_legacy_row::<distance::Cosine>(
            &key,
            &cosine,
            &definition,
            physical_name,
            dimension
        ),
        Err("legacy cosine vector payload has zero norm".to_string())
    );
    assert!(
        validate_legacy_row::<distance::Euclidean>(
            &key,
            &euclidean,
            &definition,
            physical_name,
            dimension
        )
        .is_ok(),
        "zero is valid for non-cosine metrics"
    );
}

#[tokio::test]
async fn legacy_validation_pages_by_rows_bytes_and_exact_lane_cursor() {
    let db = slatedb::Db::open("legacy-validation-pages", Arc::new(InMemory::new()))
        .await
        .unwrap();
    let physical_name = "legacy-validation-pages";
    let definition = legacy_definition();
    let keyspace =
        VectorRowKeyspace::from_legacy_name(physical_name.into(), DataScope::LegacyUnscoped);
    let metadata = VectorIndexMetadata::new(VectorIndexConfig::from_v2_definition(
        &definition,
        physical_name,
    ));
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
    transaction
        .put(
            keyspace.key(VectorKey::TxnGuard(
                crate::encoding::v2::legacy::vector::transaction_guard::LegacyVectorTxnGuardKey::new(
                    keyspace.index_id(),
                ),
            )),
            crate::encoding::v2::legacy::vector::transaction_guard::encode_active_txn_guard(),
        )
        .unwrap();
    transaction.commit().await.unwrap();

    let rows = VectorRows::new(&db, &keyspace);
    let first = rows
        .validate_legacy_physical::<distance::Cosine>(
            VectorStorageLane::Core,
            None,
            &definition,
            LegacyVectorValidationMode::ReadOnly,
            1,
            u64::MAX,
        )
        .await
        .unwrap();
    let LegacyVectorValidationOutcome::Valid {
        last_key: Some(first_cursor),
        rows: 1,
        exhausted: false,
        ..
    } = first
    else {
        panic!("first row-limited page must retain its exact cursor")
    };
    let second = rows
        .validate_legacy_physical::<distance::Cosine>(
            VectorStorageLane::Core,
            Some(&first_cursor),
            &definition,
            LegacyVectorValidationMode::ReadOnly,
            2,
            u64::MAX,
        )
        .await
        .unwrap();
    assert!(matches!(
        second,
        LegacyVectorValidationOutcome::Valid {
            rows: 1,
            exhausted: true,
            ..
        }
    ));
    assert!(matches!(
        rows.validate_legacy_physical::<distance::Cosine>(
            VectorStorageLane::Core,
            None,
            &definition,
            LegacyVectorValidationMode::ReadOnly,
            usize::MAX,
            1,
        )
        .await
        .unwrap(),
        LegacyVectorValidationOutcome::Oversized { limit: 1, .. }
    ));
    let foreign_cursor = keyspace.key(VectorStorageLane::Hot.prefix_key(keyspace.index_id()));
    assert!(matches!(
        rows.validate_legacy_physical::<distance::Cosine>(
            VectorStorageLane::Core,
            Some(&foreign_cursor),
            &definition,
            LegacyVectorValidationMode::ReadOnly,
            usize::MAX,
            u64::MAX,
        )
        .await
        .unwrap(),
        LegacyVectorValidationOutcome::Invalid { .. }
    ));
    db.close().await.unwrap();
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
    let recorder = super::super::super::VectorWriteRecorder::new();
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
            crate::encoding::v2::keys::indexes::vector::order_code_from_simhash_bits(simhash_bits),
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
    let order_code =
        crate::encoding::v2::keys::indexes::vector::order_code_from_simhash_bits(simhash_bits);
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
