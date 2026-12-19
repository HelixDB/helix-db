//! Contracts of the vector driver's descriptor validation.
//!
//! Each runs build steps through the production outbox claim and step entry
//! points against raw SlateDB databases, with the driver's shared fixtures.

use bytes::Bytes;
use slatedb::IsolationLevel;

use super::super::rows::{applied_key, generation_prefix, scoped_index_key};
use super::super::test_support::{
    batch_limits, create_build, definition, drive_one, driver, is_corruption, mapping_values,
    metadata_key, prefix_rows, properties, put_source, read_index, read_operation, source_cursor,
    test_db, METADATA_OF_ANOTHER_CONTRACT,
};
use super::super::*;
use super::validate_descriptor;
use crate::config::SearchIndexBackfillLimits;
use crate::encoding::v2::keys::indexes::vector::{VectorIndexMetadataKey, VectorKey};
use crate::encoding::v2::keys::{
    DataKey, DataKeyKind, GlobalKey, ManagedIndexKey as IndexKey, ScopedKey,
};
use crate::encoding::v2::values::encode_applied_state;
use crate::error::HelixDbError;
use crate::index_lifecycle::outbox::CommittedOperationStep;
use crate::index_lifecycle::work::{AppliedEntityStateValue, AppliedFamilyState};
use crate::index_lifecycle::{
    IndexCursor, IndexElementKind, IndexEntityId, IndexOperationBlocker, IndexStateV2,
    NoCursorProgress, OperationCounters, PhysicalGeneration, PrefixScanProgress, TextPartition,
    VectorPhysicalLayout,
};
use crate::search::vector::{
    SimHasherRegistry, ValidatedVectorBuildGenerationHandle, VectorIndexConfig,
};

const PARTITION_WITHOUT_METADATA: &str = "vector partition has no physical metadata";

/// Proves descriptor validation opens every namespace it meets: a mapped
/// partition must hold metadata of the build's contract, and the
/// unpartitioned namespace is created when no entity created it.
#[tokio::test]
async fn descriptor_validation_proves_each_namespace_contract() {
    let scope = DataScope::LegacyUnscoped;
    let limits = SearchIndexBackfillLimits::default().batch();

    // A tenant partition the scan created.
    let db = test_db("vector-driver-validation-contract").await;
    let definition = definition(Some("account_id"));
    put_source(&db, scope, 0, &properties([1.0, 2.0, 3.0], Some(10))).await;
    let (build_id, index_id, generation) = create_build(&db, scope, &definition, 0).await;
    let driver = driver();
    let mut claim_sequence = 1;
    assert_eq!(
        drive_one(&db, &driver, build_id, &mut claim_sequence, limits).await,
        CommittedOperationStep::Progressed
    );
    let operation = read_operation(&db, scope, build_id).await;
    let record = read_index(&db, scope, &definition).await;
    let [mapping] = &mapping_values(&db, scope, index_id, generation).await[..] else {
        panic!("one tenant partition is mapped");
    };
    let key = metadata_key(scope, mapping.physical_index_id);
    let stored = db
        .get(&key)
        .await
        .unwrap()
        .expect("the partition has metadata");
    let metadata = || {
        crate::encoding::v2::values::indexes::vector::metadata::decode_metadata(&stored).unwrap()
    };
    let validate = |metadata: Option<vector::VectorIndexMetadata>| {
        let (db, key, operation, record, definition) =
            (&db, &key, &operation, &record, &definition);
        async move {
            let transaction = db.begin(IsolationLevel::Snapshot).unwrap();
            match &metadata {
                Some(metadata) => transaction
                    .put(
                        key,
                        crate::encoding::v2::values::indexes::vector::metadata::encode_metadata(
                            metadata,
                        )
                        .as_slice(),
                    )
                    .unwrap(),
                None => transaction.delete(key).unwrap(),
            }
            validation_result(
                db,
                &transaction,
                operation,
                record,
                definition,
                None,
                limits,
            )
            .await
        }
    };
    assert!(validate(Some(metadata())).await.is_ok());
    for (field, change) in vector::test_support::CONTRACT_FIELD_CHANGES {
        let mut changed = metadata();
        change(&mut changed.config);
        let result = validate(Some(changed)).await;
        assert!(
            is_corruption(&result, METADATA_OF_ANOTHER_CONTRACT),
            "{field}: {:?}",
            result.err()
        );
    }
    let mut renamed = metadata();
    renamed.config.index_name = "another-physical-name".to_string();
    assert!(matches!(
        validate(Some(renamed)).await,
        Err(HelixDbError::Config(reason)) if reason.starts_with("Vector index id collision")
    ));
    let result = validate(None).await;
    assert!(
        is_corruption(&result, PARTITION_WITHOUT_METADATA),
        "{:?}",
        result.err()
    );
    db.close().await.expect("vector test database closes");

    // An unpartitioned build that scanned no entity.
    let db = test_db("vector-driver-validation-unpartitioned-contract").await;
    let definition = self::definition(None);
    let ValidatedDynamicIndexDefinition::Vector(vector_definition) = &definition else {
        unreachable!("fixture definition is vector");
    };
    let (build_id, _, _) = create_build(&db, scope, &definition, 0).await;
    let operation = read_operation(&db, scope, build_id).await;
    let record = read_index(&db, scope, &definition).await;
    let IndexStateV2::Building {
        physical:
            PhysicalGeneration::Vector {
                layout: VectorPhysicalLayout::Unpartitioned { physical_index_id },
                ..
            },
        ..
    } = record.state()
    else {
        panic!("the fixture build is unpartitioned");
    };
    let key = metadata_key(scope, *physical_index_id);
    let handle = ValidatedVectorBuildGenerationHandle::try_from_building::<
        vector::distance::Euclidean,
    >(scope, &record, build_id, *physical_index_id)
    .unwrap();
    let expected = VectorIndexConfig::from_v2_definition(
        vector_definition,
        handle.generation().physical_name(),
    );
    let activates = |result: &Result<IndexOperationStepResult>, output_operations: u64| {
        matches!(
            result,
            Ok(IndexOperationStepResult::Progressed(
                IndexOperationProgress::VectorBuild(VectorBuildProgress::Constructing(
                    VectorBuildStage::Activate(NoCursorProgress { counters })
                ))
            )) if counters.output_operations == output_operations
        )
    };

    // No metadata: the step creates it, as an empty graph of the contract.
    let transaction = db.begin(IsolationLevel::Snapshot).unwrap();
    let result = validation_result(
        &db,
        &transaction,
        &operation,
        &record,
        &definition,
        None,
        limits,
    )
    .await;
    assert!(activates(&result, 1), "{:?}", result.err());
    let created = crate::encoding::v2::values::indexes::vector::metadata::decode_metadata(
        &transaction
            .get(&key)
            .await
            .unwrap()
            .expect("metadata is staged"),
    )
    .unwrap();
    assert_eq!(
        (created.count, created.entry_point, created.max_layer),
        (0, None, 0)
    );
    assert_eq!(
        crate::encoding::v2::values::indexes::vector::metadata::encode_metadata(&created)
            .as_slice(),
        crate::encoding::v2::values::indexes::vector::metadata::encode_metadata(
            &vector::VectorIndexMetadata::new(expected.clone())
        )
        .as_slice()
    );
    drop(transaction);

    // Metadata of the contract: the step writes nothing.
    let stage = |config: VectorIndexConfig| {
        let transaction = db.begin(IsolationLevel::Snapshot).unwrap();
        transaction
            .put(
                &key,
                crate::encoding::v2::values::indexes::vector::metadata::encode_metadata(
                    &vector::VectorIndexMetadata::new(config),
                )
                .as_slice(),
            )
            .unwrap();
        transaction
    };
    let transaction = stage(expected.clone());
    let result = validation_result(
        &db,
        &transaction,
        &operation,
        &record,
        &definition,
        None,
        limits,
    )
    .await;
    assert!(activates(&result, 0), "{:?}", result.err());
    drop(transaction);

    for (field, change) in vector::test_support::CONTRACT_FIELD_CHANGES {
        let mut changed = expected.clone();
        change(&mut changed);
        let transaction = stage(changed);
        let result = validation_result(
            &db,
            &transaction,
            &operation,
            &record,
            &definition,
            None,
            limits,
        )
        .await;
        assert!(
            is_corruption(&result, METADATA_OF_ANOTHER_CONTRACT),
            "{field}: {:?}",
            result.err()
        );
    }
    db.close().await.expect("vector test database closes");
}

/// Verifies descriptor-validation cursors fail on malformed bytes and
/// dispatch typed non-V2 and mapping keys to their exact scan lanes.
#[tokio::test]
async fn descriptor_validation_cursor_dispatch_is_typed() {
    let db = test_db("vector-driver-validation-cursors").await;
    let scope = DataScope::LegacyUnscoped;
    let definition = definition(None);
    let (operation_id, index_id, generation) = create_build(&db, scope, &definition, 0).await;
    let operation = crate::index_lifecycle::outbox::read_operation(&db, scope, operation_id)
        .await
        .unwrap()
        .expect("build operation exists");
    let record = read_index(&db, scope, &definition).await;
    let ValidatedDynamicIndexDefinition::Vector(vector_definition) = &definition else {
        unreachable!("fixture definition is vector");
    };
    let limits = SearchIndexBackfillLimits::default().batch();
    let driver = driver();
    let transaction = db.begin(IsolationLevel::Snapshot).unwrap();

    let malformed = PrefixScanProgress {
        cursor: Some(
            IndexCursor::try_new(Bytes::from_static(b"malformed"))
                .expect("malformed bytes still fit the cursor envelope"),
        ),
        counters: OperationCounters::default(),
    };
    assert!(validate_descriptor::<vector::distance::Euclidean>(
        &db,
        &transaction,
        scope,
        &operation,
        &record,
        vector_definition,
        &malformed,
        limits,
        Arc::clone(&driver.simhasher_registry),
    )
    .await
    .is_err());

    for cursor in [
        source_cursor(scope, 0),
        IndexCursor::try_new({
            let mut storage_version = bytes::BytesMut::new();
            GlobalKey::StorageVersion.encode_into(&mut storage_version);
            storage_version.freeze()
        })
        .expect("storage-version key is a bounded cursor"),
        IndexCursor::try_new(
            IndexKey::Global {
                kind: GlobalKey::StorageVersion,
            }
            .to_bytes(),
        )
        .expect("managed storage-version key is a bounded cursor"),
    ] {
        let progress = PrefixScanProgress {
            cursor: Some(cursor),
            counters: OperationCounters::default(),
        };
        validate_descriptor::<vector::distance::Euclidean>(
            &db,
            &transaction,
            scope,
            &operation,
            &record,
            vector_definition,
            &progress,
            limits,
            Arc::clone(&driver.simhasher_registry),
        )
        .await
        .expect_err("typed non-V2 cursor cannot resume the applied-state lane");
    }
    let mapping = PrefixScanProgress {
        cursor: Some(
            IndexCursor::try_new(scoped_index_key(
                scope,
                ScopedKey::VectorPartitionMapping(
                    crate::encoding::v2::keys::VectorPartitionMappingKey {
                        index_id,
                        generation,
                        partition: TextPartition::Unpartitioned.fingerprint(),
                    },
                ),
            ))
            .expect("mapping key is a bounded cursor"),
        ),
        counters: OperationCounters::default(),
    };
    validate_descriptor::<vector::distance::Euclidean>(
        &db,
        &transaction,
        scope,
        &operation,
        &record,
        vector_definition,
        &mapping,
        limits,
        Arc::clone(&driver.simhasher_registry),
    )
    .await
    .expect("typed mapping cursor resumes mapping validation");
    drop(transaction);
    db.close().await.expect("vector test database closes");
}

/// Runs descriptor validation of `operation` from `cursor` through
/// `transaction` without committing it.
async fn validation_result(
    db: &Db,
    transaction: &DbTransaction,
    operation: &IndexOperationRecord,
    record: &IndexRecordV2,
    definition: &ValidatedDynamicIndexDefinition,
    cursor: Option<Bytes>,
    limits: SearchIndexBatchLimits,
) -> Result<IndexOperationStepResult> {
    let ValidatedDynamicIndexDefinition::Vector(definition) = definition else {
        unreachable!("fixture definition is vector");
    };
    validate_descriptor::<vector::distance::Euclidean>(
        db,
        transaction,
        DataScope::LegacyUnscoped,
        operation,
        record,
        definition,
        &PrefixScanProgress {
            cursor: cursor.map(|cursor| IndexCursor::try_new(cursor).expect("cursor is bounded")),
            counters: OperationCounters::default(),
        },
        limits,
        Arc::new(SimHasherRegistry::default()),
    )
    .await
}

/// Proves descriptor validation batches its applied-state and mapping lanes
/// within every limit, blocks on a row or a namespace creation no batch can
/// hold, and fails closed on foreign applied state.
#[tokio::test]
async fn descriptor_validation_batches_and_blocks() {
    let scope = DataScope::LegacyUnscoped;
    let generous = 16 * 1024 * 1024;
    let db = test_db("vector-driver-validation-batches").await;
    let definition = definition(Some("account_id"));
    for (entity_id, tenant) in [(0, 10), (1, 20), (2, 30)] {
        put_source(
            &db,
            scope,
            entity_id,
            &properties([1.0, 2.0, 3.0], Some(tenant)),
        )
        .await;
    }
    let (build_id, index_id, generation) = create_build(&db, scope, &definition, 2).await;
    let driver = driver();
    let mut claim_sequence = 1;
    assert_eq!(
        drive_one(
            &db,
            &driver,
            build_id,
            &mut claim_sequence,
            SearchIndexBackfillLimits::default().batch(),
        )
        .await,
        CommittedOperationStep::Progressed
    );
    let operation = read_operation(&db, scope, build_id).await;
    assert!(matches!(
        operation.progress(),
        IndexOperationProgress::VectorBuild(VectorBuildProgress::Constructing(
            VectorBuildStage::ValidateDescriptor(_)
        ))
    ));
    let record = read_index(&db, scope, &definition).await;
    let applied = prefix_rows(
        &db,
        generation_prefix(scope, RecordKind::AppliedState, index_id, generation),
    )
    .await;
    let mappings = prefix_rows(
        &db,
        generation_prefix(
            scope,
            RecordKind::VectorPartitionMapping,
            index_id,
            generation,
        ),
    )
    .await;
    assert_eq!((applied.len(), mappings.len()), (3, 3));
    let blocked = |result: Result<IndexOperationStepResult>| {
        matches!(
            result,
            Ok(IndexOperationStepResult::Blocked(
                IndexOperationBlocker::OversizedEntity { .. }
            ))
        )
    };
    let resumed = |result: Result<IndexOperationStepResult>| {
        matches!(
            result,
            Ok(IndexOperationStepResult::Progressed(
                IndexOperationProgress::VectorBuild(VectorBuildProgress::Constructing(
                    VectorBuildStage::ValidateDescriptor(PrefixScanProgress {
                        cursor: Some(_),
                        ..
                    })
                ))
            ))
        )
    };
    let mut transaction = db.begin(IsolationLevel::Snapshot).unwrap();
    // The applied-state lane blocks on a row no batch holds and stops at
    // the input ceiling after its first row.
    assert!(blocked(
        validation_result(
            &db,
            &transaction,
            &operation,
            &record,
            &definition,
            None,
            batch_limits(1024, 1, 1024, generous)
        )
        .await
    ));
    assert!(resumed(
        validation_result(
            &db,
            &transaction,
            &operation,
            &record,
            &definition,
            None,
            batch_limits(1024, applied[0].1, 1024, generous)
        )
        .await
    ));
    // Every applied-state row of this fixture names another partition, and a
    // partition costs a metadata read: the lane stops at the entity ceiling's
    // worth of them, and at the output-operation ceiling after as many rows
    // as it may delete.
    let resumed_at = |result: Result<IndexOperationStepResult>| {
        let Ok(IndexOperationStepResult::Progressed(IndexOperationProgress::VectorBuild(
            VectorBuildProgress::Constructing(VectorBuildStage::ValidateDescriptor(
                PrefixScanProgress {
                    cursor: Some(cursor),
                    ..
                },
            )),
        ))) = result
        else {
            panic!("validation resumes at a cursor");
        };
        Bytes::copy_from_slice(cursor.as_bytes())
    };
    for (limits, last_deleted) in [
        (batch_limits(1024, generous, 2, generous), &applied[1].0),
        (batch_limits(1, generous, 1024, generous), &applied[0].0),
        (batch_limits(2, generous, 1024, generous), &applied[1].0),
    ] {
        drop(transaction);
        transaction = db.begin(IsolationLevel::Snapshot).unwrap();
        assert_eq!(
            &resumed_at(
                validation_result(
                    &db,
                    &transaction,
                    &operation,
                    &record,
                    &definition,
                    None,
                    limits
                )
                .await
            ),
            last_deleted
        );
    }
    drop(transaction);
    let transaction = db.begin(IsolationLevel::Snapshot).unwrap();
    // The mapping lane resumes after its cursor: it blocks on a row no batch
    // holds, stops at the input ceiling after one row, and stops at the
    // entity ceiling.
    let after_first = Some(mappings[0].0.clone());
    assert!(blocked(
        validation_result(
            &db,
            &transaction,
            &operation,
            &record,
            &definition,
            after_first.clone(),
            batch_limits(1024, 1, 1024, generous)
        )
        .await
    ));
    assert!(resumed(
        validation_result(
            &db,
            &transaction,
            &operation,
            &record,
            &definition,
            after_first.clone(),
            batch_limits(1024, mappings[1].1, 1024, generous)
        )
        .await
    ));
    assert!(resumed(
        validation_result(
            &db,
            &transaction,
            &operation,
            &record,
            &definition,
            after_first,
            batch_limits(1, 1024 * 1024, 1024, generous)
        )
        .await
    ));
    drop(transaction);

    // A mapped partition without physical metadata fails closed, in the
    // mapping lane and in the applied-state lane. The applied-state lane
    // checks each partition it meets, not only the first: a batch that may
    // delete two rows fails on the second entity, whose partition lost its
    // metadata, before it would hand on a cursor.
    let missing = mapping_values(&db, scope, index_id, generation).await[1].physical_index_id;
    for (cursor, limits) in [
        (
            Some(mappings[0].0.clone()),
            SearchIndexBackfillLimits::default().batch(),
        ),
        (None, batch_limits(1024, generous, 2, generous)),
    ] {
        let transaction = db.begin(IsolationLevel::Snapshot).unwrap();
        transaction
            .delete(
                DataKey::Data {
                    scope,
                    kind: DataKeyKind::Vector(VectorKey::IndexMetadata(
                        VectorIndexMetadataKey::new(missing.get()),
                    )),
                }
                .to_bytes(),
            )
            .unwrap();
        assert!(matches!(
            validation_result(
                &db,
                &transaction,
                &operation,
                &record,
                &definition,
                cursor,
                limits,
            )
            .await,
            Err(HelixDbError::IndexCatalogCorruption(_))
        ));
    }

    // Applied state that is empty, or names another element kind, is not
    // this build's.
    let empty = AppliedEntityStateValue {
        index_id,
        generation,
        entity_kind: IndexElementKind::Node,
        entity_id: IndexEntityId::new(0),
        state: AppliedFamilyState::Vector(None),
    };
    let edge = AppliedEntityStateValue {
        entity_kind: IndexElementKind::Edge,
        state: AppliedFamilyState::Vector(Some(TextPartition::Unpartitioned)),
        ..empty.clone()
    };
    for foreign in [empty, edge] {
        let transaction = db.begin(IsolationLevel::Snapshot).unwrap();
        for (key, _) in &applied {
            transaction.delete(key).unwrap();
        }
        transaction
            .put(
                applied_key(
                    scope,
                    index_id,
                    generation,
                    foreign.entity_kind,
                    foreign.entity_id,
                ),
                encode_applied_state(&foreign),
            )
            .unwrap();
        assert!(matches!(
            validation_result(
                &db,
                &transaction,
                &operation,
                &record,
                &definition,
                None,
                SearchIndexBackfillLimits::default().batch()
            )
            .await,
            Err(HelixDbError::IndexCatalogCorruption(_))
        ));
    }
    db.close().await.expect("vector test database closes");

    // An unpartitioned build over no source creates its namespace during
    // validation, which blocks when the creation cannot fit.
    let db = test_db("vector-driver-validation-create").await;
    let unpartitioned = self::definition(None);
    let (build_id, _, _) = create_build(&db, scope, &unpartitioned, 0).await;
    assert_eq!(
        drive_one(
            &db,
            &driver,
            build_id,
            &mut claim_sequence,
            SearchIndexBackfillLimits::default().batch(),
        )
        .await,
        CommittedOperationStep::Progressed
    );
    let operation = read_operation(&db, scope, build_id).await;
    let record = read_index(&db, scope, &unpartitioned).await;
    let transaction = db.begin(IsolationLevel::Snapshot).unwrap();
    assert!(blocked(
        validation_result(
            &db,
            &transaction,
            &operation,
            &record,
            &unpartitioned,
            None,
            batch_limits(1024, 1024 * 1024, 1024, 1),
        )
        .await
    ));
    drop(transaction);
    db.close().await.expect("vector test database closes");
}
