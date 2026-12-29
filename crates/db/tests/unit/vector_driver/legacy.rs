//! Contracts of legacy vector adoption, its directory validation and
//! in-place activation, and its abort.
//!
//! Each runs adoption steps through the production outbox claim and step
//! entry points against raw SlateDB databases, with the driver's shared
//! fixtures.

use std::sync::Arc;

use bytes::Bytes;
use slatedb::object_store::memory::InMemory;
use slatedb::{Db, IsolationLevel};

use super::super::planner::{
    resolve_build_physical, resolve_existing_build_physical, VectorPlanTarget,
};
use super::super::rows::{applied_key, scoped_index_key};
use super::super::test_support::{
    batch_limits, cleanup_result, create_build, definition, drive_one, drive_to_terminal, driver,
    generation_keys, properties, put_build_delta, read_index, read_operation, test_db,
};
use super::super::*;
use super::*;
use crate::config::SearchIndexBackfillLimits;
use crate::encoding::v2::keys::indexes::vector::VectorStorageLane;
use crate::encoding::v2::keys::{
    DataKey, DataKeyKind, GlobalKey, IndexEntity, IndexEntityStateKey, ManagedIndexKey as IndexKey,
    ScopedKey,
};
use crate::encoding::v2::values::{
    encode_applied_state, encode_build_delta, encode_metadata_value,
};
use crate::error::HelixDbError;
use crate::index_lifecycle::lifecycle::{
    create_legacy_vector_adoption_operation, drop_index_operation,
};
use crate::index_lifecycle::outbox::CommittedOperationStep;
use crate::index_lifecycle::vector::vector_document;
use crate::index_lifecycle::work::{
    AppliedEntityStateValue, AppliedFamilyState, CoalescedBuildDeltaValue,
};
use crate::index_lifecycle::{
    dropped, IndexDdlReceipt, IndexElementKind, IndexEntityId, IndexId, IndexOperationBlocker,
    IndexOperationId, IndexOperationProgress, IndexStateV2, IndexV2MetadataValue,
    LegacyVectorDirectoryValidationProgress, LegacyVectorPhysicalReservation,
    LegacyVectorValidationProgress, NoCursorProgress, OperationCounters, PhysicalGeneration,
    PrefixScanProgress, TextPartition, ValidatedDynamicIndexDefinition,
    ValidatedVectorIndexDefinition, VectorBuildProgress, VectorPhysicalIndexId,
    VectorPhysicalLayout,
};
use crate::migrations::startup::bootstrap_writer;
use crate::search::vector::{VectorDistanceMetric, VectorIndexConfig};

/// Pins what the legacy preflight answers for a catalogued definition
/// whose metadata row is missing or stores another configuration.
#[tokio::test]
async fn legacy_preflight_refuses_missing_and_foreign_metadata() {
    let db = test_db("vector-driver-legacy-preflight-contract").await;
    let scope = DataScope::LegacyUnscoped;
    let definition = definition(None);
    let ValidatedDynamicIndexDefinition::Vector(vector_definition) = &definition else {
        unreachable!("vector definition is vector")
    };
    let runtime = vector_definition.to_runtime();
    let physical_name = crate::encoding::v2::keys::indexes::vector::names::vector_index_name(
        runtime.element_type(),
        runtime.label(),
        runtime.property(),
    );
    let metadata_key = DataKey::Data {
        scope,
        kind: DataKeyKind::Vector(
            crate::encoding::v2::keys::indexes::vector::VectorKey::IndexMetadata(
                crate::encoding::v2::keys::indexes::vector::VectorIndexMetadataKey::new(
                    crate::encoding::v2::keys::indexes::vector::names::index_id_from_name(
                        &physical_name,
                    ),
                ),
            ),
        ),
    }
    .to_bytes();
    let (legacy_key, legacy_value) =
        crate::migrations::migration_parity_legacy_catalog_row(&definition, false)
            .expect("legacy catalog row encodes");
    db.put(legacy_key, legacy_value)
        .await
        .expect("legacy catalog row commits");

    let missing = crate::migrations::preflight_legacy_vector_reservations(&db).await;
    assert!(
        matches!(
            &missing,
            Err(HelixDbError::IndexCatalogCorruption(message))
                if message == "persisted legacy vector definition has no physical metadata"
        ),
        "{missing:?}"
    );
    for (field, change) in vector::test_support::CONTRACT_FIELD_CHANGES {
        let mut metadata = crate::search::vector::VectorIndexMetadata::new(
            VectorIndexConfig::from_v2_definition(vector_definition, &physical_name),
        );
        change(&mut metadata.config);
        db.put(
            metadata_key.clone(),
            crate::encoding::v2::legacy::vector::metadata::encode_legacy_metadata_for_contract(
                &metadata,
            )
            .as_slice(),
        )
        .await
        .expect("changed legacy metadata commits");
        let changed = crate::migrations::preflight_legacy_vector_reservations(&db).await;
        assert!(
            matches!(
                &changed,
                Err(HelixDbError::IndexCatalogCorruption(message))
                    if message == "legacy vector metadata conflicts with its persisted definition"
            ),
            "{field}: {changed:?}"
        );
    }
    db.close().await.expect("vector test database closes");
}

#[tokio::test]
async fn adoption_blocks_out_of_domain_legacy_physical_as_invalid() {
    let db = test_db("vector-driver-magnitude-legacy-adoption").await;
    let scope = DataScope::LegacyUnscoped;
    let definition = definition(None);
    let ValidatedDynamicIndexDefinition::Vector(vector_definition) = &definition else {
        unreachable!("vector definition is vector")
    };
    let runtime = vector_definition.to_runtime();
    let physical_name = crate::encoding::v2::keys::indexes::vector::names::vector_index_name(
        runtime.element_type(),
        runtime.label(),
        runtime.property(),
    );
    let physical_index_id = VectorPhysicalIndexId::new(
        crate::encoding::v2::keys::indexes::vector::names::index_id_from_name(&physical_name),
    )
    .expect("legacy fixture physical ID is nonzero");
    let limit = crate::search::vector::test_support::magnitude_oracle::inclusive_limit(
        VectorDistanceMetric::Euclidean,
        3,
    )
    .unwrap();
    let outside = crate::search::vector::test_support::magnitude_oracle::next_up(limit);
    let mut metadata = crate::search::vector::VectorIndexMetadata::new(
        VectorIndexConfig::from_v2_definition(vector_definition, &physical_name),
    );
    metadata.entry_point = Some(1);
    metadata.count = 1;
    let (legacy_key, legacy_value) =
        crate::migrations::migration_parity_legacy_catalog_row(&definition, false)
            .expect("legacy catalog row encodes");
    let simhash_bits = 0_u64;
    let transaction = db
        .begin(IsolationLevel::SerializableSnapshot)
        .expect("legacy magnitude seed transaction opens");
    transaction
        .put(legacy_key, legacy_value)
        .expect("legacy catalog row stages");
    transaction
        .put(
            DataKey::Data {
                scope,
                kind: DataKeyKind::Vector(
                    crate::encoding::v2::keys::indexes::vector::VectorKey::IndexMetadata(
                        crate::encoding::v2::keys::indexes::vector::VectorIndexMetadataKey::new(
                            physical_index_id.get(),
                        ),
                    ),
                ),
            }
            .to_bytes(),
            Bytes::copy_from_slice(
                &crate::encoding::v2::legacy::vector::metadata::encode_legacy_metadata_for_contract(
                    &metadata,
                ),
            ),
        )
        .expect("legacy metadata stages");
    transaction
        .put(
            DataKey::Data {
                scope,
                kind: DataKeyKind::Vector(
                    crate::encoding::v2::keys::indexes::vector::VectorKey::SimHash(
                        crate::encoding::v2::keys::indexes::vector::VectorSimHashKey::new(
                            physical_index_id.get(),
                            1,
                        ),
                    ),
                ),
            }
            .to_bytes(),
            Bytes::copy_from_slice(
                &crate::encoding::v2::values::indexes::vector::simhash::encode_simhash(
                    simhash_bits,
                ),
            ),
        )
        .expect("legacy SimHash stages");
    transaction
        .put(
            DataKey::Data {
                scope,
                kind: DataKeyKind::Vector(
                    crate::encoding::v2::keys::indexes::vector::VectorKey::Vector(
                        crate::encoding::v2::keys::indexes::vector::VectorItemKey::new(
                            physical_index_id.get(),
                            crate::encoding::v2::keys::indexes::vector::order_code_from_simhash_bits(
                                simhash_bits,
                            ),
                            1,
                        ),
                    ),
                ),
            }
            .to_bytes(),
            crate::search::vector::encode_item(&crate::search::vector::Item::<
                crate::search::vector::distance::Euclidean,
            >::new(vec![
                outside, 0.0, 0.0,
            ])),
        )
        .expect("legacy out-of-domain payload stages");
    transaction
        .commit()
        .await
        .expect("legacy magnitude fixture commits");
    crate::migrations::preflight_legacy_vector_reservations(&db)
        .await
        .expect("legacy namespace preflight succeeds");
    let receipt =
        create_legacy_vector_adoption_operation(&db, scope, definition.clone(), physical_index_id)
            .await
            .expect("legacy adoption enqueues");
    let IndexDdlReceipt::Accepted { operation_id, .. } = receipt else {
        panic!("new legacy adoption must enqueue one build")
    };
    let mut claim_sequence = 1;
    let driver = driver();
    assert_eq!(
        drive_one(
            &db,
            &driver,
            operation_id,
            &mut claim_sequence,
            SearchIndexBackfillLimits::default().batch(),
        )
        .await,
        CommittedOperationStep::Progressed
    );
    assert_eq!(
        drive_one(
            &db,
            &driver,
            operation_id,
            &mut claim_sequence,
            SearchIndexBackfillLimits::default().batch(),
        )
        .await,
        CommittedOperationStep::Progressed
    );
    let outcome = drive_one(
        &db,
        &driver,
        operation_id,
        &mut claim_sequence,
        SearchIndexBackfillLimits::default().batch(),
    )
    .await;
    let operation = read_operation(&db, scope, operation_id).await;
    db.close().await.expect("vector test database closes");

    assert_eq!(outcome, CommittedOperationStep::Blocked);
    assert!(matches!(
        operation.execution_state(),
        crate::index_lifecycle::IndexOperationExecutionState::Blocked(
            IndexOperationBlocker::InvalidLegacyPhysical
        )
    ));
}

#[tokio::test]
async fn adoption_reopens_after_each_validation_lane_and_activation_boundary() {
    let store = Arc::new(InMemory::new());
    let database = "vector-driver-adoption-lane-reopen";
    let db = Db::builder(database, store.clone())
        .build()
        .await
        .expect("vector adoption database opens");
    bootstrap_writer(&db)
        .await
        .expect("vector adoption database bootstraps");
    let scope = DataScope::LegacyUnscoped;
    let definition = definition(None);
    let ValidatedDynamicIndexDefinition::Vector(vector_definition) = &definition else {
        unreachable!("vector definition is vector")
    };
    let runtime = vector_definition.to_runtime();
    let physical_name = crate::encoding::v2::keys::indexes::vector::names::vector_index_name(
        runtime.element_type(),
        runtime.label(),
        runtime.property(),
    );
    let physical_index_id = VectorPhysicalIndexId::new(
        crate::encoding::v2::keys::indexes::vector::names::index_id_from_name(&physical_name),
    )
    .expect("legacy fixture physical ID is nonzero");
    let metadata = crate::search::vector::VectorIndexMetadata::new(
        VectorIndexConfig::from_v2_definition(vector_definition, &physical_name),
    );
    let (legacy_key, legacy_value) =
        crate::migrations::migration_parity_legacy_catalog_row(&definition, false)
            .expect("legacy catalog row encodes");
    let transaction = db
        .begin(IsolationLevel::SerializableSnapshot)
        .expect("legacy seed transaction opens");
    transaction
        .put(legacy_key.clone(), legacy_value)
        .expect("legacy catalog row stages");
    transaction
        .put(
            DataKey::Data {
                scope,
                kind: DataKeyKind::Vector(
                    crate::encoding::v2::keys::indexes::vector::VectorKey::IndexMetadata(
                        crate::encoding::v2::keys::indexes::vector::VectorIndexMetadataKey::new(
                            physical_index_id.get(),
                        ),
                    ),
                ),
            }
            .to_bytes(),
            Bytes::copy_from_slice(
                &crate::encoding::v2::legacy::vector::metadata::encode_legacy_metadata_for_contract(
                    &metadata,
                ),
            ),
        )
        .expect("legacy metadata stages");
    transaction
        .commit()
        .await
        .expect("legacy seed transaction commits");
    crate::migrations::preflight_legacy_vector_reservations(&db)
        .await
        .expect("legacy namespace preflight succeeds");
    let receipt =
        create_legacy_vector_adoption_operation(&db, scope, definition.clone(), physical_index_id)
            .await
            .expect("legacy adoption enqueues");
    let IndexDdlReceipt::Accepted { operation_id, .. } = receipt else {
        panic!("new legacy adoption must enqueue one build")
    };
    let mut claim_sequence = 1;
    let driver = driver();
    assert_eq!(
        drive_one(
            &db,
            &driver,
            operation_id,
            &mut claim_sequence,
            SearchIndexBackfillLimits::default().batch(),
        )
        .await,
        CommittedOperationStep::Progressed
    );
    assert!(matches!(
        read_operation(&db, scope, operation_id).await.progress(),
        IndexOperationProgress::VectorBuild(VectorBuildProgress::Constructing(
            VectorBuildStage::AdoptLegacy(LegacyVectorValidationProgress {
                lane: VectorStorageLane::Hot,
                ..
            })
        ))
    ));
    db.close().await.expect("core checkpoint closes");

    let db = Db::builder(database, store.clone())
        .build()
        .await
        .expect("core checkpoint reopens");
    assert_eq!(
        drive_one(
            &db,
            &driver,
            operation_id,
            &mut claim_sequence,
            SearchIndexBackfillLimits::default().batch(),
        )
        .await,
        CommittedOperationStep::Progressed
    );
    assert!(matches!(
        read_operation(&db, scope, operation_id).await.progress(),
        IndexOperationProgress::VectorBuild(VectorBuildProgress::Constructing(
            VectorBuildStage::AdoptLegacy(LegacyVectorValidationProgress {
                lane: VectorStorageLane::Layer0,
                ..
            })
        ))
    ));
    db.close().await.expect("hot checkpoint closes");

    let db = Db::builder(database, store.clone())
        .build()
        .await
        .expect("hot checkpoint reopens");
    assert_eq!(
        drive_one(
            &db,
            &driver,
            operation_id,
            &mut claim_sequence,
            SearchIndexBackfillLimits::default().batch(),
        )
        .await,
        CommittedOperationStep::Progressed
    );
    assert!(matches!(
        read_operation(&db, scope, operation_id).await.progress(),
        IndexOperationProgress::VectorBuild(VectorBuildProgress::Constructing(
            VectorBuildStage::ValidateAdoptedDirectory(_)
        ))
    ));
    db.close().await.expect("layer-zero checkpoint closes");

    let db = Db::builder(database, store.clone())
        .build()
        .await
        .expect("directory checkpoint reopens");
    assert_eq!(
        drive_one(
            &db,
            &driver,
            operation_id,
            &mut claim_sequence,
            SearchIndexBackfillLimits::default().batch(),
        )
        .await,
        CommittedOperationStep::Progressed
    );
    assert!(matches!(
        read_operation(&db, scope, operation_id).await.progress(),
        IndexOperationProgress::VectorBuild(VectorBuildProgress::Constructing(
            VectorBuildStage::Activate(_)
        ))
    ));
    db.close().await.expect("directory checkpoint closes");

    let db = Db::builder(database, store)
        .build()
        .await
        .expect("activation checkpoint reopens");
    assert_eq!(
        drive_one(
            &db,
            &driver,
            operation_id,
            &mut claim_sequence,
            SearchIndexBackfillLimits::default().batch(),
        )
        .await,
        CommittedOperationStep::Completed
    );
    assert!(matches!(
        read_index(&db, scope, &definition).await.state(),
        IndexStateV2::Active { .. }
    ));
    assert!(db
        .get(legacy_key)
        .await
        .expect("legacy catalog reads")
        .is_none());
    assert!(matches!(
        crate::index_lifecycle::repository::load_legacy_vector_physical_reservation(
            &db,
            physical_index_id,
        )
        .await
        .expect("active reservation reads"),
        Some(LegacyVectorPhysicalReservation::AdoptedActive { .. })
    ));
    db.close().await.expect("active adoption closes");
}

#[tokio::test]
async fn adoption_abort_restores_source_reservation_without_deleting_physical_rows() {
    adoption_abort("vector-driver-adoption-abort", false).await;
    adoption_abort("vector-driver-admitted-adoption-abort", true).await;
}

/// Aborts a legacy adoption on a store that does or does not admit
/// dropped-generation entries. Either way the abort deletes its directory and
/// its build deltas itself, hands the legacy rows back untouched and leaves
/// no entry: this catalog did not allocate the namespace's physical id.
async fn adoption_abort(name: &str, admitted: bool) {
    let db = test_db(name).await;
    if admitted {
        dropped::admit_fixture(&db).await;
    }
    let scope = DataScope::LegacyUnscoped;
    let definition = definition(None);
    let physical_index_id = VectorPhysicalIndexId::new(55).expect("fixture ID is nonzero");
    let physical_row_key = DataKey::Data {
        scope,
        kind: DataKeyKind::Vector(
            crate::encoding::v2::keys::indexes::vector::VectorKey::SimHash(
                crate::encoding::v2::keys::indexes::vector::VectorSimHashKey::new(
                    physical_index_id.get(),
                    77,
                ),
            ),
        ),
    }
    .to_bytes();
    let physical_row_value = Bytes::copy_from_slice(
        &crate::encoding::v2::values::indexes::vector::simhash::encode_simhash(17),
    );
    let directory_keys = [1_u64, 2_u64].map(|node_id| {
        DataKey::Data {
            scope,
            kind: DataKeyKind::Vector(
                crate::encoding::v2::keys::indexes::vector::VectorKey::SimHashDirectory(
                    crate::encoding::v2::keys::indexes::vector::VectorSimHashDirectoryKey::new(
                        physical_index_id.get(),
                        node_id,
                        node_id,
                    ),
                ),
            ),
        }
        .to_bytes()
    });
    let transaction = db
        .begin(IsolationLevel::SerializableSnapshot)
        .expect("legacy source transaction opens");
    transaction
        .put(&physical_row_key, &physical_row_value)
        .expect("legacy physical row stages");
    for directory_key in &directory_keys {
        transaction
            .put(
                directory_key,
                crate::encoding::v2::values::indexes::vector::markers::encode_simhash_directory_marker_v1(
                ),
            )
            .expect("partial directory marker stages");
    }
    transaction
        .put(
            IndexKey::Global {
                kind: GlobalKey::LegacyVectorPhysicalReservation(physical_index_id),
            }
            .to_bytes(),
            encode_metadata_value(&IndexV2MetadataValue::LegacyVectorPhysicalReservation(
                LegacyVectorPhysicalReservation::LegacySource,
            )),
        )
        .expect("legacy source reservation stages");
    transaction
        .commit()
        .await
        .expect("legacy source transaction commits");

    let receipt =
        create_legacy_vector_adoption_operation(&db, scope, definition.clone(), physical_index_id)
            .await
            .expect("legacy adoption enqueues");
    let IndexDdlReceipt::Accepted { operation_id, .. } = receipt else {
        panic!("new legacy adoption must enqueue one build")
    };
    assert!(matches!(
        crate::index_lifecycle::repository::load_legacy_vector_physical_reservation(
            &db,
            physical_index_id,
        )
        .await
        .expect("building reservation reads"),
        Some(LegacyVectorPhysicalReservation::AdoptionBuilding {
            operation_id: owner_operation,
            ..
        }) if owner_operation == operation_id
    ));
    let receipt = drop_index_operation(&db, scope, &definition)
        .await
        .expect("adoption converts to abort cleanup");
    assert!(matches!(
        receipt,
        IndexDdlReceipt::ExistingOperation { operation_id: aborted } if aborted == operation_id
    ));

    // Directory cleanup is bounded: a lone marker no batch can hold blocks,
    // and a one-row batch leaves the rest of the directory for the next step.
    // A reservation the abort does not own fails closed.
    let aborting = read_operation(&db, scope, operation_id).await;
    let aborting_record = read_index(&db, scope, &definition).await;
    let aborted = dropped::DroppedGeneration {
        index_id: aborting.index_id(),
        generation: aborting.generation(),
    };
    put_build_delta(&db, aborted).await;
    let delete = VectorCleanupProgress::DeletePhysical(PrefixScanProgress {
        cursor: None,
        counters: OperationCounters::default(),
    });
    let reservation_key = IndexKey::Global {
        kind: GlobalKey::LegacyVectorPhysicalReservation(physical_index_id),
    }
    .to_bytes();
    let transaction = db.begin(IsolationLevel::Snapshot).unwrap();
    assert!(matches!(
        cleanup_result(
            &transaction,
            &aborting,
            &aborting_record,
            &definition,
            delete.clone(),
            true,
            batch_limits(1024, 1, 1024, 16 * 1024 * 1024),
        )
        .await,
        Ok(IndexOperationStepResult::Blocked(
            IndexOperationBlocker::OversizedEntity { .. }
        ))
    ));
    assert!(matches!(
        cleanup_result(
            &transaction,
            &aborting,
            &aborting_record,
            &definition,
            delete.clone(),
            true,
            batch_limits(1, 1024 * 1024, 1024, 16 * 1024 * 1024),
        )
        .await,
        Ok(IndexOperationStepResult::Progressed(
            IndexOperationProgress::VectorBuild(VectorBuildProgress::Aborting(
                VectorCleanupProgress::DeletePhysical(_)
            ))
        ))
    ));
    for reservation in [
        LegacyVectorPhysicalReservation::LegacySource,
        LegacyVectorPhysicalReservation::AdoptionBuilding {
            index_id: aborting.index_id(),
            generation: aborting.generation(),
            operation_id: IndexOperationId::new_v4(),
        },
    ] {
        let transaction = db.begin(IsolationLevel::Snapshot).unwrap();
        transaction
            .put(
                &reservation_key,
                encode_metadata_value(&IndexV2MetadataValue::LegacyVectorPhysicalReservation(
                    reservation,
                )),
            )
            .unwrap();
        assert!(matches!(
            cleanup_result(
                &transaction,
                &aborting,
                &aborting_record,
                &definition,
                delete.clone(),
                true,
                SearchIndexBackfillLimits::default().batch(),
            )
            .await,
            Err(HelixDbError::IndexCatalogCorruption(_))
        ));
    }
    drop(transaction);
    let mut claim_sequence = 1;
    assert_eq!(
        drive_to_terminal(&db, &driver(), operation_id, &mut claim_sequence).await,
        CommittedOperationStep::Completed
    );
    assert!(matches!(
        read_index(&db, scope, &definition).await.state(),
        IndexStateV2::Dropped { .. }
    ));
    assert_eq!(
        crate::index_lifecycle::repository::load_legacy_vector_physical_reservation(
            &db,
            physical_index_id,
        )
        .await
        .expect("restored source reservation reads"),
        Some(LegacyVectorPhysicalReservation::LegacySource)
    );
    assert_eq!(
        db.get(physical_row_key)
            .await
            .expect("legacy physical row reads"),
        Some(physical_row_value),
        "adoption abort must not delete or rewrite legacy physical rows"
    );
    for directory_key in directory_keys {
        assert!(
            db.get(directory_key)
                .await
                .expect("partial directory marker reads")
                .is_none(),
            "adoption abort must delete only its partial directory"
        );
    }
    assert_eq!(generation_keys(&db, aborted).await, Vec::<Bytes>::new());
    assert_eq!(dropped::load_entries(&db).await.unwrap(), vec![], "{name}");
    db.close().await.expect("vector test database closes");
}

/// Runs the activation step of `operation` through `transaction` without
/// committing it.
async fn activation_result(
    db: &Db,
    transaction: &DbTransaction,
    operation: &IndexOperationRecord,
    record: &IndexRecordV2,
    definition: &ValidatedVectorIndexDefinition,
) -> Result<VectorStepResult> {
    let driver = driver();
    step_build::<vector::distance::Euclidean>(
        db,
        transaction,
        DataScope::LegacyUnscoped,
        operation,
        record,
        definition,
        &VectorBuildStage::Activate(NoCursorProgress::default()),
        AppliedStateCheck::InTransaction,
        SearchIndexBackfillLimits::default().batch(),
        IndexLifecycleScanTuning::default(),
        Arc::clone(&driver.simhasher_registry),
        driver.batch_reads,
        &driver.build_cache,
        &driver.bulk,
    )
    .await
}

/// Proves adoption, directory validation, activation, and planning fail
/// closed on a generation they do not own.
///
/// Legacy adoption and its directory validation reject a partitioned
/// generation, a missing or foreign reservation, and marker counters that
/// disagree; activation rejects another family's record, a reservation it
/// cannot activate, and adoption graph rows, and returns to validation while
/// applied state remains; planning rejects a record of another physical
/// family and a partition that contradicts the layout.
#[tokio::test]
async fn adoption_and_activation_guards_fail_closed() {
    let scope = DataScope::LegacyUnscoped;
    let db = test_db("vector-driver-ownership-guards").await;
    let unpartitioned = definition(None);
    let ValidatedDynamicIndexDefinition::Vector(vector_definition) = &unpartitioned else {
        unreachable!("fixture definition is vector");
    };
    let (build_id, index_id, generation) = create_build(&db, scope, &unpartitioned, 0).await;
    let operation = read_operation(&db, scope, build_id).await;
    let record = read_index(&db, scope, &unpartitioned).await;
    let Some(PhysicalGeneration::Vector {
        layout: VectorPhysicalLayout::Unpartitioned { physical_index_id },
        ..
    }) = record.state().physical()
    else {
        panic!("the fixture build is unpartitioned");
    };
    let physical_index_id = *physical_index_id;
    let partitioned_db = test_db("vector-driver-ownership-guards-partitioned").await;
    let partitioned = definition(Some("account_id"));
    let (partitioned_id, _, _) = create_build(&partitioned_db, scope, &partitioned, 0).await;
    let partitioned_operation = read_operation(&partitioned_db, scope, partitioned_id).await;
    let partitioned_record = read_index(&partitioned_db, scope, &partitioned).await;
    let text_record = IndexRecordV2::building(
        IndexId::new(index_id.get() + 1).expect("fixture index ID is positive"),
        ValidatedDynamicIndexDefinition::Text(
            crate::index_lifecycle::ValidatedTextIndexDefinition::try_new(
                IndexElementKind::Node,
                "Document",
                "body",
                None::<String>,
                crate::config::TextAnalyzerKind::Standard,
                false,
            )
            .expect("text definition validates"),
        ),
        crate::index_lifecycle::IndexRevision::initial(),
        PhysicalGeneration::Text { generation },
        build_id,
    )
    .expect("text building record validates");
    let limits = SearchIndexBackfillLimits::default().batch();
    let counters = OperationCounters::default();
    let adopt = LegacyVectorValidationProgress {
        lane: VectorStorageLane::Core,
        cursor: None,
        counters,
    };
    let directory = |expected_markers| LegacyVectorDirectoryValidationProgress {
        cursor: None,
        expected_markers,
        verified_markers: 0,
        counters,
    };
    let reservation_key = IndexKey::Global {
        kind: GlobalKey::LegacyVectorPhysicalReservation(physical_index_id),
    }
    .to_bytes();
    let foreign = LegacyVectorPhysicalReservation::AdoptionBuilding {
        index_id,
        generation,
        operation_id: IndexOperationId::new_v4(),
    };
    let owned = LegacyVectorPhysicalReservation::AdoptionBuilding {
        index_id,
        generation,
        operation_id: build_id,
    };
    let corruption = |result: Result<VectorStepResult>| match result {
        Err(HelixDbError::IndexCatalogCorruption(message)) => Some(message),
        Ok(_) | Err(_) => None,
    };

    // A partitioned generation is never a legacy adoption.
    let transaction = partitioned_db.begin(IsolationLevel::Snapshot).unwrap();
    assert_eq!(
        corruption(
            adopt_legacy::<vector::distance::Euclidean>(
                &transaction,
                scope,
                &partitioned_operation,
                &partitioned_record,
                vector_definition,
                &adopt,
                limits,
            )
            .await
        )
        .as_deref(),
        Some("legacy vector adoption is not bound to one unpartitioned physical namespace")
    );
    assert_eq!(
        corruption(
            validate_adopted_directory::<vector::distance::Euclidean>(
                &transaction,
                scope,
                &partitioned_operation,
                &partitioned_record,
                vector_definition,
                &directory(0),
                limits,
            )
            .await
        )
        .as_deref(),
        Some("legacy directory validation is not bound to one unpartitioned namespace")
    );
    drop(transaction);
    partitioned_db
        .close()
        .await
        .expect("vector test database closes");

    // Adoption and directory validation require their own reservation and
    // consistent marker counters.
    for (reservation, adoption_message, directory_message) in [
        (
            None,
            "legacy vector adoption lost its physical reservation",
            "legacy directory validation lost its physical reservation",
        ),
        (
            Some(foreign),
            "legacy vector adoption reservation belongs to another generation",
            "legacy directory validation reservation belongs to another generation",
        ),
    ] {
        let transaction = db.begin(IsolationLevel::Snapshot).unwrap();
        if let Some(reservation) = reservation {
            transaction
                .put(
                    &reservation_key,
                    encode_metadata_value(&IndexV2MetadataValue::LegacyVectorPhysicalReservation(
                        reservation,
                    )),
                )
                .unwrap();
        }
        assert_eq!(
            corruption(
                adopt_legacy::<vector::distance::Euclidean>(
                    &transaction,
                    scope,
                    &operation,
                    &record,
                    vector_definition,
                    &adopt,
                    limits,
                )
                .await
            )
            .as_deref(),
            Some(adoption_message)
        );
        assert_eq!(
            corruption(
                validate_adopted_directory::<vector::distance::Euclidean>(
                    &transaction,
                    scope,
                    &operation,
                    &record,
                    vector_definition,
                    &directory(0),
                    limits,
                )
                .await
            )
            .as_deref(),
            Some(directory_message)
        );
    }
    let transaction = db.begin(IsolationLevel::Snapshot).unwrap();
    assert_eq!(
        corruption(
            validate_adopted_directory::<vector::distance::Euclidean>(
                &transaction,
                scope,
                &operation,
                &record,
                vector_definition,
                &directory(1),
                limits,
            )
            .await
        )
        .as_deref(),
        Some("legacy directory validation counters disagree with marker writes")
    );
    drop(transaction);

    // Activation rejects another family's record, a reservation it cannot
    // activate, and graph rows beside an adoption, and returns to validation
    // while applied state remains.
    let transaction = db.begin(IsolationLevel::Snapshot).unwrap();
    assert_eq!(
        corruption(
            activation_result(
                &db,
                &transaction,
                &operation,
                &text_record,
                vector_definition
            )
            .await
        )
        .as_deref(),
        Some("vector activation is not bound to a physical generation")
    );
    drop(transaction);
    let entity = IndexEntity {
        kind: IndexElementKind::Node,
        id: IndexEntityId::new(0),
    };
    for (reservation, delta, message) in [
        (
            LegacyVectorPhysicalReservation::LegacySource,
            false,
            "vector activation found a non-adoptable physical reservation",
        ),
        (
            owned,
            true,
            "legacy vector adoption unexpectedly produced graph build rows",
        ),
    ] {
        let transaction = db.begin(IsolationLevel::Snapshot).unwrap();
        transaction
            .put(
                &reservation_key,
                encode_metadata_value(&IndexV2MetadataValue::LegacyVectorPhysicalReservation(
                    reservation,
                )),
            )
            .unwrap();
        if delta {
            transaction
                .put(
                    scoped_index_key(
                        scope,
                        ScopedKey::BuildDelta(IndexEntityStateKey {
                            index_id,
                            generation,
                            entity,
                        }),
                    ),
                    encode_build_delta(&CoalescedBuildDeltaValue {
                        index_id,
                        generation,
                        entity_kind: entity.kind,
                        entity_id: entity.id,
                        state: crate::index_lifecycle::work::CoalescedBuildDeltaState::Marker,
                    }),
                )
                .unwrap();
        }
        assert_eq!(
            corruption(
                activation_result(&db, &transaction, &operation, &record, vector_definition).await
            )
            .as_deref(),
            Some(message)
        );
    }
    let transaction = db.begin(IsolationLevel::Snapshot).unwrap();
    transaction
        .put(
            applied_key(scope, index_id, generation, entity.kind, entity.id),
            encode_applied_state(&AppliedEntityStateValue {
                index_id,
                generation,
                entity_kind: entity.kind,
                entity_id: entity.id,
                state: AppliedFamilyState::Vector(Some(TextPartition::Unpartitioned)),
            }),
        )
        .unwrap();
    assert!(matches!(
        activation_result(&db, &transaction, &operation, &record, vector_definition)
            .await
            .map(|step| step.result),
        Ok(IndexOperationStepResult::Progressed(
            IndexOperationProgress::VectorBuild(VectorBuildProgress::Constructing(
                VectorBuildStage::ValidateDescriptor(_)
            ))
        ))
    ));

    // Planning targets only a vector generation, whose layout its
    // partitions must match.
    assert!(matches!(
        VectorPlanTarget::build(scope, &operation, &text_record),
        Err(HelixDbError::IndexCatalogCorruption(_))
    ));
    let target = VectorPlanTarget::build(scope, &operation, &record)
        .expect("an unpartitioned build is a planning target");
    let ValidatedDynamicIndexDefinition::Vector(tenant_definition) = &partitioned else {
        unreachable!("fixture definition is vector");
    };
    let tenant = vector_document(tenant_definition, &properties([1.0, 2.0, 3.0], Some(7)))
        .expect("tenant document validates")
        .expect("tenant document is indexed")
        .partition()
        .clone();
    assert!(matches!(
        resolve_build_physical(&transaction, &target, &tenant, true).await,
        Err(HelixDbError::IndexCatalogCorruption(_))
    ));
    assert!(matches!(
        resolve_existing_build_physical(&transaction, &target, &tenant).await,
        Err(HelixDbError::IndexCatalogCorruption(_))
    ));
    drop(transaction);
    db.close().await.expect("vector test database closes");
}
