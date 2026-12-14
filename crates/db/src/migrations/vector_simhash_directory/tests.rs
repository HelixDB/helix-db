use std::num::{NonZeroU64, NonZeroUsize};
use std::sync::Arc;

use slatedb::object_store::memory::InMemory;

use super::*;
use crate::encoding::v1::keys::vectors::{VectorKey, VectorSimHashDirectoryKey, VectorStorageLane};
use crate::encoding::v1::values::vectors::markers::{
    decode_simhash_directory_marker_v1, encode_simhash_directory_marker_v1,
};
use crate::encoding::v2::values::encode_metadata_value;
use crate::index_lifecycle::{
    BuildOperationOutcome, IndexGenerationId, IndexId, IndexOperationExecutionState,
    IndexOperationFamily, IndexOperationKind, IndexOperationOutcome, IndexOperationProgress,
    IndexOperationRecord, IndexOperationRevision, IndexRevision, NoCursorProgress,
    VectorBuildProgress, VectorBuildStage, VectorGenerationDescriptor,
};
use crate::search::vector::{
    CanonicalVectorDirectoryBackfillOutcome, SearchParams, SimHashDirectoryValidationMode,
    SimHashDirectoryValidationOutcome, VectorDistanceMetric, VectorIndexConfig,
};

static VECTOR_MIGRATION_TEST_LOCK: tokio::sync::Mutex<()> = tokio::sync::Mutex::const_new(());

async fn migration_test_guard() -> tokio::sync::MutexGuard<'static, ()> {
    VECTOR_MIGRATION_TEST_LOCK.lock().await
}

struct LegacyFixture<D: Distance> {
    record: IndexRecordV2,
    operation: IndexOperationRecord,
    active: ActiveIndexHandle,
    definition: ValidatedVectorIndexDefinition,
    index: VectorIndex<D>,
    physical_index_id: VectorPhysicalIndexId,
}

async fn test_db() -> Db {
    Db::builder(
        format!("vector-directory-{}", uuid::Uuid::new_v4()),
        Arc::new(InMemory::new()),
    )
    .build()
    .await
    .expect("test database opens")
}

fn definition(metric: VectorDistanceMetric, ordinal: u64) -> ValidatedVectorIndexDefinition {
    ValidatedVectorIndexDefinition::try_new(
        crate::index_lifecycle::IndexElementKind::Node,
        format!("Document{ordinal}"),
        "embedding",
        None::<String>,
        3,
        metric,
        16,
        32,
        64,
        0.5,
        4,
        0.75,
        false,
        0.25,
    )
    .expect("test vector definition validates")
}

async fn seed_active_legacy<D: Distance>(
    db: &Db,
    ordinal: u64,
    metric: VectorDistanceMetric,
    vectors: &[(u64, [f32; 3])],
) -> LegacyFixture<D> {
    let scope = DataScope::LegacyUnscoped;
    let definition = definition(metric, ordinal);
    let index_id = IndexId::new(ordinal).expect("non-zero test index ID");
    let generation = IndexGenerationId::new(ordinal + 10).expect("non-zero generation");
    let physical_index_id =
        VectorPhysicalIndexId::new(ordinal + 100).expect("non-zero physical ID");
    let operation_id = IndexOperationId::from_bytes(u128::from(ordinal + 1).to_be_bytes())
        .expect("non-nil operation ID");
    let record = IndexRecordV2::building(
        index_id,
        ValidatedDynamicIndexDefinition::Vector(definition.clone()),
        IndexRevision::initial(),
        PhysicalGeneration::Vector {
            generation,
            layout: VectorPhysicalLayout::Unpartitioned { physical_index_id },
            descriptor: VectorGenerationDescriptor::legacy_for_definition(&definition),
        },
        operation_id,
    )
    .expect("legacy record builds")
    .transition(IndexStateTransition::Activate)
    .expect("legacy record activates");
    let active = ActiveIndexHandle::try_from_record(scope, &record)
        .expect("active legacy record projects a handle");
    let validated =
        ValidatedVectorGenerationHandle::try_from_active::<D>(&active, physical_index_id)
            .expect("active legacy generation validates");
    let index = VectorIndex::<D>::from_generation(&validated);
    let create = db
        .begin(IsolationLevel::SerializableSnapshot)
        .expect("create transaction opens");
    index
        .create(
            &create,
            VectorIndexConfig::from_v2_definition(&definition, validated.physical_name()),
        )
        .await
        .expect("legacy physical creates");
    create.commit().await.expect("legacy create commits");
    for (entity_id, vector) in vectors {
        let insert = db
            .begin(IsolationLevel::SerializableSnapshot)
            .expect("insert transaction opens");
        index
            .insert(&insert, *entity_id, vector)
            .await
            .expect("legacy vector inserts");
        insert.commit().await.expect("legacy insert commits");
    }

    let operation = IndexOperationRecord::try_new(
        operation_id,
        index_id,
        definition.identity(),
        generation,
        record.revision(),
        IndexOperationRevision::new(3).expect("operation revision is non-zero"),
        IndexOperationKind::Build,
        IndexOperationFamily::Vector,
        IndexOperationProgress::VectorBuild(VectorBuildProgress::Constructing(
            VectorBuildStage::Activate(NoCursorProgress::default()),
        )),
        1,
        IndexOperationExecutionState::Completed(IndexOperationOutcome::Build(
            BuildOperationOutcome::Succeeded,
        )),
    )
    .expect("completed build operation validates");
    let transaction = db
        .begin(IsolationLevel::SerializableSnapshot)
        .expect("catalog transaction opens");
    transaction
        .put(
            IndexKey::Data {
                scope,
                kind: ScopedKey::index_record(record.identity().clone()),
            }
            .to_bytes(),
            encode_index_record(&record),
        )
        .expect("canonical record stages");
    transaction
        .put(
            IndexKey::Data {
                scope,
                kind: ScopedKey::operation(operation_id),
            }
            .to_bytes(),
            encode_operation_record(&operation),
        )
        .expect("completed operation stages");
    transaction
        .put(
            IndexKey::Global {
                kind: GlobalKey::LegacyVectorPhysicalReservation(physical_index_id),
            }
            .to_bytes(),
            encode_metadata_value(&IndexV2MetadataValue::LegacyVectorPhysicalReservation(
                LegacyVectorPhysicalReservation::AdoptedActive {
                    index_id,
                    generation,
                },
            )),
        )
        .expect("active reservation stages");
    transaction.commit().await.expect("catalog seed commits");

    LegacyFixture {
        record,
        operation,
        active,
        definition,
        index,
        physical_index_id,
    }
}

fn one_row_limits() -> SearchIndexBatchLimits {
    SearchIndexBatchLimits::try_new(
        NonZeroUsize::MIN,
        NonZeroU64::new(8 * 1024 * 1024).unwrap(),
        NonZeroU64::new(32).unwrap(),
        NonZeroU64::new(8 * 1024 * 1024).unwrap(),
        NonZeroU64::new(8 * 1024 * 1024).unwrap(),
    )
    .expect("one-row migration limits validate")
}

async fn run_to_completion(db: &Db, limits: SearchIndexBatchLimits) -> MigrationJob {
    let scope = DataScope::LegacyUnscoped;
    ensure_job(db, scope).await.expect("job initializes");
    for _ in 0..100 {
        let job = load_job(db, scope).await.expect("job loads");
        if matches!(job.state, MigrationState::Completed) {
            return job;
        }
        process_once(db, scope, limits, job)
            .await
            .expect("migration batch succeeds");
    }
    panic!("migration did not complete in 100 bounded steps")
}

async fn stage_one_existing_marker<D: Distance>(db: &Db, fixture: &LegacyFixture<D>) {
    let outcome = fixture
        .index
        .backfill_missing_simhash_directory(db, None, &fixture.definition, one_row_limits())
        .await
        .expect("canonical backfill plans");
    let CanonicalVectorDirectoryBackfillOutcome::Valid {
        directory_entries, ..
    } = outcome
    else {
        panic!("canonical backfill returns valid entries")
    };
    let entry = directory_entries
        .first()
        .expect("fixture has a missing marker");
    let transaction = db
        .begin(IsolationLevel::SerializableSnapshot)
        .expect("marker transaction opens");
    let recorder = VectorWriteRecorder::new();
    fixture
        .index
        .stage_simhash_directory_entry(&recorder.bind(&transaction), entry)
        .expect("existing marker stages");
    transaction.commit().await.expect("existing marker commits");
}

async fn non_directory_rows(db: &Db, physical_index_id: u64) -> Vec<(Bytes, Bytes)> {
    let scope = DataScope::LegacyUnscoped;
    let mut rows = Vec::new();
    for lane in VectorStorageLane::ALL {
        let prefix = Key::data_prefix(scope, lane.prefix_key(physical_index_id).to_bytes());
        let mut lane_rows = db.scan_prefix(prefix, ..).await.expect("vector lane scans");
        while let Some(row) = lane_rows.next().await.expect("vector row reads") {
            let logical = scope
                .strip_key(&row.key)
                .expect("vector row has the fixture scope");
            if matches!(
                VectorKey::parse_from_slice(logical).expect("vector row key parses"),
                VectorKey::SimHashDirectory(_)
            ) {
                continue;
            }
            rows.push((row.key, row.value));
        }
    }
    rows
}

#[tokio::test]
async fn zero_targets_is_a_durable_no_op() {
    let _failpoint_guard = migration_test_guard().await;
    let db = test_db().await;
    let job = run_to_completion(&db, one_row_limits()).await;
    assert_eq!(job.completed_targets, 0);
    assert_eq!(job.resume_count, 0);
    assert_eq!(job.counters.marker_count, 0);
    assert_eq!(job.counters.output_operations, 0);
}

#[tokio::test]
async fn partial_directory_resumes_and_publishes_exact_correspondence() {
    let _failpoint_guard = migration_test_guard().await;
    let db = test_db().await;
    let fixture = seed_active_legacy::<vector::distance::Cosine>(
        &db,
        1,
        VectorDistanceMetric::Cosine,
        &[
            (1, [1.0, 0.0, 0.0]),
            (2, [0.0, 1.0, 0.0]),
            (3, [0.0, 0.0, 1.0]),
        ],
    )
    .await;
    stage_one_existing_marker(&db, &fixture).await;
    let before = non_directory_rows(&db, fixture.physical_index_id.get()).await;

    ensure_job(&db, DataScope::LegacyUnscoped)
        .await
        .expect("job initializes");
    let initial = load_job(&db, DataScope::LegacyUnscoped)
        .await
        .expect("initial job loads");
    process_once(&db, DataScope::LegacyUnscoped, one_row_limits(), initial)
        .await
        .expect("target selection commits");
    record_resume(&db, DataScope::LegacyUnscoped)
        .await
        .expect("cold resume records");
    let job = run_to_completion(&db, one_row_limits()).await;

    assert_eq!(job.completed_targets, 1);
    assert_eq!(job.resume_count, 1);
    assert_eq!(job.counters.canonical_payloads, 3);
    assert_eq!(job.counters.output_operations, 2);
    assert_eq!(
        non_directory_rows(&db, fixture.physical_index_id.get()).await,
        before,
        "migration preserves every non-directory physical row"
    );
    let record = crate::index_lifecycle::repository::load_index_record(
        &db,
        DataScope::LegacyUnscoped,
        fixture.record.identity(),
    )
    .await
    .expect("published record reads")
    .expect("published record exists");
    assert_eq!(
        record.revision(),
        fixture.record.revision().checked_next().unwrap()
    );
    let IndexStateV2::Active {
        physical:
            PhysicalGeneration::Vector {
                generation,
                layout: VectorPhysicalLayout::Unpartitioned { physical_index_id },
                descriptor,
            },
        completed_build_operation_id,
    } = record.state()
    else {
        panic!("published record remains the active generation")
    };
    assert_eq!(*generation, fixture.record.state().generation());
    assert_eq!(*physical_index_id, fixture.physical_index_id);
    assert_eq!(
        descriptor.routing_layout(),
        VectorRoutingLayoutV2::SimHashDirectoryV1
    );
    assert_eq!(
        *completed_build_operation_id,
        fixture.operation.operation_id()
    );
    let operation_key = IndexKey::Data {
        scope: DataScope::LegacyUnscoped,
        kind: ScopedKey::operation(fixture.operation.operation_id()),
    }
    .to_bytes();
    let operation = decode_operation_record(
        &db.get(operation_key)
            .await
            .expect("operation reads")
            .expect("operation exists"),
    )
    .expect("operation decodes");
    assert_eq!(operation.index_record_revision(), record.revision());
    assert_eq!(
        operation.operation_revision(),
        fixture
            .operation
            .operation_revision()
            .checked_next()
            .unwrap()
    );
    assert_eq!(
        crate::index_lifecycle::repository::load_legacy_vector_physical_reservation(
            &db,
            fixture.physical_index_id,
        )
        .await
        .expect("reservation reads"),
        Some(LegacyVectorPhysicalReservation::AdoptedActive {
            index_id: record.index_id(),
            generation: record.state().generation(),
        })
    );
    assert!(
        crate::index_lifecycle::repository::revalidate_active_handle(&db, &fixture.active)
            .await
            .is_err(),
        "publication invalidates the stale legacy authorization"
    );
    let active = ActiveIndexHandle::try_from_record(DataScope::LegacyUnscoped, &record)
        .expect("published record projects a current handle");
    let generation = ValidatedVectorGenerationHandle::try_from_active::<vector::distance::Cosine>(
        &active,
        fixture.physical_index_id,
    )
    .expect("published generation validates");
    let current = VectorIndex::<vector::distance::Cosine>::from_generation(&generation);
    let verification = current
        .validate_simhash_directory(
            &db,
            None,
            &fixture.definition,
            SimHashDirectoryValidationMode::FinalCurrentWithEntryPoint,
            16,
            8 * 1024 * 1024,
        )
        .await
        .expect("final directory validates");
    assert!(matches!(
        verification,
        SimHashDirectoryValidationOutcome::Valid {
            markers: 3,
            exhausted: true,
            ..
        }
    ));
    let hits = current
        .search(
            &db,
            &[1.0, 0.0, 0.0],
            &SearchParams::new(3).expect("search limit validates"),
        )
        .await
        .expect("unfiltered search remains available");
    assert_eq!(hits.len(), 3);
}

#[tokio::test]
async fn all_supported_metrics_and_multiple_targets_upgrade() {
    let _failpoint_guard = migration_test_guard().await;
    let db = test_db().await;
    seed_active_legacy::<vector::distance::Cosine>(
        &db,
        11,
        VectorDistanceMetric::Cosine,
        &[(1, [1.0, 0.0, 0.0])],
    )
    .await;
    seed_active_legacy::<vector::distance::Euclidean>(
        &db,
        12,
        VectorDistanceMetric::Euclidean,
        &[(2, [1.0, 2.0, 3.0])],
    )
    .await;
    seed_active_legacy::<vector::distance::Manhattan>(
        &db,
        13,
        VectorDistanceMetric::Manhattan,
        &[(3, [3.0, 2.0, 1.0])],
    )
    .await;

    let job = run_to_completion(&db, one_row_limits()).await;
    assert_eq!(job.completed_targets, 3);
    assert_eq!(job.counters.canonical_payloads, 3);
    assert_eq!(job.counters.output_operations, 3);
}

#[tokio::test]
async fn extra_marker_and_wrong_reservation_fail_closed() {
    let _failpoint_guard = migration_test_guard().await;
    let db = test_db().await;
    let fixture = seed_active_legacy::<vector::distance::Cosine>(
        &db,
        21,
        VectorDistanceMetric::Cosine,
        &[(1, [1.0, 0.0, 0.0])],
    )
    .await;
    db.put(
        Key::Data {
            scope: DataScope::LegacyUnscoped,
            kind: DataKeyKind::Vector(VectorKey::SimHashDirectory(VectorSimHashDirectoryKey::new(
                fixture.physical_index_id.get(),
                77,
                999,
            ))),
        }
        .to_bytes(),
        encode_simhash_directory_marker_v1(),
    )
    .await
    .expect("extra marker writes");
    ensure_job(&db, DataScope::LegacyUnscoped)
        .await
        .expect("job initializes");
    let job = load_job(&db, DataScope::LegacyUnscoped)
        .await
        .expect("job loads");
    process_once(&db, DataScope::LegacyUnscoped, one_row_limits(), job)
        .await
        .expect("target selection succeeds");
    let job = load_job(&db, DataScope::LegacyUnscoped)
        .await
        .expect("preflight job loads");
    let error = process_once(&db, DataScope::LegacyUnscoped, one_row_limits(), job)
        .await
        .expect_err("extra marker is rejected");
    assert!(matches!(error, HelixDbError::IndexCatalogCorruption(_)));
    assert!(decode_simhash_directory_marker_v1(&encode_simhash_directory_marker_v1(),).is_ok());

    let reservation_key = IndexKey::Global {
        kind: GlobalKey::LegacyVectorPhysicalReservation(fixture.physical_index_id),
    }
    .to_bytes();
    db.put(
        reservation_key,
        encode_metadata_value(&IndexV2MetadataValue::LegacyVectorPhysicalReservation(
            LegacyVectorPhysicalReservation::LegacySource,
        )),
    )
    .await
    .expect("wrong reservation writes");
    let selection = MigrationJob::initial();
    let error = process_once(&db, DataScope::LegacyUnscoped, one_row_limits(), selection)
        .await
        .expect_err("wrong reservation is rejected during selection");
    assert!(matches!(error, HelixDbError::IndexCatalogCorruption(_)));
}

#[tokio::test]
async fn reader_fallback_precedes_blocking_writer_startup_upgrade() {
    let _failpoint_guard = migration_test_guard().await;
    let token = crate::ProcessLocalDatabaseToken::new(format!(
        "vector-directory-startup-{}",
        uuid::Uuid::new_v4()
    ))
    .expect("process-local token creates");
    let raw = Db::builder(token.database(), token.object_store())
        .with_merge_operator(Arc::new(crate::merge_operator::HelixMergeOperator::new()))
        .build()
        .await
        .expect("raw startup fixture opens");
    crate::migrations::startup::bootstrap_writer(&raw)
        .await
        .expect("V2 repository bootstraps");
    let fixture = seed_active_legacy::<vector::distance::Cosine>(
        &raw,
        31,
        VectorDistanceMetric::Cosine,
        &[(1, [1.0, 0.0, 0.0]), (2, [0.0, 1.0, 0.0])],
    )
    .await;
    let identity = fixture.record.identity().clone();
    raw.put(
        scoped_metadata_key(
            DataScope::LegacyUnscoped,
            super::super::INDEX_V2_MIGRATION_READY,
        ),
        Bytes::from_static(b"1"),
    )
    .await
    .expect("existing V2 readiness marker writes");
    super::super::ensure_graph_format_v1_ready(&raw, DataScope::LegacyUnscoped)
        .await
        .expect("existing graph readiness marker writes");
    super::super::publish_storage_schema_completion(&raw, DataScope::LegacyUnscoped)
        .await
        .expect("existing storage schema completion publishes");
    raw.close().await.expect("raw startup fixture closes");

    let reader = crate::HelixDB::open_reader(crate::HelixDbSource::InMemoryToken {
        token: token.clone(),
    })
    .await
    .expect("reader opens before writer migration");
    let legacy = reader
        .active_index_handles_loaded(DataScope::LegacyUnscoped)
        .into_iter()
        .find(|handle| handle.identity() == &identity)
        .expect("reader retains the active legacy fallback");
    let ActiveIndexHandle::Vector { descriptor, .. } = legacy else {
        panic!("reader fallback is a vector")
    };
    assert_eq!(
        descriptor.routing_layout(),
        VectorRoutingLayoutV2::LegacyHnsw
    );
    reader.close().await.expect("reader closes");

    let writer = crate::HelixDB::open_with_process_local_token_for_tests(token)
        .await
        .expect("writer performs blocking directory migration");
    let current = writer
        .active_index_handles_loaded(DataScope::LegacyUnscoped)
        .into_iter()
        .find(|handle| handle.identity() == &identity)
        .expect("writer refreshes the migrated runtime catalog");
    let ActiveIndexHandle::Vector { descriptor, .. } = current else {
        panic!("writer catalog entry is a vector")
    };
    assert_eq!(
        descriptor.routing_layout(),
        VectorRoutingLayoutV2::SimHashDirectoryV1
    );
    let job = load_job(writer.inner_db().as_ref(), DataScope::LegacyUnscoped)
        .await
        .expect("startup migration job reads");
    assert!(matches!(job.state, MigrationState::Completed));
    assert_eq!(job.completed_targets, 1);
    writer.close().await.expect("writer closes");
}

/// Migration failpoints are process-global, so the boundary matrix runs
/// alone in its own process.
#[test]
fn every_directory_commit_boundary_recovers_without_duplicate_writes() {
    crate::test_isolation::in_own_process(|| {
        tokio::runtime::Builder::new_current_thread()
            .enable_all()
            .build()
            .expect("boundary matrix runtime builds")
            .block_on(directory_commit_boundary_matrix());
    });
}

async fn directory_commit_boundary_matrix() {
    const BOUNDARIES: [super::super::MigrationFailpoint; 8] = [
        super::super::MigrationFailpoint::VectorDirectoryPreflightCommitBefore,
        super::super::MigrationFailpoint::VectorDirectoryPreflightCommitAfter,
        super::super::MigrationFailpoint::VectorDirectoryBackfillCommitBefore,
        super::super::MigrationFailpoint::VectorDirectoryBackfillCommitAfter,
        super::super::MigrationFailpoint::VectorDirectoryVerificationCommitBefore,
        super::super::MigrationFailpoint::VectorDirectoryVerificationCommitAfter,
        super::super::MigrationFailpoint::VectorDirectoryPublicationCommitBefore,
        super::super::MigrationFailpoint::VectorDirectoryPublicationCommitAfter,
    ];

    for (ordinal, failpoint) in BOUNDARIES.into_iter().enumerate() {
        let db = test_db().await;
        let fixture = seed_active_legacy::<vector::distance::Cosine>(
            &db,
            u64::try_from(ordinal).unwrap() + 41,
            VectorDistanceMetric::Cosine,
            &[(1, [1.0, 0.0, 0.0])],
        )
        .await;
        ensure_job(&db, DataScope::LegacyUnscoped)
            .await
            .expect("job initializes");
        super::super::inject_migration_failpoint_once(failpoint)
            .expect("directory failpoint injects");
        let mut interrupted = false;
        for _ in 0..32 {
            let job = load_job(&db, DataScope::LegacyUnscoped)
                .await
                .expect("job loads before injected boundary");
            match process_once(&db, DataScope::LegacyUnscoped, one_row_limits(), job).await {
                Ok(()) => {}
                Err(_) => {
                    interrupted = true;
                    break;
                }
            }
        }
        assert!(interrupted, "{} interrupts migration", failpoint.as_str());
        assert!(
            super::super::migration_failpoint_was_triggered(),
            "{} must trigger",
            failpoint.as_str()
        );
        record_resume(&db, DataScope::LegacyUnscoped)
            .await
            .expect("cold recovery records its resume");
        let recovered = run_to_completion(&db, one_row_limits()).await;
        assert_eq!(recovered.completed_targets, 1);
        assert_eq!(recovered.resume_count, 1);
        assert_eq!(
            recovered.counters.output_operations,
            1,
            "{} must not duplicate its marker write",
            failpoint.as_str()
        );
        let record = crate::index_lifecycle::repository::load_index_record(
            &db,
            DataScope::LegacyUnscoped,
            fixture.record.identity(),
        )
        .await
        .expect("recovered record reads")
        .expect("recovered record exists");
        let IndexStateV2::Active {
            physical: PhysicalGeneration::Vector { descriptor, .. },
            ..
        } = record.state()
        else {
            panic!("recovered target remains active")
        };
        assert_eq!(
            descriptor.routing_layout(),
            VectorRoutingLayoutV2::SimHashDirectoryV1
        );
    }
}

#[test]
fn durable_job_codec_round_trips_and_rejects_invalid_counts() {
    let mut job = MigrationJob::initial();
    job.state = MigrationState::Verify {
        target: MigrationTarget {
            index_key: MigrationResumeKey::new(vec![1]).unwrap(),
            index_id: 2,
            generation: 3,
            physical_index_id: 4,
            record_revision: 5,
            completed_build_operation_id: [6; 16],
        },
        cursor: Some(MigrationResumeKey::new(vec![7]).unwrap()),
        canonical_vectors: 8,
        marker_writes: 6,
        verified_markers: 7,
    };
    job.counters = MigrationCounters {
        validated_rows: 9,
        canonical_payloads: 8,
        marker_count: 10,
        input_bytes: 11,
        output_operations: 12,
        output_bytes: 13,
        batches: 14,
    };
    let encoded = encode_json(&job).expect("job encodes");
    let decoded = decode_json::<MigrationJob>(&encoded).expect("job decodes");
    assert_eq!(decoded, job);
    decoded.validate().expect("valid counts validate");

    let MigrationState::Verify { target, .. } = decoded.state else {
        unreachable!()
    };
    job.state = MigrationState::Verify {
        target,
        cursor: None,
        canonical_vectors: 1,
        marker_writes: 0,
        verified_markers: 2,
    };
    assert!(job.validate().is_err());
}
