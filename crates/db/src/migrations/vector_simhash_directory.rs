//! Blocking, resumable adoption of SimHash directories by active legacy vectors.
//!
//! The job keeps the canonical descriptor at `LegacyHnsw` until a compact
//! preflight, one canonical-payload pass, and a compact final proof complete.
//! Every marker batch and its durable cursor commit in the same transaction.

use bytes::Bytes;
use serde::{Deserialize, Serialize};
use slatedb::{Db, DbReadOps, DbTransaction, IsolationLevel};

use crate::config::SearchIndexBatchLimits;
use crate::encoding::v1::keys::tenant::DataScope;
#[cfg(test)]
use crate::encoding::v1::keys::{DataKeyKind, Key};
use crate::encoding::v2::keys::ManagedIndexKey as IndexKey;
use crate::encoding::v2::keys::{GlobalKey, RecordKind, ScopedKey};
use crate::encoding::v2::values::{
    decode_index_record, decode_metadata_value, decode_operation_record, encode_index_record,
    encode_operation_record,
};
use crate::error::{HelixDbError, Result};
use crate::index_lifecycle::{
    ActiveIndexHandle, IndexOperationId, IndexRecordV2, IndexStateTransition, IndexStateV2,
    IndexV2MetadataValue, LegacyVectorPhysicalReservation, PhysicalGeneration,
    ValidatedDynamicIndexDefinition, ValidatedVectorIndexDefinition, VectorPhysicalIndexId,
    VectorPhysicalLayout, VectorRoutingLayoutV2,
};
use crate::search::vector::{
    self, Distance, ValidatedVectorGenerationHandle, VectorIndex, VectorWriteMeasurement,
    VectorWriteRecorder,
};
use crate::transaction::Mutation;

use super::{
    decode_json, encode_json, scan_bounds_for_prefix, scoped_metadata_key, MigrationResumeKey,
};

const JOB_KEY: &[u8] = b"kv_vector_simhash_directory_v1_migration";
const JOB_VERSION: u8 = 1;

/// Aggregate durable accounting for the complete startup migration.
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
struct MigrationCounters {
    validated_rows: u64,
    canonical_payloads: u64,
    marker_count: u64,
    input_bytes: u64,
    output_operations: u64,
    output_bytes: u64,
    batches: u64,
}

impl MigrationCounters {
    fn checked_add(
        self,
        validated_rows: u64,
        canonical_payloads: u64,
        marker_count: u64,
        input_bytes: u64,
        writes: VectorWriteMeasurement,
    ) -> Result<Self> {
        Ok(Self {
            validated_rows: self
                .validated_rows
                .checked_add(validated_rows)
                .ok_or_else(|| overflow("validated rows"))?,
            canonical_payloads: self
                .canonical_payloads
                .checked_add(canonical_payloads)
                .ok_or_else(|| overflow("canonical payloads"))?,
            marker_count: self
                .marker_count
                .checked_add(marker_count)
                .ok_or_else(|| overflow("marker count"))?,
            input_bytes: self
                .input_bytes
                .checked_add(input_bytes)
                .ok_or_else(|| overflow("input bytes"))?,
            output_operations: self
                .output_operations
                .checked_add(writes.operations())
                .ok_or_else(|| overflow("output operations"))?,
            output_bytes: self
                .output_bytes
                .checked_add(writes.encoded_bytes())
                .ok_or_else(|| overflow("output bytes"))?,
            batches: self
                .batches
                .checked_add(1)
                .ok_or_else(|| overflow("batch count"))?,
        })
    }
}

/// Stable persisted identity of one target without serializing model internals.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
struct MigrationTarget {
    index_key: MigrationResumeKey,
    index_id: u64,
    generation: u64,
    physical_index_id: u64,
    record_revision: u64,
    completed_build_operation_id: [u8; 16],
}

/// One legal durable stage of the dedicated migration.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case", deny_unknown_fields)]
enum MigrationState {
    SelectTarget {
        after_index_key: Option<MigrationResumeKey>,
    },
    Preflight {
        target: MigrationTarget,
        cursor: Option<MigrationResumeKey>,
        existing_markers: u64,
    },
    Backfill {
        target: MigrationTarget,
        cursor: Option<MigrationResumeKey>,
        preflight_markers: u64,
        canonical_vectors: u64,
        existing_markers: u64,
        marker_writes: u64,
    },
    Verify {
        target: MigrationTarget,
        cursor: Option<MigrationResumeKey>,
        canonical_vectors: u64,
        marker_writes: u64,
        verified_markers: u64,
    },
    Publish {
        target: MigrationTarget,
        canonical_vectors: u64,
        marker_writes: u64,
        verified_markers: u64,
    },
    Completed,
}

impl MigrationState {
    const fn name(&self) -> &'static str {
        match self {
            Self::SelectTarget { .. } => "select_target",
            Self::Preflight { .. } => "preflight",
            Self::Backfill { .. } => "backfill",
            Self::Verify { .. } => "verify",
            Self::Publish { .. } => "publish",
            Self::Completed => "completed",
        }
    }
}

/// Complete durable job value.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
struct MigrationJob {
    version: u8,
    state: MigrationState,
    completed_targets: u64,
    resume_count: u64,
    counters: MigrationCounters,
}

impl MigrationJob {
    const fn initial() -> Self {
        Self {
            version: JOB_VERSION,
            state: MigrationState::SelectTarget {
                after_index_key: None,
            },
            completed_targets: 0,
            resume_count: 0,
            counters: MigrationCounters {
                validated_rows: 0,
                canonical_payloads: 0,
                marker_count: 0,
                input_bytes: 0,
                output_operations: 0,
                output_bytes: 0,
                batches: 0,
            },
        }
    }

    fn validate(&self) -> Result<()> {
        if self.version != JOB_VERSION {
            return Err(HelixDbError::MigrationRequired {
                reason: format!(
                    "unsupported VectorSimHashDirectoryV1 migration version {}",
                    self.version
                ),
            });
        }
        match &self.state {
            MigrationState::Backfill {
                preflight_markers,
                existing_markers,
                ..
            } if existing_markers > preflight_markers => {
                return Err(corruption(
                    "active vector backfill observed more existing markers than preflight",
                ));
            }
            MigrationState::Verify {
                canonical_vectors,
                verified_markers,
                ..
            }
            | MigrationState::Publish {
                canonical_vectors,
                verified_markers,
                ..
            } if verified_markers > canonical_vectors => {
                return Err(corruption(
                    "active vector verification exceeds its canonical vector count",
                ));
            }
            MigrationState::SelectTarget { .. }
            | MigrationState::Preflight { .. }
            | MigrationState::Backfill { .. }
            | MigrationState::Verify { .. }
            | MigrationState::Publish { .. }
            | MigrationState::Completed => {}
        }
        Ok(())
    }
}

/// Runs every durable stage under the process-local scope-exclusive permit.
pub(super) async fn run(
    database: &crate::HelixDB,
    scope: DataScope,
    limits: SearchIndexBatchLimits,
) -> Result<()> {
    let crate::HelixStorage::Writer(writer) = database.storage() else {
        return Err(HelixDbError::WriterModeRequired {
            actual: database.mode().as_str(),
        });
    };
    let _scope_permit = database
        .inner
        .index_scope_gates
        .lifecycle_permit(scope)
        .await;
    ensure_job(writer.db(), scope).await?;
    record_resume(writer.db(), scope).await?;
    loop {
        let job = load_job(writer.db(), scope).await?;
        if matches!(job.state, MigrationState::Completed) {
            tracing::info!(
                migration = "vector_simhash_directory_v1",
                completed_targets = job.completed_targets,
                resume_count = job.resume_count,
                validated_rows = job.counters.validated_rows,
                canonical_payloads = job.counters.canonical_payloads,
                marker_count = job.counters.marker_count,
                input_bytes = job.counters.input_bytes,
                output_operations = job.counters.output_operations,
                output_bytes = job.counters.output_bytes,
                batches = job.counters.batches,
                no_op = job.completed_targets == 0,
                "blocking vector SimHash-directory migration completed"
            );
            break;
        }
        let stage = job.state.name();
        if let Err(error) = process_once(writer.db(), scope, limits, job).await {
            tracing::error!(
                migration = "vector_simhash_directory_v1",
                stage,
                error = %error,
                "blocking vector SimHash-directory migration failed"
            );
            return Err(error);
        }
    }
    drop(_scope_permit);
    database.refresh_runtime_catalog(scope).await
}

async fn ensure_job(db: &Db, scope: DataScope) -> Result<()> {
    let key = job_key(scope);
    let transaction = db.begin(IsolationLevel::SerializableSnapshot)?;
    if transaction.get(&key).await?.is_none() {
        Mutation::put(&transaction, &key, encode_json(&MigrationJob::initial())?)?;
        transaction.commit().await?;
    } else {
        transaction.rollback();
    }
    Ok(())
}

async fn record_resume(db: &Db, scope: DataScope) -> Result<()> {
    let key = job_key(scope);
    let transaction = db.begin(IsolationLevel::SerializableSnapshot)?;
    let Some(value) = transaction.get(&key).await? else {
        return Err(corruption(
            "VectorSimHashDirectoryV1 migration job disappeared",
        ));
    };
    let mut job = decode_json::<MigrationJob>(&value)?;
    job.validate()?;
    if !matches!(
        job.state,
        MigrationState::Completed
            | MigrationState::SelectTarget {
                after_index_key: None
            }
    ) {
        job.resume_count = job
            .resume_count
            .checked_add(1)
            .ok_or_else(|| overflow("resume count"))?;
        Mutation::put(&transaction, &key, encode_json(&job)?)?;
        transaction.commit().await?;
    } else {
        transaction.rollback();
    }
    Ok(())
}

async fn load_job(read: &(impl DbReadOps + Send + Sync), scope: DataScope) -> Result<MigrationJob> {
    let Some(value) = read.get(job_key(scope)).await? else {
        return Err(corruption(
            "VectorSimHashDirectoryV1 migration job is missing",
        ));
    };
    let job = decode_json::<MigrationJob>(&value)?;
    job.validate()?;
    Ok(job)
}

async fn process_once(
    db: &Db,
    scope: DataScope,
    limits: SearchIndexBatchLimits,
    job: MigrationJob,
) -> Result<()> {
    match job.state.clone() {
        MigrationState::SelectTarget { after_index_key } => {
            select_target(db, scope, limits, job, after_index_key).await
        }
        MigrationState::Preflight { target, .. }
        | MigrationState::Backfill { target, .. }
        | MigrationState::Verify { target, .. } => {
            let transaction = db.begin(IsolationLevel::SerializableSnapshot)?;
            let record = load_target_record(&transaction, scope, &target).await?;
            let ValidatedDynamicIndexDefinition::Vector(definition) = record.definition() else {
                return Err(corruption("SimHash-directory target changed index family"));
            };
            let metric = definition.metric();
            transaction.rollback();
            match metric {
                vector::VectorDistanceMetric::Cosine => {
                    process_vector_stage::<vector::distance::Cosine>(db, scope, limits, job, target)
                        .await
                }
                vector::VectorDistanceMetric::Euclidean => {
                    process_vector_stage::<vector::distance::Euclidean>(
                        db, scope, limits, job, target,
                    )
                    .await
                }
                vector::VectorDistanceMetric::Manhattan => {
                    process_vector_stage::<vector::distance::Manhattan>(
                        db, scope, limits, job, target,
                    )
                    .await
                }
            }
        }
        MigrationState::Publish { .. } => publish(db, scope, job).await,
        MigrationState::Completed => Ok(()),
    }
}

async fn select_target(
    db: &Db,
    scope: DataScope,
    limits: SearchIndexBatchLimits,
    mut job: MigrationJob,
    after_index_key: Option<MigrationResumeKey>,
) -> Result<()> {
    let started = std::time::Instant::now();
    let transaction = db.begin(IsolationLevel::SerializableSnapshot)?;
    let prefix = IndexKey::data_prefix(scope, ScopedKey::logical_prefix(RecordKind::IndexRecord));
    let mut rows = transaction
        .scan(scan_bounds_for_prefix(&prefix, after_index_key.as_ref()))
        .await?;
    let mut validated_rows = 0_usize;
    let mut input_bytes = 0_u64;
    let mut last_key = after_index_key;
    let mut exhausted = true;
    let mut selected = None;
    while validated_rows < limits.max_entities().get() {
        let Some(row) = rows.next().await? else {
            break;
        };
        let row_bytes = measured_row_bytes(&row.key, &row.value)?;
        let Some(next_input_bytes) = input_bytes.checked_add(row_bytes) else {
            return Err(overflow("target-selection input bytes"));
        };
        if next_input_bytes > limits.max_input_bytes().get() {
            if validated_rows == 0 {
                return Err(oversized(
                    "canonical index record",
                    row_bytes,
                    limits.max_input_bytes().get(),
                ));
            }
            exhausted = false;
            break;
        }
        let record = decode_canonical_record(scope, &row.key, &row.value)?;
        validated_rows += 1;
        input_bytes = next_input_bytes;
        last_key = MigrationResumeKey::new(row.key.to_vec());
        if let Some(target) = target_from_record(&transaction, &row.key, &record).await? {
            selected = Some(target);
            exhausted = false;
            break;
        }
    }
    if validated_rows == limits.max_entities().get() && selected.is_none() {
        exhausted = false;
    }
    job.counters = job.counters.checked_add(
        validated_rows as u64,
        0,
        0,
        input_bytes,
        VectorWriteMeasurement::zero(),
    )?;
    let target_selected = selected.is_some();
    let has_cursor = last_key.is_some();
    job.state = match selected {
        Some(target) => MigrationState::Preflight {
            target,
            cursor: None,
            existing_markers: 0,
        },
        None if exhausted => MigrationState::Completed,
        None => MigrationState::SelectTarget {
            after_index_key: last_key,
        },
    };
    Mutation::put(&transaction, job_key(scope), encode_json(&job)?)?;
    transaction.commit().await?;
    tracing::info!(
        migration = "vector_simhash_directory_v1",
        stage = "select_target",
        validated_rows,
        input_bytes,
        selected = target_selected,
        exhausted,
        has_cursor,
        elapsed_millis = started.elapsed().as_millis(),
        "advanced vector SimHash-directory migration batch"
    );
    Ok(())
}

async fn process_vector_stage<D: Distance>(
    db: &Db,
    scope: DataScope,
    limits: SearchIndexBatchLimits,
    job: MigrationJob,
    target: MigrationTarget,
) -> Result<()> {
    match job.state.clone() {
        MigrationState::Preflight {
            cursor,
            existing_markers,
            ..
        } => preflight::<D>(db, scope, limits, job, target, cursor, existing_markers).await,
        MigrationState::Backfill {
            cursor,
            preflight_markers,
            canonical_vectors,
            existing_markers,
            marker_writes,
            ..
        } => {
            backfill::<D>(
                db,
                scope,
                limits,
                job,
                target,
                cursor,
                preflight_markers,
                canonical_vectors,
                existing_markers,
                marker_writes,
            )
            .await
        }
        MigrationState::Verify {
            cursor,
            canonical_vectors,
            marker_writes,
            verified_markers,
            ..
        } => {
            verify::<D>(
                db,
                scope,
                limits,
                job,
                target,
                cursor,
                canonical_vectors,
                marker_writes,
                verified_markers,
            )
            .await
        }
        MigrationState::SelectTarget { .. }
        | MigrationState::Publish { .. }
        | MigrationState::Completed => Err(corruption(
            "metric dispatch selected a non-vector migration stage",
        )),
    }
}

async fn preflight<D: Distance>(
    db: &Db,
    scope: DataScope,
    limits: SearchIndexBatchLimits,
    mut job: MigrationJob,
    target: MigrationTarget,
    cursor: Option<MigrationResumeKey>,
    existing_markers: u64,
) -> Result<()> {
    let started = std::time::Instant::now();
    let transaction = db.begin(IsolationLevel::SerializableSnapshot)?;
    let (record, definition, index) = target_index::<D>(&transaction, scope, &target).await?;
    validate_reservation(&transaction, &record, &target).await?;
    let outcome = index
        .validate_simhash_directory(
            &transaction,
            cursor.as_ref().map(MigrationResumeKey::as_bytes),
            &definition,
            vector::SimHashDirectoryValidationMode::PreflightCanonicalCorrespondence,
            limits.max_entities().get(),
            limits.max_input_bytes().get(),
        )
        .await?;
    let vector::SimHashDirectoryValidationOutcome::Valid {
        last_key,
        markers,
        input_bytes,
        exhausted,
    } = outcome
    else {
        return directory_validation_error(outcome, "preflight");
    };
    let existing_markers = existing_markers
        .checked_add(markers)
        .ok_or_else(|| overflow("preflight marker count"))?;
    job.counters = job.counters.checked_add(
        markers,
        0,
        markers,
        input_bytes,
        VectorWriteMeasurement::zero(),
    )?;
    job.state = if exhausted {
        MigrationState::Backfill {
            target: target.clone(),
            cursor: None,
            preflight_markers: existing_markers,
            canonical_vectors: 0,
            existing_markers: 0,
            marker_writes: 0,
        }
    } else {
        MigrationState::Preflight {
            target: target.clone(),
            cursor: required_cursor(last_key, "preflight")?,
            existing_markers,
        }
    };
    Mutation::put(&transaction, job_key(scope), encode_json(&job)?)?;
    #[cfg(test)]
    super::trip_migration_failpoint(
        super::MigrationFailpoint::VectorDirectoryPreflightCommitBefore,
    )?;
    transaction.commit().await?;
    #[cfg(test)]
    super::trip_migration_failpoint(
        super::MigrationFailpoint::VectorDirectoryPreflightCommitAfter,
    )?;
    log_batch(
        &target,
        "preflight",
        markers,
        markers,
        input_bytes,
        VectorWriteMeasurement::zero(),
        exhausted,
        cursor.is_some(),
        started,
    );
    Ok(())
}

#[allow(
    clippy::too_many_arguments,
    reason = "the durable stage carries every exact cumulative correspondence count"
)]
async fn backfill<D: Distance>(
    db: &Db,
    scope: DataScope,
    limits: SearchIndexBatchLimits,
    mut job: MigrationJob,
    target: MigrationTarget,
    cursor: Option<MigrationResumeKey>,
    preflight_markers: u64,
    canonical_vectors: u64,
    existing_markers: u64,
    marker_writes: u64,
) -> Result<()> {
    let started = std::time::Instant::now();
    let transaction = db.begin(IsolationLevel::SerializableSnapshot)?;
    let (record, definition, index) = target_index::<D>(&transaction, scope, &target).await?;
    validate_reservation(&transaction, &record, &target).await?;
    let outcome = index
        .backfill_missing_simhash_directory(
            &transaction,
            cursor.as_ref().map(MigrationResumeKey::as_bytes),
            &definition,
            limits,
        )
        .await?;
    let vector::CanonicalVectorDirectoryBackfillOutcome::Valid {
        last_key,
        canonical_vectors: batch_vectors,
        existing_markers: batch_existing_markers,
        input_bytes,
        directory_entries,
        predicted_directory_writes,
        exhausted,
    } = outcome
    else {
        return canonical_backfill_error(outcome);
    };
    let recorder = VectorWriteRecorder::new();
    let measured_transaction = recorder.bind(&transaction);
    for entry in &directory_entries {
        index.stage_simhash_directory_entry(&measured_transaction, entry)?;
    }
    let actual_writes = measured_transaction.measurement().map_err(|error| {
        HelixDbError::InvariantViolation(format!(
            "active directory write measurement failed: {error}"
        ))
    })?;
    if actual_writes != predicted_directory_writes {
        return Err(corruption(
            "active directory writes differ from their admitted prediction",
        ));
    }
    let canonical_vectors = canonical_vectors
        .checked_add(batch_vectors)
        .ok_or_else(|| overflow("canonical vector count"))?;
    let existing_markers = existing_markers
        .checked_add(batch_existing_markers)
        .ok_or_else(|| overflow("existing marker count"))?;
    let marker_writes = marker_writes
        .checked_add(actual_writes.operations())
        .ok_or_else(|| overflow("marker write count"))?;
    job.counters =
        job.counters
            .checked_add(batch_vectors, batch_vectors, 0, input_bytes, actual_writes)?;
    job.state = if exhausted {
        if existing_markers != preflight_markers
            || canonical_vectors
                != existing_markers
                    .checked_add(marker_writes)
                    .ok_or_else(|| overflow("final marker correspondence"))?
        {
            return Err(corruption(
                "canonical vectors, existing markers, and marker writes do not correspond",
            ));
        }
        MigrationState::Verify {
            target: target.clone(),
            cursor: None,
            canonical_vectors,
            marker_writes,
            verified_markers: 0,
        }
    } else {
        MigrationState::Backfill {
            target: target.clone(),
            cursor: required_cursor(last_key, "backfill")?,
            preflight_markers,
            canonical_vectors,
            existing_markers,
            marker_writes,
        }
    };
    Mutation::put(&transaction, job_key(scope), encode_json(&job)?)?;
    #[cfg(test)]
    super::trip_migration_failpoint(
        super::MigrationFailpoint::VectorDirectoryBackfillCommitBefore,
    )?;
    transaction.commit().await?;
    #[cfg(test)]
    super::trip_migration_failpoint(super::MigrationFailpoint::VectorDirectoryBackfillCommitAfter)?;
    log_batch(
        &target,
        "backfill",
        batch_vectors,
        actual_writes.operations(),
        input_bytes,
        actual_writes,
        exhausted,
        cursor.is_some(),
        started,
    );
    Ok(())
}

#[allow(
    clippy::too_many_arguments,
    reason = "the durable stage carries every exact cumulative correspondence count"
)]
async fn verify<D: Distance>(
    db: &Db,
    scope: DataScope,
    limits: SearchIndexBatchLimits,
    mut job: MigrationJob,
    target: MigrationTarget,
    cursor: Option<MigrationResumeKey>,
    canonical_vectors: u64,
    marker_writes: u64,
    verified_markers: u64,
) -> Result<()> {
    let started = std::time::Instant::now();
    let transaction = db.begin(IsolationLevel::SerializableSnapshot)?;
    let (record, definition, index) = target_index::<D>(&transaction, scope, &target).await?;
    validate_reservation(&transaction, &record, &target).await?;
    let outcome = index
        .validate_simhash_directory(
            &transaction,
            cursor.as_ref().map(MigrationResumeKey::as_bytes),
            &definition,
            vector::SimHashDirectoryValidationMode::FinalCurrentWithEntryPoint,
            limits.max_entities().get(),
            limits.max_input_bytes().get(),
        )
        .await?;
    let vector::SimHashDirectoryValidationOutcome::Valid {
        last_key,
        markers,
        input_bytes,
        exhausted,
    } = outcome
    else {
        return directory_validation_error(outcome, "verification");
    };
    let verified_markers = verified_markers
        .checked_add(markers)
        .ok_or_else(|| overflow("verified marker count"))?;
    if verified_markers > canonical_vectors {
        return Err(corruption(
            "active directory verification found extra markers",
        ));
    }
    job.counters = job.counters.checked_add(
        markers,
        0,
        markers,
        input_bytes,
        VectorWriteMeasurement::zero(),
    )?;
    job.state = if exhausted {
        if verified_markers != canonical_vectors {
            return Err(corruption(
                "active directory verification count differs from canonical vectors",
            ));
        }
        MigrationState::Publish {
            target: target.clone(),
            canonical_vectors,
            marker_writes,
            verified_markers,
        }
    } else {
        MigrationState::Verify {
            target: target.clone(),
            cursor: required_cursor(last_key, "verification")?,
            canonical_vectors,
            marker_writes,
            verified_markers,
        }
    };
    Mutation::put(&transaction, job_key(scope), encode_json(&job)?)?;
    #[cfg(test)]
    super::trip_migration_failpoint(
        super::MigrationFailpoint::VectorDirectoryVerificationCommitBefore,
    )?;
    transaction.commit().await?;
    #[cfg(test)]
    super::trip_migration_failpoint(
        super::MigrationFailpoint::VectorDirectoryVerificationCommitAfter,
    )?;
    log_batch(
        &target,
        "verify",
        markers,
        markers,
        input_bytes,
        VectorWriteMeasurement::zero(),
        exhausted,
        cursor.is_some(),
        started,
    );
    Ok(())
}

async fn publish(db: &Db, scope: DataScope, mut job: MigrationJob) -> Result<()> {
    let MigrationState::Publish {
        target,
        canonical_vectors,
        marker_writes,
        verified_markers,
    } = job.state.clone()
    else {
        return Err(corruption("publication received another migration stage"));
    };
    if canonical_vectors != verified_markers {
        return Err(corruption(
            "publication requires exact canonical and marker counts",
        ));
    }
    let started = std::time::Instant::now();
    let transaction = db.begin(IsolationLevel::SerializableSnapshot)?;
    let record = load_target_record(&transaction, scope, &target).await?;
    validate_reservation(&transaction, &record, &target).await?;
    let next_record = record
        .transition(IndexStateTransition::PublishSimHashDirectoryV1)
        .map_err(|error| corruption(error.to_string()))?;
    let operation_id =
        IndexOperationId::from_bytes(target.completed_build_operation_id).map_err(|error| {
            corruption(format!(
                "active directory target has invalid completed operation: {error}"
            ))
        })?;
    let operation_key = IndexKey::Data {
        scope,
        kind: ScopedKey::operation(operation_id),
    }
    .to_bytes();
    let Some(operation_value) = transaction.get(&operation_key).await? else {
        return Err(corruption(
            "active directory target retained operation is missing",
        ));
    };
    let operation = decode_operation_record(&operation_value)?;
    if operation.index_id() != record.index_id()
        || operation.generation() != record.state().generation()
        || operation.index_record_revision() != record.revision()
    {
        return Err(corruption(
            "active directory retained operation disagrees with its canonical record",
        ));
    }
    let next_operation = operation
        .rebind_completed_index_revision(next_record.revision())
        .map_err(|error| corruption(error.to_string()))?;
    job.completed_targets = job
        .completed_targets
        .checked_add(1)
        .ok_or_else(|| overflow("completed target count"))?;
    job.counters = job
        .counters
        .checked_add(0, 0, 0, 0, VectorWriteMeasurement::zero())?;
    job.state = MigrationState::SelectTarget {
        after_index_key: Some(target.index_key.clone()),
    };
    Mutation::put(
        &transaction,
        target.index_key.as_bytes(),
        encode_index_record(&next_record),
    )?;
    Mutation::put(
        &transaction,
        operation_key,
        encode_operation_record(&next_operation),
    )?;
    Mutation::put(&transaction, job_key(scope), encode_json(&job)?)?;
    #[cfg(test)]
    super::trip_migration_failpoint(
        super::MigrationFailpoint::VectorDirectoryPublicationCommitBefore,
    )?;
    transaction.commit().await?;
    #[cfg(test)]
    super::trip_migration_failpoint(
        super::MigrationFailpoint::VectorDirectoryPublicationCommitAfter,
    )?;
    tracing::info!(
        migration = "vector_simhash_directory_v1",
        stage = "publish",
        index_id = target.index_id,
        generation = target.generation,
        physical_index_id = target.physical_index_id,
        canonical_vectors,
        marker_writes,
        verified_markers,
        elapsed_millis = started.elapsed().as_millis(),
        "published active vector SimHash directory"
    );
    Ok(())
}

async fn target_from_record(
    transaction: &DbTransaction,
    index_key: &[u8],
    record: &IndexRecordV2,
) -> Result<Option<MigrationTarget>> {
    let IndexStateV2::Active {
        physical,
        completed_build_operation_id,
    } = record.state()
    else {
        return Ok(None);
    };
    let PhysicalGeneration::Vector {
        generation,
        layout,
        descriptor,
    } = physical
    else {
        return Ok(None);
    };
    if descriptor.routing_layout() == VectorRoutingLayoutV2::SimHashDirectoryV1 {
        return Ok(None);
    }
    let VectorPhysicalLayout::Unpartitioned { physical_index_id } = layout else {
        return Ok(None);
    };
    let ValidatedDynamicIndexDefinition::Vector(definition) = record.definition() else {
        return Err(corruption(
            "active vector physical has another definition family",
        ));
    };
    if definition.tenant_property().is_some() {
        return Err(corruption(
            "unpartitioned active legacy vector has a tenant-partitioned definition",
        ));
    }
    validate_reservation_record(
        transaction,
        *physical_index_id,
        record.index_id().get(),
        generation.get(),
    )
    .await?;
    Ok(Some(MigrationTarget {
        index_key: MigrationResumeKey::new(index_key.to_vec())
            .ok_or_else(|| corruption("active directory target key is empty"))?,
        index_id: record.index_id().get(),
        generation: generation.get(),
        physical_index_id: physical_index_id.get(),
        record_revision: record.revision().get(),
        completed_build_operation_id: *completed_build_operation_id.as_bytes(),
    }))
}

async fn load_target_record(
    transaction: &DbTransaction,
    scope: DataScope,
    target: &MigrationTarget,
) -> Result<IndexRecordV2> {
    let Some(value) = transaction.get(target.index_key.as_bytes()).await? else {
        return Err(corruption("active directory migration target disappeared"));
    };
    let record = decode_canonical_record(scope, target.index_key.as_bytes(), &value)?;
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
        return Err(corruption(
            "active directory migration target changed state or layout",
        ));
    };
    if record.index_id().get() != target.index_id
        || generation.get() != target.generation
        || physical_index_id.get() != target.physical_index_id
        || record.revision().get() != target.record_revision
        || completed_build_operation_id.as_bytes() != &target.completed_build_operation_id
        || descriptor.routing_layout() != VectorRoutingLayoutV2::LegacyHnsw
    {
        return Err(corruption(
            "active directory migration target changed after selection",
        ));
    }
    Ok(record)
}

async fn target_index<D: Distance>(
    transaction: &DbTransaction,
    scope: DataScope,
    target: &MigrationTarget,
) -> Result<(
    IndexRecordV2,
    ValidatedVectorIndexDefinition,
    VectorIndex<D>,
)> {
    let record = load_target_record(transaction, scope, target).await?;
    let ValidatedDynamicIndexDefinition::Vector(definition) = record.definition() else {
        return Err(corruption(
            "active directory target changed definition family",
        ));
    };
    let definition = definition.clone();
    let active = ActiveIndexHandle::try_from_record(scope, &record)
        .ok_or_else(|| corruption("active directory target no longer projects an active handle"))?;
    let physical_index_id =
        VectorPhysicalIndexId::new(target.physical_index_id).map_err(|error| {
            corruption(format!(
                "active directory target has invalid physical ID: {error}"
            ))
        })?;
    let generation =
        ValidatedVectorGenerationHandle::try_from_active::<D>(&active, physical_index_id)
            .map_err(|error| corruption(error.to_string()))?;
    let index = VectorIndex::<D>::from_generation(&generation);
    Ok((record, definition, index))
}

async fn validate_reservation(
    transaction: &DbTransaction,
    record: &IndexRecordV2,
    target: &MigrationTarget,
) -> Result<()> {
    validate_reservation_record(
        transaction,
        VectorPhysicalIndexId::new(target.physical_index_id)
            .map_err(|error| corruption(error.to_string()))?,
        record.index_id().get(),
        record.state().generation().get(),
    )
    .await
}

async fn validate_reservation_record(
    transaction: &DbTransaction,
    physical_index_id: VectorPhysicalIndexId,
    index_id: u64,
    generation: u64,
) -> Result<()> {
    let key = IndexKey::Global {
        kind: GlobalKey::LegacyVectorPhysicalReservation(physical_index_id),
    }
    .to_bytes();
    let Some(value) = transaction.get(key).await? else {
        return Err(corruption(
            "active legacy vector has no physical reservation",
        ));
    };
    let IndexV2MetadataValue::LegacyVectorPhysicalReservation(reservation) =
        decode_metadata_value(&value)?
    else {
        return Err(corruption(
            "active legacy reservation key contains another value kind",
        ));
    };
    let LegacyVectorPhysicalReservation::AdoptedActive {
        index_id: owner_index,
        generation: owner_generation,
    } = reservation
    else {
        return Err(corruption(
            "active legacy vector does not own an AdoptedActive reservation",
        ));
    };
    if owner_index.get() != index_id || owner_generation.get() != generation {
        return Err(corruption(
            "active legacy vector reservation belongs to another generation",
        ));
    }
    Ok(())
}

fn decode_canonical_record(scope: DataScope, key: &[u8], value: &[u8]) -> Result<IndexRecordV2> {
    let IndexKey::Data {
        kind: ScopedKey::IndexRecord(key),
        ..
    } = IndexKey::parse_from_slice(scope, key)?
    else {
        return Err(corruption(
            "canonical index prefix returned another key kind",
        ));
    };
    let record = decode_index_record(value)?;
    if key.identity != *record.identity() {
        return Err(corruption(
            "canonical index key identity differs from its value",
        ));
    }
    Ok(record)
}

fn directory_validation_error(
    outcome: vector::SimHashDirectoryValidationOutcome,
    stage: &'static str,
) -> Result<()> {
    match outcome {
        vector::SimHashDirectoryValidationOutcome::Oversized { observed, limit } => {
            Err(oversized(stage, observed, limit))
        }
        vector::SimHashDirectoryValidationOutcome::Invalid { reason } => Err(corruption(format!(
            "active directory {stage} failed: {reason}"
        ))),
        vector::SimHashDirectoryValidationOutcome::Valid { .. } => {
            Err(corruption("valid directory outcome escaped its stage"))
        }
    }
}

fn canonical_backfill_error(
    outcome: vector::CanonicalVectorDirectoryBackfillOutcome,
) -> Result<()> {
    match outcome {
        vector::CanonicalVectorDirectoryBackfillOutcome::Oversized { observed, limit } => {
            Err(oversized("canonical vector", observed, limit))
        }
        vector::CanonicalVectorDirectoryBackfillOutcome::Invalid { reason } => Err(corruption(
            format!("active directory canonical backfill failed: {reason}"),
        )),
        vector::CanonicalVectorDirectoryBackfillOutcome::Valid { .. } => {
            Err(corruption("valid canonical backfill escaped its stage"))
        }
    }
}

fn required_cursor(key: Option<Bytes>, stage: &'static str) -> Result<Option<MigrationResumeKey>> {
    let Some(key) = key else {
        return Err(corruption(format!(
            "non-exhausted active directory {stage} has no cursor"
        )));
    };
    Ok(Some(MigrationResumeKey::new(key.to_vec()).ok_or_else(
        || corruption("active directory cursor is empty"),
    )?))
}

#[allow(
    clippy::too_many_arguments,
    reason = "migration batch logs expose every required bounded resource without raw keys"
)]
fn log_batch(
    target: &MigrationTarget,
    stage: &'static str,
    validated_rows: u64,
    marker_count: u64,
    input_bytes: u64,
    writes: VectorWriteMeasurement,
    exhausted: bool,
    resumed_from_cursor: bool,
    started: std::time::Instant,
) {
    tracing::info!(
        migration = "vector_simhash_directory_v1",
        stage,
        index_id = target.index_id,
        generation = target.generation,
        physical_index_id = target.physical_index_id,
        validated_rows,
        marker_count,
        input_bytes,
        output_operations = writes.operations(),
        output_bytes = writes.encoded_bytes(),
        exhausted,
        resumed_from_cursor,
        elapsed_millis = started.elapsed().as_millis(),
        "advanced vector SimHash-directory migration batch"
    );
}

fn measured_row_bytes(key: &[u8], value: &[u8]) -> Result<u64> {
    key.len()
        .checked_add(value.len())
        .and_then(|bytes| u64::try_from(bytes).ok())
        .ok_or_else(|| overflow("row bytes"))
}

fn job_key(scope: DataScope) -> Bytes {
    scoped_metadata_key(scope, JOB_KEY)
}

fn overflow(resource: &'static str) -> HelixDbError {
    HelixDbError::InvariantViolation(format!(
        "VectorSimHashDirectoryV1 migration {resource} overflowed"
    ))
}

fn corruption(reason: impl Into<String>) -> HelixDbError {
    HelixDbError::IndexCatalogCorruption(reason.into())
}

fn oversized(resource: &'static str, observed: u64, limit: u64) -> HelixDbError {
    HelixDbError::MigrationRequired {
        reason: format!(
            "VectorSimHashDirectoryV1 {resource} requires {observed} bytes but the batch limit is {limit}"
        ),
    }
}

/// Measured output from the fixed-shape release scale harness.
#[cfg(feature = "production-scale")]
pub(super) struct DirectoryScaleObservation {
    pub(super) validated_rows: u64,
    pub(super) canonical_payloads: u64,
    pub(super) marker_observations: u64,
    pub(super) marker_writes: u64,
    pub(super) input_bytes: u64,
    pub(super) output_bytes: u64,
    pub(super) batch_latencies: Vec<std::time::Duration>,
}

/// Runs the real controller without constructing a runtime catalog around the scale fixture.
#[cfg(feature = "production-scale")]
pub(super) async fn run_measured_for_scale(
    db: &Db,
    scope: DataScope,
    limits: SearchIndexBatchLimits,
) -> Result<DirectoryScaleObservation> {
    ensure_job(db, scope).await?;
    let mut batch_latencies = Vec::new();
    loop {
        let job = load_job(db, scope).await?;
        if matches!(job.state, MigrationState::Completed) {
            if job.counters.batches
                != u64::try_from(batch_latencies.len()).map_err(|_| {
                    HelixDbError::InvariantViolation(
                        "directory scale batch latency count overflowed".to_string(),
                    )
                })?
            {
                return Err(corruption(
                    "directory scale batch timings disagree with durable batches",
                ));
            }
            return Ok(DirectoryScaleObservation {
                validated_rows: job.counters.validated_rows,
                canonical_payloads: job.counters.canonical_payloads,
                marker_observations: job.counters.marker_count,
                marker_writes: job.counters.output_operations,
                input_bytes: job.counters.input_bytes,
                output_bytes: job.counters.output_bytes,
                batch_latencies,
            });
        }
        let started = std::time::Instant::now();
        process_once(db, scope, limits, job).await?;
        batch_latencies.push(started.elapsed());
    }
}

/// Projects the dedicated job into migration status without exposing raw cursors.
#[cfg(any(test, feature = "index-lifecycle-testing"))]
pub(super) async fn parity_status(
    db: &Db,
    scope: DataScope,
) -> Result<Option<super::MigrationParityJobStatus>> {
    let Some(value) = db.get(job_key(scope)).await? else {
        return Ok(None);
    };
    let job = decode_json::<MigrationJob>(&value)?;
    job.validate()?;
    let state = match &job.state {
        MigrationState::Completed => super::MigrationParityState::Completed {
            processed_rows: job.counters.validated_rows,
        },
        state @ (MigrationState::SelectTarget { .. }
        | MigrationState::Preflight { .. }
        | MigrationState::Backfill { .. }
        | MigrationState::Verify { .. }
        | MigrationState::Publish { .. }) => {
            let (stage, has_resume_key) = match state {
                MigrationState::SelectTarget { after_index_key } => (
                    super::MigrationParityStage::VectorDirectorySelectTarget,
                    after_index_key.is_some(),
                ),
                MigrationState::Preflight { cursor, .. } => (
                    super::MigrationParityStage::VectorDirectoryPreflight,
                    cursor.is_some(),
                ),
                MigrationState::Backfill { cursor, .. } => (
                    super::MigrationParityStage::VectorDirectoryBackfill,
                    cursor.is_some(),
                ),
                MigrationState::Verify { cursor, .. } => (
                    super::MigrationParityStage::VectorDirectoryVerify,
                    cursor.is_some(),
                ),
                MigrationState::Publish { .. } => {
                    (super::MigrationParityStage::VectorDirectoryPublish, false)
                }
                MigrationState::Completed => unreachable!(),
            };
            super::MigrationParityState::Running {
                stage,
                processed_rows: job.counters.validated_rows,
                has_resume_key,
            }
        }
    };
    Ok(Some(super::MigrationParityJobStatus {
        id: super::MigrationParityId::VectorSimHashDirectoryV1,
        mode: super::MigrationParityMode::BlockingStartup,
        state,
    }))
}

#[cfg(test)]
mod tests;
