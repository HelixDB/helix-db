//! Stored records only older images write, and the steps that still read
//! them (owner decision: they stay handled, in this one file).
//!
//! - Legacy (V1) vector adoption: a namespace written before the index
//!   catalog is validated lane by lane ([`adopt_legacy`]), its SimHash
//!   directory checked ([`validate_adopted_directory`]), and activated in
//!   place ([`activate_adopted`]). An abort hands the legacy rows back
//!   ([`hand_back_on_abort`]); the end of a cleanup settles the reservation
//!   ([`finalize_adopted`]).
//! - Builds started before operations were queued: their `CatchUp` stage
//!   ([`catch_up`]) and their `BuildDelta` rows ([`has_pre_queue_deltas`]).
//!
//! This is the only production vector lifecycle file that imports
//! `crate::migrations`: adoption reads its legacy source there, and the
//! `#[cfg(test)]` migration failpoints belong to the crate-wide migration
//! recovery harness. Test code elsewhere in the tree still uses its startup
//! helpers (`bootstrap_writer`, the label timeline harness).

use slatedb::DbTransaction;

use crate::config::SearchIndexBatchLimits;
use crate::encoding::v2::keys::scope::DataScope;
use crate::encoding::v2::keys::ManagedIndexKey as IndexKey;
use crate::encoding::v2::keys::{GlobalKey, RecordKind};
use crate::encoding::v2::values::encode_metadata_value;
use crate::error::Result;
use crate::index_lifecycle::outbox::{CleanupEnd, IndexOperationStepResult};
use crate::index_lifecycle::{
    BuildOperationOutcome, IndexCursor, IndexEntityId, IndexOperationBlocker,
    IndexOperationOutcome, IndexOperationRecord, IndexRecordV2, IndexV2MetadataValue,
    LegacyVectorDirectoryValidationProgress, LegacyVectorPhysicalReservation,
    LegacyVectorValidationProgress, NoCursorProgress, OperationCounters, PhysicalGeneration,
    PrefixScanProgress, ValidatedVectorIndexDefinition, VectorBuildStage, VectorCleanupProgress,
    VectorPhysicalIndexId, VectorPhysicalLayout, VectorRoutingLayoutV2,
};
use crate::search::vector::{
    self, Distance, ValidatedVectorBuildGenerationHandle, ValidatedVectorCleanupAuthority,
    VectorWriteRecorder,
};
use crate::transaction::Mutation;

use super::cleanup::{delete_simhash_directory, progressed_cleanup, PhysicalCleanupOutcome};
use super::rows::{checked_add, corruption, generation_has_rows, operation_error};
use super::{progressed_build, VectorStepResult};

/// Detects build deltas written before vector operations were queued.
///
/// Queued builds never write `BuildDelta` rows: writes during a build enqueue
/// complete operations that the publisher applies after activation. Rows left
/// by an in-flight pre-queue build are not replayed, so that build blocks
/// until it is aborted and the index is created again.
pub(super) async fn has_pre_queue_deltas(
    transaction: &DbTransaction,
    scope: DataScope,
    operation: &IndexOperationRecord,
) -> Result<bool> {
    let found = generation_has_rows(
        transaction,
        scope,
        RecordKind::BuildDelta,
        operation.index_id(),
        operation.generation(),
    )
    .await?;
    if found {
        tracing::error!(
            operation_id = %operation.operation_id().as_uuid(),
            "vector build holds pre-queue build deltas; abort it and create the index again"
        );
    }
    Ok(found)
}

/// Runs the `CatchUp` stage. Only builds started before operations were
/// queued persist it; queued builds go from Scan to ValidateDescriptor.
pub(super) async fn catch_up(
    transaction: &DbTransaction,
    scope: DataScope,
    operation: &IndexOperationRecord,
    progress: &PrefixScanProgress,
) -> Result<VectorStepResult> {
    if has_pre_queue_deltas(transaction, scope, operation).await? {
        return Ok(VectorStepResult::ordinary(
            IndexOperationStepResult::Blocked(IndexOperationBlocker::InvariantViolation),
        ));
    }
    Ok(VectorStepResult::ordinary(progressed_build(
        VectorBuildStage::ValidateDescriptor(PrefixScanProgress {
            cursor: None,
            counters: progress.counters,
        }),
    )))
}

pub(super) async fn adopt_legacy<D: Distance>(
    transaction: &DbTransaction,
    scope: DataScope,
    operation: &IndexOperationRecord,
    record: &IndexRecordV2,
    definition: &ValidatedVectorIndexDefinition,
    progress: &LegacyVectorValidationProgress,
    limits: SearchIndexBatchLimits,
) -> Result<VectorStepResult> {
    let Some(PhysicalGeneration::Vector {
        layout: VectorPhysicalLayout::Unpartitioned { physical_index_id },
        descriptor,
        ..
    }) = record.state().physical()
    else {
        return Err(corruption(
            "legacy vector adoption is not bound to one unpartitioned physical namespace",
        ));
    };
    let Some(reservation) =
        crate::index_lifecycle::repository::load_legacy_vector_physical_reservation(
            transaction,
            *physical_index_id,
        )
        .await?
    else {
        return Err(corruption(
            "legacy vector adoption lost its physical reservation",
        ));
    };
    if reservation
        != (LegacyVectorPhysicalReservation::AdoptionBuilding {
            index_id: operation.index_id(),
            generation: operation.generation(),
            operation_id: operation.operation_id(),
        })
    {
        return Err(corruption(
            "legacy vector adoption reservation belongs to another generation",
        ));
    }
    let runtime = definition.to_runtime();
    let legacy_name = crate::encoding::v2::keys::indexes::vector::names::vector_index_name(
        runtime.element_type(),
        runtime.label(),
        runtime.property(),
    );
    if crate::encoding::v2::keys::indexes::vector::names::index_id_from_name(&legacy_name)
        != physical_index_id.get()
    {
        return Err(corruption(
            "legacy vector adoption physical ID differs from its deterministic name",
        ));
    }
    let started = std::time::Instant::now();
    let legacy = vector::VectorRowKeyspace::from_legacy_name(legacy_name, scope);
    #[cfg(test)]
    crate::migrations::trip_migration_failpoint(
        crate::migrations::MigrationFailpoint::LegacyVectorValidationCheckpointBefore,
    )?;
    let outcome = vector::VectorRows::new(transaction, &legacy)
        .validate_legacy_physical::<D>(
            progress.lane,
            progress
                .cursor
                .as_ref()
                .map(|cursor| cursor.as_bytes().as_ref()),
            definition,
            match descriptor.routing_layout() {
                VectorRoutingLayoutV2::LegacyHnsw => vector::LegacyVectorValidationMode::ReadOnly,
                VectorRoutingLayoutV2::SimHashDirectoryV1 => {
                    vector::LegacyVectorValidationMode::BackfillSimHashDirectory {
                        max_output_operations: limits.max_output_operations(),
                        max_output_bytes: limits.max_output_bytes(),
                    }
                }
            },
            limits.max_entities().get(),
            limits.max_input_bytes().get(),
        )
        .await?;
    let (last_key, rows, input_bytes, exhausted, directory_entries, predicted_directory_writes) =
        match outcome {
            vector::LegacyVectorValidationOutcome::Valid {
                last_key,
                rows,
                input_bytes,
                exhausted,
                directory_entries,
                predicted_directory_writes,
            } => (
                last_key,
                rows,
                input_bytes,
                exhausted,
                directory_entries,
                predicted_directory_writes,
            ),
            vector::LegacyVectorValidationOutcome::Oversized { observed, limit } => {
                return Ok(VectorStepResult::ordinary(
                    IndexOperationStepResult::Blocked(IndexOperationBlocker::OversizedEntity {
                        entity_kind: definition.element_kind(),
                        entity_id: IndexEntityId::initial(),
                        observed,
                        limit,
                    }),
                ));
            }
            vector::LegacyVectorValidationOutcome::Invalid { reason } => {
                tracing::error!(
                    operation_id = %operation.operation_id().as_uuid(),
                    lane = ?progress.lane,
                    reason,
                    "legacy vector physical validation failed"
                );
                return Ok(VectorStepResult::ordinary(
                    IndexOperationStepResult::Blocked(IndexOperationBlocker::InvalidLegacyPhysical),
                ));
            }
        };
    #[cfg(test)]
    crate::migrations::trip_migration_failpoint(
        crate::migrations::MigrationFailpoint::LegacyVectorValidationCheckpointAfter,
    )?;
    let recorder = VectorWriteRecorder::new();
    let measured_transaction = recorder.bind(transaction);
    for entry in &directory_entries {
        vector::VectorWriteRows::new(&measured_transaction, &legacy)
            .put_simhash_directory_entry(entry)?;
    }
    let actual_directory_writes = measured_transaction
        .measurement()
        .map_err(|error| corruption(format!("directory write measurement failed: {error}")))?;
    if actual_directory_writes != predicted_directory_writes {
        return Err(corruption(
            "typed legacy directory writes differ from their admitted prediction",
        ));
    }
    let counters = OperationCounters {
        entities: checked_add(
            progress.counters.entities,
            rows,
            "legacy validation entities",
        )?,
        input_bytes: checked_add(
            progress.counters.input_bytes,
            input_bytes,
            "legacy validation input bytes",
        )?,
        output_operations: checked_add(
            progress.counters.output_operations,
            actual_directory_writes.operations(),
            "legacy directory output operations",
        )?,
        output_bytes: checked_add(
            progress.counters.output_bytes,
            actual_directory_writes.encoded_bytes(),
            "legacy directory output bytes",
        )?,
    };
    tracing::info!(
        operation_id = %operation.operation_id().as_uuid(),
        lane = ?progress.lane,
        rows,
        marker_count = actual_directory_writes.operations(),
        input_bytes,
        output_bytes = actual_directory_writes.encoded_bytes(),
        cursor = ?last_key,
        exhausted,
        elapsed_millis = started.elapsed().as_millis(),
        "validated legacy vector physical checkpoint"
    );
    let next = if exhausted {
        match progress.lane.next() {
            Some(lane) => VectorBuildStage::AdoptLegacy(LegacyVectorValidationProgress {
                lane,
                cursor: None,
                counters,
            }),
            None => match descriptor.routing_layout() {
                VectorRoutingLayoutV2::LegacyHnsw => {
                    VectorBuildStage::Activate(NoCursorProgress { counters })
                }
                VectorRoutingLayoutV2::SimHashDirectoryV1 => {
                    VectorBuildStage::ValidateAdoptedDirectory(
                        LegacyVectorDirectoryValidationProgress::initial(
                            counters.output_operations,
                            counters,
                        ),
                    )
                }
            },
        }
    } else {
        let Some(last_key) = last_key else {
            return Err(corruption(
                "non-exhausted legacy validation batch has no completed cursor",
            ));
        };
        VectorBuildStage::AdoptLegacy(LegacyVectorValidationProgress {
            lane: progress.lane,
            cursor: Some(IndexCursor::try_new(last_key).map_err(operation_error)?),
            counters,
        })
    };
    Ok(VectorStepResult::vector_writes(
        progressed_build(next),
        actual_directory_writes,
    ))
}

pub(super) async fn validate_adopted_directory<D: Distance>(
    transaction: &DbTransaction,
    scope: DataScope,
    operation: &IndexOperationRecord,
    record: &IndexRecordV2,
    definition: &ValidatedVectorIndexDefinition,
    progress: &LegacyVectorDirectoryValidationProgress,
    limits: SearchIndexBatchLimits,
) -> Result<VectorStepResult> {
    let Some(PhysicalGeneration::Vector {
        layout: VectorPhysicalLayout::Unpartitioned { physical_index_id },
        descriptor,
        ..
    }) = record.state().physical()
    else {
        return Err(corruption(
            "legacy directory validation is not bound to one unpartitioned namespace",
        ));
    };
    if descriptor.routing_layout() != VectorRoutingLayoutV2::SimHashDirectoryV1 {
        return Err(corruption(
            "legacy directory validation is bound to a non-directory descriptor",
        ));
    }
    if progress.expected_markers != progress.counters.output_operations
        || progress.verified_markers > progress.expected_markers
    {
        return Err(corruption(
            "legacy directory validation counters disagree with marker writes",
        ));
    }
    let Some(reservation) =
        crate::index_lifecycle::repository::load_legacy_vector_physical_reservation(
            transaction,
            *physical_index_id,
        )
        .await?
    else {
        return Err(corruption(
            "legacy directory validation lost its physical reservation",
        ));
    };
    if reservation
        != (LegacyVectorPhysicalReservation::AdoptionBuilding {
            index_id: operation.index_id(),
            generation: operation.generation(),
            operation_id: operation.operation_id(),
        })
    {
        return Err(corruption(
            "legacy directory validation reservation belongs to another generation",
        ));
    }
    let runtime = definition.to_runtime();
    let legacy_name = crate::encoding::v2::keys::indexes::vector::names::vector_index_name(
        runtime.element_type(),
        runtime.label(),
        runtime.property(),
    );
    if crate::encoding::v2::keys::indexes::vector::names::index_id_from_name(&legacy_name)
        != physical_index_id.get()
    {
        return Err(corruption(
            "legacy directory validation physical ID differs from its deterministic name",
        ));
    }
    let started = std::time::Instant::now();
    let legacy = vector::VectorRowKeyspace::from_legacy_name(legacy_name, scope);
    let outcome = vector::VectorRows::new(transaction, &legacy)
        .validate_simhash_directory::<D>(
            progress
                .cursor
                .as_ref()
                .map(|cursor| cursor.as_bytes().as_ref()),
            definition,
            vector::SimHashDirectoryValidationMode::FinalLegacyWithEntryPoint,
            limits.max_entities().get(),
            limits.max_input_bytes().get(),
        )
        .await?;
    let (last_key, markers, input_bytes, exhausted) = match outcome {
        vector::SimHashDirectoryValidationOutcome::Valid {
            last_key,
            markers,
            input_bytes,
            exhausted,
        } => (last_key, markers, input_bytes, exhausted),
        vector::SimHashDirectoryValidationOutcome::Oversized { observed, limit } => {
            return Ok(VectorStepResult::ordinary(
                IndexOperationStepResult::Blocked(IndexOperationBlocker::OversizedEntity {
                    entity_kind: definition.element_kind(),
                    entity_id: IndexEntityId::initial(),
                    observed,
                    limit,
                }),
            ));
        }
        vector::SimHashDirectoryValidationOutcome::Invalid { reason } => {
            tracing::error!(
                operation_id = %operation.operation_id().as_uuid(),
                reason,
                "legacy vector directory validation failed"
            );
            return Ok(VectorStepResult::ordinary(
                IndexOperationStepResult::Blocked(IndexOperationBlocker::InvalidLegacyPhysical),
            ));
        }
    };
    let verified_markers = checked_add(
        progress.verified_markers,
        markers,
        "verified legacy directory markers",
    )?;
    if verified_markers > progress.expected_markers {
        tracing::error!(
            operation_id = %operation.operation_id().as_uuid(),
            expected_markers = progress.expected_markers,
            verified_markers,
            "legacy vector directory contains extra markers"
        );
        return Ok(VectorStepResult::ordinary(
            IndexOperationStepResult::Blocked(IndexOperationBlocker::InvalidLegacyPhysical),
        ));
    }
    let counters = OperationCounters {
        entities: checked_add(
            progress.counters.entities,
            markers,
            "legacy directory validation entities",
        )?,
        input_bytes: checked_add(
            progress.counters.input_bytes,
            input_bytes,
            "legacy directory validation input bytes",
        )?,
        output_operations: progress.counters.output_operations,
        output_bytes: progress.counters.output_bytes,
    };
    tracing::info!(
        operation_id = %operation.operation_id().as_uuid(),
        stage = "validate_adopted_directory",
        markers,
        input_bytes,
        cursor = ?last_key,
        exhausted,
        verified_markers,
        expected_markers = progress.expected_markers,
        elapsed_millis = started.elapsed().as_millis(),
        "validated legacy vector directory checkpoint"
    );
    let next = if exhausted {
        if verified_markers != progress.expected_markers {
            tracing::error!(
                operation_id = %operation.operation_id().as_uuid(),
                expected_markers = progress.expected_markers,
                verified_markers,
                "legacy vector directory marker count is incomplete"
            );
            return Ok(VectorStepResult::ordinary(
                IndexOperationStepResult::Blocked(IndexOperationBlocker::InvalidLegacyPhysical),
            ));
        }
        VectorBuildStage::Activate(NoCursorProgress { counters })
    } else {
        let Some(last_key) = last_key else {
            return Err(corruption(
                "non-exhausted legacy directory batch has no completed cursor",
            ));
        };
        VectorBuildStage::ValidateAdoptedDirectory(LegacyVectorDirectoryValidationProgress {
            cursor: Some(IndexCursor::try_new(last_key).map_err(operation_error)?),
            expected_markers: progress.expected_markers,
            verified_markers,
            counters,
        })
    };
    Ok(VectorStepResult::ordinary(progressed_build(next)))
}

/// Activates a generation adopted from a legacy namespace in place: the
/// legacy metadata row is transcoded into the generation's own, the
/// reservation moves to `AdoptedActive`, and the legacy catalog row is
/// deleted. No HNSW row is rebuilt.
pub(super) async fn activate_adopted<D: Distance>(
    transaction: &DbTransaction,
    scope: DataScope,
    operation: &IndexOperationRecord,
    record: &IndexRecordV2,
    definition: &ValidatedVectorIndexDefinition,
    physical_index_id: VectorPhysicalIndexId,
    reservation: LegacyVectorPhysicalReservation,
) -> Result<VectorStepResult> {
    let Some(active_reservation) = reservation.activate(
        operation.index_id(),
        operation.generation(),
        operation.operation_id(),
    ) else {
        return Err(corruption(
            "vector activation found a non-adoptable physical reservation",
        ));
    };
    if generation_has_rows(
        transaction,
        scope,
        RecordKind::BuildDelta,
        operation.index_id(),
        operation.generation(),
    )
    .await?
        || generation_has_rows(
            transaction,
            scope,
            RecordKind::AppliedState,
            operation.index_id(),
            operation.generation(),
        )
        .await?
    {
        return Err(corruption(
            "legacy vector adoption unexpectedly produced graph build rows",
        ));
    }
    let source =
        crate::migrations::legacy_vector_adoption_source(transaction, scope, definition).await?;
    if crate::encoding::v2::keys::indexes::vector::names::index_id_from_name(source.physical_name())
        != physical_index_id.get()
    {
        return Err(corruption(
            "legacy vector activation source differs from its reserved namespace",
        ));
    }
    let handle = ValidatedVectorBuildGenerationHandle::try_from_building::<D>(
        scope,
        record,
        operation.operation_id(),
        physical_index_id,
    )
    .map_err(|error| corruption(error.to_string()))?;
    let legacy =
        vector::VectorRowKeyspace::from_legacy_name(source.physical_name().to_string(), scope);
    #[cfg(test)]
    crate::migrations::await_held_legacy_vector_preflight().await;
    #[cfg(test)]
    crate::migrations::trip_migration_failpoint(
        crate::migrations::MigrationFailpoint::LegacyVectorMetadataPublicationBefore,
    )?;
    let measurement = vector::VectorRows::new(transaction, &legacy)
        .transcode_legacy_metadata(definition, handle.generation().physical_name())
        .await?;
    if measurement.operations() != 1 {
        return Err(corruption(
            "legacy vector activation did not transcode exactly one metadata row",
        ));
    }
    #[cfg(test)]
    crate::migrations::trip_migration_failpoint(
        crate::migrations::MigrationFailpoint::LegacyVectorMetadataPublicationAfter,
    )?;
    #[cfg(test)]
    crate::migrations::trip_migration_failpoint(
        crate::migrations::MigrationFailpoint::LegacyVectorReservationTransitionBefore,
    )?;
    Mutation::put(
        transaction,
        IndexKey::Global {
            kind: GlobalKey::LegacyVectorPhysicalReservation(physical_index_id),
        }
        .to_bytes(),
        encode_metadata_value(&IndexV2MetadataValue::LegacyVectorPhysicalReservation(
            active_reservation,
        )),
    )?;
    #[cfg(test)]
    crate::migrations::trip_migration_failpoint(
        crate::migrations::MigrationFailpoint::LegacyVectorReservationTransitionAfter,
    )?;
    #[cfg(test)]
    crate::migrations::trip_migration_failpoint(
        crate::migrations::MigrationFailpoint::LegacyDefinitionRetirementBefore,
    )?;
    transaction.delete(source.storage_key())?;
    #[cfg(test)]
    crate::migrations::trip_migration_failpoint(
        crate::migrations::MigrationFailpoint::LegacyDefinitionRetirementAfter,
    )?;
    tracing::info!(
        operation_id = %operation.operation_id().as_uuid(),
        physical_index_id = physical_index_id.get(),
        metadata_output_bytes = measurement.encoded_bytes(),
        "adopted legacy vector namespace without rebuilding HNSW rows"
    );
    Ok(VectorStepResult::vector_writes(
        IndexOperationStepResult::Completed(IndexOperationOutcome::Build(
            BuildOperationOutcome::Succeeded,
        )),
        measurement,
    ))
}

/// Runs the physical step of aborting an adopted build: it deletes the
/// SimHash directory the build added and nothing else, then hands the legacy
/// rows back by returning the reservation to its legacy source.
#[allow(
    clippy::too_many_arguments,
    reason = "the hand-back binds the exact cleanup owner, reservation, progress, and batch limits"
)]
pub(super) async fn hand_back_on_abort<D: Distance>(
    transaction: &DbTransaction,
    operation: &IndexOperationRecord,
    definition: &ValidatedVectorIndexDefinition,
    authority: &ValidatedVectorCleanupAuthority,
    physical_index_id: VectorPhysicalIndexId,
    reservation: LegacyVectorPhysicalReservation,
    counters: OperationCounters,
    limits: SearchIndexBatchLimits,
) -> Result<VectorStepResult> {
    if !matches!(
        reservation,
        LegacyVectorPhysicalReservation::AdoptionBuilding { .. }
    ) {
        return Err(corruption(
            "vector abort found a non-building legacy reservation",
        ));
    }
    let handle = authority
        .physical_generation::<D>(physical_index_id)
        .map_err(|error| corruption(error.to_string()))?;
    let (cleanup, measured) = delete_simhash_directory(
        transaction,
        &handle.row_keyspace(),
        definition.element_kind(),
        counters,
        limits,
    )
    .await?;
    let (counters, namespace_empty) = match cleanup {
        PhysicalCleanupOutcome::Progress {
            counters,
            namespace_empty,
            resume: _,
        } => (counters, namespace_empty),
        PhysicalCleanupOutcome::Blocked(blocker) => {
            return Ok(VectorStepResult::ordinary(
                IndexOperationStepResult::Blocked(blocker),
            ));
        }
    };
    if !namespace_empty {
        return Ok(VectorStepResult::vector_writes(
            progressed_cleanup(
                CleanupEnd::BuildAbort,
                VectorCleanupProgress::DeletePhysical(PrefixScanProgress {
                    cursor: None,
                    counters,
                }),
            ),
            measured,
        ));
    }
    let Some(source_reservation) = reservation.abort(
        operation.index_id(),
        operation.generation(),
        operation.operation_id(),
    ) else {
        return Err(corruption(
            "vector abort found a reservation owned by another generation",
        ));
    };
    Mutation::put(
        transaction,
        IndexKey::Global {
            kind: GlobalKey::LegacyVectorPhysicalReservation(physical_index_id),
        }
        .to_bytes(),
        encode_metadata_value(&IndexV2MetadataValue::LegacyVectorPhysicalReservation(
            source_reservation,
        )),
    )?;
    Ok(VectorStepResult::vector_writes(
        progressed_cleanup(
            CleanupEnd::BuildAbort,
            VectorCleanupProgress::DeleteDeltas(PrefixScanProgress {
                cursor: None,
                counters,
            }),
        ),
        measured,
    ))
}

/// Ends the cleanup of an adopted generation. The steps before this one
/// deleted every row of a drop, which also gives up the reservation; an abort
/// handed the legacy rows back with their reservation and keeps it.
pub(super) fn finalize_adopted(
    transaction: &DbTransaction,
    operation: &IndexOperationRecord,
    physical_index_id: VectorPhysicalIndexId,
    reservation: LegacyVectorPhysicalReservation,
    ends: CleanupEnd,
) -> Result<()> {
    match ends {
        CleanupEnd::BuildAbort => Ok(()),
        CleanupEnd::Drop => {
            if !reservation.is_owned_by(operation.index_id(), operation.generation()) {
                return Err(corruption(
                    "vector drop found a reservation owned by another generation",
                ));
            }
            transaction.delete(
                IndexKey::Global {
                    kind: GlobalKey::LegacyVectorPhysicalReservation(physical_index_id),
                }
                .to_bytes(),
            )?;
            Ok(())
        }
    }
}

#[cfg(test)]
mod tests {
    use std::sync::Arc;

    use bytes::Bytes;
    use slatedb::object_store::memory::InMemory;
    use slatedb::{Db, IsolationLevel};

    use super::super::driver_contracts::{
        definition, drive_one, driver, read_index, read_operation, test_db,
    };
    use super::*;
    use crate::config::SearchIndexBackfillLimits;
    use crate::encoding::v2::keys::indexes::vector::VectorStorageLane;
    use crate::encoding::v2::keys::{DataKey, DataKeyKind};
    use crate::error::HelixDbError;
    use crate::index_lifecycle::lifecycle::create_legacy_vector_adoption_operation;
    use crate::index_lifecycle::outbox::CommittedOperationStep;
    use crate::index_lifecycle::{
        IndexDdlReceipt, IndexOperationProgress, IndexStateV2, ValidatedDynamicIndexDefinition,
        VectorBuildProgress,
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
        let receipt = create_legacy_vector_adoption_operation(
            &db,
            scope,
            definition.clone(),
            physical_index_id,
        )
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
        let receipt = create_legacy_vector_adoption_operation(
            &db,
            scope,
            definition.clone(),
            physical_index_id,
        )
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
}
