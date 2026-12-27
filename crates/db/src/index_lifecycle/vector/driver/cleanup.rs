//! Cleanup of a dropped generation and of an aborted build: cache
//! retirement, bounded deletes of each physical namespace and of the
//! generation's delta and applied-state rows, and the step that leaves the
//! rest to compactions.

use std::ops::Bound;

use bytes::Bytes;
use slatedb::{Db, DbTransaction};

use crate::config::SearchIndexBatchLimits;
use crate::encoding::v2::keys::scope::DataScope;
use crate::encoding::v2::keys::RecordKind;
use crate::error::Result;
use crate::search::vector::{
    self, Distance, ValidatedVectorCleanupAuthority, VectorCleanupFrom, VectorCleanupRow,
    VectorWriteRecorder,
};
use crate::transaction::recording;

use crate::index_lifecycle::dropped::ownership::RowOwner;
use crate::index_lifecycle::outbox::{CleanupEnd, CommittedStepState, IndexOperationStepResult};
use crate::index_lifecycle::{
    dropped, DroppedGenerationRows, IndexCursor, IndexElementKind, IndexEntityId,
    IndexOperationBlocker, IndexOperationProgress, IndexOperationRecord, IndexRecordV2,
    NoCursorProgress, OperationCounters, PrefixScanProgress, ValidatedDynamicIndexDefinition,
    ValidatedVectorIndexDefinition, VectorBuildProgress, VectorCleanupProgress,
    VectorPhysicalIndexId, VectorPhysicalLayout,
};

use super::planner::VectorBatchAccounting;
use super::rows::{
    checked_add, corruption, cursor_suffix, decode_applied, decode_delta, decode_mapping,
    generation_prefix, measurement_error, operation_error,
};
use super::{legacy, source_row, VectorStepResult};

/// Process-local knowledge of where a cleanup operation's next delete step
/// starts its scan.
///
/// A delete step never reads a range of deleted rows inside its transaction:
/// SlateDB keeps the conflict state of every commit made while a transaction
/// is open, and a range of deleted rows takes time in proportion to the rows
/// a drop has already removed. So a step either scans just past the last row
/// a committed step deleted, or starts at the first row its preparation read
/// from the start of the target, before the step's transaction opened.
///
/// Only a scan from the start proves a target empty. A scan from a committed
/// position that reaches the end hands on nothing, so the next preparation
/// reads from the start again, finds any row left behind the position like
/// any other, and a stage is never left on a position's word alone.
///
/// Nothing here is persisted. A restart, a blocked step, or an entry that
/// does not name the namespace or stage the next step runs in is no entry,
/// and costs one more read from the start.
#[derive(Debug, Clone)]
pub(crate) enum VectorCleanupResume {
    /// The last physical row a committed step deleted in one namespace.
    Physical(VectorCleanupRow),
    /// The key of the last build-delta or applied-state row a committed step
    /// deleted.
    Work(Bytes),
    /// The first physical row of one namespace, or that it holds none, read
    /// from its start while the next step was prepared.
    FirstPhysical {
        physical_index_id: VectorPhysicalIndexId,
        row: Option<VectorCleanupRow>,
    },
    /// The key of the generation's first build-delta or applied-state row,
    /// or that it has none, read from the start while the next step was
    /// prepared.
    FirstWork(Option<Bytes>),
}

#[allow(
    clippy::too_many_arguments,
    reason = "cleanup binds the exact canonical owner, cache fence, progress, and batch limits"
)]
pub(super) async fn step_cleanup<D: Distance>(
    transaction: &DbTransaction,
    scope: DataScope,
    operation: &IndexOperationRecord,
    record: &IndexRecordV2,
    definition: &ValidatedVectorIndexDefinition,
    progress: &VectorCleanupProgress,
    resume: Option<&VectorCleanupResume>,
    ends: CleanupEnd,
    limits: SearchIndexBatchLimits,
    cache_registry: &vector::VectorCacheRegistry,
) -> Result<VectorStepResult> {
    let authority = ValidatedVectorCleanupAuthority::try_from_cleaning::<D>(
        scope,
        record,
        operation.operation_id(),
    )
    .map_err(|error| corruption(error.to_string()))?;
    // Every step retires the generation's cache first: the step that
    // stores the retirement, and each later one in case this process has
    // not retired it yet.
    cache_registry.retire_cleanup_generation(&authority).await;
    // The persisted progress and the position each step hands to the next
    // once it commits.
    let (next, resume) = match progress {
        VectorCleanupProgress::RetireCache(progress) => (
            VectorCleanupProgress::DeletePhysical(PrefixScanProgress {
                cursor: None,
                counters: progress.counters,
            }),
            None,
        ),
        VectorCleanupProgress::DeletePhysical(progress) => match authority.layout() {
            VectorPhysicalLayout::Unpartitioned { physical_index_id } => {
                if progress.cursor.is_some() {
                    return Err(corruption(
                        "unpartitioned vector cleanup retained a mapping cursor",
                    ));
                }
                // Only a generation adopted from legacy storage has a
                // reservation: this catalog allocated every other physical id.
                let reservation =
                    crate::index_lifecycle::repository::load_legacy_vector_physical_reservation(
                        transaction,
                        physical_index_id,
                    )
                    .await?;
                // Aborting an adopted build hands the legacy rows back.
                if ends == CleanupEnd::BuildAbort
                    && let Some(reservation) = reservation
                {
                    return legacy::hand_back_on_abort::<D>(
                        transaction,
                        operation,
                        definition,
                        &authority,
                        physical_index_id,
                        reservation,
                        progress.counters,
                        limits,
                    )
                    .await;
                }
                // A drop or abort that will leave a dropped-generation entry
                // at `Finalize` deletes only the rows no compaction filter
                // may match, however many steps that takes and whatever an
                // older image had deleted one by one before the store was
                // admitted: both scans walk the namespace in one order, so
                // either resumes the other.
                let delete = if reservation.is_none() && dropped::admitted(transaction).await? {
                    PhysicalRows::NeverFiltered
                } else {
                    PhysicalRows::All
                };
                let handle = authority
                    .physical_generation::<D>(physical_index_id)
                    .map_err(|error| corruption(error.to_string()))?;
                match delete_physical_namespace(
                    transaction,
                    &handle,
                    None,
                    resume,
                    delete,
                    definition.element_kind(),
                    progress.counters,
                    limits,
                )
                .await?
                {
                    PhysicalCleanupOutcome::Blocked(blocker) => {
                        return Ok(VectorStepResult::ordinary(
                            IndexOperationStepResult::Blocked(blocker),
                        ));
                    }
                    PhysicalCleanupOutcome::Progress {
                        counters,
                        namespace_empty: true,
                        ..
                    } => (
                        match delete {
                            PhysicalRows::All => {
                                VectorCleanupProgress::DeleteDeltas(PrefixScanProgress {
                                    cursor: None,
                                    counters,
                                })
                            }
                            // Build deltas and applied state are keyed by
                            // generation: compactions discard them too.
                            PhysicalRows::NeverFiltered => {
                                VectorCleanupProgress::Finalize(NoCursorProgress { counters })
                            }
                        },
                        None,
                    ),
                    // The persisted cursor stays unset: this layout has no
                    // mapping, and the row position is process-local.
                    PhysicalCleanupOutcome::Progress {
                        counters,
                        namespace_empty: false,
                        resume,
                    } => (
                        VectorCleanupProgress::DeletePhysical(PrefixScanProgress {
                            cursor: None,
                            counters,
                        }),
                        resume.map(VectorCleanupResume::Physical),
                    ),
                }
            }
            VectorPhysicalLayout::Partitioned => {
                let mapping = current_or_next_mapping(
                    transaction,
                    scope,
                    operation,
                    progress.cursor.as_ref(),
                )
                .await?;
                let mappings = generation_prefix(
                    scope,
                    RecordKind::VectorPartitionMapping,
                    operation.index_id(),
                    operation.generation(),
                );
                // As for the unpartitioned layout, with one difference: a
                // cleanup that leaves an entry keeps the mappings from its
                // cursor on, which list the physical ids the entry gives up.
                // One an older image ran row by row deleted each mapping
                // with every row of its partition before it moved on, so the
                // mappings that are left name exactly the partitions that
                // still have rows, and it is handed to the entry here too.
                let delete = if dropped::admitted(transaction).await? {
                    PhysicalRows::NeverFiltered
                } else {
                    PhysicalRows::All
                };
                let Some(mapping) = mapping else {
                    return Ok(VectorStepResult::ordinary(progressed_cleanup(
                        ends,
                        match delete {
                            PhysicalRows::All => {
                                VectorCleanupProgress::DeleteDeltas(PrefixScanProgress {
                                    cursor: None,
                                    counters: progress.counters,
                                })
                            }
                            PhysicalRows::NeverFiltered => {
                                VectorCleanupProgress::Finalize(NoCursorProgress {
                                    counters: progress.counters,
                                })
                            }
                        },
                    )));
                };
                let handle = authority
                    .physical_generation::<D>(mapping.value.physical_index_id)
                    .map_err(|error| corruption(error.to_string()))?;
                match delete_physical_namespace(
                    transaction,
                    &handle,
                    match delete {
                        PhysicalRows::All => Some(&mapping),
                        PhysicalRows::NeverFiltered => None,
                    },
                    resume,
                    delete,
                    definition.element_kind(),
                    progress.counters,
                    limits,
                )
                .await?
                {
                    PhysicalCleanupOutcome::Blocked(blocker) => {
                        return Ok(VectorStepResult::ordinary(
                            IndexOperationStepResult::Blocked(blocker),
                        ));
                    }
                    PhysicalCleanupOutcome::Progress {
                        counters,
                        namespace_empty,
                        resume,
                        ..
                    } => match (delete, namespace_empty) {
                        (PhysicalRows::All, _) => (
                            VectorCleanupProgress::DeletePhysical(PrefixScanProgress {
                                cursor: Some(mapping.cursor),
                                counters,
                            }),
                            resume.map(VectorCleanupResume::Physical),
                        ),
                        // The cursor stays where it is until this
                        // partition's unfiltered rows are proven gone.
                        (PhysicalRows::NeverFiltered, false) => (
                            VectorCleanupProgress::DeletePhysical(PrefixScanProgress {
                                cursor: progress.cursor.clone(),
                                counters,
                            }),
                            resume.map(VectorCleanupResume::Physical),
                        ),
                        (PhysicalRows::NeverFiltered, true) => {
                            let Some(after) = mapping.key.strip_prefix(mappings.as_ref()) else {
                                return Err(corruption(
                                    "vector cleanup mapping is outside its generation prefix",
                                ));
                            };
                            let next = transaction
                                .scan_prefix(
                                    &mappings,
                                    (
                                        Bound::Excluded(Bytes::copy_from_slice(after)),
                                        Bound::Unbounded,
                                    ),
                                )
                                .await?
                                .next()
                                .await?;
                            (
                                match next {
                                    Some(next) => {
                                        VectorCleanupProgress::DeletePhysical(PrefixScanProgress {
                                            cursor: Some(
                                                IndexCursor::try_new(next.key)
                                                    .map_err(operation_error)?,
                                            ),
                                            counters,
                                        })
                                    }
                                    None => VectorCleanupProgress::Finalize(NoCursorProgress {
                                        counters,
                                    }),
                                },
                                None,
                            )
                        }
                    },
                }
            }
        },
        // Build deltas and applied state are keyed by generation: where the
        // cleanup leaves an entry, compactions discard them too, though an
        // older image had begun to delete them one by one.
        VectorCleanupProgress::DeleteDeltas(progress)
            if dropped::admitted(transaction).await?
                && match authority.layout() {
                    VectorPhysicalLayout::Unpartitioned { physical_index_id } => {
                        crate::index_lifecycle::repository::load_legacy_vector_physical_reservation(
                            transaction,
                            physical_index_id,
                        )
                        .await?
                        .is_none()
                    }
                    VectorPhysicalLayout::Partitioned => true,
                } =>
        {
            (
                VectorCleanupProgress::Finalize(NoCursorProgress {
                    counters: progress.counters,
                }),
                None,
            )
        }
        VectorCleanupProgress::DeleteDeltas(progress) => {
            if progress.cursor.is_some() {
                return Err(corruption(
                    "vector delta cleanup uses delete-from-prefix rather than a stale cursor",
                ));
            }
            match delete_delta_and_applied_rows(
                transaction,
                scope,
                operation,
                &[RecordKind::BuildDelta, RecordKind::AppliedState],
                resume,
                progress.counters,
                limits,
            )
            .await?
            {
                CleanupWorkOutcome::Blocked(blocker) => {
                    return Ok(VectorStepResult::ordinary(
                        IndexOperationStepResult::Blocked(blocker),
                    ));
                }
                CleanupWorkOutcome::Progress {
                    counters,
                    exhausted: false,
                    resume,
                } => (
                    VectorCleanupProgress::DeleteDeltas(PrefixScanProgress {
                        cursor: None,
                        counters,
                    }),
                    resume.map(VectorCleanupResume::Work),
                ),
                CleanupWorkOutcome::Progress {
                    counters,
                    exhausted: true,
                    resume: _,
                } => (
                    VectorCleanupProgress::Finalize(NoCursorProgress { counters }),
                    None,
                ),
            }
        }
        VectorCleanupProgress::Finalize(_) => {
            // The rows the cleanup gives up to compactions, or none for an
            // adopted legacy generation.
            let rows = match authority.layout() {
                VectorPhysicalLayout::Unpartitioned { physical_index_id } => {
                    match crate::index_lifecycle::repository::load_legacy_vector_physical_reservation(
                        transaction,
                        physical_index_id,
                    )
                    .await?
                    {
                        // An adopted legacy generation: this catalog did not
                        // allocate its physical id, so it gets no entry.
                        Some(reservation) => {
                            legacy::finalize_adopted(
                                transaction,
                                operation,
                                physical_index_id,
                                reservation,
                                ends,
                            )?;
                            None
                        }
                        None => {
                            Some(DroppedGenerationRows::UnpartitionedVector { physical_index_id })
                        }
                    }
                }
                // The partition mappings the cleanup left in place list the
                // physical ids; a cleanup that deleted them left no rows.
                VectorPhysicalLayout::Partitioned => Some(DroppedGenerationRows::PartitionedVector),
            };
            // On an admitted store the rows are left to compactions, and
            // the commit that moves the record to `Dropped` stores their
            // entry. Otherwise the steps before this one deleted every row.
            return Ok(VectorStepResult::ordinary(match rows {
                Some(rows) if dropped::admitted(transaction).await? => {
                    IndexOperationStepResult::LeftToCompactions { ends, rows }
                }
                Some(_) | None => IndexOperationStepResult::Completed(ends.outcome()),
            }));
        }
    };
    let mut step = VectorStepResult::ordinary(progressed_cleanup(ends, next));
    step.committed = resume.map(CommittedStepState::VectorCleanup);
    Ok(step)
}

/// Decides where the operation's next delete step starts its scan.
///
/// `committed` is kept when it is a position in the target the step scans.
/// Otherwise the target is read from its start through `db`, outside any
/// transaction, for its first row. A step that deletes nothing gets no start.
pub(super) async fn cleanup_scan_start(
    db: &Db,
    scope: DataScope,
    operation: &IndexOperationRecord,
    progress: &VectorCleanupProgress,
    committed: Option<VectorCleanupResume>,
) -> Result<Option<VectorCleanupResume>> {
    match progress {
        VectorCleanupProgress::RetireCache(_) | VectorCleanupProgress::Finalize(_) => Ok(None),
        VectorCleanupProgress::DeletePhysical(progress) => {
            // A record this claim no longer matches was superseded: the step
            // finds that in its transaction and stages nothing.
            let Some(record) = crate::index_lifecycle::repository::load_index_record(
                db,
                scope,
                operation.identity(),
            )
            .await?
            else {
                return Ok(None);
            };
            if record.revision() != operation.index_record_revision() {
                return Ok(None);
            }
            let ValidatedDynamicIndexDefinition::Vector(definition) = record.definition() else {
                return Err(corruption("vector operation loaded another family"));
            };
            vector::distance::with_distance!(
                definition.metric(),
                D => physical_scan_start::<D>(db, scope, operation, &record, progress, committed)
                    .await
            )
        }
        VectorCleanupProgress::DeleteDeltas(_) => {
            let prefixes = [RecordKind::BuildDelta, RecordKind::AppliedState].map(|kind| {
                generation_prefix(scope, kind, operation.index_id(), operation.generation())
            });
            if matches!(
                &committed,
                Some(VectorCleanupResume::Work(key))
                    if prefixes.iter().any(|prefix| key.starts_with(prefix))
            ) {
                return Ok(committed);
            }
            for prefix in &prefixes {
                let mut rows = db.scan_prefix(prefix, ..).await?;
                let Some(row) = rows.next().await? else {
                    continue;
                };
                return Ok(Some(VectorCleanupResume::FirstWork(Some(row.key))));
            }
            Ok(Some(VectorCleanupResume::FirstWork(None)))
        }
    }
}

/// [`cleanup_scan_start`] for the physical namespace a delete step scans:
/// the unpartitioned one, or the one of the mapping the persisted cursor
/// names or precedes.
async fn physical_scan_start<D: Distance>(
    db: &Db,
    scope: DataScope,
    operation: &IndexOperationRecord,
    record: &IndexRecordV2,
    progress: &PrefixScanProgress,
    committed: Option<VectorCleanupResume>,
) -> Result<Option<VectorCleanupResume>> {
    let authority = ValidatedVectorCleanupAuthority::try_from_cleaning::<D>(
        scope,
        record,
        operation.operation_id(),
    )
    .map_err(|error| corruption(error.to_string()))?;
    let physical_index_id = match authority.layout() {
        VectorPhysicalLayout::Unpartitioned { physical_index_id } => physical_index_id,
        VectorPhysicalLayout::Partitioned => {
            let Some(mapping) =
                current_or_next_mapping(db, scope, operation, progress.cursor.as_ref()).await?
            else {
                return Ok(None);
            };
            mapping.value.physical_index_id
        }
    };
    let handle = authority
        .physical_generation::<D>(physical_index_id)
        .map_err(|error| corruption(error.to_string()))?;
    let keyspace = handle.row_keyspace();
    if matches!(
        &committed,
        Some(VectorCleanupResume::Physical(row)) if row.belongs_to(&keyspace)
    ) {
        return Ok(committed);
    }
    let row = vector::VectorRows::new(db, &keyspace)
        .cleanup_scan(VectorCleanupFrom::Start)
        .await?
        .next()
        .await?;
    Ok(Some(VectorCleanupResume::FirstPhysical {
        physical_index_id,
        row,
    }))
}

/// One partition mapping retained until its physical namespace is empty.
pub(super) struct MappingCleanupRow {
    key: Bytes,
    cursor: IndexCursor,
    input_bytes: u64,
    value: crate::index_lifecycle::work::VectorPartitionMappingValue,
}

async fn current_or_next_mapping(
    transaction: &(impl slatedb::DbReadOps + Sync),
    scope: DataScope,
    operation: &IndexOperationRecord,
    cursor: Option<&IndexCursor>,
) -> Result<Option<MappingCleanupRow>> {
    let prefix = generation_prefix(
        scope,
        RecordKind::VectorPartitionMapping,
        operation.index_id(),
        operation.generation(),
    );
    if let Some(cursor) = cursor {
        cursor_suffix(&prefix, Some(cursor))?;
        if let Some(value) = transaction.get(cursor.as_bytes()).await? {
            let key = Bytes::copy_from_slice(cursor.as_bytes());
            let decoded = decode_mapping(scope, &key, &value, operation)?;
            return Ok(Some(MappingCleanupRow {
                input_bytes: source_row::input_bytes(&key, &value),
                key,
                cursor: cursor.clone(),
                value: decoded,
            }));
        }
    }
    let start = cursor_suffix(&prefix, cursor)?.map_or(Bound::Unbounded, Bound::Excluded);
    let mut rows = transaction
        .scan_prefix(&prefix, (start, Bound::<Bytes>::Unbounded))
        .await?;
    let Some(row) = rows.next().await? else {
        return Ok(None);
    };
    let value = decode_mapping(scope, &row.key, &row.value, operation)?;
    Ok(Some(MappingCleanupRow {
        input_bytes: source_row::input_bytes(&row.key, &row.value),
        cursor: IndexCursor::try_new(row.key.clone()).map_err(operation_error)?,
        key: row.key,
        value,
    }))
}

pub(super) enum PhysicalCleanupOutcome {
    Progress {
        counters: OperationCounters,
        /// Whether a scan from the start of every lane found nothing left.
        namespace_empty: bool,
        /// The last row deleted, when the scan stopped before its end.
        resume: Option<VectorCleanupRow>,
    },
    Blocked(IndexOperationBlocker),
}

/// Which rows of one physical namespace a cleanup step deletes.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(super) enum PhysicalRows {
    /// Every row: nothing else removes them.
    All,
    /// Only the rows in lanes no compaction filter may match. Compactions
    /// discard the rest once the drop has left its dropped-generation entry.
    NeverFiltered,
}

pub(super) async fn delete_simhash_directory(
    transaction: &DbTransaction,
    keyspace: &vector::VectorRowKeyspace,
    entity_kind: IndexElementKind,
    counters: OperationCounters,
    limits: SearchIndexBatchLimits,
) -> Result<(PhysicalCleanupOutcome, recording::WriteMeasurement)> {
    let mut scan = vector::VectorRows::new(transaction, keyspace)
        .simhash_directory_cleanup_scan()
        .await?;
    let mut rows = Vec::<VectorCleanupRow>::new();
    let mut input_bytes = 0_u64;
    let mut predicted_output_bytes = 0_u64;
    let mut namespace_empty = true;
    loop {
        if rows.len() >= limits.max_entities().get() {
            namespace_empty = false;
            break;
        }
        let Some(row) = scan.next().await? else {
            break;
        };
        let next_input = input_bytes.saturating_add(row.input_bytes());
        let next_operations = rows.len().saturating_add(1) as u64;
        let next_output_bytes = predicted_output_bytes.saturating_add(row.output_bytes());
        if next_input > limits.max_input_bytes().get()
            || next_operations > limits.max_output_operations().get()
            || next_output_bytes > limits.max_output_bytes().get()
        {
            if rows.is_empty() {
                return Ok((
                    PhysicalCleanupOutcome::Blocked(IndexOperationBlocker::OversizedEntity {
                        entity_kind,
                        entity_id: IndexEntityId::initial(),
                        observed: next_input.max(next_output_bytes),
                        limit: limits
                            .max_input_bytes()
                            .get()
                            .min(limits.max_output_bytes().get()),
                    }),
                    recording::WriteMeasurement::zero(),
                ));
            }
            namespace_empty = false;
            break;
        }
        input_bytes = next_input;
        predicted_output_bytes = next_output_bytes;
        rows.push(row);
    }
    let recorder = VectorWriteRecorder::new();
    let write = recorder.bind(transaction);
    for row in &rows {
        vector::VectorWriteRows::new(&write, keyspace).delete_cleanup_row(row)?;
    }
    let measured = write.measurement().map_err(measurement_error)?;
    if measured.operations() != rows.len() as u64
        || measured.encoded_bytes() != predicted_output_bytes
    {
        return Err(corruption(
            "SimHash directory cleanup measurement disagrees with staged deletes",
        ));
    }
    let counters = OperationCounters {
        entities: checked_add(
            counters.entities,
            rows.len() as u64,
            "directory cleanup entities",
        )?,
        input_bytes: checked_add(
            counters.input_bytes,
            input_bytes,
            "directory cleanup input bytes",
        )?,
        output_operations: checked_add(
            counters.output_operations,
            measured.operations(),
            "directory cleanup output operations",
        )?,
        output_bytes: checked_add(
            counters.output_bytes,
            measured.encoded_bytes(),
            "directory cleanup output bytes",
        )?,
    };
    Ok((
        PhysicalCleanupOutcome::Progress {
            counters,
            namespace_empty,
            resume: None,
        },
        measured,
    ))
}

/// Deletes one bounded batch of a physical namespace, and its mapping once
/// the namespace is proven empty.
///
/// `resume` says where the scan starts; see [`VectorCleanupResume`]. Only a
/// scan from the start of every lane proves the namespace empty: one from a
/// committed position that reaches the end reports the namespace as not yet
/// empty and hands on no position. An entry for another namespace or stage,
/// or none, scans from the start in `transaction`, which the outbox avoids
/// by preparing every step.
#[allow(
    clippy::too_many_arguments,
    reason = "a cleanup batch binds its transaction, namespace, mapping, scan position, row selection, entity kind, counters, and budgets"
)]
pub(super) async fn delete_physical_namespace(
    transaction: &DbTransaction,
    handle: &crate::search::vector::ValidatedVectorGenerationHandle,
    mapping: Option<&MappingCleanupRow>,
    resume: Option<&VectorCleanupResume>,
    delete: PhysicalRows,
    entity_kind: IndexElementKind,
    counters: OperationCounters,
    limits: SearchIndexBatchLimits,
) -> Result<PhysicalCleanupOutcome> {
    let mapping_input_bytes = mapping.map_or(0, |mapping| mapping.input_bytes);
    if mapping_input_bytes > limits.max_input_bytes().get() {
        return Ok(PhysicalCleanupOutcome::Blocked(
            IndexOperationBlocker::OversizedEntity {
                entity_kind,
                entity_id: IndexEntityId::initial(),
                observed: mapping_input_bytes,
                limit: limits.max_input_bytes().get(),
            },
        ));
    }
    let keyspace = handle.row_keyspace();
    // Where the scan starts, if anything is left to scan, and whether
    // reaching the end from there covers the namespace from its start.
    let (from, from_start) = match resume {
        Some(VectorCleanupResume::Physical(row)) if row.belongs_to(&keyspace) => {
            (Some(VectorCleanupFrom::After(row)), false)
        }
        Some(VectorCleanupResume::FirstPhysical {
            physical_index_id,
            row: Some(row),
        }) if physical_index_id.get() == handle.physical_index_id()
            && row.belongs_to(&keyspace) =>
        {
            (Some(VectorCleanupFrom::At(row)), true)
        }
        Some(VectorCleanupResume::FirstPhysical {
            physical_index_id,
            row: None,
        }) if physical_index_id.get() == handle.physical_index_id() => (None, true),
        Some(
            VectorCleanupResume::Physical(_)
            | VectorCleanupResume::FirstPhysical { .. }
            | VectorCleanupResume::Work(_)
            | VectorCleanupResume::FirstWork(_),
        )
        | None => (Some(VectorCleanupFrom::Start), true),
    };
    let mut scan = match from {
        Some(from) => {
            let scan = vector::VectorRows::new(transaction, &keyspace)
                .cleanup_scan(from)
                .await?;
            Some(match delete {
                PhysicalRows::All => scan,
                // Only the lanes no compaction filter may discard: a drop
                // that leaves a dropped-generation entry deletes them itself.
                PhysicalRows::NeverFiltered => {
                    scan.retain_lanes(|lane| match RowOwner::of_vector_lane(lane) {
                        RowOwner::Never => true,
                        RowOwner::PhysicalIndex | RowOwner::Generation => false,
                    })
                }
            })
        }
        None => None,
    };
    let mut rows = Vec::<VectorCleanupRow>::new();
    let mut input_bytes = mapping_input_bytes;
    let mut predicted_output_bytes = 0_u64;
    let mut exhausted = true;
    // Physical storage rows are not decoded source entities. Cleanup retains
    // only typed delete tokens and is bounded by the transaction's input,
    // output-operation, and output-byte ceilings below.
    loop {
        let Some(row) = (match scan.as_mut() {
            Some(scan) => scan.next().await?,
            None => None,
        }) else {
            break;
        };
        let next_input = input_bytes.saturating_add(row.input_bytes());
        let next_operations = rows.len().saturating_add(1) as u64;
        let next_output_bytes = predicted_output_bytes.saturating_add(row.output_bytes());
        if next_input > limits.max_input_bytes().get()
            || next_operations > limits.max_output_operations().get()
            || next_output_bytes > limits.max_output_bytes().get()
        {
            if rows.is_empty() {
                return Ok(PhysicalCleanupOutcome::Blocked(
                    IndexOperationBlocker::OversizedEntity {
                        entity_kind,
                        entity_id: IndexEntityId::initial(),
                        observed: next_input.max(next_output_bytes),
                        limit: limits
                            .max_input_bytes()
                            .get()
                            .min(limits.max_output_bytes().get()),
                    },
                ));
            }
            exhausted = false;
            break;
        }
        input_bytes = next_input;
        predicted_output_bytes = next_output_bytes;
        rows.push(row);
    }
    let namespace_empty = exhausted && from_start;

    let mapping_delete_bytes = mapping.map_or(0, |mapping| mapping.key.len() as u64);
    // The mapping this step deletes with the last rows of its namespace.
    let deleted_mapping = mapping.filter(|_| {
        namespace_empty
            && (rows.len() as u64).saturating_add(1) <= limits.max_output_operations().get()
            && predicted_output_bytes.saturating_add(mapping_delete_bytes)
                <= limits.max_output_bytes().get()
    });
    if namespace_empty && mapping.is_some() && deleted_mapping.is_none() && rows.is_empty() {
        return Ok(PhysicalCleanupOutcome::Blocked(
            IndexOperationBlocker::OversizedEntity {
                entity_kind,
                entity_id: IndexEntityId::initial(),
                observed: mapping_input_bytes.max(mapping_delete_bytes),
                limit: limits
                    .max_input_bytes()
                    .get()
                    .min(limits.max_output_bytes().get()),
            },
        ));
    }

    let recorder = VectorWriteRecorder::new();
    let write = recorder.bind(transaction);
    for row in &rows {
        vector::VectorWriteRows::new(&write, &keyspace).delete_cleanup_row(row)?;
    }
    let measured = write.measurement().map_err(measurement_error)?;
    if measured.operations() != rows.len() as u64
        || measured.encoded_bytes() != predicted_output_bytes
    {
        return Err(corruption(
            "vector cleanup token measurement disagrees with staged deletes",
        ));
    }
    deleted_mapping
        .map(|mapping| transaction.delete(&mapping.key))
        .transpose()?;
    let entities = rows.len() as u64 + u64::from(deleted_mapping.is_some() && rows.is_empty());
    let counters = OperationCounters {
        entities: checked_add(counters.entities, entities, "cumulative entities")?,
        input_bytes: checked_add(counters.input_bytes, input_bytes, "cumulative input bytes")?,
        output_operations: checked_add(
            counters.output_operations,
            measured.operations() + u64::from(deleted_mapping.is_some()),
            "cumulative output operations",
        )?,
        output_bytes: checked_add(
            counters.output_bytes,
            measured.encoded_bytes() + deleted_mapping.map_or(0, |_| mapping_delete_bytes),
            "cumulative output bytes",
        )?,
    };
    Ok(PhysicalCleanupOutcome::Progress {
        counters,
        namespace_empty,
        resume: if exhausted { None } else { rows.pop() },
    })
}

pub(super) enum CleanupWorkOutcome {
    Progress {
        counters: OperationCounters,
        /// Whether a scan from the start of every prefix found nothing left.
        exhausted: bool,
        /// The key of the last row deleted, when the scan stopped before its
        /// end.
        resume: Option<Bytes>,
    },
    Blocked(IndexOperationBlocker),
}

/// Deletes one bounded batch of the generation's rows of `kinds`, which are
/// drawn from `BuildDelta` and `AppliedState`, in that order.
///
/// `resume` says where the scan starts, exactly as for
/// [`delete_physical_namespace`]: only a scan from the start of the delta
/// prefix reports the rows exhausted.
pub(super) async fn delete_delta_and_applied_rows(
    transaction: &DbTransaction,
    scope: DataScope,
    operation: &IndexOperationRecord,
    kinds: &[RecordKind],
    resume: Option<&VectorCleanupResume>,
    counters: OperationCounters,
    limits: SearchIndexBatchLimits,
) -> Result<CleanupWorkOutcome> {
    let mut accounting = VectorBatchAccounting::new(counters, limits);
    let lanes = kinds
        .iter()
        .map(|kind| {
            (
                *kind,
                generation_prefix(scope, *kind, operation.index_id(), operation.generation()),
            )
        })
        .collect::<Vec<_>>();
    // A key outside every prefix is no position in these rows.
    let within = |key: &Bytes| lanes.iter().any(|(_, prefix)| key.starts_with(prefix));
    // The key the scan starts at, whether that row is read too, and whether
    // reaching the end from there covers every prefix from its start.
    let (start_key, includes_start, from_start) = match resume {
        Some(VectorCleanupResume::Work(key)) if within(key) => (Some(key), false, false),
        Some(VectorCleanupResume::FirstWork(Some(key))) if within(key) => (Some(key), true, true),
        Some(VectorCleanupResume::FirstWork(None)) => {
            return Ok(CleanupWorkOutcome::Progress {
                counters: accounting.finish()?,
                exhausted: true,
                resume: None,
            });
        }
        Some(
            VectorCleanupResume::Work(_)
            | VectorCleanupResume::FirstWork(Some(_))
            | VectorCleanupResume::Physical(_)
            | VectorCleanupResume::FirstPhysical { .. },
        )
        | None => (None, false, true),
    };
    let mut last_deleted = None;
    let mut reached_end = true;
    for (kind, prefix) in lanes
        .iter()
        .skip_while(|(_, prefix)| start_key.is_some_and(|key| !key.starts_with(prefix)))
    {
        let start = start_key
            .and_then(|key| key.strip_prefix(prefix.as_ref()))
            .map(Bytes::copy_from_slice)
            .map_or(Bound::Unbounded, |suffix| {
                if includes_start {
                    Bound::Included(suffix)
                } else {
                    Bound::Excluded(suffix)
                }
            });
        let mut rows = transaction
            .scan_prefix(prefix, (start, Bound::Unbounded))
            .await?;
        while accounting.can_read_another() {
            let Some(row) = rows.next().await? else {
                break;
            };
            let input_bytes = source_row::input_bytes(&row.key, &row.value);
            let output_bytes = row.key.len() as u64;
            if !accounting.can_admit_input(input_bytes)
                || !accounting.can_admit_output(
                    recording::WriteMeasurement::zero(),
                    1,
                    output_bytes,
                )
            {
                if accounting.is_empty() {
                    let entity = if *kind == RecordKind::BuildDelta {
                        decode_delta(scope, &row.key, &row.value)?.0
                    } else {
                        decode_applied(scope, &row.key, &row.value)?.0
                    };
                    return Ok(CleanupWorkOutcome::Blocked(
                        IndexOperationBlocker::OversizedEntity {
                            entity_kind: entity.kind,
                            entity_id: entity.id,
                            observed: input_bytes.max(output_bytes),
                            limit: limits
                                .max_input_bytes()
                                .get()
                                .min(limits.max_output_bytes().get()),
                        },
                    ));
                }
                reached_end = false;
                break;
            }
            transaction.delete(&row.key)?;
            accounting.admit(
                input_bytes,
                recording::WriteMeasurement::zero(),
                0,
                1,
                output_bytes,
            )?;
            last_deleted = Some(row.key);
        }
        if !accounting.can_read_another() {
            reached_end = false;
        }
        if !reached_end {
            break;
        }
    }
    Ok(CleanupWorkOutcome::Progress {
        counters: accounting.finish()?,
        exhausted: reached_end && from_start,
        resume: if reached_end { None } else { last_deleted },
    })
}

/// The progress a cleanup that `ends` its operation stores next.
pub(super) fn progressed_cleanup(
    ends: CleanupEnd,
    progress: VectorCleanupProgress,
) -> IndexOperationStepResult {
    IndexOperationStepResult::Progressed(match ends {
        CleanupEnd::BuildAbort => {
            IndexOperationProgress::VectorBuild(VectorBuildProgress::Aborting(progress))
        }
        CleanupEnd::Drop => IndexOperationProgress::VectorCleanup(progress),
    })
}

#[cfg(test)]
#[path = "../../../../tests/unit/vector_driver/cleanup.rs"]
mod tests;
