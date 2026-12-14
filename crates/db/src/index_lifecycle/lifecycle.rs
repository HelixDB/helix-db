//! Atomic canonical classification and operation enqueue transactions.
//!
//! Public DDL reaches this repository only after the runtime-only family
//! capability is `FullyReady`. The transaction owns duplicate classification,
//! ID watermark allocation, terminal-operation eviction, canonical state,
//! operation state, and runnable-pointer publication as one commit.

use slatedb::{Db, DbReadOps, DbTransaction, IsolationLevel};

use crate::config::NonEmptyDefinitionDifferences;
use crate::encoding::v2::keys::metadata::MetadataKey;
use crate::encoding::v2::keys::scope::DataScope;
use crate::encoding::v2::keys::GlobalKey;
use crate::encoding::v2::keys::ManagedIndexKey as IndexKey;
use crate::encoding::v2::keys::{
    DataKey, DataKeyKind, EdgePropertyByIdKey, GlobalKeyKind, NodePropertyKey,
};
use crate::encoding::v2::values::id_allocation::IdAllocationWatermarkValue;
use crate::encoding::v2::values::{
    decode_index_record, decode_metadata_value, decode_operation_record, encode_index_record,
    encode_metadata_value, encode_operation_record,
};
use crate::error::{HelixDbError, Result};
use crate::execution_control;
use crate::transaction::{CommitDurability, Mutation};

use super::failpoints::{self, IndexOutboxFailpoint};
use super::outbox::{self, ExpectedCanonicalRevision};
use super::{
    IndexCursor, IndexDdlReceipt, IndexDefinitionFamily, IndexElementKind, IndexGenerationId,
    IndexOperationExecutionState, IndexOperationFamily, IndexOperationKind, IndexOperationProgress,
    IndexOperationRecord, IndexOperationRevision, IndexRecordV2, IndexRevision,
    IndexStateTransition, IndexStateV2, IndexStorageVersion, IndexV2MetadataValue,
    NoCursorProgress, OperationCounters, PhysicalGeneration, PrefixScanProgress,
    SecondaryBuildProgress, SecondaryBuildStage, SecondaryCleanupProgress, SourceScanProgress,
    TextBuildProgress, TextBuildStage, TextCleanupProgress, ValidatedDynamicIndexDefinition,
    ValidatedSecondaryIndexDefinition, VectorBuildProgress, VectorBuildStage,
    VectorCleanupProgress, VectorGenerationDescriptor, VectorPhysicalIndexId,
};

/// Valid initial BUILD checkpoint supplied by a family source scanner.
#[derive(Debug, Clone)]
pub(crate) struct InitialBuildProgress(IndexOperationProgress);

impl InitialBuildProgress {
    /// Starts a secondary build at its authoritative bounded source scan.
    pub(crate) fn secondary(inclusive_upper_bound: IndexCursor) -> Self {
        Self(IndexOperationProgress::SecondaryBuild(
            SecondaryBuildProgress::Constructing(SecondaryBuildStage::Scan(SourceScanProgress {
                inclusive_upper_bound,
                cursor: None,
                counters: OperationCounters::default(),
            })),
        ))
    }

    /// Starts a vector build at its authoritative bounded source scan.
    pub(crate) fn vector(inclusive_upper_bound: IndexCursor) -> Self {
        Self(IndexOperationProgress::VectorBuild(
            VectorBuildProgress::Constructing(VectorBuildStage::Scan(SourceScanProgress {
                inclusive_upper_bound,
                cursor: None,
                counters: OperationCounters::default(),
            })),
        ))
    }

    /// Starts a vector build by validating an unchanged legacy namespace.
    pub(crate) const fn legacy_vector() -> Self {
        Self(IndexOperationProgress::VectorBuild(
            VectorBuildProgress::Constructing(VectorBuildStage::AdoptLegacy(
                super::LegacyVectorValidationProgress::initial(),
            )),
        ))
    }

    /// Starts a text build at its authoritative bounded source scan.
    pub(crate) fn text(inclusive_upper_bound: IndexCursor) -> Self {
        Self(IndexOperationProgress::TextBuild(
            TextBuildProgress::Constructing(TextBuildStage::ScanSource(SourceScanProgress {
                inclusive_upper_bound,
                cursor: None,
                counters: OperationCounters::default(),
            })),
        ))
    }

    fn family(&self) -> IndexOperationFamily {
        self.0.family()
    }
}

/// Creates or converges on one canonical BUILD operation.
#[cfg(test)]
pub(crate) async fn create_index_operation(
    db: &Db,
    scope: DataScope,
    definition: ValidatedDynamicIndexDefinition,
    mode: helix_planner::ir::IndexCreateMode,
    initial_progress: InitialBuildProgress,
) -> Result<IndexDdlReceipt> {
    failpoints::trip(IndexOutboxFailpoint::DdlEnqueueBefore)?;
    let transaction = db.begin(IsolationLevel::SerializableSnapshot)?;
    let execution_control = execution_control::ExecutionControl::unlimited();
    create_index_operation_in_transaction(
        transaction,
        scope,
        definition,
        mode,
        initial_progress,
        &execution_control,
    )
    .await
}

/// Captures the graph source cut and enqueues BUILD in one transaction.
///
/// Conflict tracking on the authoritative allocator watermark closes the
/// otherwise possible gap where a new leased ID range could appear after the
/// upper bound was read but before the canonical `Building` record committed.
pub(crate) async fn create_index_operation_from_current_source(
    db: &Db,
    scope: DataScope,
    definition: ValidatedDynamicIndexDefinition,
    mode: helix_planner::ir::IndexCreateMode,
) -> Result<IndexDdlReceipt> {
    let execution_control = execution_control::ExecutionControl::unlimited();
    create_index_operation_from_current_source_with_control(
        db,
        scope,
        definition,
        mode,
        CommitDurability::Durable,
        &execution_control,
    )
    .await
}

/// Captures and enqueues one request-owned BUILD, returning once its commit
/// is as durable as `durability` asks. A query's DDL commits applied and its
/// request waits once for all of them.
pub(crate) async fn create_index_operation_from_current_source_with_control(
    db: &Db,
    scope: DataScope,
    definition: ValidatedDynamicIndexDefinition,
    mode: helix_planner::ir::IndexCreateMode,
    durability: CommitDurability,
    execution_control: &execution_control::ExecutionControl,
) -> Result<IndexDdlReceipt> {
    failpoints::trip(IndexOutboxFailpoint::DdlEnqueueBefore)?;
    let transaction = db.begin(IsolationLevel::SerializableSnapshot)?;
    let initial_progress =
        initial_progress_from_current_source(&transaction, scope, &definition).await?;
    create_index_operation_in_transaction_with_physical(
        transaction,
        scope,
        definition,
        mode,
        initial_progress,
        VectorPhysicalSelection::Allocate,
        CreateCommit {
            durability,
            execution_control,
        },
    )
    .await
}

/// Enqueues one legacy vector adoption and claims its reservation atomically.
pub(crate) async fn create_legacy_vector_adoption_operation(
    db: &Db,
    scope: DataScope,
    definition: ValidatedDynamicIndexDefinition,
    physical_index_id: VectorPhysicalIndexId,
) -> Result<IndexDdlReceipt> {
    failpoints::trip(IndexOutboxFailpoint::DdlEnqueueBefore)?;
    let transaction = db.begin(IsolationLevel::SerializableSnapshot)?;
    let execution_control = execution_control::ExecutionControl::unlimited();
    create_index_operation_in_transaction_with_physical(
        transaction,
        scope,
        definition,
        helix_planner::ir::IndexCreateMode::IfNotExists,
        InitialBuildProgress::legacy_vector(),
        VectorPhysicalSelection::AdoptLegacy(physical_index_id),
        CreateCommit {
            durability: CommitDurability::Durable,
            execution_control: &execution_control,
        },
    )
    .await
}

/// Runs canonical duplicate classification inside an already selected source cut.
#[cfg(test)]
async fn create_index_operation_in_transaction(
    transaction: DbTransaction,
    scope: DataScope,
    definition: ValidatedDynamicIndexDefinition,
    mode: helix_planner::ir::IndexCreateMode,
    initial_progress: InitialBuildProgress,
    execution_control: &execution_control::ExecutionControl,
) -> Result<IndexDdlReceipt> {
    create_index_operation_in_transaction_with_physical(
        transaction,
        scope,
        definition,
        mode,
        initial_progress,
        VectorPhysicalSelection::Allocate,
        CreateCommit {
            durability: CommitDurability::Durable,
            execution_control,
        },
    )
    .await
}

#[derive(Debug, Clone, Copy)]
enum VectorPhysicalSelection {
    Allocate,
    AdoptLegacy(VectorPhysicalIndexId),
}

/// How one create commits: returning once as durable as `durability` asks,
/// unless `execution_control` stops it first.
#[derive(Clone, Copy)]
struct CreateCommit<'a> {
    durability: CommitDurability,
    execution_control: &'a execution_control::ExecutionControl,
}

async fn create_index_operation_in_transaction_with_physical(
    transaction: DbTransaction,
    scope: DataScope,
    definition: ValidatedDynamicIndexDefinition,
    mode: helix_planner::ir::IndexCreateMode,
    initial_progress: InitialBuildProgress,
    vector_physical: VectorPhysicalSelection,
    commit: CreateCommit<'_>,
) -> Result<IndexDdlReceipt> {
    commit.execution_control.check()?;
    let family = operation_family(definition.family());
    if initial_progress.family() != family {
        return Err(HelixDbError::InvariantViolation(
            "initial index build progress belongs to another family".to_string(),
        ));
    }
    if !super::repository::operation_cursors_are_valid(scope, &initial_progress.0) {
        return Err(HelixDbError::InvariantViolation(
            "initial index build cursor is not an exact typed key".to_string(),
        ));
    }

    let identity = definition.identity();
    let index_key = outbox::scoped_index_key_for_identity(scope, &identity);
    let current = transaction
        .get(&index_key)
        .await?
        .map(|value| decode_index_record(&value))
        .transpose()?;

    let (expected, index_id, generation, revision) = match current.as_ref() {
        None => (
            ExpectedCanonicalRevision::Absent,
            super::repository::allocate_index_id(&transaction).await?,
            IndexGenerationId::initial(),
            IndexRevision::initial(),
        ),
        Some(index) => match index.state() {
            IndexStateV2::Aborting { .. } | IndexStateV2::Dropping { .. } => {
                return Err(HelixDbError::IndexBusy {
                    state: index.state().name(),
                });
            }
            IndexStateV2::Building {
                build_operation_id, ..
            } => {
                classify_existing_definition(index, &definition)?;
                return match mode {
                    helix_planner::ir::IndexCreateMode::ErrorIfExists => Err(
                        HelixDbError::IndexAlreadyExists(format!("{:?}", index.identity())),
                    ),
                    helix_planner::ir::IndexCreateMode::IfNotExists => {
                        let operation = linked_operation(&transaction, scope, index).await?;
                        if operation.operation_id() != *build_operation_id {
                            return Err(corruption("building operation link changed"));
                        }
                        Ok(IndexDdlReceipt::ExistingOperation {
                            operation_id: *build_operation_id,
                        })
                    }
                };
            }
            IndexStateV2::Active { physical, .. } => {
                classify_existing_definition(index, &definition)?;
                return match mode {
                    helix_planner::ir::IndexCreateMode::ErrorIfExists => Err(
                        HelixDbError::IndexAlreadyExists(format!("{:?}", index.identity())),
                    ),
                    helix_planner::ir::IndexCreateMode::IfNotExists => {
                        linked_operation(&transaction, scope, index).await?;
                        Ok(IndexDdlReceipt::AlreadyActive {
                            index_id: index.index_id(),
                            generation: physical.generation(),
                        })
                    }
                };
            }
            // A recreated index builds the first generation after its last
            // that no dropped-generation entry names. No entry names a
            // generation of a fresh index id: its allocation skipped every
            // id an entry names.
            IndexStateV2::Dropped {
                last_generation, ..
            } => (
                ExpectedCanonicalRevision::Exact(index.revision()),
                index.index_id(),
                super::dropped::unclaimed_generation(
                    &transaction,
                    index.index_id(),
                    last_generation.checked_next()?,
                )
                .await?,
                index.revision().checked_next()?,
            ),
        },
    };

    match &definition {
        ValidatedDynamicIndexDefinition::Substring(_) => {
            admit_storage_version(&transaction, IndexStorageVersion::SUBSTRING_INDEXES).await?;
        }
        ValidatedDynamicIndexDefinition::Secondary(
            ValidatedSecondaryIndexDefinition::EdgeEquality { unique: true, .. },
        ) => {
            admit_storage_version(&transaction, IndexStorageVersion::EDGE_UNIQUE_EQUALITY).await?;
        }
        ValidatedDynamicIndexDefinition::Secondary(
            ValidatedSecondaryIndexDefinition::EdgeEquality { unique: false, .. }
            | ValidatedSecondaryIndexDefinition::NodeEquality { .. }
            | ValidatedSecondaryIndexDefinition::NodeRange { .. }
            | ValidatedSecondaryIndexDefinition::EdgeRange { .. },
        )
        | ValidatedDynamicIndexDefinition::Vector(_)
        | ValidatedDynamicIndexDefinition::Text(_) => {}
    }
    let operation_id = super::repository::allocate_operation_id(&transaction, scope).await?;
    let physical =
        physical_generation(&transaction, &definition, generation, vector_physical).await?;
    if let VectorPhysicalSelection::AdoptLegacy(physical_index_id) = vector_physical {
        let Some(reservation) = super::repository::load_legacy_vector_physical_reservation(
            &transaction,
            physical_index_id,
        )
        .await?
        else {
            return Err(corruption(
                "legacy vector adoption has no preflight reservation",
            ));
        };
        let Some(reservation) = reservation.begin_adoption(index_id, generation, operation_id)
        else {
            return Err(corruption(
                "legacy vector reservation cannot begin another adoption",
            ));
        };
        Mutation::put(
            &transaction,
            IndexKey::Global {
                kind: GlobalKey::LegacyVectorPhysicalReservation(physical_index_id),
            }
            .to_bytes(),
            encode_metadata_value(&IndexV2MetadataValue::LegacyVectorPhysicalReservation(
                reservation,
            )),
        )?;
    }
    let next_index =
        IndexRecordV2::building(index_id, definition, revision, physical, operation_id)?;
    let operation = IndexOperationRecord::try_new(
        operation_id,
        index_id,
        identity,
        generation,
        revision,
        IndexOperationRevision::initial(),
        IndexOperationKind::Build,
        family,
        initial_progress.0,
        0,
        IndexOperationExecutionState::Queued {
            not_before_unix_millis: None,
        },
    )
    .map_err(|error| HelixDbError::InvariantViolation(error.to_string()))?;
    outbox::stage_operation(&transaction, scope, expected, &next_index, &operation).await?;
    failpoints::trip(IndexOutboxFailpoint::DdlEnqueueAfterStaging)?;
    transaction
        .commit_with_options(&commit.durability.write_options())
        .await
        .map_err(HelixDbError::from_storage_commit)?;
    Ok(IndexDdlReceipt::Accepted {
        operation_id,
        index_id,
        generation,
    })
}

/// Raises the store to `target` in the transaction that writes the first
/// index record needing it: [`IndexStorageVersion::SUBSTRING_INDEXES`] for a
/// substring index, [`IndexStorageVersion::EDGE_UNIQUE_EQUALITY`] for a
/// unique edge equality index.
///
/// The marker read is conflict-tracked, so concurrent first creates
/// serialise: the later commit conflicts, and a retry finds `target` (or a
/// later version, which includes it) and writes nothing. Only stores at
/// [`IndexStorageVersion::DROPPED_GENERATIONS`] or later move: every target
/// includes version 8, which only a migration-authorized open admits.
async fn admit_storage_version(
    transaction: &DbTransaction,
    target: IndexStorageVersion,
) -> Result<()> {
    assert!(
        target > IndexStorageVersion::DROPPED_GENERATIONS,
        "only versions above 8 are admitted by an index create"
    );
    let version = crate::migrations::startup::storage_version(transaction).await?;
    if version >= target {
        return Ok(());
    }
    if version < IndexStorageVersion::DROPPED_GENERATIONS {
        return Err(HelixDbError::WriterMigrationRequired {
            requirement: crate::error::WriterMigrationRequirement::StorageVersion {
                found: version.get(),
                target: IndexStorageVersion::DROPPED_GENERATIONS.get(),
            },
        });
    }
    Mutation::put(
        transaction,
        IndexKey::Global {
            kind: GlobalKey::StorageVersion,
        }
        .to_bytes(),
        encode_metadata_value(&IndexV2MetadataValue::StorageVersion(target)),
    )?;
    Ok(())
}

/// Selects the family checkpoint from one transactionally captured source cut.
async fn initial_progress_from_current_source(
    reader: &(impl DbReadOps + Sync),
    scope: DataScope,
    definition: &ValidatedDynamicIndexDefinition,
) -> Result<InitialBuildProgress> {
    let upper_bound =
        capture_source_upper_bound(reader, scope, definition.identity().element_kind()).await?;
    Ok(match definition.family() {
        IndexDefinitionFamily::Secondary => InitialBuildProgress::secondary(upper_bound),
        IndexDefinitionFamily::Vector => InitialBuildProgress::vector(upper_bound),
        IndexDefinitionFamily::Text => InitialBuildProgress::text(upper_bound),
    })
}

/// Captures the inclusive authoritative property-row boundary for a BUILD.
pub(crate) async fn capture_source_upper_bound(
    reader: &(impl DbReadOps + Sync),
    scope: DataScope,
    element_kind: IndexElementKind,
) -> Result<IndexCursor> {
    let metadata = match element_kind {
        IndexElementKind::Node => MetadataKey::next_node_id_key(),
        IndexElementKind::Edge => MetadataKey::next_edge_id_key(),
    };
    let watermark_key = DataKey::Global {
        kind: GlobalKeyKind::Metadata(metadata),
    }
    .to_bytes();
    let exclusive_id = reader
        .get(watermark_key)
        .await?
        .map(|bytes| IdAllocationWatermarkValue::decode(&bytes))
        .transpose()?
        .map_or(0, IdAllocationWatermarkValue::exclusive_id);
    let inclusive_id = exclusive_id.saturating_sub(1);
    let key = match element_kind {
        IndexElementKind::Node => DataKey::Data {
            scope,
            kind: DataKeyKind::NodeProperty(NodePropertyKey::new(inclusive_id)),
        }
        .to_bytes(),
        IndexElementKind::Edge => DataKey::Data {
            scope,
            kind: DataKeyKind::EdgePropertyById(EdgePropertyByIdKey::new(inclusive_id)),
        }
        .to_bytes(),
    };
    IndexCursor::try_new(key).map_err(|error| HelixDbError::InvariantViolation(error.to_string()))
}

/// Drops an active index, aborts a building index, or converges on the exact
/// existing cleanup operation.
pub(crate) async fn drop_index_operation(
    db: &Db,
    scope: DataScope,
    expected_definition: &ValidatedDynamicIndexDefinition,
) -> Result<IndexDdlReceipt> {
    let execution_control = execution_control::ExecutionControl::unlimited();
    drop_index_operation_with_control(db, scope, expected_definition, &execution_control).await
}

/// Drops one request-owned family at its exact durable commit boundary.
pub(crate) async fn drop_index_operation_with_control(
    db: &Db,
    scope: DataScope,
    expected_definition: &ValidatedDynamicIndexDefinition,
    execution_control: &execution_control::ExecutionControl,
) -> Result<IndexDdlReceipt> {
    execution_control.check()?;
    let identity = expected_definition.identity();
    failpoints::trip(IndexOutboxFailpoint::DdlEnqueueBefore)?;
    let transaction = db.begin(IsolationLevel::SerializableSnapshot)?;
    let index_key = outbox::scoped_index_key_for_identity(scope, &identity);
    let Some(index_value) = transaction.get(&index_key).await? else {
        return Err(HelixDbError::IndexNotFound(format!("{identity:?}")));
    };
    let index = decode_index_record(&index_value)?;
    if index.identity() != &identity {
        return Err(corruption("canonical index key/value identity mismatch"));
    }
    classify_existing_definition(&index, expected_definition)?;
    match index.state() {
        IndexStateV2::Building {
            build_operation_id, ..
        } => {
            let operation = linked_operation(&transaction, scope, &index).await?;
            if operation.operation_id() != *build_operation_id {
                return Err(corruption("building operation link changed"));
            }
            let next_index = index.transition(IndexStateTransition::BeginAbort)?;
            let next_operation = operation
                .begin_abort(next_index.revision())
                .map_err(|error| HelixDbError::InvariantViolation(error.to_string()))?;
            let pointer = outbox::pointer_for(scope, &next_operation);
            outbox::validate_link(scope, &next_index, &next_operation, Some(&pointer))?;
            Mutation::put(&transaction, index_key, encode_index_record(&next_index))?;
            Mutation::put(
                &transaction,
                outbox::scoped_operation_key(scope, operation.operation_id()),
                encode_operation_record(&next_operation),
            )?;
            Mutation::put(
                &transaction,
                outbox::global_operation_key(operation.operation_id()),
                encode_metadata_value(&IndexV2MetadataValue::OperationQueuePointer(pointer)),
            )?;
            failpoints::trip(IndexOutboxFailpoint::DdlEnqueueAfterStaging)?;
            transaction
                .commit()
                .await
                .map_err(HelixDbError::from_storage_commit)?;
            Ok(IndexDdlReceipt::ExistingOperation {
                operation_id: *build_operation_id,
            })
        }
        IndexStateV2::Active { physical, .. } => {
            linked_operation(&transaction, scope, &index).await?;
            let family = operation_family(index.definition().family());
            let operation_id =
                super::repository::allocate_operation_id(&transaction, scope).await?;
            let next_index = index.transition(IndexStateTransition::BeginDrop {
                drop_operation_id: operation_id,
            })?;
            let operation = IndexOperationRecord::try_new(
                operation_id,
                index.index_id(),
                identity.clone(),
                physical.generation(),
                next_index.revision(),
                IndexOperationRevision::initial(),
                IndexOperationKind::Drop,
                family,
                initial_cleanup(family),
                0,
                IndexOperationExecutionState::Queued {
                    not_before_unix_millis: None,
                },
            )
            .map_err(|error| HelixDbError::InvariantViolation(error.to_string()))?;
            outbox::stage_operation(
                &transaction,
                scope,
                ExpectedCanonicalRevision::Exact(index.revision()),
                &next_index,
                &operation,
            )
            .await?;
            failpoints::trip(IndexOutboxFailpoint::DdlEnqueueAfterStaging)?;
            transaction
                .commit()
                .await
                .map_err(HelixDbError::from_storage_commit)?;
            Ok(IndexDdlReceipt::Accepted {
                operation_id,
                index_id: index.index_id(),
                generation: physical.generation(),
            })
        }
        IndexStateV2::Aborting {
            build_operation_id, ..
        } => {
            linked_operation(&transaction, scope, &index).await?;
            Ok(IndexDdlReceipt::ExistingOperation {
                operation_id: *build_operation_id,
            })
        }
        IndexStateV2::Dropping {
            drop_operation_id, ..
        } => {
            linked_operation(&transaction, scope, &index).await?;
            Ok(IndexDdlReceipt::ExistingOperation {
                operation_id: *drop_operation_id,
            })
        }
        IndexStateV2::Dropped { .. } => Err(HelixDbError::IndexNotFound(format!("{identity:?}"))),
    }
}

fn classify_existing_definition(
    existing: &IndexRecordV2,
    requested: &ValidatedDynamicIndexDefinition,
) -> Result<()> {
    let Some(differing_fields) =
        NonEmptyDefinitionDifferences::between(existing.definition(), requested)
    else {
        return Ok(());
    };
    Err(HelixDbError::IndexDefinitionConflict {
        existing: Box::new(existing.definition().clone()),
        requested: Box::new(requested.clone()),
        differing_fields,
    })
}

async fn linked_operation(
    transaction: &DbTransaction,
    scope: DataScope,
    index: &IndexRecordV2,
) -> Result<IndexOperationRecord> {
    let operation_id = match index.state() {
        IndexStateV2::Building {
            build_operation_id, ..
        }
        | IndexStateV2::Aborting {
            build_operation_id, ..
        } => *build_operation_id,
        IndexStateV2::Active {
            completed_build_operation_id,
            ..
        } => *completed_build_operation_id,
        IndexStateV2::Dropping {
            drop_operation_id, ..
        } => *drop_operation_id,
        IndexStateV2::Dropped {
            completed_operation_id,
            ..
        } => *completed_operation_id,
    };
    let operation_key = outbox::scoped_operation_key(scope, operation_id);
    let Some(operation_value) = transaction.get(operation_key).await? else {
        return Err(corruption("canonical index retained operation is missing"));
    };
    let operation = decode_operation_record(&operation_value)?;
    let pointer = transaction
        .get(outbox::global_operation_key(operation_id))
        .await?
        .map(|value| decode_metadata_value(&value))
        .transpose()?
        .map(|value| match value {
            IndexV2MetadataValue::OperationQueuePointer(pointer) => Ok(pointer),
            IndexV2MetadataValue::StorageVersion(_)
            | IndexV2MetadataValue::LogicalIndexIdWatermark(_)
            | IndexV2MetadataValue::VectorPhysicalIdWatermark(_)
            | IndexV2MetadataValue::LegacyVectorPhysicalReservation(_)
            | IndexV2MetadataValue::TextCompactionPointer(_)
            | IndexV2MetadataValue::DroppedGeneration(_) => Err(corruption(
                "operation pointer key contains the wrong value kind",
            )),
        })
        .transpose()?;
    outbox::validate_link(scope, index, &operation, pointer.as_ref())?;
    Ok(operation)
}

async fn physical_generation(
    transaction: &DbTransaction,
    definition: &ValidatedDynamicIndexDefinition,
    generation: IndexGenerationId,
    vector_physical: VectorPhysicalSelection,
) -> Result<PhysicalGeneration> {
    Ok(match definition {
        ValidatedDynamicIndexDefinition::Secondary(_) => {
            PhysicalGeneration::Secondary { generation }
        }
        ValidatedDynamicIndexDefinition::Vector(definition) => {
            let layout = match (definition.tenant_property(), vector_physical) {
                (Some(_), VectorPhysicalSelection::Allocate) => {
                    super::VectorPhysicalLayout::Partitioned
                }
                (None, VectorPhysicalSelection::Allocate) => {
                    super::VectorPhysicalLayout::Unpartitioned {
                        physical_index_id: super::repository::allocate_vector_physical_id(
                            transaction,
                        )
                        .await?,
                    }
                }
                (None, VectorPhysicalSelection::AdoptLegacy(physical_index_id)) => {
                    super::VectorPhysicalLayout::Unpartitioned { physical_index_id }
                }
                (Some(_), VectorPhysicalSelection::AdoptLegacy(_)) => {
                    return Err(HelixDbError::InvariantViolation(
                        "tenant-partitioned vector definition cannot adopt one legacy namespace"
                            .to_string(),
                    ));
                }
            };
            PhysicalGeneration::Vector {
                generation,
                layout,
                descriptor: VectorGenerationDescriptor::for_definition(definition),
            }
        }
        ValidatedDynamicIndexDefinition::Text(_)
        | ValidatedDynamicIndexDefinition::Substring(_) => PhysicalGeneration::Text { generation },
    })
}

const fn operation_family(family: IndexDefinitionFamily) -> IndexOperationFamily {
    match family {
        IndexDefinitionFamily::Secondary => IndexOperationFamily::Secondary,
        IndexDefinitionFamily::Vector => IndexOperationFamily::Vector,
        IndexDefinitionFamily::Text => IndexOperationFamily::Text,
    }
}

fn initial_cleanup(family: IndexOperationFamily) -> IndexOperationProgress {
    match family {
        IndexOperationFamily::Secondary => IndexOperationProgress::SecondaryCleanup(
            SecondaryCleanupProgress::DeleteEntries(PrefixScanProgress {
                cursor: None,
                counters: OperationCounters::default(),
            }),
        ),
        IndexOperationFamily::Vector => IndexOperationProgress::VectorCleanup(
            VectorCleanupProgress::RetireCache(NoCursorProgress::default()),
        ),
        IndexOperationFamily::Text => IndexOperationProgress::TextCleanup(
            TextCleanupProgress::DeleteMetadata(PrefixScanProgress {
                cursor: None,
                counters: OperationCounters::default(),
            }),
        ),
    }
}

fn corruption(reason: impl Into<String>) -> HelixDbError {
    HelixDbError::IndexCatalogCorruption(reason.into())
}

#[cfg(test)]
mod tests;
