//! Fixtures the vector lifecycle driver's contracts share.
//!
//! They build, validate, activate and clean up vector indexes against raw
//! SlateDB databases through the production outbox claim and step entry
//! points. Every fixture row uses the current key and value codecs; no row
//! family or encoding is introduced.

use std::num::{NonZeroU64, NonZeroUsize};

use bytes::Bytes;
use slatedb::object_store::memory::InMemory;

use super::rows::{generation_prefix, scoped_index_key};
use super::*;
use crate::config::{SearchIndexBackfillLimits, VectorIndexDefinition};
use crate::encoding::property::property_value::PropertyValue;
use crate::encoding::property::Property;
use crate::encoding::v2::keys::{
    DataKey, DataKeyKind, IndexEntity, IndexEntityStateKey, NodePropertyKey, ScopedKey,
};
use crate::encoding::v2::values::{
    decode_index_record, decode_partition_mapping, encode_build_delta,
};
use crate::error::HelixDbError;
use crate::index_lifecycle::lifecycle::{create_index_operation, InitialBuildProgress};
use crate::index_lifecycle::outbox::{
    claim_operation, execute_claimed_step, observe_operation_pointer, ClaimPermission,
    CommittedOperationStep, OperationPointerObservation,
};
use crate::index_lifecycle::work::CoalescedBuildDeltaValue;
use crate::index_lifecycle::{
    dropped, ClaimSequence, IndexCursor, IndexDdlReceipt, IndexElementKind, IndexEntityId,
    IndexGenerationId, IndexId, IndexOperationId, IndexScopeGates, ValidatedVectorIndexDefinition,
    VectorPhysicalIndexId, WriterEpoch,
};
use crate::migrations::startup::bootstrap_writer;
use crate::search::vector::{SimHasherRegistry, VectorCacheRegistry, VectorDistanceMetric};

pub(super) const NOW_MILLIS: u64 = 1;

pub(super) async fn test_db(name: &str) -> Db {
    let db = Db::builder(name, Arc::new(InMemory::new()))
        .with_merge_operator(Arc::new(crate::merge_operator::HelixMergeOperator::new()))
        .with_settings(slatedb::Settings {
            flush_interval: Some(std::time::Duration::from_millis(1)),
            ..slatedb::Settings::default()
        })
        .build()
        .await
        .expect("vector driver test database opens");
    bootstrap_writer(&db)
        .await
        .expect("vector driver test database bootstraps V2 metadata");
    db
}

pub(super) fn driver() -> VectorIndexDriver {
    VectorIndexDriver::new(
        Arc::new(IndexScopeGates::default()),
        Arc::new(VectorCacheRegistry::default()),
        Arc::new(SimHasherRegistry::default()),
    )
}

pub(super) fn definition(tenant_property: Option<&str>) -> ValidatedDynamicIndexDefinition {
    let runtime = VectorIndexDefinition::new_node(
        "Document",
        "embedding",
        3,
        VectorDistanceMetric::Euclidean,
    )
    .expect("vector definition validates");
    let runtime = match tenant_property {
        Some(tenant_property) => runtime
            .with_tenant_property(tenant_property)
            .expect("tenant property validates"),
        None => runtime,
    };
    ValidatedDynamicIndexDefinition::Vector(
        ValidatedVectorIndexDefinition::try_from_runtime(&runtime)
            .expect("V2 vector definition validates"),
    )
}

pub(super) fn properties(vector: [f32; 3], tenant: Option<i64>) -> Vec<Property> {
    let mut properties = vec![
        Property::new("$label", PropertyValue::String("Document".to_string())),
        Property::new("embedding", PropertyValue::F32Array(vector.to_vec())),
    ];
    if let Some(tenant) = tenant {
        properties.push(Property::new("account_id", PropertyValue::I64(tenant)));
    }
    properties
}

pub(super) fn source_key(scope: DataScope, entity_id: u64) -> Bytes {
    DataKey::Data {
        scope,
        kind: DataKeyKind::NodeProperty(NodePropertyKey::new(entity_id)),
    }
    .to_bytes()
}

pub(super) fn source_cursor(scope: DataScope, entity_id: u64) -> IndexCursor {
    IndexCursor::try_new(source_key(scope, entity_id)).expect("source key is a valid cursor")
}

pub(super) async fn put_source(db: &Db, scope: DataScope, entity_id: u64, properties: &[Property]) {
    crate::index_lifecycle::label_source::testing::put_source_row(
        db,
        scope,
        IndexElementKind::Node,
        entity_id,
        properties,
    )
    .await;
}

pub(super) async fn create_build(
    db: &Db,
    scope: DataScope,
    definition: &ValidatedDynamicIndexDefinition,
    upper_entity_id: u64,
) -> (IndexOperationId, IndexId, IndexGenerationId) {
    let receipt = create_index_operation(
        db,
        scope,
        definition.clone(),
        helix_planner::ir::IndexCreateMode::ErrorIfExists,
        InitialBuildProgress::vector(source_cursor(scope, upper_entity_id)),
    )
    .await
    .expect("vector build is enqueued");
    let IndexDdlReceipt::Accepted {
        operation_id,
        index_id,
        generation,
    } = receipt
    else {
        panic!("new vector definition must enqueue a build");
    };
    (operation_id, index_id, generation)
}

pub(super) async fn drive_one(
    db: &Db,
    driver: &dyn IndexOperationDriver,
    operation_id: IndexOperationId,
    claim_sequence: &mut u64,
    limits: SearchIndexBatchLimits,
) -> CommittedOperationStep {
    try_drive_one(db, driver, operation_id, claim_sequence, limits)
        .await
        .expect("vector step commits")
}

/// Claims `operation_id` and runs one step, which may fail.
pub(super) async fn try_drive_one(
    db: &Db,
    driver: &dyn IndexOperationDriver,
    operation_id: IndexOperationId,
    claim_sequence: &mut u64,
    limits: SearchIndexBatchLimits,
) -> Result<CommittedOperationStep> {
    let writer_epoch = WriterEpoch::from_bytes([0x6B; 16]).expect("writer epoch is non-nil");
    let observation = observe_operation_pointer(db, operation_id, writer_epoch, NOW_MILLIS)
        .await
        .expect("vector operation pointer is readable");
    let OperationPointerObservation::Eligible(eligible) = observation else {
        panic!("queued vector operation must be eligible: {observation:?}");
    };
    let sequence = ClaimSequence::new(*claim_sequence).expect("claim sequence is non-zero");
    *claim_sequence = claim_sequence
        .checked_add(1)
        .expect("claim sequence remains bounded");
    let claimed = claim_operation(
        db,
        &eligible,
        writer_epoch,
        sequence,
        NOW_MILLIS,
        ClaimPermission::Normal,
    )
    .await
    .expect("vector claim succeeds")
    .expect("vector revision is claimable");
    execute_claimed_step(db, &claimed, driver, limits, NOW_MILLIS).await
}

pub(super) async fn drive_to_terminal(
    db: &Db,
    driver: &VectorIndexDriver,
    operation_id: IndexOperationId,
    claim_sequence: &mut u64,
) -> CommittedOperationStep {
    for _ in 0..64 {
        let step = drive_one(
            db,
            driver,
            operation_id,
            claim_sequence,
            SearchIndexBackfillLimits::default().batch(),
        )
        .await;
        if step != CommittedOperationStep::Progressed {
            return step;
        }
    }
    panic!("vector operation exceeded bounded test checkpoints")
}

pub(super) async fn read_index(
    db: &Db,
    scope: DataScope,
    definition: &ValidatedDynamicIndexDefinition,
) -> IndexRecordV2 {
    let key = scoped_index_key(scope, ScopedKey::index_record(definition.identity()));
    let value = db
        .get(key)
        .await
        .expect("canonical vector index is readable")
        .expect("canonical vector index exists");
    decode_index_record(&value).expect("canonical vector index decodes")
}

pub(super) async fn read_operation(
    db: &Db,
    scope: DataScope,
    operation_id: IndexOperationId,
) -> IndexOperationRecord {
    let value = db
        .get(crate::index_lifecycle::outbox::scoped_operation_key(
            scope,
            operation_id,
        ))
        .await
        .expect("vector operation is readable")
        .expect("vector operation exists");
    crate::encoding::v2::values::decode_operation_record(&value).expect("vector operation decodes")
}

pub(super) async fn mapping_values(
    db: &Db,
    scope: DataScope,
    index_id: IndexId,
    generation: IndexGenerationId,
) -> Vec<crate::index_lifecycle::work::VectorPartitionMappingValue> {
    let prefix = generation_prefix(
        scope,
        RecordKind::VectorPartitionMapping,
        index_id,
        generation,
    );
    let mut rows = db
        .scan_prefix(prefix, ..)
        .await
        .expect("vector mappings are readable");
    let mut values = Vec::new();
    while let Some(row) = rows.next().await.expect("vector mapping row is readable") {
        let value = decode_partition_mapping(&row.value).expect("vector mapping value decodes");
        values.push(value);
    }
    values
}

pub(super) const METADATA_OF_ANOTHER_CONTRACT: &str =
    "physical vector metadata disagrees with canonical descriptor";

/// Whether `result` is the catalog corruption `reason`.
pub(super) fn is_corruption<T>(result: &Result<T>, reason: &str) -> bool {
    matches!(result, Err(HelixDbError::IndexCatalogCorruption(message)) if message == reason)
}

/// Batch limits with every ceiling explicit; the single-vector ceiling
/// equals the output-byte ceiling.
pub(super) fn batch_limits(
    max_entities: usize,
    max_input_bytes: u64,
    max_output_operations: u64,
    max_output_bytes: u64,
) -> SearchIndexBatchLimits {
    SearchIndexBatchLimits::try_new(
        NonZeroUsize::new(max_entities).expect("entity limit is positive"),
        NonZeroU64::new(max_input_bytes).expect("input limit is positive"),
        NonZeroU64::new(max_output_operations).expect("operation limit is positive"),
        NonZeroU64::new(max_output_bytes).expect("output limit is positive"),
        NonZeroU64::new(max_output_bytes).expect("vector output limit is positive"),
    )
    .expect("fixture batch limits validate")
}

/// Runs one cleanup step of `operation` through `transaction` without
/// committing it.
pub(super) async fn cleanup_result(
    transaction: &DbTransaction,
    operation: &IndexOperationRecord,
    record: &IndexRecordV2,
    definition: &ValidatedDynamicIndexDefinition,
    progress: VectorCleanupProgress,
    aborting: bool,
    limits: SearchIndexBatchLimits,
) -> Result<IndexOperationStepResult> {
    let ValidatedDynamicIndexDefinition::Vector(definition) = definition else {
        unreachable!("fixture definition is vector");
    };
    step_cleanup::<vector::distance::Euclidean>(
        transaction,
        DataScope::LegacyUnscoped,
        operation,
        record,
        definition,
        &progress,
        None,
        CleanupEnd::of(aborting),
        limits,
        &VectorCacheRegistry::default(),
    )
    .await
    .map(|step| step.result)
}

/// Returns the keys of every row under `prefix`.
pub(super) async fn prefix_keys(
    read: &(impl slatedb::DbReadOps + Sync),
    prefix: Bytes,
) -> Vec<Bytes> {
    let mut rows = read
        .scan_prefix(&prefix, ..)
        .await
        .expect("fixture prefix is readable");
    let mut keys = Vec::new();
    while let Some(row) = rows.next().await.expect("fixture row is readable") {
        keys.push(row.key);
    }
    keys
}

/// Returns the stored key and value bytes of every row under `prefix`.
pub(super) async fn prefix_rows(db: &Db, prefix: Bytes) -> Vec<(Bytes, u64)> {
    let mut rows = db
        .scan_prefix(&prefix, ..)
        .await
        .expect("fixture prefix is readable");
    let mut sized = Vec::new();
    while let Some(row) = rows.next().await.expect("fixture row is readable") {
        let bytes = (row.key.len() + row.value.len()) as u64;
        sized.push((row.key, bytes));
    }
    sized
}

/// Writes one build delta of `entry`'s generation, as a build leaves behind
/// for a write it has not applied.
pub(super) async fn put_build_delta(db: &Db, entry: dropped::DroppedGeneration) {
    let entity = IndexEntity {
        kind: IndexElementKind::Node,
        id: IndexEntityId::new(2),
    };
    db.put(
        scoped_index_key(
            DataScope::LegacyUnscoped,
            ScopedKey::BuildDelta(IndexEntityStateKey {
                index_id: entry.index_id,
                generation: entry.generation,
                entity,
            }),
        ),
        encode_build_delta(&CoalescedBuildDeltaValue {
            index_id: entry.index_id,
            generation: entry.generation,
            entity_kind: entity.kind,
            entity_id: entity.id,
            state: crate::index_lifecycle::work::CoalescedBuildDeltaState::Marker,
        }),
    )
    .await
    .expect("fixture build delta is written");
}

/// Returns the keys of every vector row keyed by `entry`'s generation.
pub(super) async fn generation_keys(db: &Db, entry: dropped::DroppedGeneration) -> Vec<Bytes> {
    let mut keys = Vec::new();
    for kind in [RecordKind::BuildDelta, RecordKind::AppliedState] {
        keys.extend(
            prefix_keys(
                db,
                ScopedKey::generation_prefix(kind, entry.index_id, entry.generation),
            )
            .await,
        );
    }
    keys
}

pub(super) fn metadata_key(scope: DataScope, physical_index_id: VectorPhysicalIndexId) -> Bytes {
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
    .to_bytes()
}
