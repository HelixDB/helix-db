//! Typed lifecycle rows of a vector generation, and the error adapters the
//! vector driver, planner and publication share.
//!
//! Applied-state, build-delta and partition-mapping rows are read and written
//! here through the typed `encoding/v2` codecs; no row layout is defined here.

use bytes::Bytes;
use slatedb::DbTransaction;

use crate::encoding::v2::keys::scope::DataScope;
use crate::encoding::v2::keys::ManagedIndexKey as IndexKey;
use crate::encoding::v2::keys::{IndexEntity, IndexEntityStateKey, RecordKind, ScopedKey};
use crate::encoding::v2::values::{
    decode_applied_state, decode_build_delta, decode_index_record, decode_partition_mapping,
    encode_applied_state,
};
use crate::error::{HelixDbError, Result};
use crate::index_lifecycle::work::{
    AppliedEntityStateValue, AppliedFamilyState, CoalescedBuildDeltaValue,
};
use crate::index_lifecycle::{
    IndexCursor, IndexElementKind, IndexEntityId, IndexGenerationId, IndexId, IndexOperationRecord,
    IndexRecordV2, TextPartition,
};
use crate::transaction::Mutation;

/// Returns the applied-state key of `entity_id` in one build generation, and
/// the value that records it in `partition`.
pub(super) fn applied_row(
    scope: DataScope,
    index_id: IndexId,
    generation: IndexGenerationId,
    entity_kind: IndexElementKind,
    entity_id: IndexEntityId,
    partition: TextPartition,
) -> (Bytes, Bytes) {
    let key = applied_key(scope, index_id, generation, entity_kind, entity_id);
    let value = encode_applied_state(&AppliedEntityStateValue {
        index_id,
        generation,
        entity_kind,
        entity_id,
        state: AppliedFamilyState::Vector(Some(partition)),
    });
    (key, value)
}

/// Stages the applied-state row that records `entity_id` in `partition`.
pub(super) fn stage_applied(
    transaction: &DbTransaction,
    scope: DataScope,
    operation: &IndexOperationRecord,
    entity_kind: IndexElementKind,
    entity_id: IndexEntityId,
    partition: TextPartition,
) -> Result<()> {
    let (key, value) = applied_row(
        scope,
        operation.index_id(),
        operation.generation(),
        entity_kind,
        entity_id,
        partition,
    );
    Mutation::put(transaction, key, value)?;
    Ok(())
}

pub(super) async fn load_applied(
    transaction: &DbTransaction,
    scope: DataScope,
    index_id: IndexId,
    generation: IndexGenerationId,
    entity_kind: IndexElementKind,
    entity_id: IndexEntityId,
) -> Result<Option<TextPartition>> {
    let key = applied_key(scope, index_id, generation, entity_kind, entity_id);
    let Some(value) = transaction.get(&key).await? else {
        return Ok(None);
    };
    let (_, applied) = decode_applied(scope, &key, &value)?;
    if applied.index_id != index_id
        || applied.generation != generation
        || applied.entity_kind != entity_kind
        || applied.entity_id != entity_id
    {
        return Err(corruption("vector applied-state key/value mismatch"));
    }
    let AppliedFamilyState::Vector(partition) = applied.state else {
        return Err(corruption(
            "vector generation contains another applied family",
        ));
    };
    Ok(partition)
}

pub(super) fn applied_key(
    scope: DataScope,
    index_id: IndexId,
    generation: IndexGenerationId,
    entity_kind: IndexElementKind,
    entity_id: IndexEntityId,
) -> Bytes {
    scoped_index_key(
        scope,
        ScopedKey::AppliedState(IndexEntityStateKey {
            index_id,
            generation,
            entity: IndexEntity {
                kind: entity_kind,
                id: entity_id,
            },
        }),
    )
}

pub(super) fn decode_delta(
    scope: DataScope,
    key: &[u8],
    value: &[u8],
) -> Result<(IndexEntity, CoalescedBuildDeltaValue)> {
    let IndexKey::Data {
        kind: ScopedKey::BuildDelta(key),
        ..
    } = IndexKey::parse_from_slice(scope, key)?
    else {
        return Err(corruption("build-delta prefix yielded another key kind"));
    };
    let value = crate::index_lifecycle::expect_typed_value(
        decode_build_delta(value),
        "build-delta key contains another value kind",
    )?;
    if key.index_id != value.index_id
        || key.generation != value.generation
        || key.entity.kind != value.entity_kind
        || key.entity.id != value.entity_id
    {
        return Err(corruption("build-delta key/value mismatch"));
    }
    Ok((key.entity, value))
}

pub(super) fn decode_applied(
    scope: DataScope,
    key: &[u8],
    value: &[u8],
) -> Result<(IndexEntity, AppliedEntityStateValue)> {
    let IndexKey::Data {
        kind: ScopedKey::AppliedState(key),
        ..
    } = IndexKey::parse_from_slice(scope, key)?
    else {
        return Err(corruption("applied-state prefix yielded another key kind"));
    };
    let value = crate::index_lifecycle::expect_typed_value(
        decode_applied_state(value),
        "applied-state key contains another value kind",
    )?;
    if key.index_id != value.index_id
        || key.generation != value.generation
        || key.entity.kind != value.entity_kind
        || key.entity.id != value.entity_id
    {
        return Err(corruption("applied-state key/value mismatch"));
    }
    Ok((key.entity, value))
}

pub(super) fn decode_mapping(
    scope: DataScope,
    key: &[u8],
    value: &[u8],
    operation: &IndexOperationRecord,
) -> Result<crate::index_lifecycle::work::VectorPartitionMappingValue> {
    let IndexKey::Data {
        kind: ScopedKey::VectorPartitionMapping(key),
        ..
    } = IndexKey::parse_from_slice(scope, key)?
    else {
        return Err(corruption("vector mapping prefix yielded another key kind"));
    };
    let value = crate::index_lifecycle::expect_typed_value(
        decode_partition_mapping(value),
        "vector partition mapping key contains another value kind",
    )?;
    if key.index_id != operation.index_id()
        || key.generation != operation.generation()
        || value.index_id != operation.index_id()
        || value.generation != operation.generation()
        || key.partition != value.partition.fingerprint()
    {
        return Err(corruption("vector mapping key/value ownership mismatch"));
    }
    Ok(value)
}

pub(super) async fn load_operation_index(
    transaction: &DbTransaction,
    scope: DataScope,
    operation: &IndexOperationRecord,
) -> Result<IndexRecordV2> {
    let key = scoped_index_key(scope, ScopedKey::index_record(operation.identity().clone()));
    let Some(value) = transaction.get(key).await? else {
        return Err(corruption("vector operation has no canonical index"));
    };
    let record = decode_index_record(&value)?;
    if record.index_id() != operation.index_id()
        || record.identity() != operation.identity()
        || record.revision() != operation.index_record_revision()
        || record.state().generation() != operation.generation()
    {
        return Err(corruption("vector operation/canonical record mismatch"));
    }
    Ok(record)
}

pub(super) async fn generation_has_rows(
    read: &(impl slatedb::DbReadOps + Sync),
    scope: DataScope,
    kind: RecordKind,
    index_id: IndexId,
    generation: IndexGenerationId,
) -> Result<bool> {
    let prefix = generation_prefix(scope, kind, index_id, generation);
    let mut rows = read.scan_prefix(prefix, ..).await?;
    Ok(rows.next().await?.is_some())
}

pub(super) fn generation_prefix(
    scope: DataScope,
    kind: RecordKind,
    index_id: IndexId,
    generation: IndexGenerationId,
) -> Bytes {
    IndexKey::data_prefix(
        scope,
        ScopedKey::generation_prefix(kind, index_id, generation),
    )
}

pub(super) fn cursor_suffix(prefix: &Bytes, cursor: Option<&IndexCursor>) -> Result<Option<Bytes>> {
    let Some(cursor) = cursor else {
        return Ok(None);
    };
    let Some(suffix) = cursor.as_bytes().strip_prefix(prefix.as_ref()) else {
        return Err(corruption("vector cursor is outside its exact scan prefix"));
    };
    Ok(Some(Bytes::copy_from_slice(suffix)))
}

pub(super) fn scoped_index_key(scope: DataScope, key: ScopedKey) -> Bytes {
    IndexKey::Data { scope, kind: key }.to_bytes()
}

pub(super) fn checked_add(left: u64, right: u64, name: &'static str) -> Result<u64> {
    left.checked_add(right)
        .ok_or_else(|| corruption(format!("vector {name} overflowed")))
}

pub(super) fn measurement_error(error: impl std::fmt::Display) -> HelixDbError {
    corruption(format!("vector write measurement failed: {error}"))
}

pub(super) fn corruption(message: impl Into<String>) -> HelixDbError {
    HelixDbError::IndexCatalogCorruption(message.into())
}

pub(super) fn operation_error(
    error: crate::index_lifecycle::IndexOperationModelError,
) -> HelixDbError {
    HelixDbError::InvariantViolation(error.to_string())
}

#[cfg(test)]
#[path = "../../../../tests/unit/vector_driver/rows.rs"]
mod tests;
