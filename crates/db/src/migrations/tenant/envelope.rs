//! Blocking migration from `[tenant_id][logical_key]` to
//! `[0xFD][tenant_id][logical_key]`.
//!
//! The readiness marker is published only after every typed legacy tenant key
//! has an identical typed destination and every source has been removed. The
//! phases are deliberately idempotent so writer startup can resume after any
//! interrupted commit.

use bytes::{BufMut, Bytes};
use slatedb::{Db, IsolationLevel};

use crate::encoding::v2::keys::scope::DataScope;
#[cfg(test)]
use crate::encoding::v2::keys::scope::{TenantId, TENANT_ID_LEN, TENANT_KEY_PREFIX};
use crate::encoding::v2::keys::DataKeyKind;
use crate::encoding::v2::keys::{GlobalKey, ScopedKey, STORAGE_KEY_MAX_LEN};
use crate::encoding::v2::legacy::label_hash;
use crate::encoding::v2::legacy::tenant_envelope::LegacyTenantEnvelope;
use crate::encoding::v2::values::{
    decode_applied_state, decode_build_artifact, decode_build_delta, decode_corpus_statistics,
    decode_index_record, decode_manifest_page, decode_manifest_root, decode_operation_record,
    decode_partition_mapping, decode_secondary_entry, decode_statistics_entity,
    decode_term_statistics, decode_text_entity_state, encode_operation_record,
    SecondaryEqualityBitmapValue,
};
use crate::error::{HelixDbError, Result, SecondaryIndexValueError};

use crate::index_lifecycle::IndexCursor;

const MIGRATION_BATCH_SIZE: usize = 256;

#[derive(Debug, Clone)]
enum TenantLogicalKey {
    Graph,
    Managed(ScopedKey),
}

#[derive(Debug)]
struct TenantKeyMigrationRow {
    source_key: Bytes,
    destination_key: Bytes,
    destination_value: Bytes,
}

/// Migrates every typed tenant-owned key before any other writer bootstrap.
pub(crate) async fn migrate_all_tenant_keys(db: &Db) -> Result<()> {
    if crate::migrations::tenant_key_envelope_ready(db).await? {
        return Ok(());
    }

    let legacy_rows = copy_legacy_tenant_keys(db).await?;
    verify_legacy_tenant_keys(db).await?;
    // Copied rows are not validated, and membership deltas are staged without
    // reading their row. Flushing the copies before any writer runs keeps a
    // legacy row that does not decode out of the memtable a later delta lands
    // in, so it can never fail a memtable flush; reads of it fail closed. The
    // flush precedes cleanup: until cleanup commits, a restart finds the
    // legacy rows again and flushes again. A database without legacy rows
    // skips it.
    if legacy_rows {
        db.flush_with_options(slatedb::config::FlushOptions {
            flush_type: slatedb::config::FlushType::MemTable,
        })
        .await?;
    }
    cleanup_legacy_tenant_keys(db).await?;
    publish_completion(db).await
}

/// Copies every legacy row and reports whether any exists, copied by this
/// run or an interrupted earlier one.
async fn copy_legacy_tenant_keys(db: &Db) -> Result<bool> {
    let mut rows = db.scan(..).await?;
    let mut batch = Vec::with_capacity(MIGRATION_BATCH_SIZE);
    let mut found = false;
    while let Some(row) = rows.next().await? {
        let Some(row) = migration_row(row.key, row.value)? else {
            continue;
        };
        found = true;
        batch.push(row);
        if batch.len() == MIGRATION_BATCH_SIZE {
            copy_batch(db, core::mem::take(&mut batch)).await?;
        }
    }
    if !batch.is_empty() {
        copy_batch(db, batch).await?;
    }
    Ok(found)
}

async fn copy_batch(db: &Db, batch: Vec<TenantKeyMigrationRow>) -> Result<()> {
    let transaction = db.begin(IsolationLevel::SerializableSnapshot)?;
    let destination_keys = batch
        .iter()
        .map(|row| row.destination_key.clone())
        .collect::<Vec<_>>();
    let destination_values = transaction.multi_get(&destination_keys).await?;
    let mut changed = false;
    for (row, destination) in batch.into_iter().zip(destination_values) {
        match destination {
            Some(destination) if destination == row.destination_value => {}
            Some(_) => {
                return Err(corruption(
                    "tenant key destination conflicts with its legacy source",
                ));
            }
            None => {
                // Legacy rows are copied verbatim. Readers and the merge
                // operator accept the trailing bytes older built-in bitmaps
                // carry; refusing a row here would fail every startup retry.
                #[allow(clippy::disallowed_methods)]
                transaction.put(row.destination_key, row.destination_value)?;
                changed = true;
            }
        }
    }
    if changed {
        transaction.commit().await?;
    } else {
        transaction.rollback();
    }
    Ok(())
}

async fn verify_legacy_tenant_keys(db: &Db) -> Result<()> {
    let mut rows = db.scan(..).await?;
    let mut batch = Vec::with_capacity(MIGRATION_BATCH_SIZE);
    while let Some(row) = rows.next().await? {
        let Some(row) = migration_row(row.key, row.value)? else {
            continue;
        };
        batch.push(row);
        if batch.len() == MIGRATION_BATCH_SIZE {
            verify_batch(db, core::mem::take(&mut batch)).await?;
        }
    }
    if !batch.is_empty() {
        verify_batch(db, batch).await?;
    }
    Ok(())
}

async fn verify_batch(db: &Db, batch: Vec<TenantKeyMigrationRow>) -> Result<()> {
    let destination_keys = batch
        .iter()
        .map(|row| row.destination_key.clone())
        .collect::<Vec<_>>();
    let destination_values = db.multi_get(&destination_keys).await?;
    if batch
        .into_iter()
        .zip(destination_values)
        .any(|(row, destination)| destination.as_ref() != Some(&row.destination_value))
    {
        return Err(corruption(
            "tenant key destination differs from its legacy source",
        ));
    }
    Ok(())
}

async fn cleanup_legacy_tenant_keys(db: &Db) -> Result<()> {
    let mut rows = db.scan(..).await?;
    let mut batch = Vec::with_capacity(MIGRATION_BATCH_SIZE);
    while let Some(row) = rows.next().await? {
        let Some(row) = migration_row(row.key, row.value)? else {
            continue;
        };
        batch.push(row);
        if batch.len() == MIGRATION_BATCH_SIZE {
            cleanup_batch(db, core::mem::take(&mut batch)).await?;
        }
    }
    if !batch.is_empty() {
        cleanup_batch(db, batch).await?;
    }
    Ok(())
}

async fn cleanup_batch(db: &Db, batch: Vec<TenantKeyMigrationRow>) -> Result<()> {
    let transaction = db.begin(IsolationLevel::SerializableSnapshot)?;
    let destination_keys = batch
        .iter()
        .map(|row| row.destination_key.clone())
        .collect::<Vec<_>>();
    let destination_values = transaction.multi_get(&destination_keys).await?;
    for (row, destination) in batch.into_iter().zip(destination_values) {
        if destination.as_ref() != Some(&row.destination_value) {
            return Err(corruption(
                "tenant key cleanup observed an unverified destination",
            ));
        }
        transaction.delete(row.source_key)?;
    }
    transaction.commit().await?;
    Ok(())
}

async fn publish_completion(db: &Db) -> Result<()> {
    let transaction = db.begin(IsolationLevel::SerializableSnapshot)?;
    let mut rows = transaction.scan(..).await?;
    while let Some(row) = rows.next().await? {
        if migration_row(row.key, row.value)?.is_some() {
            return Err(corruption(
                "legacy tenant key remained when publishing migration readiness",
            ));
        }
    }
    crate::migrations::stage_tenant_key_envelope_ready(&transaction)?;
    transaction.commit().await?;
    Ok(())
}

fn migration_row(key: Bytes, value: Bytes) -> Result<Option<TenantKeyMigrationRow>> {
    if current_key_is_typed(&key) {
        return Ok(None);
    }
    let Some(envelope) = LegacyTenantEnvelope::parse_candidate(&key) else {
        return Ok(None);
    };
    let Some(kind) = parse_logical_key(envelope.logical_key(), &value)? else {
        return Ok(None);
    };
    let tenant = envelope.tenant();
    let scope = DataScope::Tenant(tenant);
    let destination_value = migrate_legacy_value(scope, &kind, value)?;
    let mut destination_key = Vec::with_capacity(core::mem::size_of::<u8>() + key.len());
    scope.encode_key_prefix(&mut destination_key);
    destination_key.put_slice(envelope.logical_key());
    // The envelope is one byte longer than the legacy tenant prefix, so an
    // index key already at the storage limit cannot move.
    if destination_key.len() > STORAGE_KEY_MAX_LEN {
        return Err(SecondaryIndexValueError::EncodedKeyTooLarge {
            encoded_len: destination_key.len(),
            maximum: STORAGE_KEY_MAX_LEN,
        }
        .into());
    }
    Ok(Some(TenantKeyMigrationRow {
        source_key: key,
        destination_key: Bytes::from(destination_key),
        destination_value,
    }))
}

/// Returns whether one markerless row needs the blocking tenant-envelope rewrite.
pub(crate) fn legacy_key_requires_migration(key: Bytes, value: Bytes) -> Result<bool> {
    Ok(migration_row(key, value)?.is_some())
}

fn current_key_is_typed(key: &[u8]) -> bool {
    if GlobalKey::parse_from_slice(key).is_ok() {
        return true;
    }
    if let Some((_, logical)) = DataScope::strip_tenant_envelope(key)
        && parse_logical_key_without_value(logical)
    {
        return true;
    }
    parse_logical_key_without_value(key)
}

fn parse_logical_key(logical: &[u8], value: &[u8]) -> Result<Option<TenantLogicalKey>> {
    if let Ok(kind) = ScopedKey::parse_from_slice(logical) {
        validate_managed_value(&kind, value)?;
        return Ok(Some(TenantLogicalKey::Managed(kind)));
    }
    if DataKeyKind::parse_from_slice(logical).is_ok() || label_hash::is_retired_label_key(logical) {
        return Ok(Some(TenantLogicalKey::Graph));
    }
    Ok(None)
}

fn validate_managed_value(kind: &ScopedKey, value: &[u8]) -> Result<()> {
    match kind {
        ScopedKey::IndexRecord(_) => {
            let _ = decode_index_record(value)?;
        }
        ScopedKey::Operation(_) => {
            let _ = decode_operation_record(value)?;
        }
        ScopedKey::BuildDelta(_) => {
            let _ = decode_build_delta(value)?;
        }
        ScopedKey::AppliedState(_) => {
            let _ = decode_applied_state(value)?;
        }
        ScopedKey::SecondaryEntry(key) => {
            let _ = decode_secondary_entry(key.lane(), value)?;
        }
        ScopedKey::SecondaryEqualityBitmap(_) => {
            let _ = SecondaryEqualityBitmapValue::decode(value)?;
        }
        ScopedKey::TextManifestRoot(_) => {
            let _ = decode_manifest_root(value)?;
        }
        ScopedKey::TextManifestPage(_) => {
            let _ = decode_manifest_page(value)?;
        }
        ScopedKey::TextBuildArtifact(_) => {
            let _ = decode_build_artifact(value)?;
        }
        ScopedKey::TextEntityState(_) => {
            let _ = decode_text_entity_state(value)?;
        }
        ScopedKey::VectorPartitionMapping(_) => {
            let _ = decode_partition_mapping(value)?;
        }
        ScopedKey::TextCorpusStatistics(_) => {
            let _ = decode_corpus_statistics(value)?;
        }
        ScopedKey::TextTermStatistics(_) => {
            let _ = decode_term_statistics(value)?;
        }
        ScopedKey::TextStatisticsEntity(_) => {
            let _ = decode_statistics_entity(value)?;
        }
        ScopedKey::IndexOperationQueue(_) => {
            let _ = crate::encoding::v2::values::indexes::operation_queue::OperationQueue::decode(
                value,
            )?;
        }
        ScopedKey::IndexOperationRow(_) => {
            let _ = crate::encoding::v2::values::indexes::operation_queue::QueueRow::decode(value)?;
        }
    }
    Ok(())
}

fn migrate_legacy_value(scope: DataScope, kind: &TenantLogicalKey, value: Bytes) -> Result<Bytes> {
    let TenantLogicalKey::Managed(ScopedKey::Operation(_)) = kind else {
        return Ok(value);
    };
    let operation = decode_operation_record(&value)?;
    let mut changed = false;
    let migrated = operation.try_map_cursors(|cursor| {
        let migrated = migrate_legacy_cursor(scope, cursor)?;
        changed |= &migrated != cursor;
        Ok::<IndexCursor, HelixDbError>(migrated)
    })?;
    if changed {
        Ok(encode_operation_record(&migrated))
    } else {
        Ok(value)
    }
}

fn migrate_legacy_cursor(scope: DataScope, cursor: &IndexCursor) -> Result<IndexCursor> {
    if GlobalKey::parse_from_slice(cursor.as_bytes()).is_ok() {
        return Ok(cursor.clone());
    }
    if let Some((cursor_tenant, logical)) = DataScope::strip_tenant_envelope(cursor.as_bytes())
        && scope == DataScope::Tenant(cursor_tenant)
        && parse_logical_key_without_value(logical)
    {
        return Ok(cursor.clone());
    }
    let DataScope::Tenant(tenant) = scope else {
        return Err(corruption("legacy tenant cursor has an unscoped owner"));
    };
    let bytes = cursor.as_bytes();
    let Some(envelope) = LegacyTenantEnvelope::parse_candidate(bytes) else {
        return Err(corruption("legacy tenant cursor is not a typed tenant key"));
    };
    if envelope.tenant() != tenant || !parse_logical_key_without_value(envelope.logical_key()) {
        return Err(corruption("legacy tenant cursor is not a typed tenant key"));
    }
    let mut migrated = Vec::with_capacity(core::mem::size_of::<u8>() + bytes.len());
    scope.encode_key_prefix(&mut migrated);
    migrated.put_slice(envelope.logical_key());
    IndexCursor::try_new(Bytes::from(migrated)).map_err(|error| corruption(&error.to_string()))
}

/// Whether `logical` is a typed key. Retired hash label rows count: no live
/// key kind parses them, but they are graph rows until the label identity
/// cleanup deletes them, so a tenant's must move with it and an unscoped one
/// must not be read as a legacy tenant envelope.
fn parse_logical_key_without_value(logical: &[u8]) -> bool {
    ScopedKey::parse_from_slice(logical).is_ok()
        || DataKeyKind::parse_from_slice(logical).is_ok()
        || label_hash::is_retired_label_key(logical)
}

#[cfg(test)]
pub(crate) fn legacy_data_key(scope: DataScope, kind: ScopedKey) -> Bytes {
    let mut logical = Vec::with_capacity(kind.encoded_len());
    kind.encode_into(&mut logical);
    match scope {
        DataScope::LegacyUnscoped => Bytes::from(logical),
        DataScope::Tenant(tenant) => {
            crate::encoding::v2::legacy::tenant_envelope::encode_for_contract(tenant, &logical)
        }
    }
}

fn corruption(message: &str) -> HelixDbError {
    HelixDbError::IndexCatalogCorruption(message.to_string())
}

#[cfg(test)]
mod tests;
