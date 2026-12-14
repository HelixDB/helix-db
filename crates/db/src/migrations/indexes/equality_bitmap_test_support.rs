//! Inverse fixtures that rebuild V2/V3 equality storage for compatibility tests.

use super::*;
use crate::encoding::v2::keys::SecondaryEntryKey;
use crate::encoding::v2::values::{decode_metadata_value, encode_secondary_entry};
use crate::index_lifecycle::IndexElementKind;

/// Adds legacy non-unique equality rows and publishes an exact V2/V3 fixture.
///
/// This inverse exists only for storage-version compatibility tests. Existing
/// bitmaps remain as a valid partial-migration state so already-open current
/// readers stay correct. The caller must quiesce every write before invoking it.
pub(crate) async fn make_legacy_equality_fixture(db: &Db, version: u16) -> Result<()> {
    if !matches!(version, 2 | 3) {
        return Err(HelixDbError::Config(format!(
            "legacy equality fixture version must be 2 or 3, got {version}"
        )));
    }
    let marker = db
        .get(
            ManagedIndexKey::Global {
                kind: GlobalKey::StorageVersion,
            }
            .to_bytes(),
        )
        .await?
        .ok_or_else(|| corruption("legacy fixture source has no storage version"))?;
    let IndexV2MetadataValue::StorageVersion(source_version) = decode_metadata_value(&marker)?
    else {
        return Err(corruption(
            "legacy fixture source has a non-version storage marker",
        ));
    };
    let target_version = IndexStorageVersion::new(version)?;
    if source_version < IndexStorageVersion::OPERATION_QUEUES && source_version != target_version {
        return Err(corruption(
            "legacy fixture source must have equality bitmaps or already be at the requested version",
        ));
    }

    // Before the label identity copy every label row is hash-keyed.
    if source_version >= IndexStorageVersion::LABEL_COPY {
        super::super::label_identity::make_legacy_label_fixture(db).await?;
    }
    let catalog = discover_catalog(db).await?;
    if !catalog.building.is_empty() {
        return Err(corruption(
            "legacy equality fixture cannot contain a building equality generation",
        ));
    }
    for generation in &catalog.active {
        copy_bitmap_generation_to_legacy_entries(db, generation).await?;
    }

    let transaction = db.begin(IsolationLevel::SerializableSnapshot)?;
    transaction.delete(Bytes::from_static(
        b"\xFFkv_migration_ready:index_storage_v4_cleanup",
    ))?;
    transaction.put(
        ManagedIndexKey::Global {
            kind: GlobalKey::StorageVersion,
        }
        .to_bytes(),
        encode_metadata_value(&IndexV2MetadataValue::StorageVersion(target_version)),
    )?;
    transaction.commit().await?;
    Ok(())
}

async fn copy_bitmap_generation_to_legacy_entries(
    db: &Db,
    generation: &EqualityGeneration,
) -> Result<()> {
    let mut rows = db.scan_prefix(bitmap_prefix(generation), ..).await?;
    while let Some(row) = rows.next().await? {
        let ManagedIndexKey::Data {
            scope,
            kind: ScopedKey::SecondaryEqualityBitmap(key),
        } = ManagedIndexKey::parse_from_slice(generation.scope, &row.key)?
        else {
            return Err(corruption("V4 equality prefix yielded another key kind"));
        };
        if scope != generation.scope
            || key.index_id != generation.index_id
            || key.generation != generation.generation
            || key.element_kind != generation.definition.element_kind()
        {
            return Err(corruption("V4 equality row escaped its fixture generation"));
        }
        let lane = match key.element_kind {
            IndexElementKind::Node => SecondaryEntryLane::NodeEquality,
            IndexElementKind::Edge => SecondaryEntryLane::EdgeEquality,
        };
        let ids = SecondaryEqualityBitmapValue::decode(&row.value)?.into_ids();
        if ids.is_empty() {
            return Err(corruption("V4 equality fixture bitmap must not be empty"));
        }
        let mut ids = ids.into_iter();
        loop {
            let batch = ids.by_ref().take(MIGRATION_BATCH_SIZE).collect::<Vec<_>>();
            if batch.is_empty() {
                break;
            }
            let transaction = db.begin(IsolationLevel::SerializableSnapshot)?;
            for entity_id in batch {
                let entity_id = index_lifecycle::IndexEntityId::new(entity_id);
                transaction.put(
                    ManagedIndexKey::Data {
                        scope: generation.scope,
                        kind: ScopedKey::SecondaryEntry(SecondaryEntryKey::try_new(
                            generation.index_id,
                            generation.generation,
                            lane,
                            CanonicalSecondaryValue::Equality(key.value.clone()),
                            Some(entity_id),
                        )?),
                    }
                    .to_bytes(),
                    encode_secondary_entry(&index_lifecycle::work::SecondaryEntryValue {
                        index_id: generation.index_id,
                        generation: generation.generation,
                        lane,
                        entity_id,
                    }),
                )?;
            }
            transaction.commit().await?;
        }
    }
    Ok(())
}
