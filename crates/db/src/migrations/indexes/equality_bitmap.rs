//! Blocking V3-to-V4 managed-index migration.
//!
//! The V3 marker remains authoritative while tenant envelopes and Active
//! equality generations are rebuilt and verified. Publication is one final
//! marker write; V3 rows are deleted only afterward, so every committed prefix
//! is restart-safe.

use std::collections::BTreeMap;
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::Mutex;

use bytes::Bytes;
use roaring::RoaringTreemap;
use slatedb::{Db, IsolationLevel};

use crate::encoding::property::decode_properties;
use crate::encoding::v2::keys::scope::DataScope;
#[cfg(test)]
use crate::encoding::v2::keys::scope::TenantId;
use crate::encoding::v2::keys::{
    CanonicalSecondaryValue, GlobalKey, IndexEntity, ManagedIndexKey, RecordKind, ScopedKey,
    SecondaryEntryLane, SecondaryEqualityBitmapKey,
};
use crate::encoding::v2::values::{
    decode_index_record, decode_operation_record, encode_metadata_value, encode_operation_record,
    SecondaryEqualityBitmapValue,
};
use crate::error::{HelixDbError, Result};

use crate::index_lifecycle::{
    self, IndexOperationExecutionState, IndexOperationProgress, IndexOperationRecord, IndexStateV2,
    IndexStorageVersion, IndexV2MetadataValue, OperationCounters, OperationQueuePointerValue,
    PhysicalGeneration, SecondaryBuildProgress, SecondaryBuildStage, SourceScanProgress,
    ValidatedDynamicIndexDefinition, ValidatedSecondaryIndexDefinition,
};
#[cfg(test)]
use crate::migrations::tenant::envelope as tenant_envelope_migration;
use crate::transaction::Mutation;

const MIGRATION_BATCH_SIZE: usize = 256;

#[derive(Debug, Clone)]
struct EqualityGeneration {
    scope: DataScope,
    definition: ValidatedSecondaryIndexDefinition,
    index_id: index_lifecycle::IndexId,
    generation: index_lifecycle::IndexGenerationId,
}

#[derive(Debug, Clone)]
struct BuildingEqualityGeneration {
    generation: EqualityGeneration,
    operation_id: index_lifecycle::IndexOperationId,
}

#[derive(Debug, Default)]
struct MigrationCatalog {
    active: Vec<EqualityGeneration>,
    building: Vec<BuildingEqualityGeneration>,
}

/// Stable restart boundaries spanning every durable migration phase.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum EqualityBitmapMigrationFailpoint {
    InitializationBefore,
    InitializationAfter,
    BatchBefore,
    BatchAfter,
    VerificationBefore,
    VerificationAfter,
    PublicationBefore,
    PublicationAfter,
    CleanupBefore,
    CleanupAfter,
}

impl EqualityBitmapMigrationFailpoint {
    #[cfg(test)]
    const ALL: [Self; 10] = [
        Self::InitializationBefore,
        Self::InitializationAfter,
        Self::BatchBefore,
        Self::BatchAfter,
        Self::VerificationBefore,
        Self::VerificationAfter,
        Self::PublicationBefore,
        Self::PublicationAfter,
        Self::CleanupBefore,
        Self::CleanupAfter,
    ];

    const fn as_str(self) -> &'static str {
        match self {
            Self::InitializationBefore => "initialization_before",
            Self::InitializationAfter => "initialization_after",
            Self::BatchBefore => "batch_before",
            Self::BatchAfter => "batch_after",
            Self::VerificationBefore => "verification_before",
            Self::VerificationAfter => "verification_after",
            Self::PublicationBefore => "publication_before",
            Self::PublicationAfter => "publication_after",
            Self::CleanupBefore => "cleanup_before",
            Self::CleanupAfter => "cleanup_after",
        }
    }
}

static INJECTED_FAILPOINT: Mutex<Option<EqualityBitmapMigrationFailpoint>> = Mutex::new(None);
static FAILPOINT_TRIGGERED: AtomicBool = AtomicBool::new(false);

#[cfg(test)]
fn inject_once(failpoint: EqualityBitmapMigrationFailpoint) -> Result<()> {
    let mut injected = INJECTED_FAILPOINT.lock().map_err(|_| {
        HelixDbError::InvariantViolation(
            "equality bitmap migration failpoint mutex was poisoned".to_string(),
        )
    })?;
    *injected = Some(failpoint);
    FAILPOINT_TRIGGERED.store(false, Ordering::SeqCst);
    Ok(())
}

#[cfg(test)]
fn was_triggered() -> bool {
    FAILPOINT_TRIGGERED.load(Ordering::SeqCst)
}

fn trip(failpoint: EqualityBitmapMigrationFailpoint) -> Result<()> {
    let mut injected = INJECTED_FAILPOINT.lock().map_err(|_| {
        HelixDbError::InvariantViolation(
            "equality bitmap migration failpoint mutex was poisoned".to_string(),
        )
    })?;
    if *injected == Some(failpoint) {
        *injected = None;
        FAILPOINT_TRIGGERED.store(true, Ordering::SeqCst);
        return Err(injected_error(failpoint));
    }
    drop(injected);

    if std::env::var("HELIX_EQUALITY_BITMAP_MIGRATION_FAILPOINT").as_deref()
        != Ok(failpoint.as_str())
    {
        return Ok(());
    }
    if std::env::var("HELIX_EQUALITY_BITMAP_MIGRATION_FAIL_ACTION").as_deref() == Ok("abort") {
        std::process::abort();
    }
    Err(injected_error(failpoint))
}

fn injected_error(failpoint: EqualityBitmapMigrationFailpoint) -> HelixDbError {
    HelixDbError::InvariantViolation(format!(
        "injected equality bitmap migration failpoint {}",
        failpoint.as_str()
    ))
}

pub(crate) async fn migrate_v3_to_v4(db: &Db) -> Result<()> {
    trip(EqualityBitmapMigrationFailpoint::InitializationBefore)?;
    let catalog = discover_catalog(db).await?;
    trip(EqualityBitmapMigrationFailpoint::InitializationAfter)?;

    for generation in &catalog.active {
        rebuild_active_generation(db, generation).await?;
    }
    for generation in &catalog.building {
        restart_building_generation(db, generation).await?;
    }

    trip(EqualityBitmapMigrationFailpoint::VerificationBefore)?;
    trip(EqualityBitmapMigrationFailpoint::VerificationAfter)?;

    trip(EqualityBitmapMigrationFailpoint::PublicationBefore)?;
    let transaction = db.begin(IsolationLevel::SerializableSnapshot)?;
    // The label identity migration moves the version on later in the writer
    // open, and its background copy publishes the current version once it has
    // moved this store's hash-keyed label rows.
    Mutation::put(
        &transaction,
        ManagedIndexKey::Global {
            kind: GlobalKey::StorageVersion,
        }
        .to_bytes(),
        encode_metadata_value(&IndexV2MetadataValue::StorageVersion(
            IndexStorageVersion::OPERATION_QUEUES,
        )),
    )?;
    transaction.commit().await?;
    trip(EqualityBitmapMigrationFailpoint::PublicationAfter)?;

    cleanup_v3_nonunique_equality_rows(db).await
}

pub(crate) async fn cleanup_v3_nonunique_equality_rows(db: &Db) -> Result<()> {
    trip(EqualityBitmapMigrationFailpoint::CleanupBefore)?;
    clear_all_v3_nonunique_equality_rows(db).await?;
    trip(EqualityBitmapMigrationFailpoint::CleanupAfter)?;
    verify_v3_equality_absent_and_publish_cleanup(db).await
}

#[cfg(test)]
#[path = "equality_bitmap_test_support.rs"]
mod test_support;
#[cfg(test)]
pub(crate) use test_support::make_legacy_equality_fixture;

async fn discover_catalog(db: &Db) -> Result<MigrationCatalog> {
    let mut catalog = MigrationCatalog::default();
    let mut rows = db.scan(..).await?;
    while let Some(row) = rows.next().await? {
        let candidates = index_record_candidates(&row.key)?;
        if candidates.is_empty() {
            continue;
        }
        let record = decode_index_record(&row.value)?;
        let mut matching = candidates.into_iter().filter_map(|(scope, kind)| {
            let ScopedKey::IndexRecord(key) = kind else {
                return None;
            };
            (key.identity == *record.identity()).then_some((scope, key))
        });
        let Some((scope, _)) = matching.next() else {
            return Err(corruption(
                "index-record migration key/value identities disagree",
            ));
        };
        if matching.next().is_some() {
            return Err(corruption(
                "index-record migration key has ambiguous physical scope",
            ));
        }
        let ValidatedDynamicIndexDefinition::Secondary(definition) = record.definition() else {
            continue;
        };
        if !index_lifecycle::secondary::definition_uses_equality_bitmap(definition) {
            continue;
        }
        let generation = EqualityGeneration {
            scope,
            definition: definition.clone(),
            index_id: record.index_id(),
            generation: record.state().generation(),
        };
        match record.state() {
            IndexStateV2::Active {
                physical: PhysicalGeneration::Secondary { .. },
                ..
            } => catalog.active.push(generation),
            IndexStateV2::Building {
                physical: PhysicalGeneration::Secondary { .. },
                build_operation_id,
            } => catalog.building.push(BuildingEqualityGeneration {
                generation,
                operation_id: *build_operation_id,
            }),
            IndexStateV2::Aborting { .. }
            | IndexStateV2::Dropping { .. }
            | IndexStateV2::Dropped { .. } => {}
            IndexStateV2::Active { .. } | IndexStateV2::Building { .. } => {
                return Err(corruption(
                    "secondary equality record owns another physical family",
                ));
            }
        }
    }
    Ok(catalog)
}

fn index_record_candidates(key: &[u8]) -> Result<Vec<(DataScope, ScopedKey)>> {
    let Ok(ManagedIndexKey::Data { scope, kind }) = ManagedIndexKey::parse_data_from_slice(key)
    else {
        return Ok(Vec::new());
    };
    if matches!(kind, ScopedKey::IndexRecord(_)) {
        Ok(vec![(scope, kind)])
    } else {
        Ok(Vec::new())
    }
}

async fn rebuild_active_generation(db: &Db, generation: &EqualityGeneration) -> Result<()> {
    clear_prefix(db, &bitmap_prefix(generation)).await?;
    let source_prefix = index_lifecycle::secondary::source_prefix(
        generation.scope,
        generation.definition.element_kind(),
    );
    let mut rows = db.scan_prefix(source_prefix, ..).await?;
    loop {
        let mut additions = BTreeMap::<Bytes, RoaringTreemap>::new();
        let mut source_rows = 0;
        while source_rows < MIGRATION_BATCH_SIZE {
            let Some(row) = rows.next().await? else {
                break;
            };
            source_rows += 1;
            let Some(entity_id) = index_lifecycle::secondary::source_entity(
                generation.scope,
                generation.definition.element_kind(),
                &row.key,
            )?
            else {
                continue;
            };
            let Some(key) = authoritative_bitmap_key(generation, &row.value)? else {
                continue;
            };
            additions.entry(key).or_default().insert(entity_id.get());
        }
        if source_rows == 0 {
            break;
        }
        if additions.is_empty() {
            continue;
        }

        trip(EqualityBitmapMigrationFailpoint::BatchBefore)?;
        let transaction = db.begin(IsolationLevel::SerializableSnapshot)?;
        for (key, ids) in additions {
            transaction.merge(key, SecondaryEqualityBitmapValue::new(ids).encode())?;
        }
        transaction.commit().await?;
        trip(EqualityBitmapMigrationFailpoint::BatchAfter)?;
    }

    trip(EqualityBitmapMigrationFailpoint::VerificationBefore)?;
    verify_graph_to_bitmaps(db, generation).await?;
    verify_bitmaps_to_graph(db, generation).await?;
    trip(EqualityBitmapMigrationFailpoint::VerificationAfter)
}

async fn verify_graph_to_bitmaps(db: &Db, generation: &EqualityGeneration) -> Result<()> {
    let source_prefix = index_lifecycle::secondary::source_prefix(
        generation.scope,
        generation.definition.element_kind(),
    );
    let mut rows = db.scan_prefix(source_prefix, ..).await?;
    loop {
        let mut expected = BTreeMap::<Bytes, RoaringTreemap>::new();
        let mut source_rows = 0;
        while source_rows < MIGRATION_BATCH_SIZE {
            let Some(row) = rows.next().await? else {
                break;
            };
            source_rows += 1;
            let Some(entity_id) = index_lifecycle::secondary::source_entity(
                generation.scope,
                generation.definition.element_kind(),
                &row.key,
            )?
            else {
                continue;
            };
            let Some(key) = authoritative_bitmap_key(generation, &row.value)? else {
                continue;
            };
            expected.entry(key).or_default().insert(entity_id.get());
        }
        if source_rows == 0 {
            return Ok(());
        }
        if expected.is_empty() {
            continue;
        }

        let keys = expected.keys().cloned().collect::<Vec<_>>();
        let values = db.multi_get(&keys).await?;
        for ((_, expected_ids), value) in expected.into_iter().zip(values) {
            let Some(value) = value else {
                return Err(corruption(
                    "authoritative graph value is absent from V4 equality bitmaps",
                ));
            };
            let actual = SecondaryEqualityBitmapValue::decode(&value)?.into_ids();
            if !expected_ids.is_subset(&actual) {
                return Err(corruption(
                    "authoritative graph membership is absent from a V4 equality bitmap",
                ));
            }
        }
    }
}

async fn verify_bitmaps_to_graph(db: &Db, generation: &EqualityGeneration) -> Result<()> {
    let prefix = bitmap_prefix(generation);
    let mut rows = db.scan_prefix(prefix, ..).await?;
    while let Some(row) = rows.next().await? {
        let ManagedIndexKey::Data {
            kind: ScopedKey::SecondaryEqualityBitmap(key),
            ..
        } = ManagedIndexKey::parse_from_slice(generation.scope, &row.key)?
        else {
            return Err(corruption("V4 equality prefix yielded another key kind"));
        };
        if key.index_id != generation.index_id
            || key.generation != generation.generation
            || key.element_kind != generation.definition.element_kind()
        {
            return Err(corruption("V4 equality row escaped its generation prefix"));
        }
        let actual = SecondaryEqualityBitmapValue::decode(&row.value)?.into_ids();
        if actual.is_empty() {
            return Err(corruption("V4 equality bitmap must not be empty"));
        }
        let mut entity_ids = actual.iter();
        loop {
            let batch = entity_ids
                .by_ref()
                .take(MIGRATION_BATCH_SIZE)
                .map(index_lifecycle::IndexEntityId::new)
                .collect::<Vec<_>>();
            if batch.is_empty() {
                break;
            }
            let property_keys = batch
                .iter()
                .map(|entity_id| {
                    index_lifecycle::secondary::authoritative_property_key(
                        generation.scope,
                        IndexEntity {
                            kind: generation.definition.element_kind(),
                            id: *entity_id,
                        },
                    )
                })
                .collect::<Vec<_>>();
            let properties = db.multi_get(&property_keys).await?;
            for (_, properties) in batch.into_iter().zip(properties) {
                let Some(properties) = properties else {
                    return Err(corruption(
                        "V4 equality bitmap contains an absent graph entity",
                    ));
                };
                let expected = authoritative_bitmap_key(generation, &properties)?;
                if expected.as_ref() != Some(&row.key) {
                    return Err(corruption(
                        "V4 equality bitmap member differs from authoritative graph state",
                    ));
                }
            }
        }
    }
    Ok(())
}

fn authoritative_bitmap_key(
    generation: &EqualityGeneration,
    properties: &[u8],
) -> Result<Option<Bytes>> {
    let properties = decode_properties(properties)?;
    let canonical =
        index_lifecycle::secondary::canonical_value(&generation.definition, &properties)
            .map_err(|_| corruption("authoritative equality value cannot be indexed"))?;
    match canonical {
        Some(CanonicalSecondaryValue::Equality(value)) => Ok(Some(
            ManagedIndexKey::Data {
                scope: generation.scope,
                kind: ScopedKey::SecondaryEqualityBitmap(SecondaryEqualityBitmapKey::try_new(
                    generation.index_id,
                    generation.generation,
                    generation.definition.element_kind(),
                    value,
                )?),
            }
            .to_bytes(),
        )),
        Some(CanonicalSecondaryValue::Range(_)) => Err(corruption(
            "authoritative equality generation produced a range value",
        )),
        None => Ok(None),
    }
}

async fn restart_building_generation(db: &Db, building: &BuildingEqualityGeneration) -> Result<()> {
    for prefix in [
        ManagedIndexKey::data_prefix(
            building.generation.scope,
            ScopedKey::generation_prefix(
                RecordKind::SecondaryEntry,
                building.generation.index_id,
                building.generation.generation,
            ),
        ),
        bitmap_prefix(&building.generation),
        ManagedIndexKey::data_prefix(
            building.generation.scope,
            ScopedKey::generation_prefix(
                RecordKind::BuildDelta,
                building.generation.index_id,
                building.generation.generation,
            ),
        ),
        ManagedIndexKey::data_prefix(
            building.generation.scope,
            ScopedKey::generation_prefix(
                RecordKind::AppliedState,
                building.generation.index_id,
                building.generation.generation,
            ),
        ),
    ] {
        clear_prefix(db, &prefix).await?;
    }

    let upper_bound = index_lifecycle::lifecycle::capture_source_upper_bound(
        db,
        building.generation.scope,
        building.generation.definition.element_kind(),
    )
    .await?;
    let operation_key = ManagedIndexKey::Data {
        scope: building.generation.scope,
        kind: ScopedKey::operation(building.operation_id),
    }
    .to_bytes();
    let transaction = db.begin(IsolationLevel::SerializableSnapshot)?;
    let operation_bytes = transaction.get(&operation_key).await?;
    let Some(operation_bytes) = operation_bytes else {
        return Err(corruption(
            "Building equality generation has no lifecycle operation",
        ));
    };
    let operation = decode_operation_record(&operation_bytes)?;
    if operation.operation_id() != building.operation_id
        || operation.index_id() != building.generation.index_id
        || operation.generation() != building.generation.generation
    {
        return Err(corruption(
            "Building equality generation operation ownership mismatch",
        ));
    }
    let restarted = IndexOperationRecord::try_new(
        operation.operation_id(),
        operation.index_id(),
        operation.identity().clone(),
        operation.generation(),
        operation.index_record_revision(),
        operation.operation_revision().checked_next()?,
        operation.kind(),
        operation.family(),
        IndexOperationProgress::SecondaryBuild(SecondaryBuildProgress::Constructing(
            SecondaryBuildStage::Scan(SourceScanProgress {
                inclusive_upper_bound: upper_bound,
                cursor: None,
                counters: OperationCounters::default(),
            }),
        )),
        operation.attempt(),
        IndexOperationExecutionState::Queued {
            not_before_unix_millis: None,
        },
    )
    .map_err(|error| corruption(&error.to_string()))?;
    Mutation::put(
        &transaction,
        operation_key,
        encode_operation_record(&restarted),
    )?;
    Mutation::put(
        &transaction,
        ManagedIndexKey::Global {
            kind: GlobalKey::OperationPointer(building.operation_id),
        }
        .to_bytes(),
        encode_metadata_value(&IndexV2MetadataValue::OperationQueuePointer(
            OperationQueuePointerValue {
                scope: building.generation.scope,
                index_id: building.generation.index_id,
                generation: building.generation.generation,
                record_revision: restarted.operation_revision(),
            },
        )),
    )?;
    transaction.commit().await?;
    Ok(())
}

async fn clear_prefix(db: &Db, prefix: &Bytes) -> Result<()> {
    loop {
        let transaction = db.begin(IsolationLevel::SerializableSnapshot)?;
        let mut rows = transaction.scan_prefix(prefix, ..).await?;
        let mut keys = Vec::with_capacity(MIGRATION_BATCH_SIZE);
        while keys.len() < MIGRATION_BATCH_SIZE {
            let Some(row) = rows.next().await? else {
                break;
            };
            keys.push(row.key);
        }
        if keys.is_empty() {
            transaction.rollback();
            return Ok(());
        }
        for key in keys {
            transaction.delete(key)?;
        }
        trip(EqualityBitmapMigrationFailpoint::BatchBefore)?;
        transaction.commit().await?;
        trip(EqualityBitmapMigrationFailpoint::BatchAfter)?;
    }
}

async fn clear_all_v3_nonunique_equality_rows(db: &Db) -> Result<()> {
    let mut rows = db.scan(..).await?;
    let mut keys = Vec::with_capacity(MIGRATION_BATCH_SIZE);
    while let Some(row) = rows.next().await? {
        if !is_v3_nonunique_equality_key(&row.key) {
            continue;
        }
        keys.push(row.key);
        if keys.len() == MIGRATION_BATCH_SIZE {
            delete_v3_equality_keys(db, core::mem::take(&mut keys)).await?;
        }
    }
    if !keys.is_empty() {
        delete_v3_equality_keys(db, keys).await?;
    }
    Ok(())
}

async fn delete_v3_equality_keys(db: &Db, keys: Vec<Bytes>) -> Result<()> {
    let transaction = db.begin(IsolationLevel::SerializableSnapshot)?;
    for key in keys {
        transaction.delete(key)?;
    }
    trip(EqualityBitmapMigrationFailpoint::BatchBefore)?;
    transaction.commit().await?;
    trip(EqualityBitmapMigrationFailpoint::BatchAfter)
}

async fn verify_v3_equality_absent_and_publish_cleanup(db: &Db) -> Result<()> {
    let transaction = db.begin(IsolationLevel::SerializableSnapshot)?;
    let mut rows = transaction.scan(..).await?;
    while let Some(row) = rows.next().await? {
        if is_v3_nonunique_equality_key(&row.key) {
            return Err(corruption(
                "V3 non-unique equality row remained after global cleanup",
            ));
        }
    }
    crate::migrations::stage_index_storage_v4_cleanup_ready(&transaction)?;
    transaction.commit().await?;
    Ok(())
}

fn is_v3_nonunique_equality_key(key: &[u8]) -> bool {
    let Ok(ManagedIndexKey::Data {
        kind: ScopedKey::SecondaryEntry(entry),
        ..
    }) = ManagedIndexKey::parse_data_from_slice(key)
    else {
        return false;
    };
    matches!(
        entry.lane(),
        SecondaryEntryLane::NodeEquality | SecondaryEntryLane::EdgeEquality
    ) && entry.entity_id().is_some()
}

fn bitmap_prefix(generation: &EqualityGeneration) -> Bytes {
    ManagedIndexKey::data_prefix(
        generation.scope,
        ScopedKey::secondary_equality_bitmap_prefix(
            generation.index_id,
            generation.generation,
            generation.definition.element_kind(),
        ),
    )
}

fn corruption(message: &str) -> HelixDbError {
    HelixDbError::IndexCatalogCorruption(message.to_string())
}

#[cfg(test)]
mod tests;
