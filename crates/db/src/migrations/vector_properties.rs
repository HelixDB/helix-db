//! Authoritative legacy vector-property materialization.
//!
//! The pinned pre-V2 writer stored indexed embeddings only in HNSW and removed
//! them from graph property rows. This blocking migration restores those
//! embeddings with the existing graph property codec before V2 can adopt,
//! rebuild, or retire the legacy physical source. Runtime lifecycle code can
//! therefore depend on one authoritative graph representation and needs no
//! legacy HNSW fallback.

use std::collections::{BTreeMap, BTreeSet};

use bytes::Bytes;
use slatedb::{DbReadOps, DbTransaction};

use crate::config;
use crate::encoding::keys::scope::DataScope;
use crate::encoding::property::{self, Property};
use crate::encoding::v1::keys::{DataKeyKind, EdgePropertyByIdKey, Key, KeyPrefix};
use crate::error::{HelixDbError, Result};
use crate::index_lifecycle::{IndexElementKind, ValidatedDynamicIndexDefinition};
use crate::search;
use crate::search::vector::{self, VectorIndex};
use crate::transaction::Mutation;

use super::{
    scan_bounds_for_prefix, LegacyDynamicIndexCatalogEntry, LegacyDynamicIndexDefinition,
    MigrationBatch, MigrationJob, MigrationJobState, MigrationResumeKey, MigrationStage,
};

/// Immutable definitions needed to hydrate one exclusive migration run.
///
/// Grouping by element kind and label prevents each graph row from scanning
/// unrelated definitions. The catalog is rebuilt after a crash and remains
/// immutable until materialization completes.
pub(super) struct LegacyVectorPropertyCatalog {
    by_scope: BTreeMap<
        (IndexElementKind, String),
        Vec<crate::index_lifecycle::ValidatedVectorIndexDefinition>,
    >,
}

impl LegacyVectorPropertyCatalog {
    /// Loads and validates every persisted legacy vector definition once.
    pub(super) async fn load(
        read: &(impl DbReadOps + Send + Sync),
        scope: DataScope,
    ) -> Result<Self> {
        let mut by_scope = BTreeMap::<
            (IndexElementKind, String),
            Vec<crate::index_lifecycle::ValidatedVectorIndexDefinition>,
        >::new();
        let mut identities = BTreeSet::new();
        for row in super::load_legacy_definition_rows(read, scope).await? {
            let LegacyDynamicIndexCatalogEntry::Definition(legacy) = row.entry else {
                continue;
            };
            if legacy.key() != row.identity {
                return Err(HelixDbError::IndexCatalogCorruption(
                    "legacy vector materialization found a key/value identity mismatch".to_string(),
                ));
            }
            let LegacyDynamicIndexDefinition::Vector(_) = &legacy else {
                continue;
            };
            let ValidatedDynamicIndexDefinition::Vector(definition) = legacy.into_validated()?
            else {
                unreachable!("legacy vector definition validates as vector")
            };
            if !identities.insert(definition.identity()) {
                return Err(HelixDbError::IndexCatalogCorruption(
                    "duplicate legacy vector identity during property materialization".to_string(),
                ));
            }
            by_scope
                .entry((
                    definition.element_kind(),
                    definition.label().as_str().to_string(),
                ))
                .or_default()
                .push(definition);
        }
        Ok(Self { by_scope })
    }

    /// Whether no legacy vector definition is persisted, so no graph row has
    /// a vector property to restore.
    pub(super) fn is_empty(&self) -> bool {
        self.by_scope.is_empty()
    }

    fn definitions(
        &self,
        element_kind: IndexElementKind,
        properties: &[Property],
    ) -> &[crate::index_lifecycle::ValidatedVectorIndexDefinition] {
        let Some(label) = super::label_of(properties) else {
            return &[];
        };
        self.by_scope
            .get(&(element_kind, label.to_string()))
            .map(Vec::as_slice)
            .unwrap_or_default()
    }
}

/// Materializes one bounded node-property batch and its durable resume key.
pub(super) async fn materialize_node_batch(
    transaction: &DbTransaction,
    scope: DataScope,
    tuning: config::MigrationTuning,
    job: &MigrationJob,
    catalog: &LegacyVectorPropertyCatalog,
) -> Result<MigrationBatch> {
    materialize_batch(
        transaction,
        scope,
        tuning,
        job,
        catalog,
        IndexElementKind::Node,
    )
    .await
}

/// Materializes one bounded edge-property batch and its durable resume key.
pub(super) async fn materialize_edge_batch(
    transaction: &DbTransaction,
    scope: DataScope,
    tuning: config::MigrationTuning,
    job: &MigrationJob,
    catalog: &LegacyVectorPropertyCatalog,
) -> Result<MigrationBatch> {
    materialize_batch(
        transaction,
        scope,
        tuning,
        job,
        catalog,
        IndexElementKind::Edge,
    )
    .await
}

async fn materialize_batch(
    transaction: &DbTransaction,
    scope: DataScope,
    tuning: config::MigrationTuning,
    job: &MigrationJob,
    catalog: &LegacyVectorPropertyCatalog,
    element_kind: IndexElementKind,
) -> Result<MigrationBatch> {
    let MigrationJobState::Running {
        resume_after_key, ..
    } = &job.state
    else {
        return Ok(MigrationBatch::StageComplete);
    };
    let stage = match element_kind {
        IndexElementKind::Node => MigrationStage::NodeProperties,
        IndexElementKind::Edge => MigrationStage::EdgeEndpoints,
    };
    let prefix = match element_kind {
        IndexElementKind::Node => Key::data_prefix(
            scope,
            Bytes::copy_from_slice(KeyPrefix::NodeProperty.as_slice()),
        ),
        IndexElementKind::Edge => Key::data_prefix(
            scope,
            Bytes::copy_from_slice(KeyPrefix::EdgeEndpoints.as_slice()),
        ),
    };
    debug_assert_eq!(stage, job.state.running_stage().unwrap_or(stage));
    let bounds = scan_bounds_for_prefix(&prefix, resume_after_key.as_ref());
    #[cfg(test)]
    super::trip_migration_failpoint(super::MigrationFailpoint::BatchReadBefore)?;
    let mut rows = transaction.scan(bounds).await?;
    let mut processed_rows = 0_u64;
    let mut admitted_bytes = 0_usize;
    let mut committed_cursor = None;

    while processed_rows < u64::try_from(tuning.batch_rows().get()).unwrap_or(u64::MAX) {
        let Some(row) = rows.next().await? else {
            break;
        };
        let (entity_id, property_key, property_value, hydrated_property_bytes) = match element_kind
        {
            IndexElementKind::Node => {
                let Key::Data {
                    kind: DataKeyKind::NodeProperty(key),
                    ..
                } = Key::parse_from_slice(scope, &row.key)?
                else {
                    return Err(HelixDbError::InvariantViolation(
                        "vector materialization node scan returned another key kind".to_string(),
                    ));
                };
                (key.node_id(), row.key.clone(), Some(row.value.clone()), 0)
            }
            IndexElementKind::Edge => {
                let Key::Data {
                    kind: DataKeyKind::EdgeEndpoints(key),
                    ..
                } = Key::parse_from_slice(scope, &row.key)?
                else {
                    return Err(HelixDbError::InvariantViolation(
                        "vector materialization edge scan returned another key kind".to_string(),
                    ));
                };
                let property_key = Key::Data {
                    scope,
                    kind: DataKeyKind::EdgePropertyById(EdgePropertyByIdKey::new(key.edge_id())),
                }
                .to_bytes();
                let property_value = transaction.get(&property_key).await?;
                let hydrated_property_bytes = property_key
                    .len()
                    .checked_add(property_value.as_ref().map_or(0, Bytes::len))
                    .ok_or_else(|| {
                        HelixDbError::InvariantViolation(
                            "vector materialization edge-property input bytes overflowed usize"
                                .to_string(),
                        )
                    })?;
                (
                    key.edge_id(),
                    property_key,
                    property_value,
                    hydrated_property_bytes,
                )
            }
        };
        let mut properties = match property_value.as_deref() {
            Some(value) => property::decode_properties(value)?,
            None => Vec::new(),
        };
        let before = properties.clone();
        let vector_input_bytes = materialize_properties(
            transaction,
            scope,
            catalog,
            element_kind,
            entity_id,
            &mut properties,
        )
        .await?;
        let encoded = property::encode_properties(&properties);
        let changed = properties != before;
        let row_bytes = [
            row.key.len(),
            row.value.len(),
            hydrated_property_bytes,
            usize::try_from(vector_input_bytes).map_err(|_| {
                HelixDbError::InvariantViolation(
                    "vector materialization input bytes do not fit usize".to_string(),
                )
            })?,
            if changed { property_key.len() } else { 0 },
            if changed { encoded.len() } else { 0 },
        ]
        .into_iter()
        .try_fold(0_usize, |total, bytes| total.checked_add(bytes))
        .ok_or_else(|| {
            HelixDbError::InvariantViolation(
                "vector materialization byte accounting overflowed usize".to_string(),
            )
        })?;
        let Some(next_admitted_bytes) = admitted_bytes.checked_add(row_bytes) else {
            return Err(HelixDbError::InvariantViolation(
                "vector materialization batch bytes overflowed usize".to_string(),
            ));
        };
        if next_admitted_bytes > tuning.batch_bytes().get() {
            if processed_rows == 0 {
                return Err(HelixDbError::Config(format!(
                    "vector materialization entity {entity_id} requires {row_bytes} bytes, exceeding the {} byte batch limit",
                    tuning.batch_bytes().get()
                )));
            }
            break;
        }
        if changed {
            #[cfg(test)]
            super::trip_migration_failpoint(super::MigrationFailpoint::BatchWriteBefore)?;
            Mutation::put(transaction, property_key, encoded)?;
            #[cfg(test)]
            super::trip_migration_failpoint(super::MigrationFailpoint::BatchWriteAfter)?;
        }
        admitted_bytes = next_admitted_bytes;
        processed_rows = processed_rows.saturating_add(1);
        committed_cursor = MigrationResumeKey::new(row.key.to_vec());
    }

    #[cfg(test)]
    super::trip_migration_failpoint(super::MigrationFailpoint::BatchReadAfter)?;
    let Some(resume_after_key) = committed_cursor else {
        return Ok(MigrationBatch::StageComplete);
    };
    Ok(MigrationBatch::Advanced {
        resume_after_key,
        rows: processed_rows,
        source_bytes: u64::try_from(admitted_bytes).map_err(|_| {
            HelixDbError::InvariantViolation(
                "vector materialization batch bytes do not fit u64".to_string(),
            )
        })?,
    })
}

async fn materialize_properties(
    transaction: &DbTransaction,
    scope: DataScope,
    catalog: &LegacyVectorPropertyCatalog,
    element_kind: IndexElementKind,
    entity_id: u64,
    properties: &mut Vec<Property>,
) -> Result<u64> {
    let definitions = catalog.definitions(element_kind, properties);
    let mut input_bytes = 0_u64;
    for definition in definitions {
        properties.retain(|property| property.name != definition.property().as_str());
        let runtime = definition.to_runtime();
        let physical_name = match runtime.tenant_property() {
            None => search::vector_index_name(
                runtime.element_type(),
                runtime.label(),
                runtime.property(),
            ),
            Some(tenant_property) => {
                let Some(tenant_value) = properties
                    .iter()
                    .find(|property| property.name == tenant_property)
                    .map(|property| &property.value)
                    .and_then(search::text::normalize_tenant_value)
                else {
                    continue;
                };
                search::vector_tenant_index_name(
                    runtime.element_type(),
                    runtime.label(),
                    runtime.property(),
                    tenant_property,
                    tenant_value,
                )
            }
        };
        let read = match definition.metric() {
            vector::VectorDistanceMetric::Cosine => {
                VectorIndex::<vector::distance::Cosine>::for_legacy_migration(physical_name, scope)
                    .legacy_vector_for_migration(transaction, entity_id, definition)
                    .await
            }
            vector::VectorDistanceMetric::Euclidean => {
                VectorIndex::<vector::distance::Euclidean>::for_legacy_migration(
                    physical_name,
                    scope,
                )
                .legacy_vector_for_migration(transaction, entity_id, definition)
                .await
            }
            vector::VectorDistanceMetric::Manhattan => {
                VectorIndex::<vector::distance::Manhattan>::for_legacy_migration(
                    physical_name,
                    scope,
                )
                .legacy_vector_for_migration(transaction, entity_id, definition)
                .await
            }
        };
        let read = match read {
            Err(HelixDbError::InvalidVectorItem(
                vector::VectorItemDecodeError::ZeroNormCosineVector,
            )) => {
                return Err(HelixDbError::LegacyZeroNormCosineVector {
                    element_kind,
                    label: definition.label().as_str().to_string(),
                    property: definition.property().as_str().to_string(),
                    entity_id,
                });
            }
            result => result?,
        };
        input_bytes = input_bytes.checked_add(read.input_bytes()).ok_or_else(|| {
            HelixDbError::InvariantViolation(
                "vector materialization HNSW input bytes overflowed u64".to_string(),
            )
        })?;
        let vector = read.into_vector();
        let Some(vector) = vector else {
            continue;
        };
        if definition.metric() == vector::VectorDistanceMetric::Cosine
            && vector.iter().all(|component| *component == 0.0)
        {
            return Err(HelixDbError::LegacyZeroNormCosineVector {
                element_kind,
                label: definition.label().as_str().to_string(),
                property: definition.property().as_str().to_string(),
                entity_id,
            });
        }
        properties.push(Property::f32_array(definition.property().as_str(), vector));
    }
    Ok(input_bytes)
}

#[cfg(test)]
mod tests;
