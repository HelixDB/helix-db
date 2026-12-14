//! Generation-qualified vector mutation and lifecycle ownership.
//!
//! Ordinary graph mutations load one [`VectorMutationSet`] from canonical V2
//! records in their serializable transaction and enqueue one complete
//! operation per changed entity for every Building or Active generation.
//! Publication ([`publication`]) later plans that work with the build planner
//! into only the physical namespaces an `Active` generation's canonical record
//! and checked tenant mappings authorize, and defers a hidden `Building`
//! generation until activation. Missing tenant mappings are created only with
//! the first admitted work for that partition, never by a read.
//!
//! The same semantic document projection is used by the queue producer and
//! the outbox builder. It validates labels, dimensions, finite f32 conversion,
//! cosine zero vectors, metric-specific component magnitude, and type-preserving
//! tenant identity before any HNSW or lifecycle row is staged.

use std::borrow::Cow;

use crate::encoding::property::property_value::PropertyValue;
use crate::encoding::property::Property;
use crate::encoding::v2::values::property::{encode_index_partition_value, view};
use crate::error::{HelixDbError, Result};
use crate::search;
use crate::search::vector::{ValidatedMetricVector, VectorDimension};

use super::{
    ActiveIndexHandle, IndexEntityId, IndexGenerationId, IndexId, IndexOperationId, IndexStateV2,
    TextPartition, ValidatedDynamicIndexDefinition, ValidatedVectorIndexDefinition,
};

mod driver;
pub(crate) mod publication;
#[cfg(test)]
pub(crate) use driver::StatusGate;
pub(crate) use driver::{
    BulkBuildCommit, OfferedVectorBuild, PublicationBacklog, VectorBuildCache, VectorBuildReports,
    VectorCleanupResume, VectorIndexDriver, MAX_RETAINED_PUBLICATIONS,
};

/// Validated vector and its canonical physical-partition identity.
#[derive(Debug, Clone, PartialEq)]
pub(crate) struct VectorIndexedDocument {
    partition: TextPartition,
    vector: Vec<f32>,
}

impl VectorIndexedDocument {
    /// Borrows the canonical partition used by mapping and applied-state rows.
    pub(crate) const fn partition(&self) -> &TextPartition {
        &self.partition
    }

    /// Borrows the exact validated f32 vector staged into HNSW.
    pub(crate) fn vector(&self) -> &[f32] {
        &self.vector
    }
}

/// One generation and its only legal ordinary-mutation behavior.
#[derive(Debug, Clone)]
struct VectorMutationTarget {
    index_id: IndexId,
    generation: IndexGenerationId,
    definition: ValidatedVectorIndexDefinition,
    mode: VectorMutationMode,
}

/// Lifecycle role of one routed vector generation.
#[derive(Debug, Clone)]
enum VectorMutationMode {
    /// Planner-visible generation the queue worker publishes into.
    Active,
    /// Hidden build, owned by this operation, that scans source rows; queued
    /// work waits for activation.
    Building(IndexOperationId),
}

/// One vector generation selected for queued maintenance.
#[derive(Debug, Clone, Copy)]
pub(crate) struct QueuedVectorTarget<'a> {
    pub(crate) index_id: IndexId,
    pub(crate) generation: IndexGenerationId,
    pub(crate) definition: &'a ValidatedVectorIndexDefinition,
    /// Operation owning a hidden build; `None` for an Active generation.
    pub(crate) build_operation: Option<IndexOperationId>,
}

/// Transaction-local vector generations loaded from canonical records.
#[derive(Debug, Clone, Default)]
pub(crate) struct VectorMutationSet {
    targets: Vec<VectorMutationTarget>,
}

impl VectorMutationSet {
    /// Resolves one routed target for queued maintenance.
    pub(crate) fn queued_target(&self, ordinal: usize) -> Result<QueuedVectorTarget<'_>> {
        let target = self.targets.get(ordinal).ok_or_else(|| {
            corruption("vector mutation route named a target outside its catalog")
        })?;
        Ok(QueuedVectorTarget {
            index_id: target.index_id,
            generation: target.generation,
            definition: &target.definition,
            build_operation: match &target.mode {
                VectorMutationMode::Active => None,
                VectorMutationMode::Building(operation_id) => Some(*operation_id),
            },
        })
    }

    /// Returns an empty set for focused configured-index tests.
    #[cfg(test)]
    pub(crate) const fn empty() -> Self {
        Self {
            targets: Vec::new(),
        }
    }

    /// Counts classified records for the one-scan catalog contract.
    #[cfg(test)]
    pub(super) const fn catalog_entry_count(&self) -> usize {
        self.targets.len()
    }

    /// Classifies one same-snapshot canonical vector record.
    pub(super) fn include_catalog_entry(
        &mut self,
        entry: super::mutation_catalog::MutationCatalogEntry<'_>,
    ) -> Result<usize> {
        let (record, handle) = match entry {
            super::mutation_catalog::MutationCatalogEntry::Building(record) => (record, None),
            super::mutation_catalog::MutationCatalogEntry::Active { record, handle } => {
                if !matches!(handle, ActiveIndexHandle::Vector { .. }) {
                    return Err(corruption(
                        "active vector record carried another family handle",
                    ));
                }
                (record, Some(handle))
            }
        };
        let ValidatedDynamicIndexDefinition::Vector(definition) = record.definition() else {
            return Err(corruption(
                "vector mutation classifier received another family",
            ));
        };
        let mode = match handle {
            Some(_) => VectorMutationMode::Active,
            None => {
                let IndexStateV2::Building {
                    build_operation_id, ..
                } = record.state()
                else {
                    return Err(corruption("hidden vector mutation target is not building"));
                };
                VectorMutationMode::Building(*build_operation_id)
            }
        };
        let ordinal = self.targets.len();
        self.targets.push(VectorMutationTarget {
            index_id: record.index_id(),
            generation: record.state().generation(),
            definition: definition.clone(),
            mode,
        });
        Ok(ordinal)
    }
}

/// Projects complete graph properties into one canonical V2 vector document.
pub(crate) fn vector_document(
    definition: &ValidatedVectorIndexDefinition,
    properties: &[Property],
) -> Result<Option<VectorIndexedDocument>> {
    let Some((position, partition)) = document_source(definition, properties)? else {
        return Ok(None);
    };
    let vector = property_vector_to_f32(Cow::Borrowed(&properties[position].value))?;
    validated_document(definition, partition, vector)
}

/// [`vector_document`] read straight from a stored property row.
///
/// Only the properties [`document_source`] reads are decoded: the label, the
/// vector property and the tenant property, in stored order with duplicates.
/// An `f32` vector then moves into the document instead of being copied. A
/// row the full decoder rejects fails here with the same error.
pub(crate) fn stored_vector_document(
    definition: &ValidatedVectorIndexDefinition,
    row: &[u8],
    scratch: &mut view::Scratch,
) -> Result<Option<VectorIndexedDocument>> {
    let mut properties = view::decode_selected(row, scratch, |name| {
        name == "$label"
            || name == definition.property().as_str()
            || definition
                .tenant_property()
                .is_some_and(|tenant| name == tenant.as_str())
    })?;
    let Some((position, partition)) = document_source(definition, &properties)? else {
        return Ok(None);
    };
    let value = std::mem::replace(&mut properties[position].value, PropertyValue::Null);
    let vector = property_vector_to_f32(Cow::Owned(value))?;
    validated_document(definition, partition, vector)
}

/// The position of the vector property and the document's partition, or
/// `None` when the source is not indexed.
fn document_source(
    definition: &ValidatedVectorIndexDefinition,
    properties: &[Property],
) -> Result<Option<(usize, TextPartition)>> {
    let Some(position) = properties
        .iter()
        .position(|property| property.name == definition.property().as_str())
    else {
        return Ok(None);
    };
    let Some(partition) = vector_partition(definition, properties)? else {
        return Ok(None);
    };
    Ok(Some((position, partition)))
}

fn validated_document(
    definition: &ValidatedVectorIndexDefinition,
    partition: TextPartition,
    vector: Vec<f32>,
) -> Result<Option<VectorIndexedDocument>> {
    let dimension = VectorDimension::try_new(definition.dimension() as usize)
        .map_err(|error| HelixDbError::InvariantViolation(error.to_string()))?;
    ValidatedMetricVector::try_from_slice(&vector, definition.metric(), dimension)
        .map_err(HelixDbError::from)?;
    Ok(Some(VectorIndexedDocument { partition, vector }))
}

fn vector_partition(
    definition: &ValidatedVectorIndexDefinition,
    properties: &[Property],
) -> Result<Option<TextPartition>> {
    let matches_label = properties.iter().any(|property| {
        property.name == "$label" && property.value.as_str() == Some(definition.label().as_str())
    });
    if !matches_label {
        return Ok(None);
    }
    let partition = match definition.tenant_property() {
        None => TextPartition::Unpartitioned,
        Some(tenant_property) => {
            let Some(value) = properties
                .iter()
                .find(|property| property.name == tenant_property.as_str())
                .map(|property| &property.value)
                .and_then(search::text::normalize_tenant_value)
            else {
                return Ok(None);
            };
            TextPartition::try_tenant_value(encode_index_partition_value(value))
                .map_err(|error| HelixDbError::InvariantViolation(error.to_string()))?
        }
    };
    Ok(Some(partition))
}

fn property_vector_to_f32(value: Cow<'_, PropertyValue>) -> Result<Vec<f32>> {
    let value = match value {
        Cow::Owned(PropertyValue::F32Array(values)) => return Ok(values),
        value @ (Cow::Owned(_) | Cow::Borrowed(_)) => value,
    };
    match value.as_ref() {
        PropertyValue::F32Array(values) => Ok(values.clone()),
        PropertyValue::F64Array(values) => Ok(values.iter().map(|value| *value as f32).collect()),
        PropertyValue::I64Array(values) => Ok(values.iter().map(|value| *value as f32).collect()),
        PropertyValue::Array(values) => values.iter().map(numeric_value_to_f32).collect(),
        other @ (PropertyValue::Null
        | PropertyValue::Bool(_)
        | PropertyValue::I64(_)
        | PropertyValue::DateTime(_)
        | PropertyValue::F64(_)
        | PropertyValue::F32(_)
        | PropertyValue::String(_)
        | PropertyValue::Bytes(_)
        | PropertyValue::StringArray(_)
        | PropertyValue::Object(_)
        | PropertyValue::DateTimeArray(_)) => Err(HelixDbError::Query(format!(
            "vector index property must be a numeric array, got {other:?}"
        ))),
    }
}

fn numeric_value_to_f32(value: &PropertyValue) -> Result<f32> {
    match value {
        PropertyValue::I64(value) => Ok(*value as f32),
        PropertyValue::F64(value) => Ok(*value as f32),
        PropertyValue::F32(value) => Ok(*value as f32),
        other @ (PropertyValue::Null
        | PropertyValue::Bool(_)
        | PropertyValue::DateTime(_)
        | PropertyValue::String(_)
        | PropertyValue::Bytes(_)
        | PropertyValue::I64Array(_)
        | PropertyValue::F64Array(_)
        | PropertyValue::F32Array(_)
        | PropertyValue::StringArray(_)
        | PropertyValue::Array(_)
        | PropertyValue::Object(_)
        | PropertyValue::DateTimeArray(_)) => Err(HelixDbError::Query(format!(
            "vector index array item must be numeric, got {other:?}"
        ))),
    }
}

fn corruption(reason: impl Into<String>) -> HelixDbError {
    HelixDbError::IndexCatalogCorruption(reason.into())
}

#[cfg(test)]
mod tests;
