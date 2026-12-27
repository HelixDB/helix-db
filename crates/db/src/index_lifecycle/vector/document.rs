//! Projection of graph properties into one canonical V2 vector document.
//!
//! The queue producer and the outbox builder use the same projection. It
//! validates labels, dimensions, finite f32 conversion, cosine zero vectors,
//! metric-specific component magnitude, and type-preserving tenant identity
//! before any HNSW or lifecycle row is staged.

use std::borrow::Cow;

use crate::encoding::property::property_value::PropertyValue;
use crate::encoding::property::Property;
use crate::encoding::v2::values::property::{encode_index_partition_value, view};
use crate::error::{HelixDbError, Result};
use crate::index_lifecycle::{TextPartition, ValidatedVectorIndexDefinition};
use crate::search;
use crate::search::vector::{ValidatedMetricVector, VectorDimension};

/// Validated vector and its canonical physical-partition identity.
#[derive(Debug, Clone, PartialEq)]
pub(crate) struct VectorIndexedDocument {
    pub(super) partition: TextPartition,
    pub(super) vector: Vec<f32>,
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

pub(super) fn vector_partition(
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

#[cfg(test)]
pub(super) mod tests {
    use super::*;
    use crate::search::vector::{self, VectorDistanceMetric};

    pub(in crate::index_lifecycle::vector) fn property(
        name: &str,
        value: PropertyValue,
    ) -> Property {
        Property::new(name, value)
    }

    pub(in crate::index_lifecycle::vector) fn validated_definition(
        tenant_property: Option<&str>,
        metric: VectorDistanceMetric,
    ) -> ValidatedVectorIndexDefinition {
        let runtime =
            crate::config::VectorIndexDefinition::new_node("Document", "embedding", 3, metric)
                .expect("vector definition");
        let runtime = match tenant_property {
            Some(tenant_property) => runtime
                .with_tenant_property(tenant_property)
                .expect("tenant vector definition"),
            None => runtime,
        };
        ValidatedVectorIndexDefinition::try_from_runtime(&runtime)
            .expect("validated V2 vector definition")
    }

    #[test]
    fn semantic_document_validates_partition_dimension_components_and_cosine_zero() {
        let tenant = validated_definition(Some("account_id"), VectorDistanceMetric::Cosine);
        let document = vector_document(
            &tenant,
            &[
                property("$label", PropertyValue::String("Document".to_string())),
                property("account_id", PropertyValue::I64(7)),
                property("embedding", PropertyValue::F64Array(vec![1.0, 2.0, 3.0])),
            ],
        )
        .unwrap()
        .expect("matching document");
        assert!(matches!(
            document.partition(),
            TextPartition::TenantValue(_)
        ));
        assert_eq!(document.vector(), &[1.0, 2.0, 3.0]);

        let missing_tenant = vector_document(
            &tenant,
            &[
                property("$label", PropertyValue::String("Document".to_string())),
                property("embedding", PropertyValue::F32Array(vec![1.0, 2.0, 3.0])),
            ],
        )
        .unwrap();
        assert_eq!(missing_tenant, None);

        let zero = vector_document(
            &validated_definition(None, VectorDistanceMetric::Cosine),
            &[
                property("$label", PropertyValue::String("Document".to_string())),
                property("embedding", PropertyValue::F32Array(vec![0.0, -0.0, 0.0])),
            ],
        );
        assert!(matches!(
            zero,
            Err(HelixDbError::InvalidVector(
                vector::VectorValidationError::ZeroNormCosineVector
            ))
        ));

        for (vector, invalid_index) in [
            (vec![f32::NAN, 2.0, 3.0], 0),
            (vec![1.0, f32::INFINITY, 3.0], 1),
            (vec![1.0, 2.0, f32::NEG_INFINITY], 2),
        ] {
            assert!(matches!(
                vector_document(
                    &validated_definition(None, VectorDistanceMetric::Euclidean),
                    &[
                        property("$label", PropertyValue::String("Document".to_string())),
                        property("embedding", PropertyValue::F32Array(vector)),
                    ],
                ),
                Err(HelixDbError::InvalidVector(vector::VectorValidationError::NonFiniteComponent { index })) if index == invalid_index
            ));
        }

        for vector in [vec![1.0, 2.0], vec![1.0, 2.0, 3.0, 4.0]] {
            let actual = vector.len();
            assert!(matches!(
                vector_document(
                    &validated_definition(None, VectorDistanceMetric::Euclidean),
                    &[
                        property("$label", PropertyValue::String("Document".to_string())),
                        property("embedding", PropertyValue::F32Array(vector)),
                    ],
                ),
                Err(HelixDbError::InvalidVector(vector::VectorValidationError::DimensionMismatch(vector::VectorDimensionMismatch { expected: 3, actual: got }))) if got == actual
            ));
        }

        let overflow = vector_document(
            &validated_definition(None, VectorDistanceMetric::Euclidean),
            &[
                property("$label", PropertyValue::String("Document".to_string())),
                property(
                    "embedding",
                    PropertyValue::F64Array(vec![f64::MAX, 2.0, 3.0]),
                ),
            ],
        );
        assert!(matches!(
            overflow,
            Err(HelixDbError::InvalidVector(
                vector::VectorValidationError::NonFiniteComponent { index: 0 }
            ))
        ));

        let unpartitioned = validated_definition(None, VectorDistanceMetric::Euclidean);
        let i64_document = vector_document(
            &unpartitioned,
            &[
                property("$label", PropertyValue::String("Document".to_string())),
                property("embedding", PropertyValue::I64Array(vec![1, 2, 3])),
            ],
        )
        .unwrap()
        .unwrap();
        assert_eq!(i64_document.vector(), &[1.0, 2.0, 3.0]);

        let mixed_document = vector_document(
            &unpartitioned,
            &[
                property("$label", PropertyValue::String("Document".to_string())),
                property(
                    "embedding",
                    PropertyValue::Array(vec![
                        PropertyValue::I64(1),
                        PropertyValue::F64(2.0),
                        PropertyValue::F32(3.0),
                    ]),
                ),
            ],
        )
        .unwrap()
        .unwrap();
        assert_eq!(mixed_document.vector(), &[1.0, 2.0, 3.0]);

        for value in [
            PropertyValue::String("not a vector".to_string()),
            PropertyValue::Array(vec![PropertyValue::Bool(true)]),
        ] {
            assert!(matches!(
                vector_document(
                    &unpartitioned,
                    &[
                        property("$label", PropertyValue::String("Document".to_string())),
                        property("embedding", value),
                    ],
                ),
                Err(HelixDbError::Query(_))
            ));
        }

        let oversized_tenant = vector_document(
            &tenant,
            &[
                property("$label", PropertyValue::String("Document".to_string())),
                property(
                    "account_id",
                    PropertyValue::Bytes(vec![0x7a; 16 * 1024 * 1024 + 1]),
                ),
                property("embedding", PropertyValue::F32Array(vec![1.0, 2.0, 3.0])),
            ],
        );
        assert!(matches!(
            oversized_tenant,
            Err(HelixDbError::InvariantViolation(_))
        ));

        let missing_vector_with_oversized_tenant = vector_document(
            &tenant,
            &[
                property("$label", PropertyValue::String("Document".to_string())),
                property(
                    "account_id",
                    PropertyValue::Bytes(vec![0x7a; 16 * 1024 * 1024 + 1]),
                ),
            ],
        );
        assert_eq!(missing_vector_with_oversized_tenant.unwrap(), None);

        let wrong_label_with_invalid_vector = vector_document(
            &tenant,
            &[
                property("$label", PropertyValue::String("Other".to_string())),
                property("account_id", PropertyValue::String("acme".to_string())),
                property("embedding", PropertyValue::String("invalid".to_string())),
            ],
        );
        assert_eq!(wrong_label_with_invalid_vector.unwrap(), None);
    }

    /// The document a backfill builds from a stored row equals the borrowed
    /// projection of the complete row, for every vector shape, partition and
    /// failure.
    #[test]
    fn stored_documents_match_borrowed_complete_documents() {
        use crate::encoding::v2::values::property::{encode_properties, view};
        let label = |label: &str| property("$label", PropertyValue::String(label.to_string()));
        let noise = || property("body", PropertyValue::String("x".repeat(512)));
        let vectors = [
            PropertyValue::F32Array(vec![1.0, 2.0, 3.0]),
            PropertyValue::F64Array(vec![1.0, 2.5, 3.0]),
            PropertyValue::I64Array(vec![1, 2, 3]),
            PropertyValue::Array(vec![
                PropertyValue::I64(1),
                PropertyValue::F64(2.0),
                PropertyValue::F32(3.0),
            ]),
            PropertyValue::Array(vec![PropertyValue::String("x".into())]),
            PropertyValue::F32Array(vec![0.0, 0.0, 0.0]),
            PropertyValue::F32Array(vec![1.0, 2.0]),
            PropertyValue::F32Array(vec![f32::NAN, 1.0, 1.0]),
            PropertyValue::String("not a vector".into()),
            PropertyValue::Null,
        ];
        let mut rows = Vec::new();
        for vector in vectors {
            rows.push(vec![
                label("Document"),
                noise(),
                property("embedding", vector.clone()),
            ]);
            rows.push(vec![
                property("embedding", vector.clone()),
                label("Other"),
                property("account_id", PropertyValue::I64(7)),
                label("Document"),
                property("embedding", PropertyValue::F32Array(vec![9.0, 9.0, 9.0])),
            ]);
            rows.push(vec![
                label("Document"),
                property("account_id", PropertyValue::Null),
                property("embedding", vector.clone()),
            ]);
            rows.push(vec![
                label("Document"),
                property("account_id", PropertyValue::String("a".repeat(70_000))),
                property("embedding", vector),
            ]);
        }
        rows.push(vec![label("Document")]);
        rows.push(Vec::new());
        for definition in [
            validated_definition(None, VectorDistanceMetric::Cosine),
            validated_definition(Some("account_id"), VectorDistanceMetric::Euclidean),
        ] {
            for row in &rows {
                assert_eq!(
                    format!(
                        "{:?}",
                        stored_vector_document(
                            &definition,
                            &encode_properties(row),
                            &mut view::Scratch::new()
                        )
                    ),
                    format!("{:?}", vector_document(&definition, row)),
                    "{row:?}"
                );
            }
        }
    }
}
