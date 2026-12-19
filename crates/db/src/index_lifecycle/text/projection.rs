//! Closed projection from authoritative graph properties to text-index source state.

use crate::encoding::v2::values::property::property_value::PropertyValue;
use crate::encoding::v2::values::property::Property;
use crate::index_lifecycle::{work, ValidatedTextIndexDefinition};

/// One label/property membership decision before indexed-value validation.
///
/// A candidate can still fail text or tenant validation. Keeping that state
/// distinct from definite absence lets mutation admission skip only entities
/// that cannot contribute to the index while preserving fail-closed behavior
/// for malformed indexed documents.
pub(super) enum TextSourceCandidate<'a> {
    /// The label does not match or the indexed property is absent.
    NotIndexed,
    /// The indexed property is present and still requires complete validation.
    Candidate(&'a Property),
}

/// One definition's complete source projection.
#[derive(Debug, Clone, PartialEq, Eq)]
pub(super) enum TextSourceProjection {
    /// The label does not match or the indexed property is absent.
    NotIndexed,
    /// Present indexed text with its validated partition.
    Indexed {
        partition: work::TextPartition,
        text: String,
    },
}

/// A present source document that cannot satisfy its index definition.
#[derive(Debug, Clone, Copy, PartialEq, Eq, thiserror::Error)]
pub(super) enum TextSourceProjectionError {
    #[error("the indexed property has an unsupported value")]
    UnsupportedTextValue,
    #[error("the indexed document is missing its tenant property")]
    MissingTenant,
    #[error("the indexed document has a null tenant property")]
    NullTenant,
    #[error("the indexed document tenant partition exceeds the storage limit")]
    OversizedTenant,
}

/// Projects one canonical graph row without representing invalid data as absence.
pub(super) fn project(
    definition: &ValidatedTextIndexDefinition,
    properties: &[Property],
) -> Result<TextSourceProjection, TextSourceProjectionError> {
    let TextSourceCandidate::Candidate(indexed_property) = source_candidate(definition, properties)
    else {
        return Ok(TextSourceProjection::NotIndexed);
    };
    let text = crate::search::text::normalize_indexed_text_value(&indexed_property.value)
        .map_err(|_| TextSourceProjectionError::UnsupportedTextValue)?;
    let partition = document_partition(definition, properties)?;
    Ok(TextSourceProjection::Indexed { partition, text })
}

/// Whether `properties` hold the index's label.
fn holds_label(definition: &ValidatedTextIndexDefinition, properties: &[Property]) -> bool {
    properties.iter().any(|property| {
        property.name == "$label" && property.value.as_str() == Some(definition.label().as_str())
    })
}

/// The partition a document of `properties` belongs to: unpartitioned, or
/// the one its first tenant property selects.
fn document_partition(
    definition: &ValidatedTextIndexDefinition,
    properties: &[Property],
) -> Result<work::TextPartition, TextSourceProjectionError> {
    let Some(tenant_property) = definition.tenant_property() else {
        return Ok(work::TextPartition::Unpartitioned);
    };
    let Some(tenant_property) = properties
        .iter()
        .find(|property| property.name == tenant_property.as_str())
    else {
        return Err(TextSourceProjectionError::MissingTenant);
    };
    if matches!(tenant_property.value, PropertyValue::Null) {
        return Err(TextSourceProjectionError::NullTenant);
    }
    let encoded =
        crate::encoding::v2::values::property::encode_index_partition_value(&tenant_property.value);
    work::TextPartition::try_tenant_value(encoded)
        .map_err(|_| TextSourceProjectionError::OversizedTenant)
}

/// Whether the stored source row `value` of one entity holds a document of
/// `definition` in `partition`: exactly when [`project`] of its decoded row
/// indexes it in `partition` (its label and indexed property match, its text
/// and tenant are valid, and its tenant selects `partition`).
///
/// This is the membership the index converges to once every queued write of
/// the entity is published, so a search serving published documents keeps
/// exactly the hits whose entity still belongs to the searched partition. A
/// row that cannot be decoded is corruption and fails; a decoded row that
/// fails projection holds no document.
///
/// The indexed text is only valid or not by its type (see
/// [`crate::search::text::normalize_indexed_text_value`]), so it is checked
/// where the row stores it and never copied: a search reads one row per hit,
/// and the text is usually the bulk of it. Only the label and tenant, which
/// are small, are decoded.
pub(crate) fn holds_document_in(
    definition: &ValidatedTextIndexDefinition,
    value: &[u8],
    partition: &work::TextPartition,
    scratch: &mut crate::encoding::v2::values::property::view::Scratch,
) -> Result<bool, crate::encoding::error::EncodingError> {
    use crate::encoding::v2::values::property::{property_value::ArchivedPropertyValue, view};
    let row = view::access(value, scratch)?;
    let holds_text = row
        .iter()
        .find(|property| property.name.as_str() == definition.property().as_str())
        .is_some_and(|property| {
            matches!(
                property.value,
                ArchivedPropertyValue::String(_) | ArchivedPropertyValue::StringArray(_)
            )
        });
    if !holds_text {
        return Ok(false);
    }
    let properties = row
        .iter()
        .filter(|property| {
            property.name.as_str() == "$label"
                || definition
                    .tenant_property()
                    .is_some_and(|tenant| property.name.as_str() == tenant.as_str())
        })
        .map(view::deserialize_property)
        .collect::<Result<Vec<_>, _>>()?;
    Ok(holds_label(definition, &properties)
        && document_partition(definition, &properties).is_ok_and(|current| current == *partition))
}

/// Classifies only definite index absence without validating candidate data.
pub(super) fn source_candidate<'a>(
    definition: &ValidatedTextIndexDefinition,
    properties: &'a [Property],
) -> TextSourceCandidate<'a> {
    if !holds_label(definition, properties) {
        return TextSourceCandidate::NotIndexed;
    }
    let Some(indexed_property) = properties
        .iter()
        .find(|property| property.name == definition.property().as_str())
    else {
        return TextSourceCandidate::NotIndexed;
    };
    TextSourceCandidate::Candidate(indexed_property)
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::config::TextAnalyzerKind;
    use crate::index_lifecycle::{IndexElementKind, ValidatedTextIndexDefinition};

    fn definition() -> ValidatedTextIndexDefinition {
        ValidatedTextIndexDefinition::try_new(
            IndexElementKind::Node,
            "Document",
            "body",
            Some("tenant"),
            TextAnalyzerKind::Standard,
            false,
        )
        .unwrap()
    }

    #[test]
    fn only_absent_membership_projects_to_not_indexed() {
        assert_eq!(
            project(
                &definition(),
                &[
                    Property::string("$label", "Another"),
                    Property::string("body", "x")
                ]
            )
            .unwrap(),
            TextSourceProjection::NotIndexed
        );
        assert_eq!(
            project(&definition(), &[Property::string("$label", "Document")]).unwrap(),
            TextSourceProjection::NotIndexed
        );
    }

    #[test]
    fn present_text_requires_a_non_null_bounded_tenant() {
        let source = [
            Property::string("$label", "Document"),
            Property::string("body", "x"),
        ];
        assert_eq!(
            project(&definition(), &source),
            Err(TextSourceProjectionError::MissingTenant)
        );
        let mut null = source.to_vec();
        null.push(Property::new("tenant", PropertyValue::Null));
        assert_eq!(
            project(&definition(), &null),
            Err(TextSourceProjectionError::NullTenant)
        );
    }
    /// A stored row holds a document in exactly the partition its current
    /// label, indexed text and tenant select, and a corrupt row fails.
    #[test]
    fn stored_rows_hold_a_document_only_in_their_current_partition() {
        let tenant = |value: &str| {
            work::TextPartition::try_tenant_value(
                crate::encoding::v2::values::property::encode_index_partition_value(
                    &PropertyValue::String(value.to_string()),
                ),
            )
            .unwrap()
        };
        let row = |label: &str, tenant: Option<PropertyValue>| {
            let mut row = vec![
                Property::string("$label", label),
                Property::string("body", "alpha"),
            ];
            row.extend(tenant.map(|tenant| Property::new("tenant", tenant)));
            crate::encoding::v2::values::property::encode_properties(&row)
        };
        let t0 = || Some(PropertyValue::String("t0".to_string()));
        let mut scratch = crate::encoding::v2::values::property::view::Scratch::new();
        let mut holds = |value: &[u8], partition: &work::TextPartition| {
            holds_document_in(&definition(), value, partition, &mut scratch)
        };
        assert!(holds(&row("Document", t0()), &tenant("t0")).unwrap());
        // Another tenant, label or a tenant that projects to no partition.
        assert!(!holds(&row("Document", t0()), &tenant("t1")).unwrap());
        assert!(!holds(&row("Another", t0()), &tenant("t0")).unwrap());
        assert!(!holds(&row("Document", None), &tenant("t0")).unwrap());
        assert!(!holds(&row("Document", Some(PropertyValue::Null)), &tenant("t0")).unwrap());
        assert!(!holds(
            &crate::encoding::v2::values::property::encode_properties(&[
                Property::string("$label", "Document"),
                Property::string("tenant", "t0"),
            ]),
            &tenant("t0")
        )
        .unwrap());
        assert!(matches!(
            holds(b"corrupt", &tenant("t0")),
            Err(crate::encoding::error::EncodingError::Rkyv(_))
        ));
    }

    /// [`holds_document_in`] checks the indexed text in place, yet decides
    /// exactly as [`project`] of the decoded row does, for every label,
    /// indexed value type and tenant, duplicate properties (the first one
    /// counts) and an unpartitioned index.
    #[test]
    fn in_place_membership_matches_the_projection_of_the_decoded_row() {
        let partitioned = definition();
        let unpartitioned = ValidatedTextIndexDefinition::try_new(
            IndexElementKind::Node,
            "Document",
            "body",
            None::<String>,
            TextAnalyzerKind::Standard,
            false,
        )
        .unwrap();
        let string = |value: &str| PropertyValue::String(value.to_string());
        let labels = [
            vec![Property::string("$label", "Document")],
            vec![Property::string("$label", "Another")],
            vec![
                Property::string("$label", "Another"),
                Property::string("$label", "Document"),
            ],
            vec![Property::new("$label", PropertyValue::I64(1))],
            Vec::new(),
        ];
        let bodies = [
            vec![Property::string("body", "alpha")],
            vec![Property::new(
                "body",
                PropertyValue::StringArray(vec!["alpha".to_string(), "beta".to_string()]),
            )],
            vec![Property::new(
                "body",
                PropertyValue::StringArray(Vec::new()),
            )],
            vec![Property::new("body", PropertyValue::Null)],
            vec![Property::new("body", PropertyValue::I64(7))],
            vec![Property::new(
                "body",
                PropertyValue::Bytes(b"alpha".to_vec()),
            )],
            vec![Property::new(
                "body",
                PropertyValue::Array(vec![string("alpha")]),
            )],
            vec![
                Property::new("body", PropertyValue::Null),
                Property::string("body", "alpha"),
            ],
            vec![
                Property::string("body", "alpha"),
                Property::new("body", PropertyValue::Null),
            ],
            Vec::new(),
        ];
        let tenants = [
            vec![Property::new("tenant", string("t0"))],
            vec![Property::new("tenant", string("t1"))],
            vec![Property::new("tenant", PropertyValue::I64(0))],
            vec![Property::new("tenant", PropertyValue::Null)],
            vec![
                Property::new("tenant", string("t1")),
                Property::new("tenant", string("t0")),
            ],
            Vec::new(),
        ];
        let partitions = [
            work::TextPartition::Unpartitioned,
            work::TextPartition::try_tenant_value(
                crate::encoding::v2::values::property::encode_index_partition_value(&string("t0")),
            )
            .unwrap(),
            work::TextPartition::try_tenant_value(
                crate::encoding::v2::values::property::encode_index_partition_value(
                    &PropertyValue::I64(0),
                ),
            )
            .unwrap(),
        ];
        let mut scratch = crate::encoding::v2::values::property::view::Scratch::new();
        let mut held = 0;
        for label in &labels {
            for body in &bodies {
                for tenant in &tenants {
                    // Unrelated properties around the selected ones.
                    let row = [
                        vec![Property::string("title", "x")],
                        tenant.clone(),
                        body.clone(),
                        label.clone(),
                    ]
                    .concat();
                    let encoded = crate::encoding::v2::values::property::encode_properties(&row);
                    for definition in [&partitioned, &unpartitioned] {
                        for partition in &partitions {
                            let expected = matches!(
                                project(definition, &row),
                                Ok(TextSourceProjection::Indexed { partition: current, .. })
                                    if current == *partition
                            );
                            assert_eq!(
                                holds_document_in(definition, &encoded, partition, &mut scratch)
                                    .unwrap(),
                                expected,
                                "{row:?} in {partition:?}"
                            );
                            held += usize::from(expected);
                        }
                    }
                }
            }
        }
        // Both outcomes are exercised: the two labels holding `Document`
        // with the four valid bodies (a string, two string arrays and a
        // string before a null) are held by the partitioned index in `t0`
        // and in the integer tenant, and by the unpartitioned index
        // whatever their tenant.
        assert_eq!(held, 2 * 4 * (1 + 1) + 2 * 4 * tenants.len());

        // A tenant past the storage limit selects no partition.
        let oversized = crate::encoding::v2::values::property::encode_properties(&[
            Property::string("$label", "Document"),
            Property::string("body", "alpha"),
            Property::new(
                "tenant",
                string(&"t".repeat(crate::index_lifecycle::work::MAX_LENGTH_DELIMITED_FIELD)),
            ),
        ]);
        assert!(partitions.iter().all(|partition| !holds_document_in(
            &partitioned,
            &oversized,
            partition,
            &mut scratch
        )
        .unwrap()));
    }
}
