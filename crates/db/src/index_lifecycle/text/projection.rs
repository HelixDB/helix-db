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
    let partition = match definition.tenant_property() {
        None => work::TextPartition::Unpartitioned,
        Some(tenant_property) => {
            let Some(tenant_property) = properties
                .iter()
                .find(|property| property.name == tenant_property.as_str())
            else {
                return Err(TextSourceProjectionError::MissingTenant);
            };
            if matches!(tenant_property.value, PropertyValue::Null) {
                return Err(TextSourceProjectionError::NullTenant);
            }
            let encoded = crate::encoding::v2::values::property::encode_index_partition_value(
                &tenant_property.value,
            );
            work::TextPartition::try_tenant_value(encoded)
                .map_err(|_| TextSourceProjectionError::OversizedTenant)?
        }
    };
    Ok(TextSourceProjection::Indexed { partition, text })
}

/// Whether the stored source row `value` of one entity holds a document of
/// `definition` in `partition`: its label and indexed property match, its
/// text and tenant are valid, and its tenant selects `partition`.
///
/// This is the membership the index converges to once every queued write of
/// the entity is published, so a search serving published documents keeps
/// exactly the hits whose entity still belongs to the searched partition. A
/// row that cannot be decoded is corruption and fails; a decoded row that
/// fails projection holds no document.
pub(crate) fn holds_document_in(
    definition: &ValidatedTextIndexDefinition,
    value: &[u8],
    partition: &work::TextPartition,
    scratch: &mut crate::encoding::v2::values::property::view::Scratch,
) -> Result<bool, crate::encoding::error::EncodingError> {
    let properties = super::driver::decode_source(definition, value, scratch)?;
    Ok(matches!(
        project(definition, &properties),
        Ok(TextSourceProjection::Indexed { partition: current, .. }) if current == *partition
    ))
}

/// Classifies only definite index absence without validating candidate data.
pub(super) fn source_candidate<'a>(
    definition: &ValidatedTextIndexDefinition,
    properties: &'a [Property],
) -> TextSourceCandidate<'a> {
    let label_matches = properties.iter().any(|property| {
        property.name == "$label" && property.value.as_str() == Some(definition.label().as_str())
    });
    if !label_matches {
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
}
