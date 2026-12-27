//! Lifecycle index-record values.

//! Canonical metadata, logical index-record, and operation codecs.

use bytes::Bytes;

use crate::encoding::error::EncodingError;
use crate::index_lifecycle::{IndexRecordV2, IndexStateV2};

use super::*;

pub(crate) fn encode_index_record(record: &IndexRecordV2) -> Bytes {
    let mut encoder = ValueEncoder::with_header(INDEX_RECORD_KIND);
    put_index_id(&mut encoder, record.index_id());
    put_identity(&mut encoder, record.identity());
    put_definition(&mut encoder, record.definition());
    put_revision(&mut encoder, record.revision());
    put_index_state(&mut encoder, record.state());
    encoder.finish()
}

/// Decodes and cross-validates a canonical logical index record.
pub(crate) fn decode_index_record(value: &[u8]) -> Result<IndexRecordV2, EncodingError> {
    let mut decoder = ValueDecoder::new(value)?;
    if decoder.kind() != INDEX_RECORD_KIND {
        return Err(EncodingError::UnexpectedValueKind {
            expected: INDEX_RECORD_KIND,
            actual: decoder.kind(),
        });
    }
    let index_id = take_index_id(&mut decoder)?;
    let identity = take_identity(&mut decoder)?;
    let definition = take_definition(&mut decoder)?;
    let revision = take_revision(&mut decoder)?;
    let state = take_index_state(&mut decoder)?;
    decoder.finish()?;
    IndexRecordV2::try_new(index_id, identity, definition, revision, state).map_err(model_error)
}

fn put_index_state(encoder: &mut ValueEncoder, state: &IndexStateV2) {
    match state {
        IndexStateV2::Building {
            physical,
            build_operation_id,
        } => {
            encoder.put_u8(0x01);
            put_physical_generation(encoder, physical);
            put_operation_id(encoder, *build_operation_id);
        }
        IndexStateV2::Active {
            physical,
            completed_build_operation_id,
        } => {
            encoder.put_u8(0x02);
            put_physical_generation(encoder, physical);
            put_operation_id(encoder, *completed_build_operation_id);
        }
        IndexStateV2::Aborting {
            physical,
            build_operation_id,
        } => {
            encoder.put_u8(0x03);
            put_physical_generation(encoder, physical);
            put_operation_id(encoder, *build_operation_id);
        }
        IndexStateV2::Dropping {
            physical,
            drop_operation_id,
        } => {
            encoder.put_u8(0x04);
            put_physical_generation(encoder, physical);
            put_operation_id(encoder, *drop_operation_id);
        }
        IndexStateV2::Dropped {
            last_generation,
            completed_operation_id,
        } => {
            encoder.put_u8(0x05);
            put_generation(encoder, *last_generation);
            put_operation_id(encoder, *completed_operation_id);
        }
    }
}

fn take_index_state(decoder: &mut ValueDecoder<'_>) -> Result<IndexStateV2, EncodingError> {
    match decoder.take_u8()? {
        0x01 => Ok(IndexStateV2::Building {
            physical: take_physical_generation(decoder)?,
            build_operation_id: take_operation_id(decoder)?,
        }),
        0x02 => Ok(IndexStateV2::Active {
            physical: take_physical_generation(decoder)?,
            completed_build_operation_id: take_operation_id(decoder)?,
        }),
        0x03 => Ok(IndexStateV2::Aborting {
            physical: take_physical_generation(decoder)?,
            build_operation_id: take_operation_id(decoder)?,
        }),
        0x04 => Ok(IndexStateV2::Dropping {
            physical: take_physical_generation(decoder)?,
            drop_operation_id: take_operation_id(decoder)?,
        }),
        0x05 => Ok(IndexStateV2::Dropped {
            last_generation: take_generation(decoder)?,
            completed_operation_id: take_operation_id(decoder)?,
        }),
        unknown => Err(unknown_discriminant("index state", unknown)),
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::config::VectorIndexDefinition;
    use crate::index_lifecycle::{
        IndexElementKind, IndexGenerationId, IndexId, IndexIdentityFamily, IndexOperationId,
        IndexRevision, IndexStateTransition, PhysicalGeneration, SubstringSource,
        ValidatedDynamicIndexDefinition, ValidatedSubstringIndexDefinition,
        ValidatedVectorIndexDefinition, VectorGenerationDescriptor, VectorPhysicalIndexId,
        VectorPhysicalLayout,
    };
    use crate::vector_model::VectorDistanceMetric;

    fn substring_record(source: SubstringSource) -> IndexRecordV2 {
        IndexRecordV2::building(
            IndexId::new(7).unwrap(),
            ValidatedDynamicIndexDefinition::Substring(
                ValidatedSubstringIndexDefinition::try_new(
                    IndexElementKind::Node,
                    "Resource",
                    source,
                    helix_grep::gram::Scheme::V1,
                )
                .unwrap(),
            ),
            IndexRevision::initial(),
            PhysicalGeneration::Text {
                generation: IndexGenerationId::initial(),
            },
            IndexOperationId::from_bytes([3; 16]).unwrap(),
        )
        .unwrap()
    }

    #[test]
    fn substring_records_round_trip_on_the_text_physical_lifecycle() {
        let property = SubstringSource::Property(
            crate::index_lifecycle::IndexComponent::try_new("property", "payload").unwrap(),
        );
        for source in [property, SubstringSource::AllStrings] {
            let building = substring_record(source);
            let active = building.transition(IndexStateTransition::Activate).unwrap();
            for record in [building, active] {
                assert_eq!(record.identity().family(), IndexIdentityFamily::Substring);
                let decoded = decode_index_record(&encode_index_record(&record)).unwrap();
                assert_eq!(decoded, record);
            }
        }
    }

    /// The whole stored value of a vector index record: header, index id,
    /// identity, definition (every setting), revision, state and physical
    /// generation. The three records cover the settings a new index gets, a
    /// record with every setting changed, and small connection limits.
    #[test]
    fn vector_index_records_have_frozen_bytes_and_round_trip() {
        let record = |definition: ValidatedVectorIndexDefinition| {
            let layout = match definition.tenant_property() {
                Some(_) => VectorPhysicalLayout::Partitioned,
                None => VectorPhysicalLayout::Unpartitioned {
                    physical_index_id: VectorPhysicalIndexId::new(9).unwrap(),
                },
            };
            let descriptor = VectorGenerationDescriptor::for_definition(&definition);
            IndexRecordV2::building(
                IndexId::new(7).unwrap(),
                ValidatedDynamicIndexDefinition::Vector(definition),
                IndexRevision::new(3).unwrap(),
                PhysicalGeneration::Vector {
                    generation: IndexGenerationId::new(5).unwrap(),
                    layout,
                    descriptor,
                },
                IndexOperationId::from_bytes([3; 16]).unwrap(),
            )
            .unwrap()
        };
        let new_index = record(
            ValidatedVectorIndexDefinition::try_from_runtime(
                &VectorIndexDefinition::new_node(
                    "Doc",
                    "embedding",
                    3,
                    VectorDistanceMetric::Cosine,
                )
                .unwrap(),
            )
            .unwrap(),
        );
        let every_setting_changed = record(
            ValidatedVectorIndexDefinition::try_new(
                IndexElementKind::Edge,
                "MENTIONS",
                "vector",
                Some("org"),
                1536,
                VectorDistanceMetric::Manhattan,
                12,
                30,
                150,
                0.25,
                31,
                0.5,
                false,
                0.2,
            )
            .unwrap(),
        )
        .transition(IndexStateTransition::Activate)
        .unwrap();
        let small_connection_limits = record(
            ValidatedVectorIndexDefinition::try_from_runtime(
                &VectorIndexDefinition::new_node(
                    "Doc",
                    "embedding",
                    3,
                    VectorDistanceMetric::Euclidean,
                )
                .unwrap()
                .with_m(4)
                .unwrap()
                .with_m0(8)
                .unwrap()
                .with_ef_construction(12)
                .unwrap(),
            )
            .unwrap(),
        );

        let hex = |record: &IndexRecordV2| {
            let encoded = encode_index_record(record);
            assert_eq!(&decode_index_record(&encoded).unwrap(), record);
            encoded
                .iter()
                .map(|byte| format!("{byte:02x}"))
                .collect::<String>()
        };
        insta::assert_snapshot!(
            format!(
                "new_index={}\nevery_setting_changed={}\nsmall_connection_limits={}\n",
                hex(&new_index),
                hex(&every_setting_changed),
                hex(&small_connection_limits),
            ),
            @"
new_index=01010000000000000007030100000003446f6300000009656d62656464696e67020100000003446f6300000009656d62656464696e67000000000301010000001000000020000000c83eb8aa3b0000002b3f4ccccd013dcccccd000000000000000301040000000000000005010000000000000009000000030101010103030303030303030303030303030303
every_setting_changed=010100000000000000070302000000084d454e54494f4e5300000006766563746f720202000000084d454e54494f4e5300000006766563746f7201000000036f72670000060003010000000c0000001e000000963e8000000000001f3f000000003e4ccccd00000000000000040204000000000000000502000006000301030003030303030303030303030303030303
small_connection_limits=01010000000000000007030100000003446f6300000009656d62656464696e67020100000003446f6300000009656d62656464696e670000000003020100000004000000080000000c3f38aa3b0000002b3f4ccccd013dcccccd000000000000000301040000000000000005010000000000000009000000030201020003030303030303030303030303030303
"
        );
    }

    /// A stored record whose layer-0 connections or construction beam are
    /// below `m` is refused with the name of the setting. No release wrote
    /// one: records are written from runtime definitions, whose builders
    /// refuse the same values.
    #[test]
    fn vector_records_with_dependent_limits_below_m_are_rejected() {
        let definition = ValidatedVectorIndexDefinition::try_new(
            IndexElementKind::Node,
            "Doc",
            "embedding",
            None::<&str>,
            3,
            VectorDistanceMetric::Cosine,
            12,
            30,
            150,
            0.25,
            31,
            0.5,
            false,
            0.2,
        )
        .unwrap();
        let descriptor = VectorGenerationDescriptor::for_definition(&definition);
        let encoded = encode_index_record(
            &IndexRecordV2::building(
                IndexId::new(7).unwrap(),
                ValidatedDynamicIndexDefinition::Vector(definition),
                IndexRevision::initial(),
                PhysicalGeneration::Vector {
                    generation: IndexGenerationId::initial(),
                    layout: VectorPhysicalLayout::Unpartitioned {
                        physical_index_id: VectorPhysicalIndexId::initial(),
                    },
                    descriptor,
                },
                IndexOperationId::from_bytes([3; 16]).unwrap(),
            )
            .unwrap(),
        );
        // `m m0 ef_construction`, each a big-endian `u32`.
        let limits = [0, 0, 0, 12, 0, 0, 0, 30, 0, 0, 0, 150];
        let offset = encoded
            .windows(limits.len())
            .position(|window| window == limits)
            .unwrap();
        let patched = |m0: u8, ef_construction: u8| {
            let mut stored = encoded.to_vec();
            stored[offset + 7] = m0;
            stored[offset + 11] = ef_construction;
            decode_index_record(&stored)
        };
        for (m0, ef_construction, message) in [
            (11, 150, "invalid V2 vector setting m0: must be at least m"),
            (
                30,
                11,
                "invalid V2 vector setting ef_construction: must be at least m",
            ),
            (1, 1, "invalid V2 vector setting m0: must be at least m"),
            (0, 150, "invalid V2 vector setting m0: must be non-zero"),
            (
                30,
                0,
                "invalid V2 vector setting ef_construction: must be non-zero",
            ),
        ] {
            assert_eq!(
                patched(m0, ef_construction).unwrap_err().to_string(),
                message
            );
        }

        let record = patched(12, 12).unwrap();
        let ValidatedDynamicIndexDefinition::Vector(definition) = record.definition() else {
            panic!("a vector record decodes to a vector definition");
        };
        assert_eq!(
            (
                definition.m(),
                definition.m0(),
                definition.ef_construction()
            ),
            (12, 12, 12)
        );
    }

    #[test]
    fn substring_record_with_a_text_identity_is_rejected() {
        const IDENTITY_FAMILY_OFFSET: usize = U8_LEN + U8_LEN + U64_LEN;
        let mut encoded =
            encode_index_record(&substring_record(SubstringSource::AllStrings)).to_vec();
        assert_eq!(encoded[IDENTITY_FAMILY_OFFSET], 0x05);
        encoded[IDENTITY_FAMILY_OFFSET] = IndexIdentityFamily::Text as u8;
        assert!(decode_index_record(&encoded).is_err());
        encoded[IDENTITY_FAMILY_OFFSET] = 0x06;
        assert!(decode_index_record(&encoded).is_err());
    }
}
