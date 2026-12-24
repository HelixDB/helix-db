//! Frozen pre-V2 vector metadata archive.

use rkyv::util::AlignedVec;
use rkyv::{Archive, Deserialize as RkyvDeserialize, Serialize as RkyvSerialize};

use crate::encoding::error::EncodingError;
use crate::encoding::v2::values::indexes::vector::metadata::{
    VectorIndexConfig, VectorIndexMetadata,
};
use crate::encoding::NodeId;

#[allow(dead_code)]
#[derive(Debug, Clone, Archive, RkyvSerialize, RkyvDeserialize)]
struct LegacyVectorIndexConfig {
    index_name: String,
    property_name: String,
    dimension: usize,
    m: usize,
    m0: usize,
    ef_construction: usize,
    ml: f32,
    simhash_threshold: usize,
    sampling_ratio: f32,
    adaptive_enabled: bool,
    adaptive_failure_prob: f32,
    reorder_enabled: bool,
    reorder_min_interval_secs: u64,
    reorder_min_queries: u64,
    reorder_min_heat_edges: usize,
    reorder_heat_capacity: usize,
    reorder_prefetch_window: usize,
    reorder_max_nodes_per_pass: usize,
    reorder_max_bytes_per_pass: usize,
    reorder_max_pass_secs: u64,
    reorder_gate_window_secs: u64,
    reorder_max_read_ops_per_sec: f64,
    reorder_max_write_ops_per_sec: f64,
    reorder_max_total_mem_bytes: u64,
    reorder_max_wal_buffer_bytes: u64,
    reorder_max_vector_l0_ssts: u64,
    reorder_abort_on_pressure: bool,
    reorder_cooldown_secs: u64,
    reorder_lease_enabled: bool,
    reorder_lease_ttl_secs: u64,
    reorder_kill_switch: bool,
    reorder_drain_mode: bool,
    reorder_lease_margin_secs: u64,
    reorder_tick_enabled: bool,
    reorder_tick_interval_secs: u64,
}

#[derive(Debug, Clone, Archive, RkyvSerialize, RkyvDeserialize)]
struct LegacyVectorIndexMetadata {
    config: LegacyVectorIndexConfig,
    entry_point: Option<NodeId>,
    max_layer: u16,
    count: u64,
}

/// Decodes pre-V2 production metadata and drops only retired reorder controls.
pub(crate) fn decode_legacy_metadata(data: &[u8]) -> Result<VectorIndexMetadata, EncodingError> {
    if data.is_empty() {
        return Err(EncodingError::Custom("Empty metadata data".to_string()));
    }
    const ALIGNMENT: usize = core::mem::align_of::<rkyv::Archived<LegacyVectorIndexMetadata>>();
    let mut aligned = AlignedVec::<ALIGNMENT>::new();
    aligned.extend_from_slice(data);
    let archived = rkyv::access::<rkyv::Archived<LegacyVectorIndexMetadata>, rkyv::rancor::Error>(
        aligned.as_slice(),
    )
    .map_err(|error| {
        EncodingError::Custom(format!(
            "Failed to access archived legacy metadata: {error}"
        ))
    })?;
    let legacy = rkyv::deserialize::<LegacyVectorIndexMetadata, rkyv::rancor::Error>(archived)
        .map_err(|error| {
            EncodingError::Custom(format!(
                "Failed to deserialize legacy vector metadata: {error}"
            ))
        })?;
    Ok(VectorIndexMetadata {
        config: VectorIndexConfig {
            index_name: legacy.config.index_name,
            property_name: legacy.config.property_name,
            dimension: legacy.config.dimension,
            m: legacy.config.m,
            m0: legacy.config.m0,
            ef_construction: legacy.config.ef_construction,
            ml: legacy.config.ml,
            simhash_threshold: legacy.config.simhash_threshold,
            sampling_ratio: legacy.config.sampling_ratio,
            adaptive_enabled: legacy.config.adaptive_enabled,
            adaptive_failure_prob: legacy.config.adaptive_failure_prob,
        },
        entry_point: legacy.entry_point,
        max_layer: legacy.max_layer,
        count: legacy.count,
    })
}

/// Encodes the frozen pre-V2 metadata shape for migration fixtures.
#[cfg(any(test, feature = "production-scale"))]
pub(crate) fn encode_legacy_metadata_for_contract(
    metadata: &VectorIndexMetadata,
) -> AlignedVec<16> {
    let config = &metadata.config;
    rkyv::to_bytes::<rkyv::rancor::Error>(&LegacyVectorIndexMetadata {
        config: LegacyVectorIndexConfig {
            index_name: config.index_name.clone(),
            property_name: config.property_name.clone(),
            dimension: config.dimension,
            m: config.m,
            m0: config.m0,
            ef_construction: config.ef_construction,
            ml: config.ml,
            simhash_threshold: config.simhash_threshold,
            sampling_ratio: config.sampling_ratio,
            adaptive_enabled: config.adaptive_enabled,
            adaptive_failure_prob: config.adaptive_failure_prob,
            reorder_enabled: false,
            reorder_min_interval_secs: 0,
            reorder_min_queries: 0,
            reorder_min_heat_edges: 0,
            reorder_heat_capacity: 0,
            reorder_prefetch_window: 0,
            reorder_max_nodes_per_pass: 0,
            reorder_max_bytes_per_pass: 0,
            reorder_max_pass_secs: 0,
            reorder_gate_window_secs: 0,
            reorder_max_read_ops_per_sec: 0.0,
            reorder_max_write_ops_per_sec: 0.0,
            reorder_max_total_mem_bytes: 0,
            reorder_max_wal_buffer_bytes: 0,
            reorder_max_vector_l0_ssts: 0,
            reorder_abort_on_pressure: false,
            reorder_cooldown_secs: 0,
            reorder_lease_enabled: false,
            reorder_lease_ttl_secs: 0,
            reorder_kill_switch: false,
            reorder_drain_mode: false,
            reorder_lease_margin_secs: 0,
            reorder_tick_enabled: false,
            reorder_tick_interval_secs: 0,
        },
        entry_point: metadata.entry_point,
        max_layer: metadata.max_layer,
        count: metadata.count,
    })
    .expect("production legacy metadata fixture has a bounded archived shape")
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn legacy_metadata_projects_only_the_live_physical_contract() {
        let current = VectorIndexMetadata {
            config: VectorIndexConfig {
                index_name: "legacy-metadata".to_string(),
                property_name: "embedding".to_string(),
                dimension: 3,
                m: 16,
                m0: 32,
                ef_construction: 200,
                ml: 0.5,
                simhash_threshold: 43,
                sampling_ratio: 0.8,
                adaptive_enabled: true,
                adaptive_failure_prob: 0.1,
            },
            entry_point: Some(42),
            max_layer: 2,
            count: 9,
        };
        let encoded = encode_legacy_metadata_for_contract(&current);
        let decoded = decode_legacy_metadata(&encoded).unwrap();
        assert_eq!(decoded.config.index_name, "legacy-metadata");
        assert_eq!(decoded.config.m0, 32);
        assert_eq!(decoded.entry_point, Some(42));
        assert_eq!(decoded.count, 9);
        assert!(decode_legacy_metadata(&[]).is_err());
        assert!(decode_legacy_metadata(b"malformed").is_err());
        let mut trailing = encoded.to_vec();
        trailing.push(0);
        assert!(decode_legacy_metadata(&trailing).is_err());
    }

    // Golden: frozen pre-V2 vector metadata rkyv archives (little-endian,
    // 4-byte usize, aligned). Root layout (248 bytes): `index_name` and
    // `property_name` at +0/+8, the eleven live config fields at +16..+52, the
    // 24 retired `reorder_*` fields at +52..+216, the `entry_point` tag at +216
    // and its payload at +224, `max_layer` at +232, `count` at +240. Out-of-line
    // string bytes precede the root.
    /// `live_fields()` exactly as the fixture encoder writes it (root at +24).
    const GOLDEN_LIVE_FIELDS_ARCHIVE: &[u8] = b"\
        \x6C\x65\x67\x61\x63\x79\x2D\x6D\x65\x74\x61\x64\x61\x74\x61\x65\
        \x6D\x62\x65\x64\x64\x69\x6E\x67\x8F\x00\x00\x00\xE8\xFF\xFF\xFF\
        \x89\x00\x00\x00\xEF\xFF\xFF\xFF\x03\x00\x00\x00\x10\x00\x00\x00\
        \x20\x00\x00\x00\xC8\x00\x00\x00\x00\x00\x00\x3F\x2B\x00\x00\x00\
        \xCD\xCC\x4C\x3F\x01\x00\x00\x00\xCD\xCC\xCC\x3D\x00\x00\x00\x00\
        \x00\x00\x00\x00\x00\x00\x00\x00\x00\x00\x00\x00\x00\x00\x00\x00\
        \x00\x00\x00\x00\x00\x00\x00\x00\x00\x00\x00\x00\x00\x00\x00\x00\
        \x00\x00\x00\x00\x00\x00\x00\x00\x00\x00\x00\x00\x00\x00\x00\x00\
        \x00\x00\x00\x00\x00\x00\x00\x00\x00\x00\x00\x00\x00\x00\x00\x00\
        \x00\x00\x00\x00\x00\x00\x00\x00\x00\x00\x00\x00\x00\x00\x00\x00\
        \x00\x00\x00\x00\x00\x00\x00\x00\x00\x00\x00\x00\x00\x00\x00\x00\
        \x00\x00\x00\x00\x00\x00\x00\x00\x00\x00\x00\x00\x00\x00\x00\x00\
        \x00\x00\x00\x00\x00\x00\x00\x00\x00\x00\x00\x00\x00\x00\x00\x00\
        \x00\x00\x00\x00\x00\x00\x00\x00\x00\x00\x00\x00\x00\x00\x00\x00\
        \x00\x00\x00\x00\x00\x00\x00\x00\x00\x00\x00\x00\x00\x00\x00\x00\
        \x01\x00\x00\x00\x00\x00\x00\x00\x2A\x00\x00\x00\x00\x00\x00\x00\
        \x02\x00\x00\x00\x00\x00\x00\x00\x09\x00\x00\x00\x00\x00\x00\x00";
    /// `edge_values()`: inline empty/multi-byte strings, NaN, -0.0, +inf, maxima.
    const GOLDEN_EDGE_VALUES_ARCHIVE: &[u8] = b"\
        \xFF\xFF\xFF\xFF\xFF\xFF\xFF\xFF\x76\xC3\xA9\xFF\xFF\xFF\xFF\xFF\
        \xFF\xFF\xFF\xFF\x00\x00\x00\x00\x01\x00\x00\x00\x02\x00\x00\x00\
        \x00\x00\xC0\x7F\x00\x00\x00\x00\x00\x00\x00\x80\x00\x00\x00\x00\
        \x00\x00\x80\x7F\x00\x00\x00\x00\x00\x00\x00\x00\x00\x00\x00\x00\
        \x00\x00\x00\x00\x00\x00\x00\x00\x00\x00\x00\x00\x00\x00\x00\x00\
        \x00\x00\x00\x00\x00\x00\x00\x00\x00\x00\x00\x00\x00\x00\x00\x00\
        \x00\x00\x00\x00\x00\x00\x00\x00\x00\x00\x00\x00\x00\x00\x00\x00\
        \x00\x00\x00\x00\x00\x00\x00\x00\x00\x00\x00\x00\x00\x00\x00\x00\
        \x00\x00\x00\x00\x00\x00\x00\x00\x00\x00\x00\x00\x00\x00\x00\x00\
        \x00\x00\x00\x00\x00\x00\x00\x00\x00\x00\x00\x00\x00\x00\x00\x00\
        \x00\x00\x00\x00\x00\x00\x00\x00\x00\x00\x00\x00\x00\x00\x00\x00\
        \x00\x00\x00\x00\x00\x00\x00\x00\x00\x00\x00\x00\x00\x00\x00\x00\
        \x00\x00\x00\x00\x00\x00\x00\x00\x00\x00\x00\x00\x00\x00\x00\x00\
        \x00\x00\x00\x00\x00\x00\x00\x00\x00\x00\x00\x00\x00\x00\x00\x00\
        \x00\x00\x00\x00\x00\x00\x00\x00\xFF\xFF\x00\x00\x00\x00\x00\x00\
        \xFF\xFF\xFF\xFF\xFF\xFF\xFF\xFF";
    /// `retired_reorder_fields()`: every retired field non-zero, as deployed
    /// writers persisted them.
    const GOLDEN_RETIRED_REORDER_ARCHIVE: &[u8] = b"\
        \x6E\x69\x6E\x65\x2D\x63\x68\x61\x72\x00\x00\x00\x00\x00\x00\x00\
        \x65\x69\x67\x68\x74\x2D\x63\x68\x89\x00\x00\x00\xE8\xFF\xFF\xFF\
        \x04\x00\x00\x00\x05\x00\x00\x00\x06\x00\x00\x00\x07\x00\x00\x00\
        \xFF\xFF\x7F\x7F\x08\x00\x00\x00\x00\x00\x80\x00\x01\x00\x00\x00\
        \x00\x00\x80\xFF\x01\x00\x00\x00\x11\x11\x11\x11\x11\x11\x11\x11\
        \x22\x22\x22\x22\x22\x22\x22\x22\x33\x33\x33\x33\x44\x44\x44\x44\
        \x55\x55\x55\x55\x66\x66\x66\x66\x77\x77\x77\x77\x00\x00\x00\x00\
        \x88\x88\x88\x88\x88\x88\x88\x88\x99\x99\x99\x99\x99\x99\x99\x99\
        \x00\x00\x00\x00\x00\x00\xF8\x3F\x00\x00\x00\x00\x00\x00\x02\xC0\
        \xAA\xAA\xAA\xAA\xAA\xAA\xAA\xAA\xBB\xBB\xBB\xBB\xBB\xBB\xBB\xBB\
        \xCC\xCC\xCC\xCC\xCC\xCC\xCC\xCC\x01\x00\x00\x00\x00\x00\x00\x00\
        \xDD\xDD\xDD\xDD\xDD\xDD\xDD\xDD\x00\x00\x00\x00\x00\x00\x00\x00\
        \xEE\xEE\xEE\xEE\xEE\xEE\xEE\xEE\x01\x00\x00\x00\x00\x00\x00\x00\
        \x0F\x0F\x0F\x0F\x0F\x0F\x0F\x0F\x01\x00\x00\x00\x00\x00\x00\x00\
        \x08\x07\x06\x05\x04\x03\x02\x01\x01\x00\x00\x00\x00\x00\x00\x00\
        \x00\x00\x00\x00\x00\x00\x00\x00\x00\x00\x00\x00\x00\x00\x00\x00\
        \x00\x00\x00\x00\x00\x00\x00\x00";
    const LIVE_FIELDS_ENTRY_POINT_TAG: usize = 24 + 216;
    const LIVE_FIELDS_ADAPTIVE_ENABLED: usize = 24 + 44;
    const LIVE_FIELDS_REORDER_ENABLED: usize = 24 + 52;

    fn live_fields() -> VectorIndexMetadata {
        VectorIndexMetadata {
            config: VectorIndexConfig {
                index_name: "legacy-metadata".to_string(),
                property_name: "embedding".to_string(),
                dimension: 3,
                m: 16,
                m0: 32,
                ef_construction: 200,
                ml: 0.5,
                simhash_threshold: 43,
                sampling_ratio: 0.8,
                adaptive_enabled: true,
                adaptive_failure_prob: 0.1,
            },
            entry_point: Some(42),
            max_layer: 2,
            count: 9,
        }
    }

    fn edge_values() -> VectorIndexMetadata {
        VectorIndexMetadata {
            config: VectorIndexConfig {
                index_name: String::new(),
                property_name: "v\u{e9}".to_string(),
                dimension: usize::try_from(u32::MAX).unwrap(),
                m: 0,
                m0: 1,
                ef_construction: 2,
                ml: f32::NAN,
                simhash_threshold: 0,
                sampling_ratio: -0.0,
                adaptive_enabled: false,
                adaptive_failure_prob: f32::INFINITY,
            },
            entry_point: None,
            max_layer: u16::MAX,
            count: u64::MAX,
        }
    }

    fn retired_reorder_fields() -> LegacyVectorIndexMetadata {
        LegacyVectorIndexMetadata {
            config: LegacyVectorIndexConfig {
                index_name: "eight-ch".to_string(),
                property_name: "nine-char".to_string(),
                dimension: 4,
                m: 5,
                m0: 6,
                ef_construction: 7,
                ml: f32::MAX,
                simhash_threshold: 8,
                sampling_ratio: f32::MIN_POSITIVE,
                adaptive_enabled: true,
                adaptive_failure_prob: f32::NEG_INFINITY,
                reorder_enabled: true,
                reorder_min_interval_secs: 0x1111_1111_1111_1111,
                reorder_min_queries: 0x2222_2222_2222_2222,
                reorder_min_heat_edges: 0x3333_3333,
                reorder_heat_capacity: 0x4444_4444,
                reorder_prefetch_window: 0x5555_5555,
                reorder_max_nodes_per_pass: 0x6666_6666,
                reorder_max_bytes_per_pass: 0x7777_7777,
                reorder_max_pass_secs: 0x8888_8888_8888_8888,
                reorder_gate_window_secs: 0x9999_9999_9999_9999,
                reorder_max_read_ops_per_sec: 1.5,
                reorder_max_write_ops_per_sec: -2.25,
                reorder_max_total_mem_bytes: 0xAAAA_AAAA_AAAA_AAAA,
                reorder_max_wal_buffer_bytes: 0xBBBB_BBBB_BBBB_BBBB,
                reorder_max_vector_l0_ssts: 0xCCCC_CCCC_CCCC_CCCC,
                reorder_abort_on_pressure: true,
                reorder_cooldown_secs: 0xDDDD_DDDD_DDDD_DDDD,
                reorder_lease_enabled: false,
                reorder_lease_ttl_secs: 0xEEEE_EEEE_EEEE_EEEE,
                reorder_kill_switch: true,
                reorder_drain_mode: false,
                reorder_lease_margin_secs: 0x0F0F_0F0F_0F0F_0F0F,
                reorder_tick_enabled: true,
                reorder_tick_interval_secs: 0x0102_0304_0506_0708,
            },
            entry_point: Some(0),
            max_layer: 0,
            count: 0,
        }
    }

    fn assert_same_metadata(actual: &VectorIndexMetadata, expected: &VectorIndexMetadata) {
        let (actual_config, expected_config) = (&actual.config, &expected.config);
        assert_eq!(actual_config.index_name, expected_config.index_name);
        assert_eq!(actual_config.property_name, expected_config.property_name);
        assert_eq!(actual_config.dimension, expected_config.dimension);
        assert_eq!(actual_config.m, expected_config.m);
        assert_eq!(actual_config.m0, expected_config.m0);
        assert_eq!(
            actual_config.ef_construction,
            expected_config.ef_construction
        );
        assert_eq!(actual_config.ml.to_bits(), expected_config.ml.to_bits());
        assert_eq!(
            actual_config.simhash_threshold,
            expected_config.simhash_threshold
        );
        assert_eq!(
            actual_config.sampling_ratio.to_bits(),
            expected_config.sampling_ratio.to_bits()
        );
        assert_eq!(
            actual_config.adaptive_enabled,
            expected_config.adaptive_enabled
        );
        assert_eq!(
            actual_config.adaptive_failure_prob.to_bits(),
            expected_config.adaptive_failure_prob.to_bits()
        );
        assert_eq!(actual.entry_point, expected.entry_point);
        assert_eq!(actual.max_layer, expected.max_layer);
        assert_eq!(actual.count, expected.count);
    }

    #[test]
    fn legacy_metadata_archives_are_byte_frozen() {
        assert_eq!(
            encode_legacy_metadata_for_contract(&live_fields()).as_slice(),
            GOLDEN_LIVE_FIELDS_ARCHIVE
        );
        assert_eq!(
            encode_legacy_metadata_for_contract(&edge_values()).as_slice(),
            GOLDEN_EDGE_VALUES_ARCHIVE
        );
        assert_eq!(
            rkyv::to_bytes::<rkyv::rancor::Error>(&retired_reorder_fields())
                .unwrap()
                .as_slice(),
            GOLDEN_RETIRED_REORDER_ARCHIVE
        );

        let retired_projection = VectorIndexMetadata {
            config: VectorIndexConfig {
                index_name: "eight-ch".to_string(),
                property_name: "nine-char".to_string(),
                dimension: 4,
                m: 5,
                m0: 6,
                ef_construction: 7,
                ml: f32::MAX,
                simhash_threshold: 8,
                sampling_ratio: f32::MIN_POSITIVE,
                adaptive_enabled: true,
                adaptive_failure_prob: f32::NEG_INFINITY,
            },
            entry_point: Some(0),
            max_layer: 0,
            count: 0,
        };
        for (archive, expected) in [
            (GOLDEN_LIVE_FIELDS_ARCHIVE, live_fields()),
            (GOLDEN_EDGE_VALUES_ARCHIVE, edge_values()),
            (GOLDEN_RETIRED_REORDER_ARCHIVE, retired_projection),
        ] {
            assert_same_metadata(&decode_legacy_metadata(archive).unwrap(), &expected);
        }
    }

    #[test]
    fn legacy_metadata_rejects_corruptions_of_the_frozen_archive() {
        let corrupt = |offset: usize, byte: u8| {
            let mut bytes = GOLDEN_LIVE_FIELDS_ARCHIVE.to_vec();
            bytes[offset] = byte;
            bytes
        };
        // The current archive is shorter; migration relies on the legacy
        // decoder rejecting it to tell the two formats apart.
        let current =
            crate::encoding::v2::values::indexes::vector::metadata::encode_metadata(&live_fields());
        for invalid in [
            GOLDEN_LIVE_FIELDS_ARCHIVE[..GOLDEN_LIVE_FIELDS_ARCHIVE.len() - 1].to_vec(),
            corrupt(LIVE_FIELDS_ENTRY_POINT_TAG, 2),
            corrupt(LIVE_FIELDS_ADAPTIVE_ENABLED, 2),
            corrupt(LIVE_FIELDS_REORDER_ENABLED, 2),
            current.to_vec(),
        ] {
            assert!(matches!(
                decode_legacy_metadata(&invalid),
                Err(EncodingError::Custom(message))
                    if message.starts_with("Failed to access archived legacy metadata: ")
            ));
        }
    }
}
