use super::*;
use bytemuck::{Pod, Zeroable};
use rand::SeedableRng;
use std::borrow::Cow;
use std::collections::HashMap;

#[derive(Debug, Clone)]
enum BinaryTestDistance {}

#[repr(C)]
#[derive(Clone, Copy, Debug, Pod, Zeroable)]
struct BinaryTestHeader {
    marker: u32,
}

impl Distance for BinaryTestDistance {
    type Header = BinaryTestHeader;
    type VectorCodec = unaligned_vector::Binary;

    fn name() -> &'static str {
        "binary-test"
    }

    fn new_header(_vector: &unaligned_vector::UnalignedVector<Self::VectorCodec>) -> Self::Header {
        BinaryTestHeader { marker: 7 }
    }

    fn distance(_p: &Item<Self>, _q: &Item<Self>) -> f32 {
        0.0
    }

    fn norm_no_header(_v: &unaligned_vector::UnalignedVector<Self::VectorCodec>) -> f32 {
        0.0
    }
}

impl distance::sealed::Sealed for BinaryTestDistance {}

#[test]
fn test_search_params() {
    let params = SearchParams::new(10).unwrap().with_ef(100).unwrap();
    assert_eq!(params.k(), 10);
    assert_eq!(params.ef(), 100);

    assert!(SearchParams::new(0).is_err());
    assert!(SearchParams::new(100).unwrap().with_ef(50).is_err());
    assert!(SearchParams::new(10)
        .unwrap()
        .with_pre_simhash_sampling_ratio(2.0)
        .is_err());
    assert!(SearchParams::new(10)
        .unwrap()
        .with_simhash_bypass_tuning(0, 4, 0.12, 3)
        .is_err());
    assert!(SearchParams::new(10)
        .unwrap()
        .with_simhash_bypass_tuning(24, 0, 0.12, 3)
        .is_err());
    assert!(SearchParams::new(10)
        .unwrap()
        .with_simhash_bypass_tuning(24, 4, 0.12, 0)
        .is_err());
    assert!(SearchParams::new(10)
        .unwrap()
        .with_simhash_sampling_ratio(f32::NAN)
        .is_err());
    assert!(SearchParams::new(10)
        .unwrap()
        .with_simhash_failure_prob(1.0)
        .is_err());

    let tuned = SearchParams::new(10)
        .unwrap()
        .with_simhash_mode(SimHashMode::Off)
        .with_pre_simhash_sampling_ratio(0.75)
        .unwrap()
        .with_simhash_bypass_tuning(2, 3, 0.25, 4)
        .unwrap()
        .with_simhash_sampling_ratio(0.5)
        .unwrap()
        .with_simhash_failure_prob(0.2)
        .unwrap();
    assert_eq!(tuned.simhash_mode, SimHashMode::Off);
    assert_eq!(
        tuned
            .pre_simhash_sampling_ratio_override
            .map(UnitInterval::get),
        Some(0.75)
    );
    assert_eq!(tuned.simhash_bypass_min_frontier.get(), 2);
    assert_eq!(tuned.simhash_bypass_window_expansions.get(), 3);
    assert_eq!(tuned.simhash_bypass_min_filter_rate.get(), 0.25);
    assert_eq!(tuned.simhash_read_budget_multiplier.get(), 4);
    assert_eq!(
        tuned.simhash_sampling_ratio_override.map(UnitInterval::get),
        Some(0.5)
    );
    assert_eq!(
        tuned
            .simhash_failure_prob_override
            .map(FailureProbability::get),
        Some(0.2)
    );
}

#[test]
fn test_decoders_reject_invalid_inputs() {
    assert_eq!(decode_metadata(&[]).unwrap_err(), "Empty metadata data");
    assert!(matches!(
        decode_item::<BinaryTestDistance>(&[0; 3], VectorDimension::try_new(8).unwrap()),
        Err(VectorItemDecodeError::HeaderTooShort { .. })
    ));
}

#[test]
fn test_item_encoding_roundtrip_binary_codec() {
    let vector = unaligned_vector::UnalignedVector::<unaligned_vector::Binary>::from_slice(&[
        1.0, -1.0, 3.0, 0.0, 2.0, -5.0, 0.0, 1.0,
    ]);
    assert_eq!(BinaryTestDistance::name(), "binary-test");
    assert_eq!(BinaryTestDistance::new_header(&vector).marker, 7);
    assert_eq!(BinaryTestDistance::norm_no_header(&vector), 0.0);
    let item = Item::<BinaryTestDistance> {
        header: BinaryTestDistance::new_header(&vector),
        vector: std::borrow::Cow::Owned(vector.into_owned()),
    };
    assert_eq!(BinaryTestDistance::distance(&item, &item), 0.0);

    let encoded = encode_item(&item);
    let decoded =
        decode_item::<BinaryTestDistance>(&encoded, VectorDimension::try_new(8).unwrap()).unwrap();

    assert_eq!(decoded.header.marker, 7);
    assert_eq!(decoded.vector.as_bytes(), item.vector.as_bytes());
}

#[test]
fn test_item_encoding_roundtrip_f32_codec() {
    let vector = unaligned_vector::UnalignedVector::<f32>::from_slice(&[1.0, -2.0, 0.5, 3.25]);
    let item = Item::<distance::Cosine> {
        header: distance::Cosine::new_header(&vector),
        vector: std::borrow::Cow::Owned(vector.into_owned()),
    };

    let encoded = encode_item(&item);
    let decoded =
        decode_item::<distance::Cosine>(&encoded, VectorDimension::try_new(4).unwrap()).unwrap();

    assert_eq!(
        bytemuck::bytes_of(&decoded.header),
        bytemuck::bytes_of(&item.header)
    );
    assert_eq!(decoded.vector.as_bytes(), item.vector.as_bytes());
}

#[test]
fn item_decoder_rejects_dimension_finiteness_header_and_trailing_payload_corruption() {
    let vector = unaligned_vector::UnalignedVector::<f32>::from_slice(&[1.0, 2.0, 3.0]);
    let item = Item::<distance::Cosine> {
        header: distance::Cosine::new_header(&vector),
        vector,
    };
    let encoded = encode_item(&item);
    let dimension = VectorDimension::try_new(3).unwrap();

    assert!(matches!(
        decode_item::<distance::Cosine>(&encoded, VectorDimension::try_new(2).unwrap()),
        Err(VectorItemDecodeError::DimensionMismatch {
            expected: 2,
            actual: 3
        })
    ));

    let mut trailing = encoded.to_vec();
    trailing.extend_from_slice(&4.0_f32.to_ne_bytes());
    assert!(matches!(
        decode_item::<distance::Cosine>(&trailing, dimension),
        Err(VectorItemDecodeError::DimensionMismatch {
            expected: 3,
            actual: 4
        })
    ));

    let mut non_finite = encoded.to_vec();
    let header_size = core::mem::size_of::<<distance::Cosine as Distance>::Header>();
    non_finite[header_size..header_size + core::mem::size_of::<f32>()]
        .copy_from_slice(&f32::NAN.to_ne_bytes());
    assert!(matches!(
        decode_item::<distance::Cosine>(&non_finite, dimension),
        Err(VectorItemDecodeError::NonFiniteComponent { index: 0 })
    ));

    let mut wrong_header = encoded.to_vec();
    wrong_header[0] ^= 1;
    assert!(matches!(
        decode_item::<distance::Cosine>(&wrong_header, dimension),
        Err(VectorItemDecodeError::HeaderMismatch)
    ));
}

#[test]
fn test_index_id_deterministic() {
    let id_a = index_id_from_name("idx");
    let id_b = index_id_from_name("idx");
    let id_c = index_id_from_name("other_idx");

    assert_eq!(id_a, id_b);
    assert_ne!(id_a, id_c);
}

#[test]
fn test_layer_selection() {
    use rand::rngs::StdRng;

    let ml = default_ml_for_m(16);
    let mut rng = StdRng::seed_from_u64(42);

    // Generate 1000 layers and check distribution
    let mut layers = vec![];
    for _ in 0..1000 {
        let layer = select_layer(ml, &mut rng);
        layers.push(layer);
    }

    // Most nodes should be at layer 0
    let layer_0_count = layers.iter().filter(|&&l| l == 0).count();
    assert!(
        layer_0_count > 850,
        "Expected >850 nodes at layer 0 for m=16-derived ml, got {}",
        layer_0_count
    );

    // Some nodes should be at higher layers
    let higher_layers = layers.iter().filter(|&&l| l > 0).count();
    assert!(higher_layers > 0, "Expected some nodes at higher layers");
    assert!(
        higher_layers < 200,
        "Expected <200 nodes above layer 0 for m=16-derived ml, got {}",
        higher_layers
    );

    // Very few nodes should be at very high layers
    let very_high = layers.iter().filter(|&&l| l > 5).count();
    assert!(
        very_high < 50,
        "Expected <50 nodes at layer >5, got {}",
        very_high
    );

    assert!(layers.iter().all(|&l| l <= MAX_SELECTED_LAYER));
}

fn euclidean_item(value: f32) -> Item<'static, distance::Euclidean> {
    let vector = unaligned_vector::UnalignedVector::<f32>::from_vec(vec![value]);
    Item::<distance::Euclidean> {
        header: distance::Euclidean::new_header(&vector),
        vector: Cow::Owned(vector.into_owned()),
    }
}

#[test]
fn test_select_diverse_prefers_separated_candidates() {
    let query = euclidean_item(0.0);

    let mut item_map: HashMap<NodeId, Item<'static, distance::Euclidean>> = HashMap::new();
    item_map.insert(1, euclidean_item(1.0));
    item_map.insert(2, euclidean_item(1.1));
    item_map.insert(3, euclidean_item(-10.0));
    item_map.insert(4, euclidean_item(20.0));

    let mut candidates = [
        Candidate::try_new(
            1,
            distance::Euclidean::distance(&query, item_map.get(&1).unwrap()),
        )
        .unwrap(),
        Candidate::try_new(
            2,
            distance::Euclidean::distance(&query, item_map.get(&2).unwrap()),
        )
        .unwrap(),
        Candidate::try_new(
            3,
            distance::Euclidean::distance(&query, item_map.get(&3).unwrap()),
        )
        .unwrap(),
        Candidate::try_new(
            4,
            distance::Euclidean::distance(&query, item_map.get(&4).unwrap()),
        )
        .unwrap(),
    ];
    candidates.sort();

    let selected = select_diverse(
        &query,
        candidates
            .iter()
            .map(|&candidate| (candidate, item_map.get(&candidate.node_id))),
        2,
    )
    .unwrap();
    assert_eq!(selected, vec![1, 3]);
}

#[test]
fn test_select_diverse_skips_missing_items_and_backfills() {
    let query = euclidean_item(0.0);
    let mut item_map: HashMap<NodeId, Item<'static, distance::Euclidean>> = HashMap::new();
    item_map.insert(1, euclidean_item(1.0));
    item_map.insert(2, euclidean_item(1.1));
    let candidates = [
        Candidate::try_new(99, 0.5).unwrap(),
        Candidate::try_new(1, 1.0).unwrap(),
        Candidate::try_new(2, 1.1).unwrap(),
    ];

    let selected = select_diverse(
        &query,
        candidates
            .iter()
            .map(|&candidate| (candidate, item_map.get(&candidate.node_id))),
        2,
    )
    .unwrap();
    assert_eq!(selected, vec![1, 2]);
}

#[test]
fn test_layer_selection_handles_zero_uniform() {
    let ml = default_ml_for_m(16);
    let layer = select_layer_from_uniform(ml, 0.0);
    assert!(layer <= MAX_SELECTED_LAYER);
    assert_ne!(layer, u16::MAX);

    assert_eq!(select_layer_from_uniform(f32::NAN, 1.0), 0);
    assert!(select_layer_from_uniform(ml, f32::NAN) <= MAX_SELECTED_LAYER);
}

#[test]
fn test_layer_selection_caps_extreme_values() {
    let layer = select_layer_from_uniform(1_000.0, f32::MIN_POSITIVE);
    assert_eq!(layer, MAX_SELECTED_LAYER);
}
