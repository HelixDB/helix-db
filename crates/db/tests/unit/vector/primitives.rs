//! Production contracts for active f32 and policy-neutral vector primitives.
//!
//! This child module executes the real byte-view, SimHash,
//! candidate-ordering, typed-result, and query-local randomness boundaries.
//! It performs no database I/O, so coverage cannot introduce or migrate a
//! persisted representation.

use std::borrow::{Borrow, Cow};
use std::cell::Cell;
use std::num::NonZeroUsize;

use super::*;
use crate::encoding::v2::values::indexes::vector as vector_values;
use crate::encoding::v2::values::indexes::vector::simhash::SIMHASH_BITS;
use crate::encoding::v2::values::indexes::vector::{ActiveScoreSemantic, VectorEntityKind};
use crate::search::vector::dimension::VectorDimensionMismatch;
use crate::search::vector::distance::{Cosine, Distance};
use crate::search::vector::domain::VectorValidationError;
use crate::search::vector::hnsw::randomness::select_layer_from_uniform;
use crate::search::vector::hnsw::{model, randomness};
use crate::search::vector::item::decode_item_borrowed;
use crate::search::vector::{distance, *};

/// Exercises every typed vector-item decoder result.
#[test]
fn item_decoder_contracts() {
    let dimension = VectorDimension::try_new(3).unwrap();
    let item = Item::<distance::Cosine>::new(vec![1.0, 2.0, 3.0]);
    let encoded = encode_item(&item);
    assert_eq!(
        decode_item_borrowed::<distance::Cosine>(&encoded, dimension)
            .unwrap()
            .vector
            .to_vec(),
        vec![1.0, 2.0, 3.0]
    );
    assert!(decode_item::<distance::Cosine>(&encoded, dimension).is_ok());

    assert!(matches!(
        decode_item_borrowed::<distance::Cosine>(&[], dimension),
        Err(VectorItemDecodeError::HeaderTooShort { .. })
    ));
    const COSINE_HEADER_LEN: usize = vector_values::item::HEADER_LEN;
    let invalid_payload = vec![0_u8; COSINE_HEADER_LEN + 1];
    assert!(matches!(
        decode_item_borrowed::<distance::Cosine>(&invalid_payload, dimension),
        Err(VectorItemDecodeError::InvalidPayload(_))
    ));
    assert!(matches!(
        decode_item_borrowed::<distance::Cosine>(&encoded, VectorDimension::try_new(2).unwrap(),),
        Err(VectorItemDecodeError::InvalidVector(
            VectorValidationError::DimensionMismatch(VectorDimensionMismatch {
                expected: 2,
                actual: 3,
            })
        ))
    ));

    let mut non_finite = encoded.to_vec();
    const COMPONENT_LEN: usize = vector_values::item::COMPONENT_LEN;
    non_finite[COSINE_HEADER_LEN..COSINE_HEADER_LEN + COMPONENT_LEN]
        .copy_from_slice(&f32::NAN.to_ne_bytes());
    assert!(matches!(
        decode_item_borrowed::<distance::Cosine>(&non_finite, dimension),
        Err(VectorItemDecodeError::InvalidVector(
            VectorValidationError::NonFiniteComponent { index: 0 }
        ))
    ));

    let mut wrong_header = encoded.to_vec();
    let Some(first_header_byte) = wrong_header.first_mut() else {
        panic!("encoded cosine item contains a header")
    };
    *first_header_byte ^= 1;
    assert!(matches!(
        decode_item_borrowed::<distance::Cosine>(&wrong_header, dimension),
        Err(VectorItemDecodeError::HeaderMismatch)
    ));
}

/// Exercises both allocation-free f32 SimHash paths and their closed errors.
#[test]
fn simhash_byte_view_contracts() {
    let values = [
        0.0,
        -0.0,
        f32::from_bits(1),
        -f32::from_bits(1),
        0.5,
        -0.25,
        1.0,
        -1.0,
    ];
    let hasher = simhash::SimHasher::new_with_seed(values.len(), 42);
    let expected = hasher.hash_from_slice(&values).unwrap();

    let aligned = unaligned_vector::UnalignedVector::from_slice(&values);
    assert!(bytemuck::try_cast_slice::<u8, f32>(aligned.as_bytes()).is_ok());
    assert_eq!(aligned.compute_simhash(&hasher).unwrap(), expected);

    let value_bytes = core::mem::size_of_val(&values);
    let mut storage = Vec::with_capacity(core::mem::align_of::<f32>() + value_bytes);
    let base = storage.as_ptr() as usize;
    let prefix_len = (1..=core::mem::align_of::<f32>())
        .find(|offset| !(base + offset).is_multiple_of(core::mem::align_of::<f32>()))
        .unwrap();
    storage.resize(prefix_len, 0);
    storage.extend(values.iter().flat_map(|value| value.to_ne_bytes()));
    let payload = &storage[storage.len() - value_bytes..storage.len()];
    assert!(bytemuck::try_cast_slice::<u8, f32>(payload).is_err());
    let unaligned = unaligned_vector::UnalignedVector::from_bytes(payload).unwrap();
    assert_eq!(unaligned.compute_simhash(&hasher).unwrap(), expected);

    assert_eq!(
        hasher.hash_from_repeated_iter(|| values[..values.len() - 1].iter().copied()),
        Err(simhash::SimHashError::DimensionMismatch {
            expected: values.len(),
            actual: values.len() - 1,
        })
    );
    let calls = Cell::new(0);
    assert_eq!(
        hasher.hash_from_repeated_iter(|| {
            let call = calls.get();
            calls.set(call + 1);
            if call == 0 {
                values.iter().copied()
            } else {
                values[..values.len() - 1].iter().copied()
            }
        }),
        Err(simhash::SimHashError::DimensionMismatch {
            expected: values.len(),
            actual: values.len() - 1,
        })
    );
}

/// Exercises every active primitive boundary.
#[test]
fn active_primitive_contracts() {
    let item = Item::<distance::Cosine>::new(vec![3.0, 4.0]);
    let cloned = item.clone();
    assert_eq!(cloned.vector.to_vec(), [3.0, 4.0]);
    assert!(format!("{cloned:?}").contains("Item"));
    let owned = cloned.into_owned();
    assert_eq!(owned.vector.to_vec(), [3.0, 4.0]);
    assert_eq!(distance::Cosine::norm(&owned), 5.0);

    assert!(matches!(
        VectorIndexConfig::new(" ", "embedding", 3).validate(),
        Err(VectorConfigError::EmptyIndexName)
    ));
    assert!(matches!(
        VectorIndexConfig::new("documents", " ", 3).validate(),
        Err(VectorConfigError::EmptyPropertyName)
    ));
    let mut excessive_threshold = VectorIndexConfig::new("documents", "embedding", 3);
    excessive_threshold.simhash_threshold = SIMHASH_BITS + 1;
    assert!(excessive_threshold.validate().is_err());
    let mut zero_connections = VectorIndexConfig::new("documents", "embedding", 3);
    zero_connections.m = 0;
    assert!(zero_connections.validate().is_err());
    let mut insufficient_layer0 = VectorIndexConfig::new("documents", "embedding", 3);
    insufficient_layer0.m0 = 1;
    assert!(insufficient_layer0.validate().is_err());
    let mut insufficient_construction = VectorIndexConfig::new("documents", "embedding", 3);
    insufficient_construction.ef_construction = 1;
    assert!(insufficient_construction.validate().is_err());
    let mut invalid_multiplier = VectorIndexConfig::new("documents", "embedding", 3);
    invalid_multiplier.ml = f32::NAN;
    assert!(invalid_multiplier.validate().is_err());
    let mut invalid_sampling = VectorIndexConfig::new("documents", "embedding", 3);
    invalid_sampling.sampling_ratio = f32::NAN;
    assert!(invalid_sampling.validate().is_err());
    let mut invalid_failure = VectorIndexConfig::new("documents", "embedding", 3);
    invalid_failure.adaptive_failure_prob = 1.0;
    assert!(invalid_failure.validate().is_err());
    let invalid_metadata = VectorIndexMetadata {
        config: invalid_failure,
        entry_point: None,
        max_layer: 0,
        count: 0,
    };
    assert!(invalid_metadata.validated_state().is_err());
    assert_eq!(
        VectorDimension::try_new_with_max(3, NonZeroUsize::new(4).unwrap())
            .unwrap()
            .get(),
        3
    );
    assert!(matches!(
        VectorDimension::try_new_with_max(5, NonZeroUsize::new(4).unwrap()),
        Err(VectorDimensionError::ExceedsMaximum {
            maximum: 4,
            actual: 5
        })
    ));
    assert!(matches!(
        VectorDimension::try_new_with_max(0, NonZeroUsize::new(4).unwrap()),
        Err(VectorDimensionError::ZeroDimension)
    ));
    assert_eq!(select_layer_from_uniform(1.0, f32::NAN), 0);
    let extreme_connections = VectorIndexConfig::new("extreme", "embedding", 1)
        .with_m0(0)
        .with_m(usize::MAX);
    assert_eq!(extreme_connections.m0, 0);
    assert!(extreme_connections.validate().is_err());

    let invalid_bytes = [0_u8; 3];
    let error = unaligned_vector::UnalignedVector::from_bytes(&invalid_bytes).unwrap_err();
    assert!(error.to_string().contains("3 too many bytes"));

    let empty = unaligned_vector::UnalignedVector::from_slice(&[]);
    assert!(matches!(empty, Cow::Borrowed(_)));
    assert!(empty.is_empty());
    assert!(empty.is_zero());

    let borrowed = unaligned_vector::UnalignedVector::from_slice(&[1.0, 2.0, 3.0]);
    assert!(matches!(borrowed, Cow::Borrowed(_)));
    assert_eq!(borrowed.len(), 3);
    assert_eq!(borrowed.iter().collect::<Vec<_>>(), [1.0, 2.0, 3.0]);
    assert_eq!(borrowed.to_vec(), [1.0, 2.0, 3.0]);
    assert!(!borrowed.is_zero());
    assert_eq!(format!("{borrowed:?}"), "[1.0000, 2.0000, 3.0000]");

    let owned = unaligned_vector::UnalignedVector::from_vec(vec![4.0, 5.0]);
    assert!(matches!(owned, Cow::Owned(_)));
    assert_eq!(owned.to_vec(), [4.0, 5.0]);

    let bytes = borrowed.as_bytes().to_vec();
    let rebound: &unaligned_vector::UnalignedVector = bytes.borrow();
    assert_eq!(rebound.as_ptr(), bytes.as_ptr());
    assert_eq!(rebound.to_owned(), bytes);

    let mut zero_tail = vec![1.0; 10];
    zero_tail.extend([0.0, 0.0]);
    let zero_tail = unaligned_vector::UnalignedVector::from_vec(zero_tail);
    assert!(format!("{:?}", &*zero_tail).contains("0.0, ..."));
    let other_tail = unaligned_vector::UnalignedVector::from_vec(vec![1.0; 12]);
    assert!(format!("{:?}", &*other_tail).contains("other ..."));

    let hasher = simhash::SimHasher::new_with_seed(3, 42);
    assert_eq!(hasher.dimension(), 3);
    assert_eq!(hasher.hyperplanes().len(), 64 * 3);
    let from_slice = hasher.hash_from_slice(&[1.0, 2.0, 3.0]).unwrap();
    assert_eq!(from_slice.collision_count(&from_slice), 64);
    assert_eq!(from_slice.hamming_distance(&from_slice), 0);
    assert!(from_slice.passes_threshold(&from_slice, 64));
    assert!(matches!(
        hasher.hash_from_slice(&[1.0, 2.0]),
        Err(simhash::SimHashError::DimensionMismatch {
            expected: 3,
            actual: 2
        })
    ));
    assert_eq!(borrowed.compute_simhash(&hasher).unwrap(), from_slice);
    assert!(matches!(
        owned.compute_simhash(&hasher),
        Err(simhash::SimHashError::DimensionMismatch {
            expected: 3,
            actual: 2
        })
    ));

    let first = model::Candidate::try_new(1, 0.25).unwrap();
    let same = model::Candidate::try_new(1, 0.25).unwrap();
    let tied = model::Candidate::try_new(2, 0.25).unwrap();
    assert_eq!(first, same);
    assert!(first < tied);
    assert_eq!(first.score(), 0.25);
    assert_eq!(first.distance().get(), 0.25);
    for invalid in [f32::NAN, f32::INFINITY, -1.0] {
        assert!(model::Candidate::try_new(1, invalid).is_err());
    }

    let node = result::TypedVectorSearchResult::from_physical(
        VectorEntityKind::Node,
        ActiveScoreSemantic::CosineHalfF32V1,
        result::SearchResult::new(7, DistanceScore::try_new(0.25).unwrap()),
    );
    assert_eq!(node.entity_id(), result::VectorEntityId::Node(7));
    for version in [
        result::DistanceOutputVersion::CurrentScore,
        result::DistanceOutputVersion::MetricDistance,
    ] {
        let distance = node.materialize_distance(version);
        assert_eq!(distance.value(), 0.25);
        assert_eq!(distance.unit(), result::DistanceOutputUnit::HalfCosineScore);
    }

    let squared = result::TypedVectorSearchResult::from_physical(
        VectorEntityKind::Edge,
        ActiveScoreSemantic::SquaredEuclideanF32V1,
        result::SearchResult::new(8, DistanceScore::try_new(25.0).unwrap()),
    );
    assert_eq!(squared.entity_id(), result::VectorEntityId::Edge(8));
    let current = squared.materialize_distance(result::DistanceOutputVersion::default());
    assert_eq!(current.value(), 25.0);
    assert_eq!(
        current.unit(),
        result::DistanceOutputUnit::SquaredEuclideanScore
    );
    let metric = squared.materialize_distance(result::DistanceOutputVersion::MetricDistance);
    assert_eq!(metric.value(), 5.0);
    assert_eq!(metric.unit(), result::DistanceOutputUnit::EuclideanDistance);

    let manhattan = result::TypedVectorSearchResult::from_physical(
        VectorEntityKind::Node,
        ActiveScoreSemantic::ManhattanF32V1,
        result::SearchResult::new(9, DistanceScore::try_new(3.0).unwrap()),
    );
    for version in [
        result::DistanceOutputVersion::CurrentScore,
        result::DistanceOutputVersion::MetricDistance,
    ] {
        let distance = manhattan.materialize_distance(version);
        assert_eq!(distance.value(), 3.0);
        assert_eq!(
            distance.unit(),
            result::DistanceOutputUnit::ManhattanDistance
        );
    }
    assert!(DistanceScore::try_new(f32::NAN).is_err());

    assert!(crate::search::vector::select_layer(f32::NAN, &mut rand::rng()) <= 63);
    let query = simhash::SimHash::from_bits(0x0123_4567_89AB_CDEF);
    let mut actual = randomness::SearchSession::for_query(&query, 42, 128);
    let seed = query.bits() ^ 42_u64.rotate_left(17) ^ 128_u64.rotate_left(7);
    let mut expected = randomness::SearchSession::seeded(seed);
    assert!(actual.should_sample(1.0));
    assert!(!actual.should_sample(0.0));
    assert_eq!(actual.choose_index(0), None);
    for _ in 0..32 {
        assert_eq!(actual.should_sample(0.37), expected.should_sample(0.37));
        let actual_index = actual.choose_index(11).unwrap();
        let expected_index = expected.choose_index(11).unwrap();
        assert_eq!(actual_index, expected_index);
        assert!(actual_index < 11);
    }
}

#[test]
fn item_new_clone_debug_and_into_owned_preserve_vector_and_header() {
    let item = Item::<Cosine>::new(vec![3.0, 4.0]);
    assert_eq!(item.vector.to_vec(), vec![3.0, 4.0]);
    assert_eq!(Cosine::norm(&item), 5.0);

    let cloned = item.clone();
    assert_eq!(cloned.vector.to_vec(), vec![3.0, 4.0]);
    assert_eq!(Cosine::distance(&item, &cloned), 0.0);
    assert!(format!("{:?}", cloned).contains("Item"));

    let owned = cloned.into_owned();
    assert_eq!(owned.vector.to_vec(), vec![3.0, 4.0]);
    assert_eq!(Cosine::norm(&owned), 5.0);
}

#[test]
fn item_decoder_rejects_a_short_header() {
    assert!(matches!(
        decode_item::<distance::Cosine>(&[0; 3], VectorDimension::try_new(8).unwrap()),
        Err(VectorItemDecodeError::HeaderTooShort { .. })
    ));
}

#[test]
fn test_item_encoding_roundtrip_f32_codec() {
    let vector = unaligned_vector::UnalignedVector::from_slice(&[1.0, -2.0, 0.5, 3.25]);
    let item = Item::<distance::Cosine> {
        header: distance::Cosine::new_header(&vector),
        vector: std::borrow::Cow::Owned(vector.into_owned()),
    };

    let encoded = encode_item(&item);
    let decoded =
        decode_item::<distance::Cosine>(&encoded, VectorDimension::try_new(4).unwrap()).unwrap();

    assert_eq!(
        distance::Cosine::stored_header(&decoded.header).to_bits(),
        distance::Cosine::stored_header(&item.header).to_bits()
    );
    assert_eq!(decoded.vector.as_bytes(), item.vector.as_bytes());
}

#[test]
fn item_decoder_rejects_dimension_finiteness_header_and_trailing_payload_corruption() {
    let vector = unaligned_vector::UnalignedVector::from_slice(&[1.0, 2.0, 3.0]);
    let item = Item::<distance::Cosine> {
        header: distance::Cosine::new_header(&vector),
        vector,
    };
    let encoded = encode_item(&item);
    let dimension = VectorDimension::try_new(3).unwrap();

    assert!(matches!(
        decode_item::<distance::Cosine>(&encoded, VectorDimension::try_new(2).unwrap()),
        Err(VectorItemDecodeError::InvalidVector(
            VectorValidationError::DimensionMismatch(VectorDimensionMismatch {
                expected: 2,
                actual: 3
            })
        ))
    ));

    let mut trailing = encoded.to_vec();
    trailing.extend_from_slice(&4.0_f32.to_ne_bytes());
    assert!(matches!(
        decode_item::<distance::Cosine>(&trailing, dimension),
        Err(VectorItemDecodeError::InvalidVector(
            VectorValidationError::DimensionMismatch(VectorDimensionMismatch {
                expected: 3,
                actual: 4
            })
        ))
    ));

    let mut non_finite = encoded.to_vec();
    let first_component = vector_values::item::HEADER_LEN
        ..vector_values::item::HEADER_LEN + vector_values::item::COMPONENT_LEN;
    non_finite[first_component].copy_from_slice(&f32::NAN.to_ne_bytes());
    assert!(matches!(
        decode_item::<distance::Cosine>(&non_finite, dimension),
        Err(VectorItemDecodeError::InvalidVector(
            VectorValidationError::NonFiniteComponent { index: 0 }
        ))
    ));

    let mut wrong_header = encoded.to_vec();
    wrong_header[0] ^= 1;
    assert!(matches!(
        decode_item::<distance::Cosine>(&wrong_header, dimension),
        Err(VectorItemDecodeError::HeaderMismatch)
    ));
}
