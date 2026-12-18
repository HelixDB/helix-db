use super::*;
use crate::search::vector::domain::VectorComponentLimit;
use crate::search::vector::{VectorDimension, VectorDistanceMetric};

fn deliberately_unaligned_bytes(values: &[f32]) -> Vec<u8> {
    let value_bytes = core::mem::size_of_val(values);
    let mut bytes = Vec::with_capacity(core::mem::align_of::<f32>() + value_bytes);
    let base = bytes.as_ptr() as usize;
    let prefix_len = (1..=core::mem::align_of::<f32>())
        .find(|offset| !(base + offset).is_multiple_of(core::mem::align_of::<f32>()))
        .expect("an unaligned offset exists");
    bytes.resize(prefix_len, 0);
    bytes.extend(values.iter().flat_map(|value| value.to_ne_bytes()));
    bytes
}

/// `SimHasher::new` hashes with the deployed seed: the bits it gives the
/// dimension-3 vector of the frozen table below are that row's bits.
#[test]
fn default_seed_hash_bits_are_frozen() {
    let vector = (0..3)
        .map(|index| ((index * 37 % 101) as f32 - 50.0) / 50.0)
        .collect::<Vec<_>>();
    assert_eq!(
        SimHasher::new(3).hash_from_slice(&vector).unwrap().bits(),
        0x1492_4e01_e54f_7a49
    );
}

/// SimHash bits are stored in SimHash rows and as the order code of every
/// item key, so the seeded projections and the bits they give a vector
/// are part of the stored format. Each row pins the SHA-256 of a
/// dimension's 64 hyperplanes (little-endian `f32`) and the bits of one
/// fixed vector.
#[test]
fn seeded_projections_and_hash_bits_are_frozen() {
    use sha2::{Digest, Sha256};

    use crate::encoding::v2::values::indexes::vector::simhash::CURRENT_SIMHASH_SEED;

    let frozen = [3, 128, 768, 1536].map(|dimension| {
        let hasher = SimHasher::new_with_seed(dimension, CURRENT_SIMHASH_SEED);
        let mut digest = Sha256::new();
        for component in hasher.hyperplanes() {
            digest.update(component.to_le_bytes());
        }
        let digest = digest
            .finalize()
            .iter()
            .map(|byte| format!("{byte:02x}"))
            .collect::<String>();
        let vector = (0..dimension)
            .map(|index| ((index * 37 % 101) as f32 - 50.0) / 50.0)
            .collect::<Vec<_>>();
        let bits = hasher.hash_from_slice(&vector).unwrap().bits();
        (dimension, digest, format!("{bits:#018x}"))
    });
    assert_eq!(
        frozen.each_ref().map(|(dimension, digest, bits)| (
            *dimension,
            digest.as_str(),
            bits.as_str()
        )),
        [
            (
                3,
                "4f7b5e659c8975fb8215ea91ab44b9eb30d13f575cebc6825d1c55ef9ab33645",
                "0x14924e01e54f7a49"
            ),
            (
                128,
                "4b8f60fee7ad4447390ade3f3112b131d602f43c4e2c701cf107565aa035cc23",
                "0xcb7da194a7f71049"
            ),
            (
                768,
                "bc54027c38759d922adaa7b467ddeb6d57cc4e020e5fa0f9f541983db99580ca",
                "0x174e664ab1242597"
            ),
            (
                1536,
                "cadc0b32864874fa2a21fd3499f0729def841d89180bbec4bf2510c2d1235443",
                "0xf160d8326acd5273"
            ),
        ]
    );
}

#[test]
fn f32_aligned_and_unaligned_paths_preserve_exact_simhash_bits() {
    for dimension in [1, 15, 16, 17, 31, 32, 33, 1536] {
        let validated_dimension = VectorDimension::try_new(dimension).unwrap();
        let euclidean_limit =
            VectorComponentLimit::try_new(VectorDistanceMetric::Euclidean, validated_dimension)
                .unwrap()
                .unwrap()
                .inclusive_maximum();
        let manhattan_limit =
            VectorComponentLimit::try_new(VectorDistanceMetric::Manhattan, validated_dimension)
                .unwrap()
                .unwrap()
                .inclusive_maximum();
        let vectors = [
            vec![euclidean_limit; dimension],
            (0..dimension)
                .map(|index| {
                    if index % 2 == 0 {
                        manhattan_limit
                    } else {
                        -manhattan_limit
                    }
                })
                .collect(),
            (0..dimension)
                .map(|index| match index % 8 {
                    0 => 0.0,
                    1 => -0.0,
                    2 => f32::from_bits(1),
                    3 => -f32::from_bits(1),
                    4 => euclidean_limit,
                    5 => -euclidean_limit,
                    6 => 0.5,
                    _ => -0.25,
                })
                .collect(),
        ];

        for seed in [0, 42, u64::MAX] {
            let hasher = SimHasher::new_with_seed(dimension, seed);
            for values in &vectors {
                let expected = hasher.hash_from_slice(values).unwrap();

                let aligned = UnalignedVector::from_slice(values);
                assert!(
                    bytemuck::try_cast_slice::<u8, f32>(aligned.as_bytes()).is_ok(),
                    "borrowed f32 input should retain alignment"
                );
                assert_eq!(
                    aligned.compute_simhash(&hasher).unwrap(),
                    expected,
                    "aligned dimension={dimension}, seed={seed}"
                );

                let storage = deliberately_unaligned_bytes(values);
                let value_bytes = core::mem::size_of_val(values.as_slice());
                let payload = &storage[storage.len() - value_bytes..storage.len()];
                assert!(
                    bytemuck::try_cast_slice::<u8, f32>(payload).is_err(),
                    "fixture must force the repeatable-iterator fallback"
                );
                let unaligned = UnalignedVector::from_bytes(payload).unwrap();
                assert_eq!(
                    unaligned.compute_simhash(&hasher).unwrap(),
                    expected,
                    "unaligned dimension={dimension}, seed={seed}"
                );
            }
        }
    }
}

#[test]
fn test_f32_simhash_consistency() {
    let hasher = SimHasher::new(128);

    let vector = vec![1.0; 128];
    let unaligned = UnalignedVector::from_slice(&vector);

    // Hash the same vector twice - should get same result
    let hash1 = unaligned.compute_simhash(&hasher).unwrap();
    let hash2 = unaligned.compute_simhash(&hasher).unwrap();

    assert_eq!(hash1, hash2, "Same vector should produce same SimHash");
}

#[test]
fn test_f32_simhash_similar_vectors() {
    let hasher = SimHasher::new(128);

    let vector1 = vec![1.0; 128];
    let mut vector2 = vec![1.0; 128];
    // Change 5% of components
    for value in vector2.iter_mut().take(6) {
        *value = -1.0;
    }

    let unaligned1 = UnalignedVector::from_slice(&vector1);
    let unaligned2 = UnalignedVector::from_slice(&vector2);

    let hash1 = unaligned1.compute_simhash(&hasher).unwrap();
    let hash2 = unaligned2.compute_simhash(&hasher).unwrap();

    // Similar vectors should have high collision count
    let collisions = hash1.collision_count(&hash2);
    assert!(
        collisions > 50,
        "Similar vectors should have >50 bit collisions, got {}",
        collisions
    );
}

#[test]
fn test_f32_simhash_dissimilar_vectors() {
    let hasher = SimHasher::new(128);

    let vector1 = vec![1.0; 128];
    let vector2 = vec![-1.0; 128];

    let unaligned1 = UnalignedVector::from_slice(&vector1);
    let unaligned2 = UnalignedVector::from_slice(&vector2);

    let hash1 = unaligned1.compute_simhash(&hasher).unwrap();
    let hash2 = unaligned2.compute_simhash(&hasher).unwrap();

    // Dissimilar vectors should have low collision count
    let collisions = hash1.collision_count(&hash2);
    assert!(
        collisions < 20,
        "Dissimilar vectors should have <20 bit collisions, got {}",
        collisions
    );
}

#[test]
fn test_simhash_filtering_performance() {
    // Test that SimHash actually filters effectively
    let hasher = SimHasher::new(128);
    let threshold = crate::search::vector::simhash::DEFAULT_SIMHASH_COLLISION_THRESHOLD;

    let query = vec![1.0; 128];
    let query_unaligned = UnalignedVector::from_slice(&query);
    let query_hash = query_unaligned.compute_simhash(&hasher).unwrap();

    // Create similar and dissimilar vectors
    let mut similar = vec![1.0; 128];
    for value in similar.iter_mut().take(5) {
        *value = 0.9; // Slightly different
    }

    let dissimilar = vec![-1.0; 128];

    let similar_unaligned = UnalignedVector::from_slice(&similar);
    let dissimilar_unaligned = UnalignedVector::from_slice(&dissimilar);

    let similar_hash = similar_unaligned.compute_simhash(&hasher).unwrap();
    let dissimilar_hash = dissimilar_unaligned.compute_simhash(&hasher).unwrap();

    // Similar vector should pass threshold
    assert!(
        similar_hash.passes_threshold(&query_hash, threshold),
        "Similar vector should pass SimHash threshold"
    );

    // Dissimilar vector should NOT pass threshold
    assert!(
        !dissimilar_hash.passes_threshold(&query_hash, threshold),
        "Dissimilar vector should NOT pass SimHash threshold"
    );
}

#[test]
fn test_dimension_mismatch() {
    let hasher = SimHasher::new(64);

    // Create a vector with wrong dimension
    let vector = vec![1.0; 128]; // hasher expects 64
    let unaligned = UnalignedVector::from_slice(&vector);

    assert_eq!(
        unaligned.compute_simhash(&hasher),
        Err(SimHashError::DimensionMismatch {
            expected: 64,
            actual: 128,
        })
    );
}

#[test]
fn test_zero_vector_simhash() {
    let hasher = SimHasher::new(128);

    let zero_vector = vec![0.0; 128];
    let unaligned = UnalignedVector::from_slice(&zero_vector);

    // Zero vector should still produce a valid hash
    let hash = unaligned.compute_simhash(&hasher).unwrap();

    // Hash should be deterministic
    let hash2 = unaligned.compute_simhash(&hasher).unwrap();
    assert_eq!(hash, hash2);
}

#[test]
fn test_simhash_collision_count() {
    // Test identical hashes
    let hash1 = SimHash::from_bits(0xAAAA_AAAA_AAAA_AAAAu64);
    let hash2 = SimHash::from_bits(0xAAAA_AAAA_AAAA_AAAAu64);
    assert_eq!(hash1.collision_count(&hash2), 64);

    // Test completely opposite hashes
    let hash3 = SimHash::from_bits(0x5555_5555_5555_5555u64); // Inverted pattern
    assert_eq!(hash1.collision_count(&hash3), 0);

    // Test partially matching
    let hash4 = SimHash::from_bits(0xAAAA_AAAA_0000_0000u64); // Upper 32 match, lower 32 differ
    let collision_count = hash1.collision_count(&hash4);
    // Upper 32 bits match completely (32 matches)
    // Lower 32 bits: 0xAAAA_AAAA has 16 bits set, so 16 differ + 16 match
    // Total: 32 + 16 = 48 matches
    assert_eq!(collision_count, 48);
}

#[test]
fn test_simhash_hamming_distance() {
    // Test identical hashes
    let hash1 = SimHash::from_bits(0xFFFF_FFFF_FFFF_FFFFu64);
    let hash2 = SimHash::from_bits(0xFFFF_FFFF_FFFF_FFFFu64);
    assert_eq!(hash1.hamming_distance(&hash2), 0);

    // Test completely opposite hashes
    let hash3 = SimHash::from_bits(0x0000_0000_0000_0000u64);
    assert_eq!(hash1.hamming_distance(&hash3), 64);

    // Test one bit different
    let hash4 = SimHash::from_bits(0xFFFF_FFFF_FFFF_FFFEu64);
    assert_eq!(hash1.hamming_distance(&hash4), 1);
}

#[test]
fn test_simhash_threshold() {
    // All bits set
    let hash1 = SimHash::from_bits(0xFFFF_FFFF_FFFF_FFFFu64);
    // Lower 4 bits cleared (60 bits match)
    let hash2 = SimHash::from_bits(0xFFFF_FFFF_FFFF_FFF0u64);

    // 60 bits match, should pass threshold of 60
    assert!(hash1.passes_threshold(&hash2, 60));
    // Should not pass threshold of 61
    assert!(!hash1.passes_threshold(&hash2, 61));

    // Test with lower threshold
    assert!(hash1.passes_threshold(&hash2, 50));
}

#[test]
fn test_simhasher_reproducibility() {
    let hasher1 = SimHasher::new_with_seed(128, 42);
    let hasher2 = SimHasher::new_with_seed(128, 42);

    let vector = vec![1.0; 128];
    let hash1 = hasher1.hash_from_slice(&vector).unwrap();
    let hash2 = hasher2.hash_from_slice(&vector).unwrap();

    assert_eq!(hash1, hash2);
}

#[test]
fn repeated_iter_rejects_initial_and_changed_dimensions() {
    use std::cell::Cell;

    let hasher = SimHasher::new_with_seed(3, 42);
    assert_eq!(
        hasher.hash_from_repeated_iter(|| [1.0, 2.0].into_iter()),
        Err(SimHashError::DimensionMismatch {
            expected: 3,
            actual: 2,
        })
    );

    let calls = Cell::new(0);
    assert_eq!(
        hasher.hash_from_repeated_iter(|| {
            let call = calls.get();
            calls.set(call + 1);
            if call == 0 {
                vec![1.0, 2.0, 3.0].into_iter()
            } else {
                vec![1.0, 2.0].into_iter()
            }
        }),
        Err(SimHashError::DimensionMismatch {
            expected: 3,
            actual: 2,
        })
    );
}

#[test]
fn simhasher_allocation_size_rejects_overflow_before_allocation() {
    assert!(matches!(
        SimHasher::allocation_bytes(usize::MAX),
        Err(SimHasherConstructionError::AllocationSizeOverflow {
            dimension: usize::MAX
        })
    ));
}

#[test]
fn test_simhasher_similar_vectors() {
    let hasher = SimHasher::new(128);

    let vector1 = vec![1.0; 128];
    let mut vector2 = vec![1.0; 128];
    // Change 10% of components
    for value in vector2.iter_mut().take(13) {
        *value = -1.0;
    }

    let hash1 = hasher.hash_from_slice(&vector1).unwrap();
    let hash2 = hasher.hash_from_slice(&vector2).unwrap();

    // Similar vectors should have high collision count
    let collisions = hash1.collision_count(&hash2);
    assert!(
        collisions > 40,
        "Expected >40 collisions, got {}",
        collisions
    );
}

#[test]
fn test_simhasher_dissimilar_vectors() {
    let hasher = SimHasher::new(128);

    let vector1 = vec![1.0; 128];
    let vector2 = vec![-1.0; 128];

    let hash1 = hasher.hash_from_slice(&vector1).unwrap();
    let hash2 = hasher.hash_from_slice(&vector2).unwrap();

    // Opposite vectors should have low collision count
    let collisions = hash1.collision_count(&hash2);
    assert!(
        collisions < 20,
        "Expected <20 collisions, got {}",
        collisions
    );
}
