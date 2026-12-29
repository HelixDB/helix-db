//! Production contracts for active distance kernels and canonical neighbors.
//!
//! This child module verifies closed f32 metric identity,
//! scalar/architecture-dispatched arithmetic equivalence, dimension rejection,
//! and every constructible bounded-neighbor transition. It never enables a
//! reserved codec and proves canonical runtime state still enters the existing
//! neighbor value encoders unchanged.

use super::*;
use crate::encoding::v2::values::indexes::vector::{
    ActiveScoreSemantic, ActiveVectorCodec, CosineNormPolicyId,
};
use crate::search::vector::hnsw::neighbor_set::select_diverse;
use crate::search::vector::hnsw::{model, neighbor_set};
use crate::search::vector::*;

/// Exercises active f32 semantics and every valid bounded-neighbor transition.
#[test]
fn distance_neighbors_exercise_metric_and_graph_invariants() {
    #[cfg(feature = "force-vector-scalar-kernel")]
    assert!(kernel::is_forced_scalar_kernel());

    let cosine = distance::Cosine::SEMANTICS;
    assert_eq!(cosine.metric(), VectorDistanceMetric::Cosine);
    assert_eq!(cosine.codec(), ActiveVectorCodec::F32V1);
    assert_eq!(cosine.score(), ActiveScoreSemantic::CosineHalfF32V1);
    assert_eq!(
        cosine.cosine_norm(),
        CosineNormPolicyId::RejectZeroScaledL2V1
    );
    let euclidean = distance::Euclidean::SEMANTICS;
    assert_eq!(euclidean.metric(), VectorDistanceMetric::Euclidean);
    assert_eq!(euclidean.codec(), ActiveVectorCodec::F32V1);
    assert_eq!(
        euclidean.score(),
        ActiveScoreSemantic::SquaredEuclideanF32V1
    );
    assert_eq!(euclidean.cosine_norm(), CosineNormPolicyId::NotApplicable);
    let manhattan = distance::Manhattan::SEMANTICS;
    assert_eq!(manhattan.metric(), VectorDistanceMetric::Manhattan);
    assert_eq!(manhattan.codec(), ActiveVectorCodec::F32V1);
    assert_eq!(manhattan.score(), ActiveScoreSemantic::ManhattanF32V1);
    assert_eq!(manhattan.cosine_norm(), CosineNormPolicyId::NotApplicable);

    let cosine_left = item::Item::<distance::Cosine>::new(vec![1.0, 0.0]);
    let cosine_right = item::Item::<distance::Cosine>::new(vec![0.0, 1.0]);
    let cosine_zero = item::Item::<distance::Cosine>::new(vec![0.0, 0.0]);
    assert_eq!(distance::Cosine::distance(&cosine_left, &cosine_right), 0.5);
    assert!(distance::Cosine::distance(&cosine_left, &cosine_zero).is_nan());
    assert_eq!(distance::Cosine::norm(&cosine_left), 1.0);
    let huge = item::Item::<distance::Cosine>::new(vec![f32::MAX, f32::MAX]);
    let huge_same = item::Item::<distance::Cosine>::new(vec![f32::MAX, f32::MAX]);
    assert_eq!(distance::Cosine::norm(&huge), f32::MAX);
    assert!(distance::Cosine::distance(&huge, &huge_same) <= f32::EPSILON);
    let tiny = item::Item::<distance::Cosine>::new(vec![f32::from_bits(1), f32::from_bits(1)]);
    let tiny_same = item::Item::<distance::Cosine>::new(vec![f32::from_bits(1), f32::from_bits(1)]);
    assert!(distance::Cosine::norm(&tiny) > 0.0);
    assert!(distance::Cosine::distance(&tiny, &tiny_same) <= f32::EPSILON);

    let euclidean_left = item::Item::<distance::Euclidean>::new(vec![1.0, 2.0]);
    let euclidean_right = item::Item::<distance::Euclidean>::new(vec![4.0, 6.0]);
    assert_eq!(
        distance::Euclidean::distance(&euclidean_left, &euclidean_right),
        25.0
    );
    assert_eq!(distance::Euclidean::norm(&euclidean_right), 52.0_f32.sqrt());

    let manhattan_left = item::Item::<distance::Manhattan>::new(vec![1.0, -2.0, 3.0]);
    let manhattan_right = item::Item::<distance::Manhattan>::new(vec![-1.0, 2.0, 1.0]);
    assert_eq!(
        distance::Manhattan::distance(&manhattan_left, &manhattan_right),
        8.0
    );
    assert_eq!(distance::Manhattan::norm(&manhattan_left), 14.0_f32.sqrt());

    let missing_candidate = model::Candidate::try_new(99, 0.5).unwrap();
    assert!(
        select_diverse(&euclidean_left, [(missing_candidate, None)].into_iter(), 1,)
            .unwrap()
            .is_empty()
    );
    assert!(
        select_diverse(&manhattan_left, [(missing_candidate, None)].into_iter(), 1,)
            .unwrap()
            .is_empty()
    );
    let zero_left = item::Item::<distance::Cosine>::new(vec![0.0, 0.0]);
    let zero_right = item::Item::<distance::Cosine>::new(vec![0.0, 0.0]);
    let candidates = [
        model::Candidate::try_new(1, 0.1).unwrap(),
        model::Candidate::try_new(2, 0.2).unwrap(),
    ];
    assert!(select_diverse(
        &zero_left,
        candidates
            .into_iter()
            .zip([Some(&zero_left), Some(&zero_right)]),
        2,
    )
    .is_err());

    let short_left = unaligned_vector::UnalignedVector::from_slice(&[1.0, 2.0, 3.0]);
    let short_right = unaligned_vector::UnalignedVector::from_slice(&[3.0, 2.0, 1.0]);
    assert_eq!(kernel::dot_product(&short_left, &short_right), 10.0);
    assert_eq!(
        kernel::dot_product_non_optimized(&short_left, &short_right),
        10.0
    );
    assert_eq!(kernel::euclidean_distance(&short_left, &short_right), 8.0);
    assert_eq!(
        kernel::euclidean_distance_non_optimized(&short_left, &short_right),
        8.0
    );
    assert_eq!(kernel::manhattan_distance(&short_left, &short_right), 4.0);
    let empty = unaligned_vector::UnalignedVector::from_slice(&[]);
    assert!(matches!(
        dimension::SameDimensionPair::try_new(&empty, &empty),
        Err(VectorDimensionError::ZeroDimension)
    ));

    let long_left =
        unaligned_vector::UnalignedVector::from_vec((0..33).map(|value| value as f32).collect());
    let long_right = unaligned_vector::UnalignedVector::from_vec(
        (0..33).rev().map(|value| value as f32).collect(),
    );
    let optimized_dot = kernel::dot_product(&long_left, &long_right);
    let scalar_dot = kernel::dot_product_non_optimized(&long_left, &long_right);
    assert!((optimized_dot - scalar_dot).abs() <= scalar_dot.abs() * 1e-5);
    let optimized_euclidean = kernel::euclidean_distance(&long_left, &long_right);
    let scalar_euclidean = kernel::euclidean_distance_non_optimized(&long_left, &long_right);
    assert!((optimized_euclidean - scalar_euclidean).abs() <= scalar_euclidean.abs() * 1e-5);

    let long_pair = dimension::SameDimensionPair::try_new(&long_left, &long_right).unwrap();
    #[cfg(any(target_arch = "x86", target_arch = "x86_64"))]
    {
        // SAFETY: SSE is part of the x86_64 baseline and is checked at runtime
        // on x86; `long_pair` proves both input ranges have equal length.
        if std::arch::is_x86_feature_detected!("sse") {
            let sse_dot = unsafe { kernel::sse::dot_similarity_sse(long_pair) };
            let sse_euclidean = unsafe { kernel::sse::euclid_similarity_sse(long_pair) };
            assert!((sse_dot - scalar_dot).abs() <= scalar_dot.abs() * 1e-5);
            assert!((sse_euclidean - scalar_euclidean).abs() <= scalar_euclidean.abs() * 1e-5);
        }
    }
    #[cfg(target_arch = "x86_64")]
    {
        // SAFETY: Each direct kernel call is guarded by its required CPU
        // feature, and `long_pair` proves both input ranges have equal length.
        if std::arch::is_x86_feature_detected!("avx") {
            let avx_dot = unsafe { kernel::avx::dot_similarity_avx(long_pair) };
            let avx_euclidean = unsafe { kernel::avx::euclid_similarity_avx(long_pair) };
            assert!((avx_dot - scalar_dot).abs() <= scalar_dot.abs() * 1e-5);
            assert!((avx_euclidean - scalar_euclidean).abs() <= scalar_euclidean.abs() * 1e-5);
        }
        if std::arch::is_x86_feature_detected!("avx") && std::arch::is_x86_feature_detected!("fma")
        {
            let fma_dot = unsafe { kernel::avx::dot_similarity_avx_fma(long_pair) };
            let fma_euclidean = unsafe { kernel::avx::euclid_similarity_avx_fma(long_pair) };
            assert!((fma_dot - scalar_dot).abs() <= scalar_dot.abs() * 1e-5);
            assert!((fma_euclidean - scalar_euclidean).abs() <= scalar_euclidean.abs() * 1e-5);
        }
    }
    #[cfg(all(target_arch = "aarch64", target_feature = "neon"))]
    {
        // SAFETY: AArch64 NEON availability is checked at runtime and
        // `long_pair` proves both input ranges have equal length.
        if std::arch::is_aarch64_feature_detected!("neon") {
            let neon_dot = unsafe { kernel::neon::dot_similarity_neon(long_pair) };
            let neon_euclidean = unsafe { kernel::neon::euclid_similarity_neon(long_pair) };
            assert!((neon_dot - scalar_dot).abs() <= scalar_dot.abs() * 1e-5);
            assert!((neon_euclidean - scalar_euclidean).abs() <= scalar_euclidean.abs() * 1e-5);
        }
    }

    // Integer components keep every square and partial sum exact, so the
    // dispatched and every direct f64 sum-of-squares kernel must match exactly
    // across the 16 and 32 wide main loops and their one-component tails.
    let squared_norm = f64::from((0..33_u32).map(|value| value * value).sum::<u32>());
    assert_eq!(kernel::squared_l2_norm(&long_left), squared_norm);
    #[cfg(target_arch = "x86_64")]
    {
        // SAFETY: SSE2 is part of the x86_64 baseline, AVX and FMA are checked
        // at runtime, and each kernel reads only `long_left`'s components.
        assert_eq!(
            unsafe { kernel::sse::squared_norm_sse2(&long_left) },
            squared_norm
        );
        if std::arch::is_x86_feature_detected!("avx") {
            assert_eq!(
                unsafe { kernel::avx::squared_norm_avx(&long_left) },
                squared_norm
            );
        }
        if std::arch::is_x86_feature_detected!("avx") && std::arch::is_x86_feature_detected!("fma")
        {
            assert_eq!(
                unsafe { kernel::avx::squared_norm_avx_fma(&long_left) },
                squared_norm
            );
        }
    }
    #[cfg(all(target_arch = "aarch64", target_feature = "neon"))]
    {
        // SAFETY: AArch64 NEON availability is checked at runtime and the
        // kernel reads only `long_left`'s components.
        if std::arch::is_aarch64_feature_detected!("neon") {
            assert_eq!(
                unsafe { kernel::neon::squared_norm_neon(&long_left) },
                squared_norm
            );
        }
    }

    // The stored cosine norm must keep its pre-SIMD bits on every kernel. This
    // norm sits within an f64 rounding of the f32 midpoint 2^24 + 1: the fast
    // sum rounds it up while the scaled reference loop ties to even below, so
    // the guard must fall back. Zero padding to 33 sends the fast sum through
    // the 16 and 32 wide kernels as well as the scalar one.
    for dimension in [3, 33] {
        let mut boundary = vec![0.0_f32; dimension];
        boundary[..3].copy_from_slice(&[16_777_215.0, 9.0 / 32.0, 8192.0]);
        let boundary = unaligned_vector::UnalignedVector::from_vec(boundary);
        assert_eq!(distance::Cosine::norm_no_header(&boundary), 16_777_216.0);
    }

    let mismatched = unaligned_vector::UnalignedVector::from_slice(&[1.0, 2.0]);
    for rejected in [
        std::panic::catch_unwind(|| kernel::dot_product(&short_left, &mismatched)),
        std::panic::catch_unwind(|| kernel::dot_product_non_optimized(&short_left, &mismatched)),
        std::panic::catch_unwind(|| kernel::euclidean_distance(&short_left, &mismatched)),
        std::panic::catch_unwind(|| {
            kernel::euclidean_distance_non_optimized(&short_left, &mismatched)
        }),
        std::panic::catch_unwind(|| kernel::manhattan_distance(&short_left, &mismatched)),
    ] {
        assert!(rejected.is_err());
    }

    assert_eq!(
        neighbor_set::NeighborDegreeLimit::try_new(0),
        Err(neighbor_set::NeighborSetError::ZeroDegreeLimit)
    );
    assert_eq!(
        neighbor_set::NeighborDegreeLimits::try_new(3, 0),
        Err(neighbor_set::NeighborSetError::ZeroDegreeLimit)
    );
    let limits = neighbor_set::NeighborDegreeLimits::try_new(4, 2).unwrap();
    assert_eq!(limits.for_layer(0).get(), 4);
    assert_eq!(limits.for_layer(1).get(), 2);
    let empty = neighbor_set::NeighborSet::empty(9, limits.for_layer(0));
    assert!(empty.as_slice().is_empty());
    assert!(!empty.contains(1));
    assert!(empty.difference(&empty).unwrap().is_empty());

    assert_eq!(
        neighbor_set::NeighborSet::try_from_canonical(9, limits.for_layer(0), vec![1, 2, 3, 4, 5]),
        Err(neighbor_set::NeighborSetError::DegreeExceeded {
            limit: 4,
            actual: 5
        })
    );
    assert_eq!(
        neighbor_set::NeighborSet::try_from_canonical(9, limits.for_layer(0), vec![1, 9]),
        Err(neighbor_set::NeighborSetError::ContainsOwner(9))
    );
    assert_eq!(
        neighbor_set::NeighborSet::try_from_canonical(9, limits.for_layer(0), vec![1, 1]),
        Err(neighbor_set::NeighborSetError::Duplicate(1))
    );
    assert_eq!(
        neighbor_set::NeighborSet::try_from_canonical(9, limits.for_layer(0), vec![2, 1]),
        Err(neighbor_set::NeighborSetError::Unsorted)
    );

    let old = neighbor_set::NeighborSet::try_from_deployed(9, limits.for_layer(0), vec![5, 3, 1])
        .unwrap();
    assert_eq!(old.as_slice(), [1, 3, 5]);
    assert!(old.contains(3));
    assert_eq!(old.as_slice(), [1, 3, 5]);
    let next = neighbor_set::NeighborSet::try_from_canonical(9, limits.for_layer(0), vec![2, 3, 4])
        .unwrap();
    let (removed, added) = old.difference(&next).unwrap().into_parts();
    assert_eq!(removed, [1, 5]);
    assert_eq!(added, [2, 4]);
    let other_owner = neighbor_set::NeighborSet::empty(10, limits.for_layer(0));
    assert!(matches!(
        old.difference(&other_owner),
        Err(neighbor_set::NeighborSetError::OwnerMismatch {
            expected: 9,
            actual: 10
        })
    ));
    let other_limit =
        neighbor_set::NeighborSet::empty(9, neighbor_set::NeighborDegreeLimit::try_new(3).unwrap());
    assert_eq!(
        old.difference(&other_limit),
        Err(neighbor_set::NeighborSetError::DegreeLimitMismatch)
    );

    let deployed_upper =
        crate::encoding::v2::values::indexes::vector::neighbors::encode_upper_neighbors(
            next.as_slice(),
        )
        .unwrap();
    assert_eq!(
        deployed_upper,
        crate::encoding::v2::values::indexes::vector::neighbors::encode_upper_neighbors(&[2, 3, 4])
            .unwrap()
    );
    let deployed_layer0 =
        crate::encoding::v2::values::indexes::vector::encode_layer0_neighbors(next.as_slice());
    assert_eq!(
        deployed_layer0,
        crate::encoding::v2::values::indexes::vector::encode_layer0_neighbors(&[2, 3, 4])
    );
}

#[test]
fn squared_l2_norm_dispatch_agrees_with_scalar_reference() {
    use crate::search::vector::kernel::agreement::assert_squared_norm_kernel;

    assert_squared_norm_kernel(squared_l2_norm, "dispatched squared norm");
    assert_eq!(
        squared_l2_norm(&UnalignedVector::from_slice(&[])).to_bits(),
        0.0_f64.to_bits()
    );
    assert_eq!(
        squared_l2_norm(&UnalignedVector::from_slice(&[-0.0; 40])).to_bits(),
        0.0_f64.to_bits()
    );
    // Powers of two keep every partial sum exact at both ends of the range.
    let largest_power = 2.0_f32.powi(127);
    assert_eq!(
        squared_l2_norm(&UnalignedVector::from_slice(&[largest_power; 4096])),
        2.0_f64.powi(12 + 254)
    );
    let subnormal = f32::from_bits(1);
    assert_eq!(
        squared_l2_norm(&UnalignedVector::from_slice(&[subnormal; 33])),
        33.0 * f64::from(subnormal) * f64::from(subnormal)
    );
}

/// Pins which kernel each entry point runs on this CPU, by result bits.
///
/// x86_64 runs AVX with FMA, else AVX, from 32 dimensions when the CPU has
/// AVX, and SSE (SSE2 for the norm) from 16 dimensions only when it has
/// none; NEON runs from 16 dimensions; everything else, and every build
/// that forces it, runs the scalar reference. The inputs are not exactly
/// representable, so kernels that sum in a different order give different
/// bits.
#[test]
fn dispatch_runs_the_kernel_this_cpu_selects() {
    for dimension in (1..=70).chain([384, 1536]) {
        let left = (0..dimension)
            .map(|index| (index as f32 * 0.618_034).fract() - 0.5)
            .collect::<Vec<_>>();
        let right = (0..dimension)
            .map(|index| (index as f32 * 0.414_214).fract() - 0.5)
            .collect::<Vec<_>>();
        let left = UnalignedVector::from_slice(&left);
        let right = UnalignedVector::from_slice(&right);
        let pair = SameDimensionPair::try_new(&left, &right).unwrap();
        let scalar = (
            dot_product_scalar(pair),
            euclidean_distance_scalar(pair),
            squared_l2_norm_scalar(&left),
        );

        #[cfg(feature = "force-vector-scalar-kernel")]
        let expected = scalar;
        // SAFETY: every kernel call below is guarded by the CPU feature it
        // enables, and `pair` proves both inputs have `dimension` values.
        #[cfg(all(target_arch = "x86_64", not(feature = "force-vector-scalar-kernel")))]
        let expected = {
            let avx = std::arch::is_x86_feature_detected!("avx");
            let fma = std::arch::is_x86_feature_detected!("fma");
            let sse = std::arch::is_x86_feature_detected!("sse");
            match (avx, fma, sse) {
                (true, true, _) if dimension >= 32 => unsafe {
                    (
                        dot_similarity_avx_fma(pair),
                        euclid_similarity_avx_fma(pair),
                        squared_norm_avx_fma(&left),
                    )
                },
                (true, false, _) if dimension >= 32 => unsafe {
                    (
                        dot_similarity_avx(pair),
                        euclid_similarity_avx(pair),
                        squared_norm_avx(&left),
                    )
                },
                (false, _, true) if dimension >= 16 => unsafe {
                    (
                        dot_similarity_sse(pair),
                        euclid_similarity_sse(pair),
                        squared_norm_sse2(&left),
                    )
                },
                _ => scalar,
            }
        };
        #[cfg(all(target_arch = "x86", not(feature = "force-vector-scalar-kernel")))]
        let expected = if std::arch::is_x86_feature_detected!("sse") && dimension >= 16 {
            unsafe {
                (
                    dot_similarity_sse(pair),
                    euclid_similarity_sse(pair),
                    scalar.2,
                )
            }
        } else {
            scalar
        };
        #[cfg(all(
            target_arch = "aarch64",
            target_feature = "neon",
            not(feature = "force-vector-scalar-kernel")
        ))]
        let expected = if std::arch::is_aarch64_feature_detected!("neon") && dimension >= 16 {
            unsafe {
                (
                    dot_similarity_neon(pair),
                    euclid_similarity_neon(pair),
                    squared_norm_neon(&left),
                )
            }
        } else {
            scalar
        };
        #[cfg(not(any(
            feature = "force-vector-scalar-kernel",
            target_arch = "x86",
            target_arch = "x86_64",
            all(target_arch = "aarch64", target_feature = "neon")
        )))]
        let expected = scalar;

        assert_eq!(
            (
                dot_product(&left, &right).to_bits(),
                euclidean_distance(&left, &right).to_bits(),
                squared_l2_norm(&left).to_bits(),
            ),
            (
                expected.0.to_bits(),
                expected.1.to_bits(),
                expected.2.to_bits(),
            ),
            "dot product, Euclidean distance and squared norm at {dimension} dimensions"
        );
    }
}

#[test]
fn float_distance_dispatch_rejects_mismatches_around_simd_widths() {
    for left_len in [0, 1, 15, 16, 17, 31, 32, 33] {
        for right_len in [0, 1, 15, 16, 17, 31, 32, 33] {
            if left_len == right_len {
                continue;
            }

            let left = UnalignedVector::from_vec(vec![1.0; left_len]);
            let right = UnalignedVector::from_vec(vec![1.0; right_len]);
            assert!(std::panic::catch_unwind(|| euclidean_distance(&left, &right)).is_err());
            assert!(std::panic::catch_unwind(|| dot_product(&left, &right)).is_err());
            assert!(std::panic::catch_unwind(|| {
                euclidean_distance_non_optimized(&left, &right)
            })
            .is_err());
            assert!(std::panic::catch_unwind(|| dot_product_non_optimized(&left, &right)).is_err());
            assert!(std::panic::catch_unwind(|| manhattan_distance(&left, &right)).is_err());
        }
    }
}
