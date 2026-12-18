//! Checked active-f32 scalar and architecture-dispatched arithmetic.
//!
//! Every entrypoint first proves equal non-zero dimensions, then selects the
//! best available kernel for the current architecture. Scalar reference paths
//! remain available for equivalence tests. The `force-vector-scalar-kernel`
//! feature selects that reference path without disabling mandatory CPU features
//! for unrelated dependencies.

use crate::search::vector::{dimension::SameDimensionPair, unaligned_vector::UnalignedVector};
use std::sync::OnceLock;

#[cfg(all(target_arch = "x86_64", not(feature = "force-vector-scalar-kernel")))]
use super::simple_avx::*;
#[cfg(all(
    target_arch = "aarch64",
    target_feature = "neon",
    not(feature = "force-vector-scalar-kernel")
))]
use super::simple_neon::*;
#[cfg(all(
    any(target_arch = "x86", target_arch = "x86_64"),
    not(feature = "force-vector-scalar-kernel")
))]
use super::simple_sse::*;

#[cfg(all(target_arch = "x86_64", not(feature = "force-vector-scalar-kernel")))]
const MIN_DIM_SIZE_AVX: usize = 32;

#[cfg(all(
    any(
        target_arch = "x86",
        target_arch = "x86_64",
        all(target_arch = "aarch64", target_feature = "neon")
    ),
    not(feature = "force-vector-scalar-kernel")
))]
const MIN_DIM_SIZE_SIMD: usize = 16;

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
enum FloatSimd {
    Scalar,
    #[cfg(all(target_arch = "x86_64", not(feature = "force-vector-scalar-kernel")))]
    Avx,
    #[cfg(all(target_arch = "x86_64", not(feature = "force-vector-scalar-kernel")))]
    AvxFma,
    #[cfg(all(
        any(target_arch = "x86", target_arch = "x86_64"),
        not(feature = "force-vector-scalar-kernel")
    ))]
    Sse,
    #[cfg(all(
        target_arch = "aarch64",
        target_feature = "neon",
        not(feature = "force-vector-scalar-kernel")
    ))]
    Neon,
}

fn detect_float_simd() -> FloatSimd {
    #[cfg(feature = "force-vector-scalar-kernel")]
    {
        FloatSimd::Scalar
    }

    #[cfg(not(feature = "force-vector-scalar-kernel"))]
    {
        #[cfg(target_arch = "x86_64")]
        {
            if is_x86_feature_detected!("avx") {
                if is_x86_feature_detected!("fma") {
                    return FloatSimd::AvxFma;
                }
                return FloatSimd::Avx;
            }

            if is_x86_feature_detected!("sse") {
                return FloatSimd::Sse;
            }
        }

        #[cfg(target_arch = "x86")]
        {
            if is_x86_feature_detected!("sse") {
                return FloatSimd::Sse;
            }
        }

        #[cfg(all(target_arch = "aarch64", target_feature = "neon"))]
        {
            if std::arch::is_aarch64_feature_detected!("neon") {
                return FloatSimd::Neon;
            }
        }

        FloatSimd::Scalar
    }
}

#[inline(always)]
fn float_simd() -> FloatSimd {
    static SIMD: OnceLock<FloatSimd> = OnceLock::new();
    *SIMD.get_or_init(detect_float_simd)
}

/// Return whether the build explicitly selected the scalar kernel.
#[cfg(all(test, feature = "force-vector-scalar-kernel"))]
pub(crate) fn is_forced_scalar_kernel() -> bool {
    float_simd() == FloatSimd::Scalar
}

#[inline(always)]
pub fn euclidean_distance(u: &UnalignedVector, v: &UnalignedVector) -> f32 {
    let pair = SameDimensionPair::try_new(u, v)
        .unwrap_or_else(|error| panic!("euclidean distance input is invalid: {error}"));
    #[cfg(feature = "force-vector-scalar-kernel")]
    {
        euclidean_distance_scalar(pair)
    }
    #[cfg(not(feature = "force-vector-scalar-kernel"))]
    {
        let len = pair.dimension().get();
        match float_simd() {
            #[cfg(target_arch = "x86_64")]
            FloatSimd::AvxFma if len >= MIN_DIM_SIZE_AVX => unsafe {
                euclid_similarity_avx_fma(pair)
            },
            #[cfg(target_arch = "x86_64")]
            FloatSimd::Avx if len >= MIN_DIM_SIZE_AVX => unsafe { euclid_similarity_avx(pair) },
            #[cfg(any(target_arch = "x86", target_arch = "x86_64"))]
            FloatSimd::Sse if len >= MIN_DIM_SIZE_SIMD => unsafe { euclid_similarity_sse(pair) },
            #[cfg(all(target_arch = "aarch64", target_feature = "neon"))]
            FloatSimd::Neon if len >= MIN_DIM_SIZE_SIMD => unsafe { euclid_similarity_neon(pair) },
            _ => euclidean_distance_scalar(pair),
        }
    }
}

// Don't use dot-product: avoid catastrophic cancellation in
// https://github.com/spotify/annoy/issues/314.
pub fn euclidean_distance_non_optimized(u: &UnalignedVector, v: &UnalignedVector) -> f32 {
    let pair = SameDimensionPair::try_new(u, v)
        .unwrap_or_else(|error| panic!("euclidean distance input is invalid: {error}"));
    euclidean_distance_scalar(pair)
}

#[inline(always)]
pub fn dot_product(u: &UnalignedVector, v: &UnalignedVector) -> f32 {
    let pair = SameDimensionPair::try_new(u, v)
        .unwrap_or_else(|error| panic!("dot product input is invalid: {error}"));
    #[cfg(feature = "force-vector-scalar-kernel")]
    {
        dot_product_scalar(pair)
    }
    #[cfg(not(feature = "force-vector-scalar-kernel"))]
    {
        let len = pair.dimension().get();
        match float_simd() {
            #[cfg(target_arch = "x86_64")]
            FloatSimd::AvxFma if len >= MIN_DIM_SIZE_AVX => unsafe { dot_similarity_avx_fma(pair) },
            #[cfg(target_arch = "x86_64")]
            FloatSimd::Avx if len >= MIN_DIM_SIZE_AVX => unsafe { dot_similarity_avx(pair) },
            #[cfg(any(target_arch = "x86", target_arch = "x86_64"))]
            FloatSimd::Sse if len >= MIN_DIM_SIZE_SIMD => unsafe { dot_similarity_sse(pair) },
            #[cfg(all(target_arch = "aarch64", target_feature = "neon"))]
            FloatSimd::Neon if len >= MIN_DIM_SIZE_SIMD => unsafe { dot_similarity_neon(pair) },
            _ => dot_product_scalar(pair),
        }
    }
}
#[inline(always)]
pub fn dot_product_non_optimized(u: &UnalignedVector, v: &UnalignedVector) -> f32 {
    let pair = SameDimensionPair::try_new(u, v)
        .unwrap_or_else(|error| panic!("dot product input is invalid: {error}"));
    dot_product_scalar(pair)
}

/// Return the sum of squared components, accumulated in f64.
///
/// Contract: every f32 square is exact in f64 (a 24-bit significand squared
/// needs at most 48 bits, and squares of finite f32 values lie between 2^-298
/// and 2^256, far inside the normal f64 range), so the only rounding is in the
/// additions. Every kernel adds the same non-negative terms in some grouping, so
/// whatever kernel this CPU selects the result is within a relative
/// `(n - 1) * 2^-53` of the exact sum. Kernels may differ from each other in the
/// last bits; callers that need a reproducible value must bound that error, as
/// the cosine norm does. An empty vector sums to `+0.0`.
///
/// ```
/// use db::search::vector::spaces::simple::squared_l2_norm;
/// use db::search::vector::unaligned_vector::UnalignedVector;
///
/// let vector = UnalignedVector::from_slice(&[3.0_f32, -4.0]);
/// assert_eq!(squared_l2_norm(&vector), 25.0);
/// assert_eq!(squared_l2_norm(&UnalignedVector::from_slice(&[])).to_bits(), 0);
/// ```
#[inline(always)]
pub fn squared_l2_norm(vector: &UnalignedVector) -> f64 {
    #[cfg(feature = "force-vector-scalar-kernel")]
    {
        squared_l2_norm_scalar(vector)
    }
    #[cfg(not(feature = "force-vector-scalar-kernel"))]
    {
        let len = vector.len();
        // SAFETY: each kernel arm runs only when `float_simd` detected the CPU
        // feature that kernel enables, and every kernel reads exactly the
        // `vector.len()` values the unaligned view holds.
        match float_simd() {
            #[cfg(target_arch = "x86_64")]
            FloatSimd::AvxFma if len >= MIN_DIM_SIZE_AVX => unsafe { squared_norm_avx_fma(vector) },
            #[cfg(target_arch = "x86_64")]
            FloatSimd::Avx if len >= MIN_DIM_SIZE_AVX => unsafe { squared_norm_avx(vector) },
            // SSE2, which the widening conversion needs, is baseline only on x86_64.
            #[cfg(target_arch = "x86_64")]
            FloatSimd::Sse if len >= MIN_DIM_SIZE_SIMD => unsafe { squared_norm_sse2(vector) },
            #[cfg(all(target_arch = "aarch64", target_feature = "neon"))]
            FloatSimd::Neon if len >= MIN_DIM_SIZE_SIMD => unsafe { squared_norm_neon(vector) },
            _ => squared_l2_norm_scalar(vector),
        }
    }
}

/// Scalar reference for [`squared_l2_norm`]: sequential f64 accumulation.
///
/// Folds from `+0.0` rather than using `Sum`, which starts from `-0.0`, so an
/// empty vector yields `+0.0` like the SIMD kernels.
pub(super) fn squared_l2_norm_scalar(vector: &UnalignedVector) -> f64 {
    vector.iter().fold(0.0, |sum, component| {
        let component = f64::from(component);
        sum + component * component
    })
}

/// Return the Manhattan distance after proving both inputs have one non-zero dimension.
pub(crate) fn manhattan_distance(u: &UnalignedVector, v: &UnalignedVector) -> f32 {
    let pair = SameDimensionPair::try_new(u, v)
        .unwrap_or_else(|error| panic!("Manhattan distance input is invalid: {error}"));
    let mut left = pair.left().values().iter();
    let mut right = pair.right().values().iter();
    let mut distance = 0.0;
    for _ in 0..pair.dimension().get() {
        let left = left
            .next()
            .expect("checked left vector has exact dimension");
        let right = right
            .next()
            .expect("checked right vector has exact dimension");
        distance += (left - right).abs();
    }
    distance
}

fn euclidean_distance_scalar(pair: SameDimensionPair<'_>) -> f32 {
    let mut left = pair.left().values().iter();
    let mut right = pair.right().values().iter();
    let mut distance = 0.0;
    for _ in 0..pair.dimension().get() {
        let left = left
            .next()
            .expect("checked left vector has exact dimension");
        let right = right
            .next()
            .expect("checked right vector has exact dimension");
        distance += (left - right) * (left - right);
    }
    distance
}

fn dot_product_scalar(pair: SameDimensionPair<'_>) -> f32 {
    let mut left = pair.left().values().iter();
    let mut right = pair.right().values().iter();
    let mut product = 0.0;
    for _ in 0..pair.dimension().get() {
        let left = left
            .next()
            .expect("checked left vector has exact dimension");
        let right = right
            .next()
            .expect("checked right vector has exact dimension");
        product += left * right;
    }
    product
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn squared_l2_norm_dispatch_agrees_with_scalar_reference() {
        use crate::search::vector::spaces::kernel_agreement::assert_squared_norm_kernel;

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
                assert!(
                    std::panic::catch_unwind(|| dot_product_non_optimized(&left, &right)).is_err()
                );
                assert!(std::panic::catch_unwind(|| manhattan_distance(&left, &right)).is_err());
            }
        }
    }
}
