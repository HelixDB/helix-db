//! Architecture-dispatched vector arithmetic kernels.
//!
//! Every entrypoint first proves equal non-zero dimensions, then runs the
//! kernel `float_simd` picked once for this process: the one selection point.
//! The scalar reference kernels in `scalar` stay available for equivalence
//! tests. The `sse`, `avx` and `neon` kernels are private dispatch targets and
//! do not define persistence or descriptor identity. The
//! `force-vector-scalar-kernel` feature selects the reference path without
//! disabling mandatory CPU features for unrelated dependencies.

mod scalar;

#[cfg(any(target_arch = "x86", target_arch = "x86_64"))]
pub(super) mod sse;

#[cfg(target_arch = "x86_64")]
pub(super) mod avx;

#[cfg(target_arch = "aarch64")]
pub(super) mod neon;

#[cfg(test)]
pub(super) mod agreement;

use crate::search::vector::{dimension::SameDimensionPair, unaligned_vector::UnalignedVector};
use scalar::{dot_product_scalar, euclidean_distance_scalar, squared_l2_norm_scalar};
use std::sync::OnceLock;

#[cfg(all(target_arch = "x86_64", not(feature = "force-vector-scalar-kernel")))]
use avx::*;
#[cfg(all(
    target_arch = "aarch64",
    target_feature = "neon",
    not(feature = "force-vector-scalar-kernel")
))]
use neon::*;
#[cfg(all(
    any(target_arch = "x86", target_arch = "x86_64"),
    not(feature = "force-vector-scalar-kernel")
))]
use sse::*;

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
            // SAFETY: `float_simd` returns `AvxFma` only after detecting AVX and FMA.
            FloatSimd::AvxFma if len >= MIN_DIM_SIZE_AVX => unsafe {
                euclid_similarity_avx_fma(pair)
            },
            #[cfg(target_arch = "x86_64")]
            // SAFETY: `float_simd` returns `Avx` only after detecting AVX.
            FloatSimd::Avx if len >= MIN_DIM_SIZE_AVX => unsafe { euclid_similarity_avx(pair) },
            #[cfg(any(target_arch = "x86", target_arch = "x86_64"))]
            // SAFETY: `float_simd` returns `Sse` only after detecting SSE.
            FloatSimd::Sse if len >= MIN_DIM_SIZE_SIMD => unsafe { euclid_similarity_sse(pair) },
            #[cfg(all(target_arch = "aarch64", target_feature = "neon"))]
            // SAFETY: this arm compiles only with the `neon` target feature.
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
            // SAFETY: `float_simd` returns `AvxFma` only after detecting AVX and FMA.
            FloatSimd::AvxFma if len >= MIN_DIM_SIZE_AVX => unsafe { dot_similarity_avx_fma(pair) },
            #[cfg(target_arch = "x86_64")]
            // SAFETY: `float_simd` returns `Avx` only after detecting AVX.
            FloatSimd::Avx if len >= MIN_DIM_SIZE_AVX => unsafe { dot_similarity_avx(pair) },
            #[cfg(any(target_arch = "x86", target_arch = "x86_64"))]
            // SAFETY: `float_simd` returns `Sse` only after detecting SSE.
            FloatSimd::Sse if len >= MIN_DIM_SIZE_SIMD => unsafe { dot_similarity_sse(pair) },
            #[cfg(all(target_arch = "aarch64", target_feature = "neon"))]
            // SAFETY: this arm compiles only with the `neon` target feature.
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
/// use db::search::vector::kernel::squared_l2_norm;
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
        // Every kernel reads exactly the `vector.len()` values the unaligned view
        // holds; each arm's SAFETY comment names the CPU feature it relies on.
        match float_simd() {
            #[cfg(target_arch = "x86_64")]
            // SAFETY: `float_simd` returns `AvxFma` only after detecting AVX and FMA.
            FloatSimd::AvxFma if len >= MIN_DIM_SIZE_AVX => unsafe { squared_norm_avx_fma(vector) },
            #[cfg(target_arch = "x86_64")]
            // SAFETY: `float_simd` returns `Avx` only after detecting AVX.
            FloatSimd::Avx if len >= MIN_DIM_SIZE_AVX => unsafe { squared_norm_avx(vector) },
            // SSE2, which the widening conversion needs, is baseline only on x86_64.
            #[cfg(target_arch = "x86_64")]
            // SAFETY: SSE2 is part of the x86_64 baseline this arm is compiled for.
            FloatSimd::Sse if len >= MIN_DIM_SIZE_SIMD => unsafe { squared_norm_sse2(vector) },
            #[cfg(all(target_arch = "aarch64", target_feature = "neon"))]
            // SAFETY: this arm compiles only with the `neon` target feature.
            FloatSimd::Neon if len >= MIN_DIM_SIZE_SIMD => unsafe { squared_norm_neon(vector) },
            _ => squared_l2_norm_scalar(vector),
        }
    }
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

#[cfg(test)]
#[path = "../../../../tests/unit/vector/distance_neighbors.rs"]
mod tests;
