//! Independent test-only numeric oracle for active f32 vector metrics.
//!
//! The component limits are literals, not a second copy of the production
//! formula, so a wrong factor or a wrong rounding direction in
//! `VectorComponentLimit::try_new` fails against them.

use crate::search::vector::VectorDistanceMetric;

/// `(dimension, Euclidean limit bits, Manhattan limit bits)`.
///
/// Each limit is the largest positive f32 `l` with `8 * dimension * l * l <=
/// f32::MAX` (Euclidean) or `4 * dimension * l <= f32::MAX` (Manhattan),
/// found by a binary search over f32 bit patterns in exact rational
/// arithmetic, outside Rust and with no floating-point rounding.
const LIMIT_BITS: [(usize, u32, u32); 11] = [
    (1, 0x5eb5_04f2, 0x7e7f_ffff),
    (2, 0x5e7f_ffff, 0x7dff_ffff),
    (3, 0x5e51_05eb, 0x7daa_aaaa),
    (15, 0x5dba_f4b9, 0x7c88_8888),
    (16, 0x5db5_04f2, 0x7c7f_ffff),
    (17, 0x5daf_9d52, 0x7c70_f0f0),
    (31, 0x5d82_0c51, 0x7c04_2107),
    (32, 0x5d7f_ffff, 0x7bff_ffff),
    (33, 0x5d7c_1763, 0x7bf8_3e0e),
    (1536, 0x5c13_cd39, 0x792a_aaaa),
    (u32::MAX as usize, 0x56b5_04f2, 0x6e7f_ffff),
];

/// Returns the inclusive component limit of one active metric, `None` for
/// cosine, which has no limit.
///
/// Panics for a dimension outside [`LIMIT_BITS`].
pub(crate) fn inclusive_limit(metric: VectorDistanceMetric, dimension: usize) -> Option<f32> {
    let pick: fn(&(usize, u32, u32)) -> u32 = match metric {
        VectorDistanceMetric::Cosine => return None,
        VectorDistanceMetric::Euclidean => |(_, euclidean, _)| *euclidean,
        VectorDistanceMetric::Manhattan => |(_, _, manhattan)| *manhattan,
    };
    let row = LIMIT_BITS
        .iter()
        .find(|(known, _, _)| *known == dimension)
        .unwrap_or_else(|| panic!("the oracle has no limit for dimension {dimension}"));
    Some(f32::from_bits(pick(row)))
}

/// Returns the next representable f32 greater than one positive finite value.
pub(crate) fn next_up(value: f32) -> f32 {
    assert!(value.is_finite() && value > 0.0);
    f32::from_bits(
        value
            .to_bits()
            .checked_add(1)
            .expect("positive finite f32 has a successor"),
    )
}

/// Reports whether every component is inside the metric-specific oracle domain.
pub(crate) fn accepts(metric: VectorDistanceMetric, dimension: usize, vector: &[f32]) -> bool {
    if vector.len() != dimension || vector.iter().any(|value| !value.is_finite()) {
        return false;
    }
    let Some(limit) = inclusive_limit(metric, dimension) else {
        return true;
    };
    vector.iter().all(|value| value.abs() <= limit)
}

/// Computes the descriptor-defined squared-Euclidean score in f64.
pub(crate) fn squared_euclidean(left: &[f32], right: &[f32]) -> f64 {
    assert_eq!(left.len(), right.len());
    left.iter()
        .zip(right)
        .map(|(left, right)| {
            let difference = f64::from(*left) - f64::from(*right);
            difference * difference
        })
        .sum()
}

/// Computes Manhattan distance in f64.
pub(crate) fn manhattan(left: &[f32], right: &[f32]) -> f64 {
    assert_eq!(left.len(), right.len());
    left.iter()
        .zip(right)
        .map(|(left, right)| (f64::from(*left) - f64::from(*right)).abs())
        .sum()
}
