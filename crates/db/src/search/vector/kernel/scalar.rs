//! Scalar reference kernels: the sequential sums every SIMD kernel is
//! checked against, and the path every input below a SIMD width runs.

use crate::search::vector::{dimension::SameDimensionPair, unaligned_vector::UnalignedVector};

/// Scalar reference for [`super::squared_l2_norm`]: sequential f64 accumulation.
///
/// Folds from `+0.0` rather than using `Sum`, which starts from `-0.0`, so an
/// empty vector yields `+0.0` like the SIMD kernels.
pub(super) fn squared_l2_norm_scalar(vector: &UnalignedVector) -> f64 {
    vector.iter().fold(0.0, |sum, component| {
        let component = f64::from(component);
        sum + component * component
    })
}

pub(super) fn euclidean_distance_scalar(pair: SameDimensionPair<'_>) -> f32 {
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

pub(super) fn dot_product_scalar(pair: SameDimensionPair<'_>) -> f32 {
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
