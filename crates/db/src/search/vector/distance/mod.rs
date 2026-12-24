//! Distance-kernel contracts for `f32` vectors.
//!
//! The durable descriptor surface binds only the reviewed `f32` cosine,
//! Euclidean, and Manhattan implementations.

use std::fmt;

use bytemuck::{Pod, Zeroable};

use crate::search::vector::{item::Item, unaligned_vector::UnalignedVector};

pub mod cosine;
pub mod euclidean;
pub mod manhattan;
mod semantics;

// Re-export main types
pub use cosine::Cosine;
pub use euclidean::Euclidean;
pub use manhattan::Manhattan;
pub(crate) use semantics::ActiveVectorSemantics;

/// Prevents distance implementations outside this module from bypassing the
/// durable metric, score, and numeric-safety contracts.
mod sealed {
    /// Marker implemented only for kernels reviewed by this crate.
    pub trait Sealed {}
}

impl sealed::Sealed for Cosine {}
impl sealed::Sealed for Euclidean {}
impl sealed::Sealed for Manhattan {}

/// A reviewed vector distance kernel with stable durable semantics.
///
/// This trait is sealed: callers may select a supported kernel but cannot add
/// one without also defining and reviewing its persisted metric, score, codec,
/// and numeric-safety contracts inside this crate.
#[allow(private_bounds)]
pub trait Distance: sealed::Sealed + Send + Sync + Sized + Clone + fmt::Debug + 'static {
    /// A header structure with informations related to the
    type Header: Pod + Zeroable + fmt::Debug + Send + Sync;

    /// The durable metric, payload codec, score semantic, and cosine norm
    /// policy this kernel is persisted under.
    const SEMANTICS: ActiveVectorSemantics;

    /// The name of the distance.
    fn name() -> &'static str;

    fn new_header(vector: &UnalignedVector) -> Self::Header;

    /// Returns a non-normalized distance.
    fn distance(p: &Item<Self>, q: &Item<Self>) -> f32;

    fn norm(item: &Item<Self>) -> f32 {
        Self::norm_no_header(&item.vector)
    }

    fn norm_no_header(v: &UnalignedVector) -> f32;
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::search::vector::item::Item;

    fn assert_f32_eq(actual: f32, expected: f32) {
        assert!(
            (actual - expected).abs() <= f32::EPSILON,
            "expected {expected}, got {actual}"
        );
    }

    #[test]
    fn float_distances_cover_headers_names_norms_and_invalid_zero_cosine() {
        assert_eq!(Cosine::name(), "cosine");
        let cosine_left = Item::<Cosine>::new(vec![1.0, 0.0]);
        let cosine_right = Item::<Cosine>::new(vec![0.0, 1.0]);
        let cosine_zero = Item::<Cosine>::new(vec![0.0, 0.0]);
        assert!(format!("{:?}", cosine_left.header).contains("norm"));
        assert_f32_eq(Cosine::distance(&cosine_left, &cosine_right), 0.5);
        assert!(Cosine::distance(&cosine_left, &cosine_zero).is_nan());
        assert_f32_eq(Cosine::norm(&cosine_left), 1.0);

        assert_eq!(Euclidean::name(), "euclidean");
        let euclidean_left = Item::<Euclidean>::new(vec![1.0, 2.0]);
        let euclidean_right = Item::<Euclidean>::new(vec![4.0, 6.0]);
        let euclidean_norm = Item::<Euclidean>::new(vec![3.0, 4.0]);
        assert!(format!("{:?}", euclidean_left.header).contains("bias"));
        assert_f32_eq(Euclidean::distance(&euclidean_left, &euclidean_right), 25.0);
        assert_f32_eq(Euclidean::norm(&euclidean_norm), 5.0);

        assert_eq!(Manhattan::name(), "manhattan");
        let manhattan_left = Item::<Manhattan>::new(vec![1.0, -2.0, 3.0]);
        let manhattan_right = Item::<Manhattan>::new(vec![-1.0, 2.0, 1.0]);
        let manhattan_norm = Item::<Manhattan>::new(vec![3.0, 4.0]);
        assert!(format!("{:?}", manhattan_left.header).contains("bias"));
        assert_f32_eq(Manhattan::distance(&manhattan_left, &manhattan_right), 8.0);
        assert_f32_eq(Manhattan::norm(&manhattan_norm), 5.0);
    }

    #[test]
    fn direct_float_items_reject_unequal_dimensions_before_dispatch() {
        let cosine_left = Item::<Cosine>::new(vec![1.0; 16]);
        let cosine_right = Item::<Cosine>::new(vec![1.0; 15]);
        assert!(
            std::panic::catch_unwind(|| Cosine::distance(&cosine_left, &cosine_right)).is_err()
        );

        let euclidean_left = Item::<Euclidean>::new(vec![1.0; 32]);
        let euclidean_right = Item::<Euclidean>::new(vec![1.0; 33]);
        assert!(std::panic::catch_unwind(|| {
            Euclidean::distance(&euclidean_left, &euclidean_right)
        })
        .is_err());

        let manhattan_left = Item::<Manhattan>::new(Vec::new());
        let manhattan_right = Item::<Manhattan>::new(vec![1.0]);
        assert!(std::panic::catch_unwind(|| {
            Manhattan::distance(&manhattan_left, &manhattan_right)
        })
        .is_err());
    }
}
