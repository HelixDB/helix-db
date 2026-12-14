//! Distance fixture without reviewed durable semantics.
//!
//! [`UnboundDistance`] implements [`Distance`] but has no active persisted
//! semantic binding, so every vector boundary that requires stable durable
//! semantics must reject it. Index, mutation, restricted-search, and search
//! contracts share this one definition.

use super::distance::Distance;
use super::unaligned_vector::UnalignedVector;
use super::Item;

/// Distance type without an active persisted semantic binding.
#[derive(Debug, Clone)]
pub(crate) enum UnboundDistance {}

impl Distance for UnboundDistance {
    type Header = ();
    type VectorCodec = f32;

    fn name() -> &'static str {
        "unbound-test-distance"
    }

    fn new_header(_vector: &UnalignedVector<Self::VectorCodec>) -> Self::Header {}

    fn distance(_left: &Item<Self>, _right: &Item<Self>) -> f32 {
        0.0
    }

    fn norm_no_header(_vector: &UnalignedVector<Self::VectorCodec>) -> f32 {
        0.0
    }
}

impl super::distance::sealed::Sealed for UnboundDistance {}
