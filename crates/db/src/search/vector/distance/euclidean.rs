use std::fmt;

use crate::encoding::v2::values::indexes::vector as vector_values;
use crate::search::vector::{
    distance::{ActiveVectorSemantics, Distance},
    item::Item,
    spaces::simple::{dot_product, euclidean_distance},
    unaligned_vector::UnalignedVector,
    VectorDistanceMetric,
};

/// The Euclidean distance between two points in Euclidean space
/// is the length of the line segment between them.
///
/// `d(p, q) = sqrt((p - q)²)`
#[derive(Debug, Clone)]
pub enum Euclidean {}

/// The header of Euclidean item nodes.
#[derive(Clone, Copy)]
pub struct NodeHeaderEuclidean {
    /// An extra constant term to determine the offset of the plane
    bias: f32,
}
impl fmt::Debug for NodeHeaderEuclidean {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("NodeHeaderEuclidean")
            .field("bias", &format!("{:.4}", self.bias))
            .finish()
    }
}

impl Distance for Euclidean {
    type Header = NodeHeaderEuclidean;

    const SEMANTICS: ActiveVectorSemantics = ActiveVectorSemantics {
        metric: VectorDistanceMetric::Euclidean,
        codec: vector_values::ActiveVectorCodec::F32V1,
        score: vector_values::ActiveScoreSemantic::SquaredEuclideanF32V1,
        cosine_norm: vector_values::CosineNormPolicyId::NotApplicable,
    };

    fn new_header(_vector: &UnalignedVector) -> Self::Header {
        NodeHeaderEuclidean { bias: 0.0 }
    }

    fn stored_header(header: &Self::Header) -> f32 {
        header.bias
    }

    fn distance(p: &Item<Self>, q: &Item<Self>) -> f32 {
        euclidean_distance(&p.vector, &q.vector)
    }

    fn norm_no_header(v: &UnalignedVector) -> f32 {
        dot_product(v, v).sqrt()
    }
}
