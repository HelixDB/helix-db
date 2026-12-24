use std::fmt;

use crate::encoding::v2::values::indexes::vector as vector_values;
use crate::search::vector::{
    distance::{ActiveVectorSemantics, Distance},
    item::Item,
    spaces::simple::{dot_product, manhattan_distance},
    unaligned_vector::UnalignedVector,
    VectorDistanceMetric,
};

/// A taxicab geometry or a Manhattan geometry is a geometry whose usual distance function
/// or metric of Euclidean geometry is replaced by a new metric in which the distance between
/// two points is the sum of the absolute differences of their Cartesian coordinates.
#[derive(Debug, Clone)]
pub enum Manhattan {}

/// The header of Manhattan item nodes.
#[derive(Clone, Copy)]
pub struct NodeHeaderManhattan {
    /// An extra constant term to determine the offset of the plane
    bias: f32,
}
impl fmt::Debug for NodeHeaderManhattan {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("NodeHeaderManhattan")
            .field("bias", &format!("{:.4}", self.bias))
            .finish()
    }
}

impl Distance for Manhattan {
    type Header = NodeHeaderManhattan;

    const SEMANTICS: ActiveVectorSemantics = ActiveVectorSemantics {
        metric: VectorDistanceMetric::Manhattan,
        codec: vector_values::ActiveVectorCodec::F32V1,
        score: vector_values::ActiveScoreSemantic::ManhattanF32V1,
        cosine_norm: vector_values::CosineNormPolicyId::NotApplicable,
    };

    fn new_header(_vector: &UnalignedVector) -> Self::Header {
        NodeHeaderManhattan { bias: 0.0 }
    }

    fn stored_header(header: &Self::Header) -> f32 {
        header.bias
    }

    fn distance(p: &Item<Self>, q: &Item<Self>) -> f32 {
        manhattan_distance(&p.vector, &q.vector)
    }

    fn norm_no_header(v: &UnalignedVector) -> f32 {
        dot_product(v, v).sqrt()
    }
}
