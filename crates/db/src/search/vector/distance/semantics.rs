//! Durable semantics of the vector distance kernels.
//!
//! A Rust `Distance` type alone is not a stable persisted identity. Each
//! kernel states its durable metric, codec, score, and norm semantics as
//! `Distance::SEMANTICS`, so every distance type binds to a generation
//! descriptor without a lookup.

use crate::encoding::v2::values::indexes::vector::{
    ActiveMetricKind, ActiveScoreSemantic, ActiveVectorCodec, CosineNormPolicyId,
};
use crate::search::vector::VectorDistanceMetric;

/// Complete semantic identity of a distance kernel.
///
/// The fields are visible only inside `distance`, where each kernel states
/// its own value as `Distance::SEMANTICS`.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct ActiveVectorSemantics {
    pub(super) metric: ActiveMetricKind,
    pub(super) codec: ActiveVectorCodec,
    pub(super) score: ActiveScoreSemantic,
    pub(super) cosine_norm: Option<CosineNormPolicyId>,
}

impl ActiveVectorSemantics {
    /// Return the active metric identity.
    pub(crate) const fn metric(self) -> ActiveMetricKind {
        self.metric
    }

    /// Return the runtime metric used by request and row validation.
    pub(crate) const fn distance_metric(self) -> VectorDistanceMetric {
        match self.metric {
            ActiveMetricKind::Cosine => VectorDistanceMetric::Cosine,
            ActiveMetricKind::Euclidean => VectorDistanceMetric::Euclidean,
            ActiveMetricKind::Manhattan => VectorDistanceMetric::Manhattan,
        }
    }

    /// Return the active payload codec identity.
    pub(crate) const fn codec(self) -> ActiveVectorCodec {
        self.codec
    }

    /// Return the exact score semantic.
    pub(crate) const fn score(self) -> ActiveScoreSemantic {
        self.score
    }

    /// Return the metric-specific cosine norm policy, when applicable.
    pub(crate) const fn cosine_norm(self) -> Option<CosineNormPolicyId> {
        self.cosine_norm
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::search::vector::distance::{Cosine, Distance, Euclidean, Manhattan};

    #[test]
    fn current_f32_distances_have_closed_exact_semantics() {
        let cosine = Cosine::SEMANTICS;
        assert_eq!(cosine.metric(), ActiveMetricKind::Cosine);
        assert_eq!(cosine.codec(), ActiveVectorCodec::F32V1);
        assert_eq!(cosine.score(), ActiveScoreSemantic::CosineHalfF32V1);
        assert_eq!(
            cosine.cosine_norm(),
            Some(CosineNormPolicyId::RejectZeroScaledL2V1)
        );
        assert_eq!(cosine.distance_metric(), VectorDistanceMetric::Cosine);

        let euclidean = Euclidean::SEMANTICS;
        assert_eq!(euclidean.metric(), ActiveMetricKind::Euclidean);
        assert_eq!(euclidean.codec(), ActiveVectorCodec::F32V1);
        assert_eq!(
            euclidean.score(),
            ActiveScoreSemantic::SquaredEuclideanF32V1
        );
        assert_eq!(euclidean.cosine_norm(), None);
        assert_eq!(euclidean.distance_metric(), VectorDistanceMetric::Euclidean);

        let manhattan = Manhattan::SEMANTICS;
        assert_eq!(manhattan.metric(), ActiveMetricKind::Manhattan);
        assert_eq!(manhattan.codec(), ActiveVectorCodec::F32V1);
        assert_eq!(manhattan.score(), ActiveScoreSemantic::ManhattanF32V1);
        assert_eq!(manhattan.cosine_norm(), None);
        assert_eq!(manhattan.distance_metric(), VectorDistanceMetric::Manhattan);
    }
}
