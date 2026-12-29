//! The distance metric of a vector index.

use serde::{Deserialize, Serialize};

/// Supported vector distance metrics
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash, Serialize, Deserialize)]
pub enum VectorDistanceMetric {
    /// Cosine similarity
    Cosine,
    /// Euclidean (L2) distance
    Euclidean,
    /// Manhattan (L1) distance
    Manhattan,
}

impl VectorDistanceMetric {
    /// Human-readable metric name
    pub fn as_str(self) -> &'static str {
        match self {
            VectorDistanceMetric::Cosine => "cosine",
            VectorDistanceMetric::Euclidean => "euclidean",
            VectorDistanceMetric::Manhattan => "manhattan",
        }
    }
}
