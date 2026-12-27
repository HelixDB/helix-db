//! Query-time parameters of one k-NN search.

use crate::vector_model::parameters::{
    ResultCount, SearchBeamWidth, UnitInterval, VectorParameterError,
};

/// Search parameters for k-NN queries.
///
/// Production searches with [`SearchParams::new`]. The beam width, the
/// SimHash mode and the pre-SimHash sampling ratio are measurement dials:
/// tests turn them to get an exact baseline or to trade recall for speed.
///
/// Layer-0 SimHash traversal currently runs in this order:
/// 1) optional stage-0 pre-SimHash frontier sampling on large frontiers,
/// 2) SimHash threshold gating (unless mode is `Off` or adaptive bypass activates),
/// 3) post-threshold probabilistic sampling before vector-distance fetch.
///
/// This is intentionally more performance-oriented than the paper/reference
/// "threshold first, then sampling" pipeline.
#[derive(Debug, Clone)]
pub struct SearchParams {
    /// Number of nearest neighbors to return
    pub(super) k: ResultCount,

    /// Size of dynamic candidate list during search
    /// Typical values: k to 500. Higher = better recall, slower search
    /// Must be >= k
    pub(super) ef: SearchBeamWidth,

    /// SimHash execution mode for layer-0 search.
    pub(super) simhash_mode: SimHashMode,

    /// Optional override for stage-0 pre-SimHash sampling ratio.
    ///
    /// When set, this validated ratio is used directly before
    /// SimHash fetches on large frontiers.
    ///
    /// Important: this applies regardless of `simhash_mode`, including `Off`.
    /// For strict no-SimHash/no-sampling baselines, set this to `1.0`.
    pub(super) pre_simhash_sampling_ratio_override: Option<UnitInterval>,
}

/// SimHash execution mode for layer-0 search.
///
/// Only cosine indexes filter and sample. SimHash has no contract for
/// Euclidean or Manhattan, and sampling exists only to pair with filtering,
/// so their layer-0 search is exhaustive in every mode and never computes the
/// query SimHash; only an explicit pre-SimHash sampling override below one
/// still samples there, hashing the query to seed its draws.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum SimHashMode {
    /// Always execute SimHash fetch + threshold filtering.
    ///
    /// Adaptive bypass is disabled in this mode.
    /// Stage-0 pre-SimHash sampling may still run if configured.
    Always,
    /// Execute SimHash by default, but adaptively bypass in short windows
    /// when read budget is exhausted or observed filter yield is low.
    ///
    /// Stage-0 pre-SimHash sampling may still run if configured.
    Adaptive,
    /// Skip SimHash fetch + threshold stage completely.
    ///
    /// Stage-0 pre-SimHash sampling can still run when
    /// `pre_simhash_sampling_ratio_override < 1.0`.
    ///
    /// Canonical vector keys are SimHash-derived, so searches in this mode may
    /// still read SimHash rows for key derivation after candidate selection.
    Off,
}

impl SearchParams {
    /// Create search parameters for a non-zero number of neighbors.
    pub fn new(k: usize) -> Result<Self, VectorParameterError> {
        let k = ResultCount::try_new(k)?;
        Ok(Self {
            k,
            ef: SearchBeamWidth::try_new(k.get().max(100), k)?,
            simhash_mode: SimHashMode::Adaptive,
            pre_simhash_sampling_ratio_override: None,
        })
    }

    pub const fn k(&self) -> usize {
        self.k.get()
    }

    /// Returns the effective search beam width, which is always at least `k`.
    pub const fn ef(&self) -> usize {
        self.ef.get()
    }

    pub fn with_ef(mut self, ef: usize) -> Result<Self, VectorParameterError> {
        self.ef = SearchBeamWidth::try_new(ef, self.k)?;
        Ok(self)
    }

    /// Set SimHash execution mode (`Off`, `Always`, `Adaptive`).
    ///
    /// If you want a strict baseline with no SimHash-path pruning, pair
    /// `SimHashMode::Off` with `.with_pre_simhash_sampling_ratio(1.0)`.
    pub fn with_simhash_mode(mut self, mode: SimHashMode) -> Self {
        self.simhash_mode = mode;
        self
    }

    /// Override stage-0 pre-SimHash sampling ratio.
    ///
    /// This runs before SimHash thresholding and applies in all modes and
    /// metrics. A ratio below one makes search compute the query SimHash to
    /// seed its sampling draws, even where SimHash never filters.
    pub fn with_pre_simhash_sampling_ratio(
        mut self,
        ratio: f32,
    ) -> Result<Self, VectorParameterError> {
        self.pre_simhash_sampling_ratio_override = Some(UnitInterval::try_new(ratio)?);
        Ok(self)
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn test_search_params() {
        let params = SearchParams::new(10).unwrap().with_ef(100).unwrap();
        assert_eq!(params.k(), 10);
        assert_eq!(params.ef(), 100);

        assert!(SearchParams::new(0).is_err());
        assert!(SearchParams::new(100).unwrap().with_ef(50).is_err());
        assert!(SearchParams::new(10)
            .unwrap()
            .with_pre_simhash_sampling_ratio(2.0)
            .is_err());

        let tuned = SearchParams::new(10)
            .unwrap()
            .with_simhash_mode(SimHashMode::Off)
            .with_pre_simhash_sampling_ratio(0.75)
            .unwrap();
        assert_eq!(tuned.simhash_mode, SimHashMode::Off);
        assert_eq!(
            tuned
                .pre_simhash_sampling_ratio_override
                .map(UnitInterval::get),
            Some(0.75)
        );
    }
}
