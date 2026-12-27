//! Query-time parameters of one k-NN search.

use std::num::NonZeroUsize;

use crate::vector_model::parameters::{
    FailureProbability, ResultCount, SearchBeamWidth, UnitInterval, VectorParameterError,
};

/// Search parameters for k-NN queries.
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

    /// Minimum frontier size required before adaptive SimHash bypass can activate.
    pub(super) simhash_bypass_min_frontier: NonZeroUsize,

    /// Rolling expansion window used by adaptive SimHash bypass heuristics.
    pub(super) simhash_bypass_window_expansions: NonZeroUsize,

    /// Minimum observed SimHash filter rate required to keep SimHash enabled.
    pub(super) simhash_bypass_min_filter_rate: UnitInterval,

    /// SimHash read budget multiplier (`simhash_read_budget = ef * multiplier`).
    pub(super) simhash_read_budget_multiplier: NonZeroUsize,

    /// Optional override for layer-0 SimHash sampling ratio.
    ///
    /// When set, this overrides index-level `sampling_ratio` for query-time
    /// probabilistic expansion decisions.
    pub(super) simhash_sampling_ratio_override: Option<UnitInterval>,

    /// Optional override for SimHash Hoeffding failure probability (`epsilon`).
    ///
    /// When set, this value overrides index-level `adaptive_failure_prob` during
    /// query-time threshold calculation.
    pub(super) simhash_failure_prob_override: Option<FailureProbability>,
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
            simhash_bypass_min_frontier: NonZeroUsize::new(24)
                .expect("default SimHash bypass frontier is nonzero"),
            simhash_bypass_window_expansions: NonZeroUsize::new(4)
                .expect("default SimHash bypass window is nonzero"),
            simhash_bypass_min_filter_rate: UnitInterval::try_new(0.12)
                .expect("default SimHash filter rate is in the unit interval"),
            simhash_read_budget_multiplier: NonZeroUsize::new(3)
                .expect("default SimHash read budget multiplier is nonzero"),
            simhash_sampling_ratio_override: None,
            simhash_failure_prob_override: None,
        })
    }

    /// Returns the requested result count.
    pub const fn k(&self) -> usize {
        self.k.get()
    }

    /// Returns the effective search beam width, which is always at least `k`.
    pub const fn ef(&self) -> usize {
        self.ef.get()
    }

    /// Set the ef parameter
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

    /// Clear pre-SimHash sampling ratio override.
    pub fn clear_pre_simhash_sampling_ratio_override(mut self) -> Self {
        self.pre_simhash_sampling_ratio_override = None;
        self
    }

    /// Configure adaptive SimHash bypass behavior.
    pub fn with_simhash_bypass_tuning(
        mut self,
        min_frontier: usize,
        window_expansions: usize,
        min_filter_rate: f32,
        read_budget_multiplier: usize,
    ) -> Result<Self, VectorParameterError> {
        let Some(min_frontier) = NonZeroUsize::new(min_frontier) else {
            return Err(VectorParameterError::Zero {
                parameter: "SimHash bypass minimum frontier",
            });
        };
        let Some(window_expansions) = NonZeroUsize::new(window_expansions) else {
            return Err(VectorParameterError::Zero {
                parameter: "SimHash bypass window expansions",
            });
        };
        let Some(read_budget_multiplier) = NonZeroUsize::new(read_budget_multiplier) else {
            return Err(VectorParameterError::Zero {
                parameter: "SimHash read budget multiplier",
            });
        };
        self.simhash_bypass_min_frontier = min_frontier;
        self.simhash_bypass_window_expansions = window_expansions;
        self.simhash_bypass_min_filter_rate = UnitInterval::try_new(min_filter_rate)?;
        self.simhash_read_budget_multiplier = read_budget_multiplier;
        Ok(self)
    }

    /// Override SimHash sampling ratio for this query.
    pub fn with_simhash_sampling_ratio(mut self, ratio: f32) -> Result<Self, VectorParameterError> {
        self.simhash_sampling_ratio_override = Some(UnitInterval::try_new(ratio)?);
        Ok(self)
    }

    /// Clear per-query SimHash sampling ratio override.
    pub fn clear_simhash_sampling_ratio_override(mut self) -> Self {
        self.simhash_sampling_ratio_override = None;
        self
    }

    /// Override SimHash failure probability (`epsilon`) for this query.
    pub fn with_simhash_failure_prob(
        mut self,
        failure_prob: f32,
    ) -> Result<Self, VectorParameterError> {
        self.simhash_failure_prob_override = Some(FailureProbability::try_new(failure_prob)?);
        Ok(self)
    }

    /// Clear per-query SimHash failure probability override.
    pub fn clear_simhash_failure_prob_override(mut self) -> Self {
        self.simhash_failure_prob_override = None;
        self
    }

    /// Throughput-oriented preset for workloads with recall floor ~= 0.92.
    pub fn throughput_profile_floor_92(k: usize) -> Result<Self, VectorParameterError> {
        let params = Self::new(k)?.with_ef(k.max(48))?;
        let params = params
            .with_simhash_mode(SimHashMode::Adaptive)
            .with_pre_simhash_sampling_ratio(0.20)?;
        params.with_simhash_bypass_tuning(24, 4, 0.12, 3)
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
        assert!(SearchParams::new(10)
            .unwrap()
            .with_simhash_bypass_tuning(0, 4, 0.12, 3)
            .is_err());
        assert!(SearchParams::new(10)
            .unwrap()
            .with_simhash_bypass_tuning(24, 0, 0.12, 3)
            .is_err());
        assert!(SearchParams::new(10)
            .unwrap()
            .with_simhash_bypass_tuning(24, 4, 0.12, 0)
            .is_err());
        assert!(SearchParams::new(10)
            .unwrap()
            .with_simhash_sampling_ratio(f32::NAN)
            .is_err());
        assert!(SearchParams::new(10)
            .unwrap()
            .with_simhash_failure_prob(1.0)
            .is_err());

        let tuned = SearchParams::new(10)
            .unwrap()
            .with_simhash_mode(SimHashMode::Off)
            .with_pre_simhash_sampling_ratio(0.75)
            .unwrap()
            .with_simhash_bypass_tuning(2, 3, 0.25, 4)
            .unwrap()
            .with_simhash_sampling_ratio(0.5)
            .unwrap()
            .with_simhash_failure_prob(0.2)
            .unwrap();
        assert_eq!(tuned.simhash_mode, SimHashMode::Off);
        assert_eq!(
            tuned
                .pre_simhash_sampling_ratio_override
                .map(UnitInterval::get),
            Some(0.75)
        );
        assert_eq!(tuned.simhash_bypass_min_frontier.get(), 2);
        assert_eq!(tuned.simhash_bypass_window_expansions.get(), 3);
        assert_eq!(tuned.simhash_bypass_min_filter_rate.get(), 0.25);
        assert_eq!(tuned.simhash_read_budget_multiplier.get(), 4);
        assert_eq!(
            tuned.simhash_sampling_ratio_override.map(UnitInterval::get),
            Some(0.5)
        );
        assert_eq!(
            tuned
                .simhash_failure_prob_override
                .map(FailureProbability::get),
            Some(0.2)
        );

        let cleared = tuned
            .clear_pre_simhash_sampling_ratio_override()
            .clear_simhash_sampling_ratio_override()
            .clear_simhash_failure_prob_override();
        assert_eq!(cleared.pre_simhash_sampling_ratio_override, None);
        assert_eq!(cleared.simhash_sampling_ratio_override, None);
        assert_eq!(cleared.simhash_failure_prob_override, None);

        let profile = SearchParams::throughput_profile_floor_92(10).unwrap();
        assert_eq!(profile.ef(), 48);
        assert_eq!(profile.simhash_mode, SimHashMode::Adaptive);
        assert_eq!(
            profile
                .pre_simhash_sampling_ratio_override
                .map(UnitInterval::get),
            Some(0.2)
        );
    }
}
