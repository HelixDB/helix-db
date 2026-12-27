//! Pure layer-zero SimHash filtering and sampling policy.
//!
//! Persisted configuration remains byte-compatible. Callers project its raw
//! fields into [`Layer0Policy`] once, bind the query fingerprint through
//! [`Layer0Policy::bind_query`], which alone decides whether one is computed,
//! then provide storage-free frontier state to [`Layer0Policy::decide`]. The
//! returned decision is the sole authority for hash fetching, cached-hash
//! filtering, thresholding, and post-filter sampling.

use std::num::NonZeroUsize;

use crate::search::vector::simhash::SimHash;
use crate::search::vector::{
    CollisionThreshold, DistanceScore, FailureProbability, SearchBeamWidth, SimHashMode,
    UnitInterval, VectorDistanceMetric,
};

/// Closed layer-zero pruning strategy for one query.
///
/// SimHash filtering and frontier sampling form one choice: sampling exists
/// only to pair with filtering, so a strategy that samples without filtering
/// is unrepresentable. Only cosine has an approved angular SimHash contract,
/// so every other metric is exhaustive in every mode.
#[derive(Debug, Clone, Copy, PartialEq)]
enum Layer0Pruning {
    /// No hash is fetched or filtered and every candidate is visited.
    Exhaustive,
    /// Filter at the configured threshold on every decision epoch and sample
    /// with one fixed Bernoulli probability.
    Fixed {
        threshold: CollisionThreshold,
        ratio: UnitInterval,
    },
    /// Derive a threshold from the current cosine frontier quality and raise
    /// the base sampling probability for promising frontier positions.
    Adaptive {
        /// Maximum permitted strictness from the deployed configuration.
        configured: CollisionThreshold,
        /// Failure probability used by the LSM-Vec concentration bound.
        failure: FailureProbability,
        /// Base sampling probability before the frontier-quality boost.
        base: UnitInterval,
    },
}

/// Complete pure layer-zero policy after compatibility projection.
#[derive(Debug, Clone, Copy, PartialEq)]
pub(crate) struct Layer0Policy {
    pruning: Layer0Pruning,
    pre_sampling_override: Option<UnitInterval>,
    adaptive_bypass: AdaptiveBypassPolicy,
}

impl Layer0Policy {
    /// Maps deployed settings into one closed pruning strategy.
    ///
    /// Only cosine filters and samples. Fixed mode uses the configured
    /// threshold and sampling ratio without an adaptive formula; adaptive
    /// behavior also requires the persisted adaptive flag. `Off`, and every
    /// mode for Euclidean and Manhattan, is exhaustive. An explicit
    /// pre-sampling override still applies in every case.
    pub(crate) fn from_deployed(
        metric: VectorDistanceMetric,
        mode: SimHashMode,
        configured_threshold: CollisionThreshold,
        sampling_ratio: UnitInterval,
        pre_sampling_override: Option<UnitInterval>,
        adaptive_enabled: bool,
        failure: FailureProbability,
    ) -> Self {
        let pruning = match (metric, mode, adaptive_enabled) {
            (_, SimHashMode::Off, _)
            | (
                VectorDistanceMetric::Euclidean | VectorDistanceMetric::Manhattan,
                SimHashMode::Always | SimHashMode::Adaptive,
                _,
            ) => Layer0Pruning::Exhaustive,
            (VectorDistanceMetric::Cosine, SimHashMode::Always, _)
            | (VectorDistanceMetric::Cosine, SimHashMode::Adaptive, false) => {
                Layer0Pruning::Fixed {
                    threshold: configured_threshold,
                    ratio: sampling_ratio,
                }
            }
            (VectorDistanceMetric::Cosine, SimHashMode::Adaptive, true) => {
                Layer0Pruning::Adaptive {
                    configured: configured_threshold,
                    failure,
                    base: sampling_ratio,
                }
            }
        };
        Self {
            pruning,
            pre_sampling_override,
            adaptive_bypass: AdaptiveBypassPolicy::Disabled,
        }
    }

    /// Binds the query fingerprint exactly when this policy can observe it.
    ///
    /// The fingerprint feeds SimHash filtering, the similarity-boosted
    /// sampling probability and the query-derived seed of every sampling or
    /// fallback draw. An exhaustive pruning strategy without a pre-sampling
    /// override below one consumes none of these: it binds
    /// [`Layer0Query::Exhaustive`] and never calls `query_simhash`. Every other
    /// policy calls it once. An override below one binds the fingerprint even
    /// when no frontier grows large enough to pre-sample, because frontier
    /// sizes are only known during traversal.
    ///
    /// # Errors
    ///
    /// Returns the error of `query_simhash` when the policy needs it and it fails.
    pub(crate) fn bind_query<E>(
        self,
        query_simhash: impl FnOnce() -> Result<SimHash, E>,
    ) -> Result<Layer0Query, E> {
        match (self.pruning, self.pre_sampling_override) {
            (Layer0Pruning::Exhaustive, None) => Ok(Layer0Query::Exhaustive),
            (Layer0Pruning::Exhaustive, Some(ratio)) if ratio.get() >= 1.0 => {
                Ok(Layer0Query::Exhaustive)
            }
            _ => Ok(Layer0Query::Pruned(PrunedLayer0Query {
                policy: self,
                query_simhash: query_simhash()?,
            })),
        }
    }

    /// Installs the query's validated adaptive-bypass policy.
    pub(crate) const fn with_adaptive_bypass(
        mut self,
        adaptive_bypass: AdaptiveBypassPolicy,
    ) -> Self {
        self.adaptive_bypass = adaptive_bypass;
        self
    }

    /// Produces one total operational decision without storage or randomness.
    pub(crate) fn decide(self, context: SimHashContext) -> SimHashDecision {
        let adaptive_bypass = self
            .adaptive_bypass
            .decide(context.candidate_frontier_len, context.adaptive_bypass);
        let base_sampling = match self.pruning {
            Layer0Pruning::Exhaustive => SamplingDecision::Exhaustive,
            Layer0Pruning::Fixed { ratio, .. } => SamplingDecision::Fixed(ratio),
            Layer0Pruning::Adaptive { base, .. } => SamplingDecision::Adaptive(
                UnitInterval::try_new(adaptive_sampling_ratio(base.get(), context))
                    .expect("adaptive sampling remains in the closed unit interval"),
            ),
        };
        let sampling = activate_sampling(base_sampling, context.candidate_frontier_len, context.ef);
        let base_sampling_probability = base_sampling.probability();
        let pre_sampling = pre_sampling_decision(
            self.pre_sampling_override
                .map_or(base_sampling.probability(), UnitInterval::get),
            context.candidate_frontier_len,
            context.ef,
        );
        if adaptive_bypass.bypassed {
            return SimHashDecision::bypassed(
                pre_sampling,
                sampling,
                base_sampling_probability,
                adaptive_bypass,
            );
        }
        match self.pruning {
            Layer0Pruning::Exhaustive => SimHashDecision::disabled(
                pre_sampling,
                sampling,
                base_sampling_probability,
                adaptive_bypass,
            ),
            Layer0Pruning::Fixed { threshold, .. } => SimHashDecision::filtering(
                threshold,
                pre_sampling,
                sampling,
                base_sampling_probability,
                adaptive_bypass,
            ),
            Layer0Pruning::Adaptive {
                configured,
                failure,
                ..
            } => {
                let threshold = adaptive_threshold(context, configured, failure);
                SimHashDecision::filtering(
                    threshold,
                    pre_sampling,
                    sampling,
                    base_sampling_probability,
                    adaptive_bypass,
                )
            }
        }
    }
}

/// Layer-zero traversal state for one query after its fingerprint is bound.
///
/// Built only by [`Layer0Policy::bind_query`], so an exhaustive query holding a
/// computed but unused fingerprint, and a filtering or sampling query without
/// one, are both unrepresentable.
pub(crate) enum Layer0Query {
    /// Neither filters nor samples: every decision is
    /// [`SimHashDecision::exhaustive`], no fingerprint is computed and no
    /// randomness is drawn.
    Exhaustive,
    /// Filters, samples or both, with the fingerprint those consume.
    Pruned(PrunedLayer0Query),
}

impl Layer0Query {
    /// Returns the bound fingerprint, absent exactly for exhaustive queries.
    pub(crate) const fn query_simhash(&self) -> Option<&SimHash> {
        match self {
            Self::Exhaustive => None,
            Self::Pruned(pruned) => Some(&pruned.query_simhash),
        }
    }
}

/// A filtering or sampling policy with the query fingerprint it consumes.
///
/// Fields stay private so only [`Layer0Policy::bind_query`] can pair them.
pub(crate) struct PrunedLayer0Query {
    policy: Layer0Policy,
    query_simhash: SimHash,
}

impl PrunedLayer0Query {
    /// Returns the policy whose decisions this query's traversal follows.
    pub(crate) const fn policy(&self) -> Layer0Policy {
        self.policy
    }
}

/// Smallest candidate frontier on which an adaptive bypass window starts.
const BYPASS_MIN_FRONTIER: usize = 24;

/// Expansion epochs a bypass window and its cooldown each last, and the
/// length of the rolling window whose filter yield can start a bypass.
pub(crate) const BYPASS_WINDOW_EXPANSIONS: NonZeroUsize = NonZeroUsize::new(4).unwrap();

/// Bypassing epochs left once a window starts: the starting epoch is one.
const BYPASS_REMAINING_AFTER_START: NonZeroUsize =
    NonZeroUsize::new(BYPASS_WINDOW_EXPANSIONS.get() - 1).unwrap();

/// Filter yield below which a full rolling window starts a bypass.
const BYPASS_MIN_FILTER_RATE: f32 = 0.12;

/// SimHash filter reads a query may spend per beam slot before a bypass.
const BYPASS_READS_PER_BEAM_SLOT: usize = 3;

/// Closed query policy for adaptive SimHash bypass windows.
///
/// Search supplies the beam and storage-free observations. This ADT owns the
/// budget/quality trigger calculation and every window transition, so the
/// traversal loop cannot manufacture a bypass boolean independently.
#[derive(Debug, Clone, Copy, PartialEq)]
pub(crate) enum AdaptiveBypassPolicy {
    /// Fixed/off query modes never bypass filtering adaptively.
    Disabled,
    /// Adaptive mode uses bounded bypass and cooldown windows.
    Windowed {
        /// SimHash filter reads after which a bypass window starts.
        read_budget: NonZeroUsize,
    },
}

impl AdaptiveBypassPolicy {
    /// Projects the query's mode and beam into the complete bypass policy.
    pub(crate) fn from_deployed(mode: SimHashMode, ef: SearchBeamWidth) -> Self {
        let SimHashMode::Adaptive = mode else {
            return Self::Disabled;
        };
        let read_budget = ef
            .get()
            .saturating_mul(BYPASS_READS_PER_BEAM_SLOT)
            .max(BYPASS_MIN_FRONTIER);
        Self::Windowed {
            read_budget: NonZeroUsize::new(read_budget)
                .expect("the read budget is at least the non-zero minimum frontier"),
        }
    }

    fn decide(
        self,
        candidate_frontier_len: usize,
        observation: AdaptiveBypassObservation,
    ) -> AdaptiveBypassDecision {
        let Self::Windowed { read_budget } = self else {
            return AdaptiveBypassDecision::inactive();
        };

        match observation.state {
            AdaptiveBypassState::Bypassing { remaining } => {
                let next_state = match NonZeroUsize::new(remaining.get() - 1) {
                    Some(remaining) => AdaptiveBypassState::Bypassing { remaining },
                    None => AdaptiveBypassState::CoolingDown {
                        remaining: BYPASS_WINDOW_EXPANSIONS,
                    },
                };
                return AdaptiveBypassDecision {
                    bypassed: true,
                    next_state,
                    trigger: AdaptiveBypassTrigger::None,
                };
            }
            AdaptiveBypassState::CoolingDown { remaining } if remaining.get() > 1 => {
                return AdaptiveBypassDecision {
                    bypassed: false,
                    next_state: AdaptiveBypassState::CoolingDown {
                        remaining: NonZeroUsize::new(remaining.get() - 1)
                            .expect("cooldown greater than one remains non-zero"),
                    },
                    trigger: AdaptiveBypassTrigger::None,
                };
            }
            AdaptiveBypassState::Ready | AdaptiveBypassState::CoolingDown { .. } => {}
        }

        let budget_exhausted = observation.simhash_filter_reads >= read_budget.get();
        let filter_rate = if observation.window_examined == 0 {
            1.0
        } else {
            observation.window_filtered as f32 / observation.window_examined as f32
        };
        let low_yield = observation.window_expansions >= BYPASS_WINDOW_EXPANSIONS.get()
            && filter_rate < BYPASS_MIN_FILTER_RATE;
        let trigger = AdaptiveBypassTrigger::from_causes(budget_exhausted, low_yield);
        if candidate_frontier_len < BYPASS_MIN_FRONTIER
            || matches!(trigger, AdaptiveBypassTrigger::None)
        {
            return AdaptiveBypassDecision::inactive();
        }

        AdaptiveBypassDecision {
            bypassed: true,
            next_state: AdaptiveBypassState::Bypassing {
                remaining: BYPASS_REMAINING_AFTER_START,
            },
            trigger,
        }
    }
}

/// Valid adaptive-bypass query state; zero-length windows are unrepresentable.
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq)]
pub(crate) enum AdaptiveBypassState {
    /// A new trigger may start a bypass window.
    #[default]
    Ready,
    /// The current query must bypass this many subsequent expansion epochs.
    Bypassing { remaining: NonZeroUsize },
    /// New triggers are suppressed until the non-zero cooldown expires.
    CoolingDown { remaining: NonZeroUsize },
}

/// Storage-free observations consumed by the pure adaptive-bypass policy.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) struct AdaptiveBypassObservation {
    /// Query-local state returned by the preceding policy decision.
    pub(crate) state: AdaptiveBypassState,
    /// Cumulative SimHash filter reads performed by this query.
    pub(crate) simhash_filter_reads: usize,
    /// Candidates with hashes observed in the rolling yield window.
    pub(crate) window_examined: usize,
    /// Candidates rejected in the rolling yield window.
    pub(crate) window_filtered: usize,
    /// Expansion epochs represented by the rolling yield window.
    pub(crate) window_expansions: usize,
}

impl AdaptiveBypassObservation {
    /// Returns an idle observation for fixed policy tests and cold-start search.
    #[cfg(test)]
    pub(crate) const fn idle() -> Self {
        Self {
            state: AdaptiveBypassState::Ready,
            simhash_filter_reads: 0,
            window_examined: 0,
            window_filtered: 0,
            window_expansions: 0,
        }
    }
}

/// Cause recorded only when a new adaptive bypass window starts.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) enum AdaptiveBypassTrigger {
    /// No new window started during this decision.
    None,
    /// The query exhausted its bounded SimHash read budget.
    ReadBudget,
    /// The rolling window's filter yield fell below the configured minimum.
    LowYield,
    /// Budget exhaustion and low yield were both observed.
    ReadBudgetAndLowYield,
}

impl AdaptiveBypassTrigger {
    const fn from_causes(read_budget: bool, low_yield: bool) -> Self {
        match (read_budget, low_yield) {
            (false, false) => Self::None,
            (true, false) => Self::ReadBudget,
            (false, true) => Self::LowYield,
            (true, true) => Self::ReadBudgetAndLowYield,
        }
    }

    /// Returns whether budget exhaustion caused this new window.
    pub(crate) const fn includes_read_budget(self) -> bool {
        matches!(self, Self::ReadBudget | Self::ReadBudgetAndLowYield)
    }

    /// Returns whether low filter yield caused this new window.
    pub(crate) const fn includes_low_yield(self) -> bool {
        matches!(self, Self::LowYield | Self::ReadBudgetAndLowYield)
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
struct AdaptiveBypassDecision {
    bypassed: bool,
    next_state: AdaptiveBypassState,
    trigger: AdaptiveBypassTrigger,
}

impl AdaptiveBypassDecision {
    const fn inactive() -> Self {
        Self {
            bypassed: false,
            next_state: AdaptiveBypassState::Ready,
            trigger: AdaptiveBypassTrigger::None,
        }
    }
}

/// Validated, storage-free inputs for one decision epoch.
#[derive(Debug, Clone, Copy, PartialEq)]
pub(crate) struct SimHashContext {
    pub(crate) topk_ready: bool,
    pub(crate) ef: usize,
    pub(crate) search_frontier_len: usize,
    pub(crate) candidate_frontier_len: usize,
    pub(crate) current: DistanceScore,
    pub(crate) delta: DistanceScore,
    pub(crate) adaptive_bypass: AdaptiveBypassObservation,
}

/// Sampling action emitted by the pure policy.
#[derive(Debug, Clone, Copy, PartialEq)]
pub(crate) enum SamplingDecision {
    Exhaustive,
    Fixed(UnitInterval),
    Adaptive(UnitInterval),
}

impl SamplingDecision {
    /// Returns the exact probability consumed by the query-owned RNG.
    pub(crate) const fn probability(self) -> f32 {
        match self {
            Self::Exhaustive => 1.0,
            Self::Fixed(ratio) | Self::Adaptive(ratio) => ratio.get(),
        }
    }

    /// Returns the candidate probability without consuming query randomness.
    pub(crate) fn candidate_probability(
        self,
        similarity_bits: u32,
        threshold: Option<CollisionThreshold>,
    ) -> f32 {
        let base = self.probability();
        let Self::Adaptive(_) = self else {
            return base;
        };
        if base <= 0.0 || base >= 1.0 {
            return base;
        }
        let similarity_ratio = similarity_bits.min(64) as f32 / 64.0;
        let threshold_ratio = threshold.map_or(0.0, |value| value.get() as f32 / 64.0);
        (base + (1.0 - base) * (similarity_ratio - threshold_ratio).max(0.0)).clamp(base, 1.0)
    }
}

/// Atomic operational decision used for both cached and missing hashes.
#[derive(Debug, Clone, Copy, PartialEq)]
pub(crate) struct SimHashDecision {
    pub(crate) fetch_missing: bool,
    pub(crate) filter_cached: bool,
    pub(crate) threshold: Option<CollisionThreshold>,
    pub(crate) pre_sampling: SamplingDecision,
    pub(crate) sampling: SamplingDecision,
    /// Pre-activation probability retained for stable diagnostics.
    pub(crate) base_sampling_probability: f32,
    pub(crate) bypassed: bool,
    /// State the next decision epoch must feed back to this policy.
    pub(crate) next_bypass_state: AdaptiveBypassState,
    /// Cause of a newly started window, or `None` while continuing/idle.
    pub(crate) bypass_trigger: AdaptiveBypassTrigger,
}

impl SimHashDecision {
    /// Returns the closed no-filtering, no-sampling decision.
    ///
    /// Search uses this for every decision of a [`Layer0Query::Exhaustive`]
    /// query, where running the policy formulas cannot affect output.
    pub(crate) const fn exhaustive() -> Self {
        Self {
            fetch_missing: false,
            filter_cached: false,
            threshold: None,
            pre_sampling: SamplingDecision::Exhaustive,
            sampling: SamplingDecision::Exhaustive,
            base_sampling_probability: 1.0,
            bypassed: false,
            next_bypass_state: AdaptiveBypassState::Ready,
            bypass_trigger: AdaptiveBypassTrigger::None,
        }
    }

    fn disabled(
        pre_sampling: SamplingDecision,
        sampling: SamplingDecision,
        base_sampling_probability: f32,
        adaptive_bypass: AdaptiveBypassDecision,
    ) -> Self {
        Self {
            fetch_missing: false,
            filter_cached: false,
            threshold: None,
            pre_sampling,
            sampling,
            base_sampling_probability,
            bypassed: false,
            next_bypass_state: adaptive_bypass.next_state,
            bypass_trigger: adaptive_bypass.trigger,
        }
    }

    fn bypassed(
        pre_sampling: SamplingDecision,
        sampling: SamplingDecision,
        base_sampling_probability: f32,
        adaptive_bypass: AdaptiveBypassDecision,
    ) -> Self {
        Self {
            bypassed: true,
            ..Self::disabled(
                pre_sampling,
                sampling,
                base_sampling_probability,
                adaptive_bypass,
            )
        }
    }

    fn filtering(
        threshold: CollisionThreshold,
        pre_sampling: SamplingDecision,
        sampling: SamplingDecision,
        base_sampling_probability: f32,
        adaptive_bypass: AdaptiveBypassDecision,
    ) -> Self {
        Self {
            fetch_missing: true,
            filter_cached: true,
            threshold: Some(threshold),
            pre_sampling,
            sampling,
            base_sampling_probability,
            bypassed: false,
            next_bypass_state: adaptive_bypass.next_state,
            bypass_trigger: adaptive_bypass.trigger,
        }
    }
}

fn activate_sampling(
    sampling: SamplingDecision,
    candidate_frontier_len: usize,
    ef: usize,
) -> SamplingDecision {
    let ratio = sampling.probability();
    if ratio <= 0.0 || ratio >= 1.0 || candidate_frontier_len > (ef / 4).max(8) {
        sampling
    } else {
        SamplingDecision::Exhaustive
    }
}

fn pre_sampling_decision(
    base_ratio: f32,
    candidate_frontier_len: usize,
    ef: usize,
) -> SamplingDecision {
    if base_ratio >= 1.0 || candidate_frontier_len <= (ef / 4).max(8) {
        return SamplingDecision::Exhaustive;
    }
    let mut ratio = (base_ratio * 0.65).clamp(0.25, 0.9);
    if base_ratio <= 0.0 {
        ratio = 0.0;
    } else if candidate_frontier_len > ef.saturating_mul(2).max(32) {
        ratio = (ratio * 0.8).max(0.20);
    }
    SamplingDecision::Fixed(
        UnitInterval::try_new(ratio).expect("pre-sampling remains in the closed unit interval"),
    )
}

fn adaptive_sampling_ratio(base: f32, context: SimHashContext) -> f32 {
    if base >= 1.0 {
        return base;
    }
    if context.search_frontier_len < (context.ef / 3).max(8) {
        return 1.0;
    }
    let current = context.current.get();
    let delta = context.delta.get();
    if delta <= 1e-6 {
        return base;
    }
    let relative_quality = (1.0 - (current / delta).clamp(0.0, 1.0)).clamp(0.0, 1.0);
    (base + (1.0 - base) * relative_quality)
        .clamp(base, 1.0)
        .min(0.90f32.max(base))
}

fn adaptive_threshold(
    context: SimHashContext,
    configured: CollisionThreshold,
    failure: FailureProbability,
) -> CollisionThreshold {
    let value = if configured.get() == 0 {
        0
    } else if !context.topk_ready {
        1
    } else {
        // The only active adaptive policy is cosine, whose current score is
        // already the normalized half-distance in the closed unit interval.
        let normalized = context.delta.get().clamp(0.0, 1.0);
        let cosine_similarity = (1.0 - 2.0 * normalized).clamp(-1.0, 1.0);
        let collision = 1.0 - cosine_similarity.acos() / std::f32::consts::PI;
        let bits = 64.0;
        let margin = ((bits * (1.0 / failure.get()).ln()) / 2.0).sqrt();
        ((bits * collision - margin).floor().clamp(1.0, bits) as usize).min(configured.get())
    };
    CollisionThreshold::try_new(value, NonZeroUsize::new(64).unwrap())
        .expect("adaptive threshold is clamped to the SimHash bit width")
}

#[cfg(test)]
#[path = "../../../../tests/unit/vector/policy.rs"]
mod tests;
