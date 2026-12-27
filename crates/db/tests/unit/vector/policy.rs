//! Production contracts for pure layer-zero vector policy decisions.
//!
//! This child module exercises the production policy ADTs through
//! deployed configuration projections. It performs no I/O and consumes no
//! randomness, so each assertion isolates filtering, pre-sampling, sampling,
//! and adaptive-threshold behavior as deterministic contract boundaries.

use super::*;
use crate::search::vector::ResultCount;

/// Constructs a threshold validated against the active 64-bit SimHash width.
fn threshold(value: usize) -> CollisionThreshold {
    CollisionThreshold::try_new(value, NonZeroUsize::new(64).unwrap()).unwrap()
}

/// Constructs a validated closed-unit-interval sampling ratio.
fn ratio(value: f32) -> UnitInterval {
    UnitInterval::try_new(value).unwrap()
}

/// Constructs a validated non-zero adaptive failure probability.
fn failure(value: f32) -> FailureProbability {
    FailureProbability::try_new(value).unwrap()
}

/// Builds a representative active frontier decision epoch.
fn context() -> SimHashContext {
    SimHashContext {
        topk_ready: true,
        ef: 64,
        search_frontier_len: 64,
        candidate_frontier_len: 64,
        current: DistanceScore::try_new(0.2).unwrap(),
        delta: DistanceScore::try_new(0.4).unwrap(),
        adaptive_bypass: AdaptiveBypassObservation::idle(),
    }
}

/// Constructs the deployed adaptive-bypass policy for the representative beam.
fn adaptive_bypass_policy(mode: SimHashMode) -> AdaptiveBypassPolicy {
    AdaptiveBypassPolicy::from_deployed(
        mode,
        SearchBeamWidth::try_new(64, ResultCount::try_new(10).unwrap()).unwrap(),
        NonZeroUsize::new(24).unwrap(),
        NonZeroUsize::new(4).unwrap(),
        ratio(0.12),
        NonZeroUsize::new(3).unwrap(),
    )
}

/// Verifies the complete metric, mode, and adaptive-flag compatibility table.
#[test]
fn compatibility_contracts() {
    for metric in [
        VectorDistanceMetric::Cosine,
        VectorDistanceMetric::Euclidean,
        VectorDistanceMetric::Manhattan,
    ] {
        for mode in [SimHashMode::Off, SimHashMode::Always, SimHashMode::Adaptive] {
            for adaptive_enabled in [false, true] {
                let decision = Layer0Policy::from_deployed(
                    metric,
                    mode,
                    threshold(43),
                    ratio(0.4),
                    None,
                    adaptive_enabled,
                    failure(0.1),
                )
                .decide(context());
                let filtering_expected =
                    metric == VectorDistanceMetric::Cosine && !matches!(mode, SimHashMode::Off);
                assert_eq!(decision.fetch_missing, filtering_expected);
                assert_eq!(decision.filter_cached, filtering_expected);
                assert_eq!(decision.threshold.is_some(), filtering_expected);
                assert_eq!(decision.sampling.probability() == 1.0, !filtering_expected);
            }
        }
    }
}

/// Verifies bypass, fixed threshold, and pre/post sampling activation behavior.
#[test]
fn fixed_and_bypass_contracts() {
    assert!(SearchBeamWidth::try_new(0, ResultCount::try_new(1).unwrap()).is_err());
    let fixed = Layer0Policy::from_deployed(
        VectorDistanceMetric::Cosine,
        SimHashMode::Always,
        threshold(37),
        ratio(0.4),
        Some(ratio(0.2)),
        true,
        failure(0.1),
    );
    let active = fixed.decide(context());
    assert_eq!(active.threshold, Some(threshold(37)));
    assert_eq!(active.pre_sampling.probability(), 0.25);
    assert_eq!(active.sampling.probability(), 0.4);
    assert_eq!(active.base_sampling_probability, 0.4);

    let bypassed = Layer0Policy::from_deployed(
        VectorDistanceMetric::Cosine,
        SimHashMode::Adaptive,
        threshold(37),
        ratio(0.4),
        Some(ratio(0.2)),
        true,
        failure(0.1),
    )
    .with_adaptive_bypass(adaptive_bypass_policy(SimHashMode::Adaptive))
    .decide(SimHashContext {
        adaptive_bypass: AdaptiveBypassObservation {
            simhash_filter_reads: 192,
            ..AdaptiveBypassObservation::idle()
        },
        ..context()
    });
    assert!(bypassed.bypassed);
    assert!(!bypassed.fetch_missing);
    assert!(!bypassed.filter_cached);
    assert_eq!(bypassed.threshold, None);

    let mut small = context();
    small.candidate_frontier_len = 4;
    let small = fixed.decide(small);
    assert_eq!(small.pre_sampling, SamplingDecision::Exhaustive);
    assert_eq!(small.sampling, SamplingDecision::Exhaustive);

    let defer_all = Layer0Policy::from_deployed(
        VectorDistanceMetric::Cosine,
        SimHashMode::Always,
        threshold(43),
        ratio(0.0),
        Some(ratio(0.0)),
        true,
        failure(0.1),
    )
    .decide(context());
    assert_eq!(defer_all.pre_sampling.probability(), 0.0);
    assert_eq!(defer_all.sampling.probability(), 0.0);
    assert!(matches!(
        pre_sampling_decision(0.5, 129, 64),
        SamplingDecision::Fixed(_)
    ));
}

/// Verifies adaptive cold-start, quality, threshold, and candidate weighting bounds.
#[test]
fn adaptive_contracts() {
    let policy = Layer0Policy::from_deployed(
        VectorDistanceMetric::Cosine,
        SimHashMode::Adaptive,
        threshold(43),
        ratio(0.3),
        None,
        true,
        failure(0.1),
    );
    let mut cold = context();
    cold.topk_ready = false;
    cold.search_frontier_len = 4;
    cold.candidate_frontier_len = 4;
    let cold = policy.decide(cold);
    assert_eq!(cold.threshold, Some(threshold(1)));
    assert_eq!(cold.sampling.probability(), 1.0);

    let mut near = context();
    near.current = DistanceScore::try_new(0.1).unwrap();
    near.delta = DistanceScore::try_new(0.2).unwrap();
    let mut far = context();
    far.current = DistanceScore::try_new(0.8).unwrap();
    far.delta = DistanceScore::try_new(0.9).unwrap();
    let near = policy.decide(near);
    let far = policy.decide(far);
    assert!(near.threshold.unwrap().get() >= far.threshold.unwrap().get());
    assert!(near.sampling.probability() >= far.sampling.probability());
    assert!(
        near.sampling.candidate_probability(58, near.threshold)
            >= near.sampling.candidate_probability(32, near.threshold)
    );
    assert_eq!(
        SamplingDecision::Fixed(ratio(0.4)).candidate_probability(64, None),
        0.4
    );
    assert_eq!(
        SamplingDecision::Adaptive(ratio(0.0)).candidate_probability(64, None),
        0.0
    );
    assert_eq!(
        SamplingDecision::Adaptive(ratio(1.0)).candidate_probability(64, None),
        1.0
    );

    let zero_threshold = Layer0Policy::from_deployed(
        VectorDistanceMetric::Cosine,
        SimHashMode::Adaptive,
        threshold(0),
        ratio(0.5),
        None,
        true,
        failure(0.1),
    )
    .decide(context());
    assert_eq!(zero_threshold.threshold, Some(threshold(0)));

    assert_eq!(adaptive_sampling_ratio(1.0, context()), 1.0);
    let mut equal_scores = context();
    equal_scores.current = DistanceScore::try_new(0.0).unwrap();
    equal_scores.delta = DistanceScore::try_new(0.0).unwrap();
    assert_eq!(adaptive_sampling_ratio(0.3, equal_scores), 0.3);

    let bypass = adaptive_bypass_policy(SimHashMode::Adaptive);
    let cooling = bypass.decide(
        64,
        AdaptiveBypassObservation {
            state: AdaptiveBypassState::CoolingDown {
                remaining: NonZeroUsize::new(2).unwrap(),
            },
            ..AdaptiveBypassObservation::idle()
        },
    );
    assert!(!cooling.bypassed);
    assert_eq!(
        cooling.next_state,
        AdaptiveBypassState::CoolingDown {
            remaining: NonZeroUsize::new(1).unwrap(),
        }
    );
    let combined = bypass.decide(
        64,
        AdaptiveBypassObservation {
            simhash_filter_reads: usize::MAX,
            window_examined: 10,
            window_filtered: 0,
            window_expansions: usize::MAX,
            ..AdaptiveBypassObservation::idle()
        },
    );
    assert_eq!(
        combined.trigger,
        AdaptiveBypassTrigger::ReadBudgetAndLowYield
    );
    assert!(combined.trigger.includes_read_budget());
    assert!(combined.trigger.includes_low_yield());
}

/// Representative decision epochs: active, small, oversized and cold frontiers.
fn pinned_contexts() -> [SimHashContext; 4] {
    [
        context(),
        SimHashContext {
            candidate_frontier_len: 4,
            ..context()
        },
        SimHashContext {
            candidate_frontier_len: 200,
            ..context()
        },
        SimHashContext {
            topk_ready: false,
            search_frontier_len: 4,
            candidate_frontier_len: 4,
            ..context()
        },
    ]
}

/// Builds one filtering decision with an idle adaptive-bypass state.
fn pinned_filtering(
    threshold_bits: usize,
    pre_sampling: SamplingDecision,
    sampling: SamplingDecision,
    base_sampling_probability: f32,
) -> SimHashDecision {
    SimHashDecision {
        fetch_missing: true,
        filter_cached: true,
        threshold: Some(threshold(threshold_bits)),
        pre_sampling,
        sampling,
        base_sampling_probability,
        bypassed: false,
        next_bypass_state: AdaptiveBypassState::Ready,
        bypass_trigger: AdaptiveBypassTrigger::None,
    }
}

/// Pins every cosine decision field for each mode, adaptive flag and frontier.
///
/// Expected probabilities are spelled as the f32 expressions the policy
/// evaluates, so equality is exact rather than approximate.
#[test]
fn cosine_decisions_are_pinned() {
    let fixed = [
        pinned_filtering(
            43,
            SamplingDecision::Fixed(ratio(0.4 * 0.65)),
            SamplingDecision::Fixed(ratio(0.4)),
            0.4,
        ),
        pinned_filtering(
            43,
            SamplingDecision::Exhaustive,
            SamplingDecision::Exhaustive,
            0.4,
        ),
        pinned_filtering(
            43,
            SamplingDecision::Fixed(ratio(0.4 * 0.65 * 0.8)),
            SamplingDecision::Fixed(ratio(0.4)),
            0.4,
        ),
        pinned_filtering(
            43,
            SamplingDecision::Exhaustive,
            SamplingDecision::Exhaustive,
            0.4,
        ),
    ];
    let promising = 0.4_f32 + (1.0 - 0.4_f32) * 0.5;
    let adaptive = [
        pinned_filtering(
            27,
            SamplingDecision::Fixed(ratio(promising * 0.65)),
            SamplingDecision::Adaptive(ratio(promising)),
            promising,
        ),
        pinned_filtering(
            27,
            SamplingDecision::Exhaustive,
            SamplingDecision::Exhaustive,
            promising,
        ),
        pinned_filtering(
            27,
            SamplingDecision::Fixed(ratio(promising * 0.65 * 0.8)),
            SamplingDecision::Adaptive(ratio(promising)),
            promising,
        ),
        pinned_filtering(
            1,
            SamplingDecision::Exhaustive,
            SamplingDecision::Adaptive(ratio(1.0)),
            1.0,
        ),
    ];
    for (mode, adaptive_enabled, expected) in [
        (SimHashMode::Off, false, [SimHashDecision::exhaustive(); 4]),
        (SimHashMode::Off, true, [SimHashDecision::exhaustive(); 4]),
        (SimHashMode::Always, false, fixed),
        (SimHashMode::Always, true, fixed),
        (SimHashMode::Adaptive, false, fixed),
        (SimHashMode::Adaptive, true, adaptive),
    ] {
        let policy = Layer0Policy::from_deployed(
            VectorDistanceMetric::Cosine,
            mode,
            threshold(43),
            ratio(0.4),
            None,
            adaptive_enabled,
            failure(0.1),
        )
        .with_adaptive_bypass(adaptive_bypass_policy(mode));
        assert_eq!(
            pinned_contexts().map(|context| policy.decide(context)),
            expected,
            "cosine {mode:?} adaptive={adaptive_enabled}"
        );
    }

    let overridden = Layer0Policy::from_deployed(
        VectorDistanceMetric::Cosine,
        SimHashMode::Always,
        threshold(43),
        ratio(0.4),
        Some(ratio(0.2)),
        true,
        failure(0.1),
    )
    .decide(context());
    assert_eq!(
        overridden,
        pinned_filtering(
            43,
            SamplingDecision::Fixed(ratio(0.25)),
            SamplingDecision::Fixed(ratio(0.4)),
            0.4,
        )
    );
}

/// Verifies Euclidean and Manhattan never sample: SimHash filtering has no
/// contract for them, and sampling exists only to pair with filtering.
#[test]
fn non_cosine_metrics_never_sample_in_any_mode() {
    for metric in [
        VectorDistanceMetric::Euclidean,
        VectorDistanceMetric::Manhattan,
    ] {
        for mode in [SimHashMode::Off, SimHashMode::Always, SimHashMode::Adaptive] {
            for adaptive_enabled in [false, true] {
                for sampling_ratio in [0.0, 0.4, 0.8, 1.0] {
                    let policy = Layer0Policy::from_deployed(
                        metric,
                        mode,
                        threshold(43),
                        ratio(sampling_ratio),
                        None,
                        adaptive_enabled,
                        failure(0.1),
                    )
                    .with_adaptive_bypass(adaptive_bypass_policy(mode));
                    assert_eq!(
                        pinned_contexts().map(|context| policy.decide(context)),
                        [SimHashDecision::exhaustive(); 4],
                        "{metric:?} {mode:?} adaptive={adaptive_enabled} ratio={sampling_ratio}"
                    );
                }
            }
        }
    }
}

/// Verifies the explicit pre-sampling dial still applies without SimHash.
#[test]
fn non_cosine_explicit_pre_sampling_dial_still_applies() {
    for metric in [
        VectorDistanceMetric::Euclidean,
        VectorDistanceMetric::Manhattan,
    ] {
        for mode in [SimHashMode::Off, SimHashMode::Always, SimHashMode::Adaptive] {
            let decision = Layer0Policy::from_deployed(
                metric,
                mode,
                threshold(43),
                ratio(0.8),
                Some(ratio(0.2)),
                true,
                failure(0.1),
            )
            .decide(context());
            assert_eq!(
                decision,
                SimHashDecision {
                    pre_sampling: SamplingDecision::Fixed(ratio(0.25)),
                    ..SimHashDecision::exhaustive()
                },
                "{metric:?} {mode:?}"
            );
        }
    }
}

/// Verifies the policy binds the query fingerprint exactly when a decision can
/// observe it: cosine filtering, or an explicit pre-sampling dial below one.
/// An unbound query is exhaustive in every epoch and immune to hash failures;
/// a bound one filters or samples in some epoch and surfaces hash failures.
#[test]
fn query_fingerprint_is_bound_only_when_filtering_or_sampling() {
    let fingerprint = SimHash::from_bits(0x5a5a_5a5a_5a5a_5a5a);
    for metric in [
        VectorDistanceMetric::Cosine,
        VectorDistanceMetric::Euclidean,
        VectorDistanceMetric::Manhattan,
    ] {
        for mode in [SimHashMode::Off, SimHashMode::Always, SimHashMode::Adaptive] {
            for adaptive_enabled in [false, true] {
                for pre_sampling_override in [None, Some(1.0), Some(0.5), Some(0.0)] {
                    let label = format!(
                        "{metric:?} {mode:?} adaptive={adaptive_enabled} dial={pre_sampling_override:?}"
                    );
                    let policy = Layer0Policy::from_deployed(
                        metric,
                        mode,
                        threshold(43),
                        ratio(0.4),
                        pre_sampling_override.map(ratio),
                        adaptive_enabled,
                        failure(0.1),
                    )
                    .with_adaptive_bypass(adaptive_bypass_policy(mode));
                    let observed = (metric == VectorDistanceMetric::Cosine
                        && mode != SimHashMode::Off)
                        || pre_sampling_override.is_some_and(|dial| dial < 1.0);

                    let mut calls = 0usize;
                    let bound = policy
                        .bind_query(|| {
                            calls += 1;
                            Ok::<_, ()>(fingerprint)
                        })
                        .unwrap();
                    assert_eq!(calls, usize::from(observed), "{label}");
                    let decisions = pinned_contexts().map(|context| policy.decide(context));
                    match &bound {
                        Layer0Query::Exhaustive => {
                            assert!(!observed, "{label}");
                            assert_eq!(bound.query_simhash(), None, "{label}");
                            assert_eq!(decisions, [SimHashDecision::exhaustive(); 4], "{label}");
                        }
                        Layer0Query::Pruned(pruned) => {
                            assert!(observed, "{label}");
                            assert_eq!(bound.query_simhash(), Some(&fingerprint), "{label}");
                            assert_eq!(pruned.policy(), policy, "{label}");
                            assert!(
                                decisions.iter().any(|decision| decision.filter_cached
                                    || decision.pre_sampling != SamplingDecision::Exhaustive
                                    || decision.sampling != SamplingDecision::Exhaustive),
                                "{label}"
                            );
                        }
                    }
                    assert_eq!(
                        policy
                            .bind_query(|| Err::<SimHash, _>("fingerprint unavailable"))
                            .is_err(),
                        observed,
                        "{label}"
                    );
                }
            }
        }
    }
}
