use super::*;

fn threshold(value: usize) -> CollisionThreshold {
    CollisionThreshold::try_new(value, NonZeroUsize::new(64).unwrap()).unwrap()
}

fn ratio(value: f32) -> UnitInterval {
    UnitInterval::try_new(value).unwrap()
}

fn failure(value: f32) -> FailureProbability {
    FailureProbability::try_new(value).unwrap()
}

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

fn adaptive_bypass_policy(mode: SimHashMode) -> AdaptiveBypassPolicy {
    AdaptiveBypassPolicy::from_deployed(
        mode,
        SearchBeamWidth::try_new(64, crate::search::vector::ResultCount::try_new(10).unwrap())
            .unwrap(),
        NonZeroUsize::new(24).unwrap(),
        NonZeroUsize::new(4).unwrap(),
        ratio(0.12),
        NonZeroUsize::new(3).unwrap(),
    )
}

#[test]
fn fixed_mode_uses_configured_threshold_exactly() {
    let decision = Layer0Policy::from_deployed(
        ActiveMetricKind::Cosine,
        SimHashMode::Always,
        threshold(37),
        ratio(0.5),
        None,
        true,
        failure(0.1),
    )
    .decide(context());
    assert_eq!(decision.threshold, Some(threshold(37)));
    assert_eq!(decision.sampling.probability(), 0.5);
}

#[test]
fn bypass_disables_cached_and_missing_filtering_together() {
    let decision = Layer0Policy::from_deployed(
        ActiveMetricKind::Cosine,
        SimHashMode::Adaptive,
        threshold(43),
        ratio(0.5),
        None,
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
    assert!(decision.bypassed);
    assert!(!decision.fetch_missing);
    assert!(!decision.filter_cached);
    assert_eq!(decision.threshold, None);
    assert_eq!(decision.bypass_trigger, AdaptiveBypassTrigger::ReadBudget);
    assert_eq!(
        decision.next_bypass_state,
        AdaptiveBypassState::Bypassing {
            remaining: NonZeroUsize::new(3).unwrap()
        }
    );
}

#[test]
fn adaptive_bypass_policy_owns_triggers_windows_and_cooldown() {
    let policy = Layer0Policy::from_deployed(
        ActiveMetricKind::Cosine,
        SimHashMode::Adaptive,
        threshold(43),
        ratio(0.5),
        None,
        true,
        failure(0.1),
    )
    .with_adaptive_bypass(adaptive_bypass_policy(SimHashMode::Adaptive));
    let decide = |observation| {
        policy.decide(SimHashContext {
            adaptive_bypass: observation,
            ..context()
        })
    };

    let low_yield = decide(AdaptiveBypassObservation {
        window_examined: 20,
        window_filtered: 0,
        window_expansions: 4,
        ..AdaptiveBypassObservation::idle()
    });
    assert!(low_yield.bypassed);
    assert_eq!(low_yield.bypass_trigger, AdaptiveBypassTrigger::LowYield);

    let both = decide(AdaptiveBypassObservation {
        simhash_filter_reads: 192,
        window_examined: 20,
        window_filtered: 0,
        window_expansions: 4,
        ..AdaptiveBypassObservation::idle()
    });
    assert_eq!(
        both.bypass_trigger,
        AdaptiveBypassTrigger::ReadBudgetAndLowYield
    );

    let mut state = both.next_bypass_state;
    for expected_remaining in [2, 1] {
        let continuing = decide(AdaptiveBypassObservation {
            state,
            ..AdaptiveBypassObservation::idle()
        });
        assert!(continuing.bypassed);
        assert_eq!(continuing.bypass_trigger, AdaptiveBypassTrigger::None);
        assert_eq!(
            continuing.next_bypass_state,
            AdaptiveBypassState::Bypassing {
                remaining: NonZeroUsize::new(expected_remaining).unwrap()
            }
        );
        state = continuing.next_bypass_state;
    }
    let final_bypass = decide(AdaptiveBypassObservation {
        state,
        ..AdaptiveBypassObservation::idle()
    });
    assert!(final_bypass.bypassed);
    assert_eq!(
        final_bypass.next_bypass_state,
        AdaptiveBypassState::CoolingDown {
            remaining: NonZeroUsize::new(4).unwrap()
        }
    );

    state = final_bypass.next_bypass_state;
    for expected_remaining in [3, 2, 1] {
        let cooling = decide(AdaptiveBypassObservation {
            state,
            ..AdaptiveBypassObservation::idle()
        });
        assert!(!cooling.bypassed);
        assert_eq!(
            cooling.next_bypass_state,
            AdaptiveBypassState::CoolingDown {
                remaining: NonZeroUsize::new(expected_remaining).unwrap()
            }
        );
        state = cooling.next_bypass_state;
    }
    let ready = decide(AdaptiveBypassObservation {
        state,
        ..AdaptiveBypassObservation::idle()
    });
    assert!(!ready.bypassed);
    assert_eq!(ready.next_bypass_state, AdaptiveBypassState::Ready);

    let retriggered = decide(AdaptiveBypassObservation {
        state: AdaptiveBypassState::CoolingDown {
            remaining: NonZeroUsize::MIN,
        },
        simhash_filter_reads: 192,
        ..AdaptiveBypassObservation::idle()
    });
    assert!(retriggered.bypassed);
    assert_eq!(
        retriggered.bypass_trigger,
        AdaptiveBypassTrigger::ReadBudget
    );

    let too_small = policy.decide(SimHashContext {
        candidate_frontier_len: 23,
        adaptive_bypass: AdaptiveBypassObservation {
            simhash_filter_reads: 192,
            ..AdaptiveBypassObservation::idle()
        },
        ..context()
    });
    assert!(!too_small.bypassed);
    assert_eq!(too_small.bypass_trigger, AdaptiveBypassTrigger::None);

    let one_epoch = Layer0Policy::from_deployed(
        ActiveMetricKind::Cosine,
        SimHashMode::Adaptive,
        threshold(43),
        ratio(0.5),
        None,
        true,
        failure(0.1),
    )
    .with_adaptive_bypass(AdaptiveBypassPolicy::from_deployed(
        SimHashMode::Adaptive,
        SearchBeamWidth::try_new(64, crate::search::vector::ResultCount::try_new(10).unwrap())
            .unwrap(),
        NonZeroUsize::new(24).unwrap(),
        NonZeroUsize::MIN,
        ratio(0.12),
        NonZeroUsize::new(3).unwrap(),
    ))
    .decide(SimHashContext {
        adaptive_bypass: AdaptiveBypassObservation {
            simhash_filter_reads: 192,
            ..AdaptiveBypassObservation::idle()
        },
        ..context()
    });
    assert_eq!(
        one_epoch.next_bypass_state,
        AdaptiveBypassState::CoolingDown {
            remaining: NonZeroUsize::MIN
        }
    );
}

#[test]
fn adaptive_policy_is_total_at_cold_start_and_quality_boundaries() {
    let policy = Layer0Policy::from_deployed(
        ActiveMetricKind::Cosine,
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

    let active = policy.decide(context());
    assert!((0.3..=0.90).contains(&active.sampling.probability()));
    assert!(active.threshold.unwrap().get() <= 64);
}

#[test]
fn adaptive_failure_probability_controls_threshold_strictness() {
    let decision = |failure_probability| {
        Layer0Policy::from_deployed(
            ActiveMetricKind::Cosine,
            SimHashMode::Adaptive,
            threshold(43),
            ratio(0.5),
            None,
            true,
            failure(failure_probability),
        )
        .decide(context())
        .threshold
        .unwrap()
        .get()
    };
    assert!(decision(0.4) >= decision(0.01));
}

#[test]
fn adaptive_policy_consumes_zero_and_low_configured_thresholds() {
    let decide = |configured| {
        Layer0Policy::from_deployed(
            ActiveMetricKind::Cosine,
            SimHashMode::Adaptive,
            threshold(configured),
            ratio(0.5),
            None,
            true,
            failure(0.1),
        )
        .decide(context())
        .threshold
        .unwrap()
        .get()
    };
    assert_eq!(decide(0), 0);
    assert!(decide(20) <= 20);
    assert!(decide(43) <= 43);

    let mut cold = context();
    cold.topk_ready = false;
    assert_eq!(
        Layer0Policy::from_deployed(
            ActiveMetricKind::Cosine,
            SimHashMode::Adaptive,
            threshold(43),
            ratio(0.5),
            None,
            true,
            failure(0.1),
        )
        .decide(cold)
        .threshold,
        Some(threshold(1))
    );
}
