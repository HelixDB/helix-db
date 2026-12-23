//! Contracts of the fitted cut: which metrics have one, what it predicts,
//! when it starts to judge, and that no input makes it judge blindly.

use std::cell::Cell;

use super::*;
use crate::search::vector::distance::{Cosine, Euclidean, Manhattan};
use crate::search::vector::item::Item;
use crate::search::vector::test_support::splitmix64;

/// The cut of `query` under a hasher of its dimension.
fn cut(query: &[f32], entry_score: f32) -> Option<FittedCut<Cosine>> {
    let hasher = SimHasher::new(query.len());
    FittedCut::for_query(
        || Ok(&hasher),
        &UnalignedVector::from_slice(query),
        entry_score,
    )
    .unwrap()
}

/// A repeatable uniform draw in `[0, 1)`.
fn uniform(state: &mut u64) -> f64 {
    (splitmix64(state) >> 11) as f64 / (1_u64 << 53) as f64
}

/// A repeatable vector of normal components.
fn normal(state: &mut u64, dimension: usize) -> Vec<f32> {
    (0..dimension)
        .map(|_| {
            let radius = (-2.0 * (1.0 - uniform(state)).ln()).sqrt();
            (radius * (std::f64::consts::TAU * uniform(state)).cos()) as f32
        })
        .collect()
}

/// A naming with random hashes and naming score.
fn random_naming(state: &mut u64) -> Naming {
    Naming {
        hash: SimHash::from_bits(splitmix64(state)),
        from_hash: SimHash::from_bits(splitmix64(state)),
        from_score: uniform(state) as f32,
    }
}

/// Only cosine has a cut, the others never ask for a hasher, and a failing
/// hasher fails the search instead of silently reading everything.
#[test]
fn only_cosine_has_a_cut() {
    fn asked<D: Distance>() -> (bool, usize) {
        let calls = Cell::new(0);
        let hasher = SimHasher::new(2);
        let cut = FittedCut::<D>::for_query(
            || {
                calls.set(calls.get() + 1);
                Ok(&hasher)
            },
            &UnalignedVector::from_slice(&[1.0, 2.0]),
            0.5,
        )
        .unwrap();
        (cut.is_some(), calls.get())
    }
    assert_eq!(asked::<Cosine>(), (true, 1));
    assert_eq!(asked::<Euclidean>(), (false, 0));
    assert_eq!(asked::<Manhattan>(), (false, 0));

    assert!(FittedCut::<Cosine>::for_query(
        || Err(HelixDbError::Config("no projections".to_string())),
        &UnalignedVector::from_slice(&[1.0]),
        0.5,
    )
    .is_err());
}

/// The byte tables add up to the signed projections, and the sum lies in
/// `[-1, 1]` with the query's own hash at the top.
#[test]
fn agreement_is_the_scaled_sum_of_signed_projections() {
    let mut state = 1;
    let query = normal(&mut state, 48);
    let hasher = SimHasher::new(48);
    let projections = hasher
        .hyperplanes()
        .chunks_exact(48)
        .map(|plane| {
            plane
                .iter()
                .zip(&query)
                .map(|(plane, value)| f64::from(*plane) * f64::from(*value))
                .sum::<f64>()
        })
        .collect::<Vec<_>>();
    let norm = projections
        .iter()
        .map(|value| value * value)
        .sum::<f64>()
        .sqrt();
    let cut = cut(&query, 0.0).unwrap();
    let agreement = |bits| {
        cut.terms(&Naming {
            hash: SimHash::from_bits(bits),
            from_hash: SimHash::from_bits(0),
            from_score: 0.0,
        })[1]
    };
    let own = hasher.hash_from_slice(&query).unwrap().bits();
    for _ in 0..100 {
        let bits = splitmix64(&mut state);
        let expected = projections
            .iter()
            .enumerate()
            .map(|(bit, value)| if bits >> bit & 1 == 1 { *value } else { -value })
            .sum::<f64>()
            / (8.0 * norm);
        assert!((agreement(bits) - expected).abs() < 1e-5);
        assert!(agreement(bits) <= agreement(own));
    }
    assert!(agreement(own) <= 1.0);
    assert!((agreement(own) + agreement(!own)).abs() < 1e-5);
}

/// A query's length changes no judgment, down to lengths whose square is
/// below the smallest `f32`; one whose projections overflow has no cut.
#[test]
fn only_the_direction_of_a_query_counts() {
    let mut state = 2;
    let query = normal(&mut state, 32);
    let naming = random_naming(&mut state);
    let expected = cut(&query, 0.25).unwrap().terms(&naming);
    for scale in [1e-30_f32, 1e-3, 1e3, 1e30] {
        let scaled = query.iter().map(|value| value * scale).collect::<Vec<_>>();
        for (term, expected) in cut(&scaled, 0.25)
            .unwrap()
            .terms(&naming)
            .iter()
            .zip(expected)
        {
            assert!((term - expected).abs() < 1e-5, "scale {scale}");
        }
    }
    assert!(cut(&[f32::MAX; 32], 0.25).is_none());
}

/// Scores that are a line in the terms are predicted to within rounding: the
/// cut skips what the line puts above the beam and reads what it puts below.
#[test]
fn an_exact_line_is_recovered() {
    let mut state = 3;
    let query = normal(&mut state, 16);
    let mut cut = cut(&query, 0.5).unwrap();
    let score = |cut: &FittedCut<Cosine>, naming: &Naming| {
        let [_, own, from, from_own] = cut.terms(naming);
        (0.5 + 0.1 - 0.2 * own + 0.3 * from - 0.05 * from_own) as f32
    };
    for _ in 0..200 {
        let naming = random_naming(&mut state);
        let score = score(&cut, &naming);
        cut.observe(&naming, score);
    }
    let rule = cut.rule(0.5).unwrap();
    for (weight, expected) in rule.weights.iter().zip([0.1, -0.2, 0.3, -0.05]) {
        assert!((weight - expected).abs() < 1e-3, "{:?}", rule.weights);
    }
    for _ in 0..200 {
        let naming = random_naming(&mut state);
        let score = score(&cut, &naming);
        assert!(cut.rule(score - 0.01).unwrap().skips(&naming));
        assert!(!cut.rule(score + 0.01).unwrap().skips(&naming));
    }
}

/// With noise around the line the allowance is 1.75 residual deviations.
#[test]
fn the_allowance_follows_the_residual() {
    let mut state = 4;
    let mut cut = cut(&normal(&mut state, 16), 0.0).unwrap();
    for sample in 0..4_000 {
        let naming = random_naming(&mut state);
        let noise = if sample % 2 == 0 { 0.02 } else { -0.02 };
        let score = 0.5 - 0.1 * cut.terms(&naming)[1] + noise;
        cut.observe(&naming, score as f32);
    }
    let rule = cut.rule(0.0).unwrap();
    let base = rule.base;
    assert!((base + 1.75 * 0.02).abs() < 5e-4, "{base}");
}

/// Distances are in deviations of the samples: over the samples themselves
/// the squares average to the number of terms that vary.
#[test]
fn distances_count_the_deviations_of_the_samples() {
    let mut state = 8;
    let mut cut = cut(&normal(&mut state, 16), 0.5).unwrap();
    let samples = (0..500)
        .map(|_| random_naming(&mut state))
        .collect::<Vec<_>>();
    for naming in &samples {
        cut.observe(naming, uniform(&mut state) as f32);
    }
    let rule = cut.rule(0.5).unwrap();
    let distances = samples
        .iter()
        .map(|naming| rule.squared_distance(&cut.terms(naming)))
        .collect::<Vec<_>>();
    let mean = distances.iter().sum::<f64>() / distances.len() as f64;
    assert!((mean - 3.0).abs() < 0.01, "{mean}");
    assert!(distances
        .iter()
        .all(|distance| (0.0..25.0).contains(distance)));
}

/// Samples from one tight group fix no slope outside it. Here the better the
/// naming node, the worse the neighbor, which holds only inside the group: a
/// neighbor named by a far better node is read, and one like the samples is
/// still skipped.
#[test]
fn a_neighbor_unlike_the_samples_is_read() {
    let mut state = 9;
    let mut cut = cut(&normal(&mut state, 16), 0.5).unwrap();
    let mut grouped = |cut: &mut FittedCut<Cosine>| {
        let inside = 0.02 * (uniform(&mut state) - 0.5);
        let naming = Naming {
            from_score: (0.5 + inside) as f32,
            ..random_naming(&mut state)
        };
        cut.observe(&naming, (0.5 - inside) as f32);
        naming
    };
    for _ in 0..300 {
        grouped(&mut cut);
    }
    let like = grouped(&mut cut);
    let unlike = Naming {
        from_score: 0.01,
        ..like
    };
    let rule = cut.rule(0.4).unwrap();
    assert!(rule.weights[2] < -0.9, "{:?}", rule.weights);
    assert!(
        dot(&rule.weights, &cut.terms(&unlike)) + rule.base > 0.9,
        "the line puts it far above the beam"
    );
    assert!(!rule.skips(&unlike));
    assert!(rule.skips(&like));
}

/// No rule before 32 vectors were read.
#[test]
fn nothing_is_judged_before_thirty_two_samples() {
    let mut state = 5;
    let mut cut = cut(&normal(&mut state, 16), 0.5).unwrap();
    for _ in 0..31 {
        assert!(cut.rule(0.0).is_none());
        let naming = random_naming(&mut state);
        cut.observe(&naming, 0.5);
    }
    assert!(cut.rule(0.0).is_none());
    cut.observe(&random_naming(&mut state), 0.5);
    assert!(cut.rule(0.0).is_some());
}

/// Samples that say nothing about a term, or are all one, still give finite
/// weights, and a neighbor as good as the beam's worst is read.
#[test]
fn degenerate_samples_never_skip_a_tie() {
    let mut state = 6;
    let query = normal(&mut state, 16);
    let one = random_naming(&mut state);
    let other = random_naming(&mut state);
    let two_hashes = [
        one,
        Naming {
            hash: other.hash,
            ..one
        },
    ];
    for (name, namings, scores) in [
        ("one sample", vec![one], vec![0.5]),
        ("one sample away from the entry", vec![one], vec![0.75]),
        ("one naming, two scores", vec![one], vec![0.25, 0.75]),
        ("two hashes, one score", two_hashes.to_vec(), vec![0.5]),
        (
            "two hashes, two scores",
            two_hashes.to_vec(),
            vec![0.25, 0.75],
        ),
        ("best possible", vec![one, other], vec![0.0]),
        ("worst possible", vec![one, other], vec![1.0]),
    ] {
        let mut cut = cut(&query, 0.5).unwrap();
        for sample in 0..400 {
            cut.observe(
                &namings[sample % namings.len()],
                scores[sample % scores.len()],
            );
        }
        let best = scores.iter().copied().fold(f32::INFINITY, f32::min);
        let worst = scores.iter().copied().fold(0.0, f32::max);
        for naming in &namings {
            let rule = cut.rule(worst).unwrap();
            assert!(
                rule.weights.iter().all(|weight| weight.is_finite()),
                "{name}"
            );
            assert!(rule.base.is_finite(), "{name}");
            assert!(!rule.skips(naming), "{name}: a tie is read");
        }
        assert!(
            namings
                .iter()
                .any(|naming| cut.rule(best - 0.6).unwrap().skips(naming)),
            "{name}: a neighbor far above the beam is skipped"
        );
    }
}

/// On real cosine scores the cut keeps nearly everything that belongs in the
/// beam and skips much of the rest, at one component, few and many.
#[test]
fn cosine_neighbors_are_kept_and_strangers_skipped() {
    for (dimension, least_skipped) in [(1, 0.0), (8, 0.3), (128, 0.3), (4_096, 0.3)] {
        let mut state = 7;
        let hasher = SimHasher::new(dimension);
        let center = normal(&mut state, dimension);
        // Half of the points lie near the query's direction.
        let mut point = |near: f32| {
            normal(&mut state, dimension)
                .iter()
                .zip(&center)
                .map(|(noise, center)| noise + near * center)
                .collect::<Vec<_>>()
        };
        let query = Item::<Cosine>::new(point(2.0));
        let scored = |vector: Vec<f32>| {
            let item = Item::<Cosine>::new(vector);
            (
                item.vector.compute_simhash(&hasher).unwrap(),
                Cosine::distance(&query, &item),
            )
        };
        let nodes = (0..1_000)
            .map(|node| scored(point(if node % 2 == 0 { 2.0 } else { 0.0 })))
            .collect::<Vec<_>>();
        let mut cut = FittedCut::<Cosine>::for_query(|| Ok(&hasher), &query.vector, nodes[0].1)
            .unwrap()
            .unwrap();
        // Every node is named by the one before it.
        let (samples, judged) = nodes.split_at(500);
        let naming = |from: &(SimHash, f32), node: &(SimHash, f32)| Naming {
            hash: node.0,
            from_hash: from.0,
            from_score: from.1,
        };
        for pair in samples.windows(2) {
            cut.observe(&naming(&pair[0], &pair[1]), pair[1].1);
        }
        let mut sorted = samples.iter().map(|(_, score)| *score).collect::<Vec<_>>();
        sorted.sort_by(f32::total_cmp);
        let worst = sorted[100];
        let rule = cut.rule(worst).unwrap();
        let (mut wanted, mut lost, mut strangers, mut skipped) = (0, 0, 0, 0);
        for pair in judged.windows(2) {
            let skips = rule.skips(&naming(&pair[0], &pair[1]));
            if pair[1].1 <= worst {
                wanted += 1;
                lost += usize::from(skips);
            } else {
                strangers += 1;
                skipped += usize::from(skips);
            }
        }
        assert!(
            lost * 10 <= wanted,
            "{dimension} components: lost {lost} of {wanted}"
        );
        assert!(
            f64::from(skipped as u32) >= least_skipped * f64::from(strangers as u32),
            "{dimension} components: skipped {skipped} of {strangers}"
        );
    }
}
