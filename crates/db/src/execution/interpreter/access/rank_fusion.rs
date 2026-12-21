//! Reciprocal rank fusion of best-first ID lists.
//!
//! The pure core of hybrid search: no I/O, no row state. Callers run the arms,
//! drop IDs that no longer exist, and pass each arm's final, best-first IDs.

use std::collections::BTreeMap;
use std::num::NonZeroUsize;

use helix_ast::hybrid::RrfK;

/// One fused ID with its score and its 1-based rank in each arm that found it.
#[derive(Debug, Clone, PartialEq)]
pub(super) struct FusedHit<const N: usize> {
    pub id: u64,
    pub rrf_score: f64,
    pub ranks: [Option<NonZeroUsize>; N],
}

/// An arm listed the same ID twice.
///
/// Arms are unique by construction (the pending overlay suppresses an entity's
/// physical rows; restricted results come from a set), so callers map this to
/// `HelixDbError::InvariantViolation`. Same behaviour in debug and release.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(super) struct DuplicateArmId {
    pub arm: usize,
    pub id: u64,
}

/// Reciprocal rank fusion of `N` best-first ID lists.
///
/// - Each arm's rank is the ID's position in its list, starting at 1.
/// - An ID absent from an arm gets nothing from it.
/// - An ID scores `Σ 1 / (rrf_k + rank)` in f64, with terms added in arm
///   order, so equal inputs give bit-identical scores.
/// - Output: score descending (`f64::total_cmp`), then ID ascending, truncated
///   to `take`.
pub(super) fn reciprocal_rank_fusion<const N: usize>(
    arms: [&[u64]; N],
    rrf_k: RrfK,
    take: usize,
) -> Result<Vec<FusedHit<N>>, DuplicateArmId> {
    let rrf_k = f64::from(rrf_k.get().get());
    let mut fused = BTreeMap::<u64, FusedHit<N>>::new();
    arms.iter().enumerate().try_for_each(|(arm, ids)| {
        ids.iter()
            .zip((1..).filter_map(NonZeroUsize::new))
            .try_for_each(|(&id, rank)| {
                let hit = fused.entry(id).or_insert_with(|| FusedHit {
                    id,
                    rrf_score: 0.0,
                    ranks: [None; N],
                });
                if hit.ranks[arm].replace(rank).is_some() {
                    return Err(DuplicateArmId { arm, id });
                }
                // Ranks are at most a few thousand, far below f64's exact
                // integer range.
                hit.rrf_score += 1.0 / (rrf_k + rank.get() as f64);
                Ok(())
            })
    })?;
    let mut fused: Vec<_> = fused.into_values().collect();
    fused.sort_unstable_by(|left, right| {
        right
            .rrf_score
            .total_cmp(&left.rrf_score)
            .then(left.id.cmp(&right.id))
    });
    fused.truncate(take);
    Ok(fused)
}

#[cfg(test)]
mod tests {
    use super::*;

    fn rrf_k(value: u32) -> RrfK {
        RrfK::new(value).unwrap()
    }

    fn rank(value: usize) -> Option<NonZeroUsize> {
        NonZeroUsize::new(value)
    }

    fn ids<const N: usize>(hits: &[FusedHit<N>]) -> Vec<u64> {
        hits.iter().map(|hit| hit.id).collect()
    }

    fn term(rrf_k: f64, rank: f64) -> f64 {
        1.0 / (rrf_k + rank)
    }

    #[test]
    fn learn_page_example_ranks_and_scores_exactly() {
        let (a, b, c, d) = (1, 2, 3, 4);
        let vector = [d, c, a];
        let text = [a, b, c];
        let fused = reciprocal_rank_fusion([&vector[..], &text[..]], RrfK::DEFAULT, 10).unwrap();

        assert_eq!(ids(&fused), [a, c, d, b]);
        let scores: Vec<u64> = fused.iter().map(|hit| hit.rrf_score.to_bits()).collect();
        assert_eq!(
            scores,
            [
                (term(60.0, 3.0) + term(60.0, 1.0)).to_bits(),
                (term(60.0, 2.0) + term(60.0, 3.0)).to_bits(),
                term(60.0, 1.0).to_bits(),
                term(60.0, 2.0).to_bits(),
            ]
        );
        assert_eq!(
            fused.iter().map(|hit| hit.ranks).collect::<Vec<_>>(),
            [
                [rank(3), rank(1)],
                [rank(2), rank(3)],
                [rank(1), None],
                [None, rank(2)],
            ]
        );
    }

    #[test]
    fn one_empty_arm_keeps_the_other_order_and_scores() {
        let list = [9, 4, 7];
        for arms in [[&list[..], &[][..]], [&[][..], &list[..]]] {
            let fused = reciprocal_rank_fusion(arms, rrf_k(10), 10).unwrap();
            assert_eq!(ids(&fused), list);
            for (position, hit) in fused.iter().enumerate() {
                let expected = term(10.0, (position + 1) as f64);
                assert_eq!(hit.rrf_score.to_bits(), expected.to_bits());
            }
        }

        let empty: [&[u64]; 2] = [&[], &[]];
        assert!(reciprocal_rank_fusion(empty, RrfK::DEFAULT, 10)
            .unwrap()
            .is_empty());
        assert!(reciprocal_rank_fusion::<0>([], RrfK::DEFAULT, 10)
            .unwrap()
            .is_empty());
    }

    #[test]
    fn disjoint_and_identical_lists() {
        let fused = reciprocal_rank_fusion([&[1, 2][..], &[3, 4][..]], rrf_k(1), 10).unwrap();
        // Rank-1 IDs tie at 1/2, rank-2 IDs at 1/3; ties go to the lower ID.
        assert_eq!(ids(&fused), [1, 3, 2, 4]);

        let fused = reciprocal_rank_fusion([&[5, 6, 7][..], &[5, 6, 7][..]], rrf_k(1), 10).unwrap();
        assert_eq!(ids(&fused), [5, 6, 7]);
        assert_eq!(
            fused[0].rrf_score.to_bits(),
            (term(1.0, 1.0) + term(1.0, 1.0)).to_bits()
        );
        assert!(fused.iter().all(|hit| hit.ranks[0] == hit.ranks[1]));
    }

    #[test]
    fn a_duplicate_id_within_an_arm_is_an_error() {
        assert_eq!(
            reciprocal_rank_fusion([&[1, 2, 1][..], &[3][..]], RrfK::DEFAULT, 10),
            Err(DuplicateArmId { arm: 0, id: 1 })
        );
        assert_eq!(
            reciprocal_rank_fusion([&[1, 2][..], &[3, 4, 4][..]], RrfK::DEFAULT, 10),
            Err(DuplicateArmId { arm: 1, id: 4 })
        );
        // The same ID in two arms is not a duplicate.
        assert!(reciprocal_rank_fusion([&[1][..], &[1][..]], RrfK::DEFAULT, 10).is_ok());
    }

    #[test]
    fn real_ties_order_by_id() {
        // An ID only in the vector arm at rank r ties an ID only in the text
        // arm at rank r.
        let fused =
            reciprocal_rank_fusion([&[1, 20][..], &[2, 10][..]], RrfK::DEFAULT, 10).unwrap();
        assert_eq!(ids(&fused), [1, 2, 10, 20]);
        assert_eq!(fused[0].rrf_score.to_bits(), fused[1].rrf_score.to_bits());
        assert_eq!(fused[2].rrf_score.to_bits(), fused[3].rrf_score.to_bits());

        // Ranks (1, 3) and (3, 1) give bit-identical sums.
        let fused =
            reciprocal_rank_fusion([&[8, 0, 9][..], &[9, 0, 8][..]], RrfK::DEFAULT, 10).unwrap();
        assert_eq!(ids(&fused), [8, 9, 0]);
        assert_eq!(fused[0].rrf_score.to_bits(), fused[1].rrf_score.to_bits());
        assert_eq!(fused[0].ranks, [rank(1), rank(3)]);
        assert_eq!(fused[1].ranks, [rank(3), rank(1)]);
    }

    #[test]
    fn take_truncates_the_fused_list() {
        let arms = [&[1, 2, 3][..], &[3, 4][..]];
        let all = reciprocal_rank_fusion(arms, RrfK::DEFAULT, usize::MAX).unwrap();
        assert_eq!(ids(&all), [3, 1, 2, 4]);
        for take in [0, 1, 3, 4, 5] {
            let fused = reciprocal_rank_fusion(arms, RrfK::DEFAULT, take).unwrap();
            assert_eq!(fused, all[..take.min(all.len())]);
        }
    }

    #[test]
    fn extreme_constants_and_deep_ranks() {
        let fused = reciprocal_rank_fusion([&[1][..], &[1][..]], rrf_k(1), 1).unwrap();
        assert_eq!(fused[0].rrf_score, 1.0);

        let fused = reciprocal_rank_fusion([&[1, 2][..]], rrf_k(u32::MAX), 2).unwrap();
        assert_eq!(ids(&fused), [1, 2]);
        assert_eq!(
            fused[0].rrf_score.to_bits(),
            term(f64::from(u32::MAX), 1.0).to_bits()
        );
        assert!(fused[0].rrf_score > fused[1].rrf_score);

        let deep: Vec<u64> = (0..800).collect();
        let fused = reciprocal_rank_fusion([&deep[..], &[]], RrfK::DEFAULT, 800).unwrap();
        assert_eq!(fused.len(), 800);
        assert_eq!(fused[799].id, 799);
        assert_eq!(fused[799].ranks, [rank(800), None]);
        assert_eq!(fused[799].rrf_score.to_bits(), term(60.0, 800.0).to_bits());
    }

    #[test]
    fn fusion_is_deterministic() {
        let vector: Vec<u64> = (0..200).map(|id| id * 7 % 211).collect();
        let text: Vec<u64> = (0..200).map(|id| id * 13 % 223).collect();
        let first = reciprocal_rank_fusion([&vector[..], &text[..]], RrfK::DEFAULT, 300).unwrap();
        let bits = |hits: &[FusedHit<2>]| {
            hits.iter()
                .map(|hit| (hit.id, hit.rrf_score.to_bits(), hit.ranks))
                .collect::<Vec<_>>()
        };
        let expected = bits(&first);
        for _ in 0..1_000 {
            let again =
                reciprocal_rank_fusion([&vector[..], &text[..]], RrfK::DEFAULT, 300).unwrap();
            assert_eq!(bits(&again), expected);
        }
    }
}
