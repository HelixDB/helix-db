//! Randomness ownership for vector insertion and search.
//!
//! Each search invocation receives its own mutable session, seeded from the
//! query ([`SearchSession::for_query`]). This preserves the deployed
//! query-derived seed contract and prevents concurrent searches from sharing
//! RNG state. Insertion layers come from the process RNG. Tests replay layer
//! choices and seeds through the index handle's seam
//! ([`crate::search::vector::seam::VectorSeam`]), without global mutable
//! state. The module contains no persistence or graph-mutation logic.

use rand::{RngExt, SeedableRng};

use crate::encoding::NodeId;

use crate::search::vector::SimHash;

/// Why a deterministic test layer script could not be installed.
#[cfg(test)]
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) enum ScriptedLayerSelectorError {
    /// A repeating layer script requires at least one layer.
    Empty,
}

/// Mutable random state isolated to one vector-search invocation.
pub(crate) struct SearchSession {
    seed: u64,
    sampling_rng: Option<rand::rngs::StdRng>,
}

impl SearchSession {
    /// Starts a reproducible session without constructing an RNG until needed.
    ///
    /// Exhaustive searches never draw randomness, so deferring initialization
    /// removes state expansion from their hot path without changing the first
    /// or any subsequent sampled value.
    pub(crate) fn seeded(seed: u64) -> Self {
        Self {
            seed,
            sampling_rng: None,
        }
    }

    /// Starts the session of one search from its query-derived seed.
    ///
    /// The seed calculation is part of deterministic query behavior and must
    /// remain stable unless that contract is deliberately versioned.
    pub(crate) fn for_query(query_simhash: &SimHash, entry_point: NodeId, ef: usize) -> Self {
        Self::seeded(
            query_simhash.bits() ^ entry_point.rotate_left(17) ^ (ef as u64).rotate_left(7),
        )
    }

    /// Returns the query-local generator, initializing it from the stable seed.
    fn sampling_rng(&mut self) -> &mut rand::rngs::StdRng {
        self.sampling_rng
            .get_or_insert_with(|| rand::rngs::StdRng::seed_from_u64(self.seed))
    }

    /// Samples one candidate using the closed probability interval.
    ///
    /// Boundary probabilities avoid advancing the RNG, keeping later choices
    /// reproducible when sampling is configured as always or never.
    pub(crate) fn should_sample(&mut self, sampling_ratio: f32) -> bool {
        if sampling_ratio >= 1.0 {
            return true;
        }
        if sampling_ratio <= 0.0 {
            return false;
        }

        self.sampling_rng().random::<f32>() < sampling_ratio
    }

    /// Chooses a candidate offset, returning `None` for an empty frontier.
    pub(crate) fn choose_index(&mut self, candidate_count: usize) -> Option<usize> {
        (candidate_count > 0).then(|| self.sampling_rng().random_range(0..candidate_count))
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn search_session_handles_probability_and_frontier_boundaries() {
        let mut session = SearchSession::seeded(42);
        assert!(session.should_sample(1.0));
        assert!(!session.should_sample(0.0));
        assert_eq!(session.choose_index(0), None);
    }

    #[test]
    fn query_derived_randomness_preserves_seed_contract() {
        let query_simhash = SimHash::from_bits(0x0123_4567_89AB_CDEF);
        let entry_point = 42u64;
        let ef = 128usize;
        let expected_seed =
            query_simhash.bits() ^ entry_point.rotate_left(17) ^ (ef as u64).rotate_left(7);
        let mut actual = SearchSession::for_query(&query_simhash, entry_point, ef);
        let mut expected = SearchSession::seeded(expected_seed);

        for _ in 0..100 {
            assert_eq!(actual.should_sample(0.37), expected.should_sample(0.37));
            assert_eq!(actual.choose_index(11), expected.choose_index(11));
        }
    }
}
