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

use crate::search::vector::configuration::DEFAULT_HNSW_M;
use crate::search::vector::simhash::SimHash;
use crate::vector_model::parameters;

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

/// Select a random layer for a new node using exponential decay
///
/// The probability of being at layer l is: P(l) = exp(-l / ml)
/// This creates a hierarchical structure where higher layers have fewer nodes.
///
/// # Arguments
/// * `ml` - Maximum layer multiplier (typically 1/ln(m); with m=16, ≈0.36)
/// * `rng` - Random number generator
///
/// # Returns
/// Layer number (0 = bottom layer, higher numbers = upper layers).
///
/// The sampled value is clamped away from 0 to avoid `ln(0)` pathologies,
/// and the final layer is capped to keep insertion/build loops bounded.
pub fn select_layer(ml: f32, rng: &mut impl rand::Rng) -> u16 {
    let uniform: f32 = rng.random();
    select_layer_from_uniform(ml, uniform)
}

pub(in crate::search::vector) const MAX_SELECTED_LAYER: u16 = 63;

#[inline]
pub(in crate::search::vector) fn select_layer_from_uniform(ml: f32, uniform: f32) -> u16 {
    let ml = if ml.is_finite() && ml > 0.0 {
        ml
    } else {
        parameters::default_ml_for_m(DEFAULT_HNSW_M)
    };

    let uniform = if uniform.is_finite() {
        uniform.clamp(f32::MIN_POSITIVE, 1.0 - f32::EPSILON)
    } else {
        0.5
    };

    let sampled = (-uniform.ln() * ml).floor();
    if !sampled.is_finite() || sampled <= 0.0 {
        return 0;
    }

    sampled.min(MAX_SELECTED_LAYER as f32) as u16
}

#[cfg(test)]
mod tests {
    use super::*;
    use rand::SeedableRng;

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

    #[test]
    fn test_layer_selection() {
        use rand::rngs::StdRng;

        let ml = parameters::default_ml_for_m(16);
        let mut rng = StdRng::seed_from_u64(42);

        // Generate 1000 layers and check distribution
        let mut layers = vec![];
        for _ in 0..1000 {
            let layer = select_layer(ml, &mut rng);
            layers.push(layer);
        }

        // Most nodes should be at layer 0
        let layer_0_count = layers.iter().filter(|&&l| l == 0).count();
        assert!(
            layer_0_count > 850,
            "Expected >850 nodes at layer 0 for m=16-derived ml, got {}",
            layer_0_count
        );

        // Some nodes should be at higher layers
        let higher_layers = layers.iter().filter(|&&l| l > 0).count();
        assert!(higher_layers > 0, "Expected some nodes at higher layers");
        assert!(
            higher_layers < 200,
            "Expected <200 nodes above layer 0 for m=16-derived ml, got {}",
            higher_layers
        );

        // Very few nodes should be at very high layers
        let very_high = layers.iter().filter(|&&l| l > 5).count();
        assert!(
            very_high < 50,
            "Expected <50 nodes at layer >5, got {}",
            very_high
        );

        assert!(layers.iter().all(|&l| l <= MAX_SELECTED_LAYER));
    }

    #[test]
    fn test_layer_selection_handles_zero_uniform() {
        let ml = parameters::default_ml_for_m(16);
        let layer = select_layer_from_uniform(ml, 0.0);
        assert!(layer <= MAX_SELECTED_LAYER);
        assert_ne!(layer, u16::MAX);

        assert_eq!(select_layer_from_uniform(f32::NAN, 1.0), 0);
        assert!(select_layer_from_uniform(ml, f32::NAN) <= MAX_SELECTED_LAYER);
    }

    #[test]
    fn test_layer_selection_caps_extreme_values() {
        let layer = select_layer_from_uniform(1_000.0, f32::MIN_POSITIVE);
        assert_eq!(layer, MAX_SELECTED_LAYER);
    }
}
