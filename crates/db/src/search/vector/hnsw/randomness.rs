//! How insertion draws the top layer of a new node.
//!
//! Layers come from the process RNG. Tests replay layer choices through the
//! index handle's seam ([`crate::search::vector::seam::VectorSeam`]). Search
//! draws no randomness.

use rand::RngExt;

use crate::search::vector::configuration::DEFAULT_HNSW_M;
use crate::vector_model::parameters;

/// Why a deterministic test layer script could not be installed.
#[cfg(test)]
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) enum ScriptedLayerSelectorError {
    /// A repeating layer script requires at least one layer.
    Empty,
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
    fn test_layer_selection() {
        use rand::rngs::StdRng;

        let ml = parameters::default_ml_for_m(16);
        let mut rng = StdRng::seed_from_u64(42);

        let mut layers = vec![];
        for _ in 0..1000 {
            let layer = select_layer(ml, &mut rng);
            layers.push(layer);
        }

        let layer_0_count = layers.iter().filter(|&&l| l == 0).count();
        assert!(
            layer_0_count > 850,
            "Expected >850 nodes at layer 0 for m=16-derived ml, got {}",
            layer_0_count
        );

        let higher_layers = layers.iter().filter(|&&l| l > 0).count();
        assert!(higher_layers > 0, "Expected some nodes at higher layers");
        assert!(
            higher_layers < 200,
            "Expected <200 nodes above layer 0 for m=16-derived ml, got {}",
            higher_layers
        );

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
