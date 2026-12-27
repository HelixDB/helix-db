//! Current-format persisted SimHash values, and the constants and hyperplanes
//! that decide which bits they hold.
//!
//! Dedicated vector-hot SimHash rows contain exactly one little-endian `u64`.
//! The algorithm seed/version belongs in the additive generation descriptor,
//! not in this deployed value, so this codec deliberately preserves eight bytes.

use std::num::NonZeroUsize;

use crate::encoding::error::EncodingError;

const SIMHASH_LEN: usize = core::mem::size_of::<u64>();

/// Number of bits in a SimHash code
pub(crate) const SIMHASH_BITS: usize = 64;
/// [`SIMHASH_BITS`] as the non-zero width a collision threshold is checked
/// against.
pub(crate) const SIMHASH_BIT_WIDTH: NonZeroUsize = NonZeroUsize::new(SIMHASH_BITS).unwrap();
/// Seed used by every currently supported persisted SimHash row.
pub(crate) const CURRENT_SIMHASH_SEED: u64 = 42;
/// Algorithm identity used by every currently supported persisted SimHash row.
pub(crate) const CURRENT_SIMHASH_ALGORITHM_VERSION: u16 = 1;

/// The hyperplane components of SimHash algorithm version 1 for one seed, in
/// the order they are drawn: uniform `f32` values from `StdRng`, mapped from
/// `[0, 1)` to `[-1, 1)`.
///
/// `rand` does not promise that `StdRng` keeps its output across versions.
/// `seeded_hyperplanes_are_frozen` fails if an upgrade changes it.
pub(crate) fn seeded_hyperplane_components(seed: u64) -> impl FnMut() -> f32 {
    use rand::RngExt;
    use rand::SeedableRng;

    let mut rng = rand::rngs::StdRng::seed_from_u64(seed);
    move || {
        let value: f32 = rng.random();
        value * 2.0 - 1.0
    }
}

/// Appends the 64 hyperplanes of a `dimension`-wide SimHash to `hyperplanes`,
/// plane after plane, taking each component from `next_component`.
///
/// Bit `i` of a stored SimHash is the sign of a vector's dot product with
/// plane `i`, so these values decide stored SimHash rows and the order code
/// in item keys. The caller reserves the capacity.
pub(crate) fn extend_with_hyperplanes(
    hyperplanes: &mut Vec<f32>,
    dimension: usize,
    mut next_component: impl FnMut() -> f32,
) {
    // Generate 64 random hyperplanes
    // Each hyperplane is a random unit vector in D-dimensional space
    for _ in 0..64 {
        let plane_start = hyperplanes.len();
        hyperplanes.extend((0..dimension).map(|_| next_component()));
        let plane = &mut hyperplanes[plane_start..plane_start + dimension];

        // Normalize to unit vector for better numerical stability
        let norm: f32 = plane.iter().map(|x| x * x).sum::<f32>().sqrt();
        if norm > 1e-10 {
            for x in plane {
                *x /= norm;
            }
        }
    }
}

/// Encodes SimHash bits in the deployed eight-byte little-endian format.
#[must_use]
pub(crate) const fn encode_simhash(bits: u64) -> [u8; SIMHASH_LEN] {
    bits.to_le_bytes()
}

/// Decodes an exact current-format persisted SimHash value.
pub(crate) fn decode_simhash(data: &[u8]) -> Result<u64, EncodingError> {
    if data.len() != SIMHASH_LEN {
        return Err(EncodingError::BufferTooShort {
            expected: SIMHASH_LEN,
            actual: data.len(),
        });
    }

    Ok(u64::from_le_bytes(
        data[0..SIMHASH_LEN]
            .try_into()
            .expect("SimHash value slice is 8 bytes"),
    ))
}

#[cfg(test)]
mod tests {
    use super::*;

    /// The seed and width decide every stored SimHash bit, and the version
    /// names the algorithm that produced them.
    #[test]
    fn simhash_seed_version_and_width_are_frozen() {
        assert_eq!(
            (
                CURRENT_SIMHASH_SEED,
                CURRENT_SIMHASH_ALGORITHM_VERSION,
                SIMHASH_BITS
            ),
            (42, 1, 64)
        );
    }

    /// The SHA-256 of each dimension's 64 hyperplanes (little-endian `f32`)
    /// under the deployed seed: the digests that
    /// `seeded_projections_and_hash_bits_are_frozen` pins through `SimHasher`.
    #[test]
    fn seeded_hyperplanes_are_frozen() {
        use sha2::{Digest, Sha256};

        let digests = [3, 128, 768, 1536].map(|dimension| {
            let mut hyperplanes = Vec::new();
            extend_with_hyperplanes(
                &mut hyperplanes,
                dimension,
                seeded_hyperplane_components(CURRENT_SIMHASH_SEED),
            );
            assert_eq!(hyperplanes.len(), SIMHASH_BITS * dimension);
            let mut digest = Sha256::new();
            for component in hyperplanes {
                digest.update(component.to_le_bytes());
            }
            digest
                .finalize()
                .iter()
                .map(|byte| format!("{byte:02x}"))
                .collect::<String>()
        });
        assert_eq!(
            digests.each_ref().map(String::as_str),
            [
                "4f7b5e659c8975fb8215ea91ab44b9eb30d13f575cebc6825d1c55ef9ab33645",
                "4b8f60fee7ad4447390ade3f3112b131d602f43c4e2c701cf107565aa035cc23",
                "bc54027c38759d922adaa7b467ddeb6d57cc4e020e5fa0f9f541983db99580ca",
                "cadc0b32864874fa2a21fd3499f0729def841d89180bbec4bf2510c2d1235443",
            ]
        );
    }

    #[test]
    fn simhash_bytes_are_frozen() {
        let encoded = encode_simhash(0x0102_0304_0506_0708);
        assert_eq!(encoded, [8, 7, 6, 5, 4, 3, 2, 1]);
        assert_eq!(decode_simhash(&encoded).unwrap(), 0x0102_0304_0506_0708);
    }

    #[test]
    fn simhash_rejects_truncation_and_trailing_bytes() {
        assert!(decode_simhash(&[0; SIMHASH_LEN - 1]).is_err());
        assert!(decode_simhash(&[0; SIMHASH_LEN + 1]).is_err());
    }
}
