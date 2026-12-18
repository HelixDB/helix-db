//! SimHash projection and locality-sensitive vector filtering.
//!
//! [`SimHasher`] deterministically derives 64 normalized `f32` hyperplanes from
//! a dimension and seed. Vector search uses those projections to reject likely
//! dissimilar candidates before loading full vectors. Construction exposes a
//! checked internal boundary so the bounded registry can reject overflow and
//! capacity failures before a projection table becomes visible.
use std::sync::Arc;

use bytemuck::try_cast_slice;

use crate::encoding::v2::values::indexes::vector::simhash::{
    extend_with_hyperplanes, seeded_hyperplane_components, CURRENT_SIMHASH_SEED,
};
use crate::search::vector::unaligned_vector::UnalignedVector;

/// 64-bit SimHash code for locality-sensitive hashing
///
/// SimHash uses random hyperplanes to project high-dimensional vectors into
/// a 64-bit binary code. Vectors that are similar in the original space
/// will have similar (high collision count) SimHash codes.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
pub struct SimHash {
    bits: u64,
}

impl SimHash {
    /// Create a SimHash from a precomputed 64-bit value
    #[inline]
    pub fn from_bits(bits: u64) -> Self {
        Self { bits }
    }

    /// Get the raw 64-bit representation
    #[inline]
    pub fn bits(&self) -> u64 {
        self.bits
    }

    /// Compute the number of matching bits (collision count) with another SimHash
    ///
    /// Higher collision count indicates higher similarity between vectors.
    #[inline]
    pub fn collision_count(&self, other: &SimHash) -> u32 {
        // Count matching bits (where XOR is 0)
        64 - (self.bits ^ other.bits).count_ones()
    }

    /// Compute Hamming distance (number of differing bits)
    #[inline]
    pub fn hamming_distance(&self, other: &SimHash) -> u32 {
        (self.bits ^ other.bits).count_ones()
    }

    /// Check if this SimHash passes a similarity threshold
    ///
    /// Returns true if the collision count meets or exceeds the threshold.
    /// Higher threshold = stricter filtering = fewer false positives
    #[inline]
    pub fn passes_threshold(&self, query: &SimHash, threshold: usize) -> bool {
        self.collision_count(query) >= threshold as u32
    }
}

/// SimHasher maintains random hyperplanes for consistent hashing
///
/// The SimHasher generates 64 random hyperplanes in the vector space and uses them
/// to compute SimHash codes. All vectors must be hashed with the same SimHasher
/// instance (or instances with identical hyperplanes) for meaningful comparisons.
#[derive(Debug, Clone)]
pub struct SimHasher {
    /// 64 random hyperplanes, each of dimension D
    /// Stored as a flat vector for cache efficiency: [plane0_dim0, plane0_dim1, ..., plane1_dim0, ...]
    hyperplanes: Arc<Vec<f32>>,
    /// Dimension of the vectors being hashed
    dimension: usize,
}

impl SimHasher {
    /// Create a new SimHasher with random hyperplanes
    ///
    /// Uses a fixed seed for reproducibility - all instances will generate
    /// the same hyperplanes for a given dimension.
    pub fn new(dimension: usize) -> Self {
        Self::new_with_seed(dimension, CURRENT_SIMHASH_SEED)
    }

    /// Create a new SimHasher with a specific seed
    ///
    /// Useful for testing or when you need consistent hashing across restarts.
    pub fn new_with_seed(dimension: usize, seed: u64) -> Self {
        Self::try_new_with_seed(dimension, seed)
            .expect("SimHasher dimension must have a representable allocation")
    }

    /// Returns the exact heap bytes required by all 64 `f32` hyperplanes.
    ///
    /// Bounded registries call this before construction so integer overflow and
    /// over-budget candidates are rejected without attempting an allocation.
    pub(crate) fn allocation_bytes(dimension: usize) -> Result<usize, SimHasherConstructionError> {
        64usize
            .checked_mul(dimension)
            .and_then(|elements| elements.checked_mul(core::mem::size_of::<f32>()))
            .ok_or(SimHasherConstructionError::AllocationSizeOverflow { dimension })
    }

    /// Constructs deterministic projections after checked allocation sizing.
    ///
    /// The flat allocation is filled and normalized in place, avoiding a
    /// second dimension-sized temporary allocation for each hyperplane.
    pub(crate) fn try_new_with_seed(
        dimension: usize,
        seed: u64,
    ) -> Result<Self, SimHasherConstructionError> {
        Self::try_new_with_projection_source(dimension, seeded_hyperplane_components(seed))
    }

    /// Builds and normalizes all projections from an injected component source.
    ///
    /// The seeded constructor delegates here so allocation and normalization
    /// remain one contract. Production supplies the existing seeded `f32`
    /// transformation; deterministic coverage can supply degenerate components
    /// without changing the versioned projection algorithm or persisted rows.
    pub(crate) fn try_new_with_projection_source(
        dimension: usize,
        next_component: impl FnMut() -> f32,
    ) -> Result<Self, SimHasherConstructionError> {
        let allocation_bytes = Self::allocation_bytes(dimension)?;
        let element_count = allocation_bytes / core::mem::size_of::<f32>();

        let mut hyperplanes = Vec::new();
        hyperplanes
            .try_reserve_exact(element_count)
            .map_err(|_| SimHasherConstructionError::AllocationFailed { allocation_bytes })?;
        extend_with_hyperplanes(&mut hyperplanes, dimension, next_component);

        Ok(Self {
            hyperplanes: Arc::new(hyperplanes),
            dimension,
        })
    }

    /// Get the dimension of vectors this hasher expects
    #[inline]
    pub fn dimension(&self) -> usize {
        self.dimension
    }

    /// Computes a SimHash from a source that can recreate the same iterator.
    ///
    /// Byte-backed vectors use this path when their stored payload is not
    /// aligned for a native `f32` slice. Recreating the iterator for each
    /// hyperplane preserves the plane-major accumulation order of
    /// [`Self::hash_from_slice`] without allocating a temporary vector.
    pub(crate) fn hash_from_repeated_iter<F, I>(&self, vector: F) -> Result<SimHash, SimHashError>
    where
        F: Fn() -> I,
        I: ExactSizeIterator<Item = f32>,
    {
        let actual = vector().len();
        if actual != self.dimension {
            return Err(SimHashError::DimensionMismatch {
                expected: self.dimension,
                actual,
            });
        }

        let mut bits = 0u64;
        for plane_idx in 0..64 {
            let mut dot_product = 0.0f32;
            let plane_offset = plane_idx * self.dimension;
            let iter = vector();
            if iter.len() != self.dimension {
                return Err(SimHashError::DimensionMismatch {
                    expected: self.dimension,
                    actual: iter.len(),
                });
            }

            for (dim_idx, value) in iter.enumerate() {
                dot_product += value * self.hyperplanes[plane_offset + dim_idx];
            }

            if dot_product > 0.0 {
                bits |= 1u64 << plane_idx;
            }
        }

        Ok(SimHash { bits })
    }

    /// Computes a SimHash from a contiguous slice of `f32` values.
    ///
    /// This is the core hashing function. For each of the 64 hyperplanes,
    /// it computes the dot product with the vector and sets the corresponding
    /// bit to 1 if positive, 0 if negative.
    ///
    /// # Errors
    ///
    /// Returns [`SimHashError::DimensionMismatch`] when `vector` does not match
    /// the descriptor-bound dimension of this hasher.
    pub fn hash_from_slice(&self, vector: &[f32]) -> Result<SimHash, SimHashError> {
        if vector.len() != self.dimension {
            return Err(SimHashError::DimensionMismatch {
                expected: self.dimension,
                actual: vector.len(),
            });
        }

        let mut bits = 0u64;

        // For each of the 64 hyperplanes
        for plane_idx in 0..64 {
            // Compute dot product with the hyperplane
            let mut dot_product = 0.0f32;
            let plane_offset = plane_idx * self.dimension;

            for (dim_idx, &value) in vector.iter().enumerate() {
                dot_product += value * self.hyperplanes[plane_offset + dim_idx];
            }

            // Set bit i to 1 if dot product is positive
            if dot_product > 0.0 {
                bits |= 1u64 << plane_idx;
            }
        }

        Ok(SimHash { bits })
    }

    /// Get a reference to the underlying hyperplanes (for advanced use cases)
    pub fn hyperplanes(&self) -> &[f32] {
        &self.hyperplanes
    }
}

impl UnalignedVector {
    /// Computes the SimHash of this vector using the provided hasher.
    ///
    /// Aligned bytes are hashed as an `f32` slice. Unaligned bytes are hashed
    /// through a repeatable iterator in the same accumulation order, so both
    /// paths give the same bits without copying the vector.
    ///
    /// # Errors
    ///
    /// Returns [`SimHashError::DimensionMismatch`] when the vector length
    /// differs from the dimension bound to `hasher`.
    pub fn compute_simhash(&self, hasher: &SimHasher) -> Result<SimHash, SimHashError> {
        let Ok(values) = try_cast_slice::<u8, f32>(self.as_bytes()) else {
            return hasher.hash_from_repeated_iter(|| self.iter());
        };
        hasher.hash_from_slice(values)
    }
}

/// Failure to size or allocate deterministic SimHash projections.
#[derive(Debug, Clone, Copy, PartialEq, Eq, thiserror::Error)]
pub(crate) enum SimHasherConstructionError {
    /// `64 * dimension * size_of::<f32>()` overflowed `usize`.
    #[error("SimHasher allocation size overflows usize for dimension {dimension}")]
    AllocationSizeOverflow { dimension: usize },
    /// The allocator rejected the already checked projection-table capacity.
    #[error("failed to reserve {allocation_bytes} bytes for SimHasher projections")]
    AllocationFailed { allocation_bytes: usize },
}

/// Errors that can occur during SimHash operations
#[derive(Debug, Clone, Copy, PartialEq, Eq, thiserror::Error)]
pub enum SimHashError {
    /// The caller supplied a vector incompatible with this hasher's identity.
    #[error("Vector dimension mismatch: expected {expected}, got {actual}")]
    DimensionMismatch { expected: usize, actual: usize },
}

#[cfg(test)]
#[path = "hasher_test.rs"]
mod tests;
