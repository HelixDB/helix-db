//! A validated vector dimension and the errors of a dimension check.

use std::num::NonZeroUsize;

/// A validated, non-zero vector dimension.
#[derive(Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord, Hash)]
pub struct VectorDimension(NonZeroUsize);

impl VectorDimension {
    /// Validate a vector dimension.
    ///
    /// ```
    /// use db::search::vector::VectorDimension;
    ///
    /// assert_eq!(VectorDimension::try_new(3).unwrap().get(), 3);
    /// assert!(VectorDimension::try_new(0).is_err());
    /// ```
    pub fn try_new(dimension: usize) -> Result<Self, VectorDimensionError> {
        let Some(dimension) = NonZeroUsize::new(dimension) else {
            return Err(VectorDimensionError::ZeroDimension);
        };
        Ok(Self(dimension))
    }

    /// Validate a vector dimension against an engine or configuration limit.
    pub fn try_new_with_max(
        dimension: usize,
        maximum: NonZeroUsize,
    ) -> Result<Self, VectorDimensionError> {
        let dimension = Self::try_new(dimension)?;
        if dimension.get() > maximum.get() {
            return Err(VectorDimensionError::ExceedsMaximum {
                maximum: maximum.get(),
                actual: dimension.get(),
            });
        }
        Ok(dimension)
    }

    /// Return the validated element count.
    pub const fn get(self) -> usize {
        self.0.get()
    }
}

/// Invalid vector-dimension input.
#[derive(Debug, Clone, Copy, PartialEq, Eq, thiserror::Error)]
pub enum VectorDimensionError {
    /// A distance kernel cannot operate on a zero-dimensional vector.
    #[error("vector dimension must be non-zero")]
    ZeroDimension,
    /// The dimension exceeds the configured engine limit.
    #[error("vector dimension {actual} exceeds maximum {maximum}")]
    ExceedsMaximum {
        /// Configured maximum element count.
        maximum: usize,
        /// Requested element count.
        actual: usize,
    },
    /// A vector did not match the authoritative dimension.
    #[error(transparent)]
    DimensionMismatch(#[from] VectorDimensionMismatch),
}

/// A vector whose length is not the dimension it was checked against.
///
/// Vector, item and search length checks report this one type, and the errors
/// that can carry a length failure hold it. `SimHasher` keeps its own
/// `SimHashError::DimensionMismatch`, which callers convert.
///
/// ```
/// use db::search::vector::unaligned_vector::UnalignedVector;
/// use db::search::vector::{VectorDimension, VectorDimensionMismatch, VectorRef};
///
/// let values = UnalignedVector::from_slice(&[1.0_f32, 2.0]);
/// let mismatch = VectorRef::try_new(&values, VectorDimension::try_new(3)?).unwrap_err();
/// assert_eq!(
///     mismatch,
///     VectorDimensionMismatch {
///         expected: 3,
///         actual: 2,
///     }
/// );
/// assert_eq!(
///     mismatch.to_string(),
///     "vector dimension mismatch: expected 3, got 2"
/// );
/// # Ok::<(), db::search::vector::VectorDimensionError>(())
/// ```
#[derive(Debug, Clone, Copy, PartialEq, Eq, thiserror::Error)]
#[error("vector dimension mismatch: expected {expected}, got {actual}")]
pub struct VectorDimensionMismatch {
    /// Authoritative element count.
    pub expected: usize,
    /// Observed element count.
    pub actual: usize,
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn vector_dimension_checks_configured_maximum() {
        let maximum = NonZeroUsize::new(3).unwrap();
        assert_eq!(
            VectorDimension::try_new_with_max(3, maximum).unwrap().get(),
            3
        );
        assert_eq!(
            VectorDimension::try_new_with_max(4, maximum).unwrap_err(),
            VectorDimensionError::ExceedsMaximum {
                maximum: 3,
                actual: 4,
            }
        );
    }
}
