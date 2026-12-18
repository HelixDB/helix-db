//! Checked vector-dimension contracts for distance kernels.
//!
//! Persisted metadata and query inputs begin as unrelated lengths. This module
//! converts them into non-zero dimensions and same-dimension proofs before a
//! distance kernel runs, so kernels cannot silently truncate through `zip`.
//! Callers validate metadata once, bind each vector through [`VectorRef`], then
//! construct [`SameDimensionPair`] for pairwise computation.
//!
//! [`VectorDimension`] and the dimension errors are defined in
//! `crate::vector_model` and re-exported here.

use super::unaligned_vector::UnalignedVector;
pub use crate::vector_model::{VectorDimension, VectorDimensionError, VectorDimensionMismatch};

/// An unaligned f32 vector proven to have an expected dimension.
#[derive(Debug, Clone, Copy)]
pub struct VectorRef<'a> {
    values: &'a UnalignedVector,
    dimension: VectorDimension,
}

impl<'a> VectorRef<'a> {
    /// Check a borrowed vector against an authoritative dimension.
    ///
    /// ```
    /// use db::search::vector::{VectorDimension, VectorRef};
    /// use db::search::vector::unaligned_vector::UnalignedVector;
    ///
    /// let values = UnalignedVector::from_slice(&[1.0_f32, 2.0, 3.0]);
    /// let dimension = VectorDimension::try_new(3)?;
    /// let checked = VectorRef::try_new(&values, dimension)?;
    /// assert_eq!(checked.dimension(), dimension);
    /// # Ok::<(), db::search::vector::VectorDimensionError>(())
    /// ```
    pub fn try_new(
        values: &'a UnalignedVector,
        expected: VectorDimension,
    ) -> Result<Self, VectorDimensionMismatch> {
        if values.len() != expected.get() {
            return Err(VectorDimensionMismatch {
                expected: expected.get(),
                actual: values.len(),
            });
        }
        Ok(Self {
            values,
            dimension: expected,
        })
    }

    /// Return the checked unaligned vector.
    pub const fn values(self) -> &'a UnalignedVector {
        self.values
    }

    /// Return the authoritative dimension.
    pub const fn dimension(self) -> VectorDimension {
        self.dimension
    }
}

/// Two f32 vectors proven to share one non-zero dimension.
#[derive(Debug, Clone, Copy)]
pub struct SameDimensionPair<'a> {
    left: VectorRef<'a>,
    right: VectorRef<'a>,
}

impl<'a> SameDimensionPair<'a> {
    /// Validate both vectors and bind their shared dimension.
    ///
    /// ```
    /// use db::search::vector::dimension::SameDimensionPair;
    /// use db::search::vector::unaligned_vector::UnalignedVector;
    ///
    /// let left = UnalignedVector::from_slice(&[1.0_f32, 2.0]);
    /// let right = UnalignedVector::from_slice(&[3.0_f32, 4.0]);
    /// let pair = SameDimensionPair::try_new(&left, &right)?;
    /// assert_eq!(pair.dimension().get(), 2);
    /// # Ok::<(), db::search::vector::VectorDimensionError>(())
    /// ```
    pub fn try_new(
        left: &'a UnalignedVector,
        right: &'a UnalignedVector,
    ) -> Result<Self, VectorDimensionError> {
        let dimension = VectorDimension::try_new(left.len())?;
        let left = VectorRef::try_new(left, dimension)?;
        let right = VectorRef::try_new(right, dimension)?;
        Ok(Self { left, right })
    }

    /// Return the checked left vector.
    pub const fn left(self) -> VectorRef<'a> {
        self.left
    }

    /// Return the checked right vector.
    pub const fn right(self) -> VectorRef<'a> {
        self.right
    }

    /// Return the shared non-zero dimension.
    pub const fn dimension(self) -> VectorDimension {
        self.left.dimension()
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn vector_ref_checks_authoritative_dimension() {
        let values = UnalignedVector::from_slice(&[1.0, 2.0, 3.0]);
        let dimension = VectorDimension::try_new(3).unwrap();
        let checked = VectorRef::try_new(&values, dimension).unwrap();
        assert_eq!(checked.dimension(), dimension);
        assert_eq!(checked.values().to_vec(), vec![1.0, 2.0, 3.0]);

        assert_eq!(
            VectorRef::try_new(&values, VectorDimension::try_new(2).unwrap()).unwrap_err(),
            VectorDimensionMismatch {
                expected: 2,
                actual: 3,
            }
        );
    }

    #[test]
    fn same_dimension_pair_rejects_zero_and_mismatch() {
        let empty = UnalignedVector::from_slice(&[]);
        assert_eq!(
            SameDimensionPair::try_new(&empty, &empty).unwrap_err(),
            VectorDimensionError::ZeroDimension
        );

        let left = UnalignedVector::from_slice(&[1.0, 2.0]);
        let right = UnalignedVector::from_slice(&[1.0]);
        assert_eq!(
            SameDimensionPair::try_new(&left, &right).unwrap_err(),
            VectorDimensionError::DimensionMismatch(VectorDimensionMismatch {
                expected: 2,
                actual: 1,
            })
        );
        assert_eq!(
            SameDimensionPair::try_new(&empty, &right).unwrap_err(),
            VectorDimensionError::ZeroDimension
        );
        assert_eq!(
            SameDimensionPair::try_new(&left, &empty).unwrap_err(),
            VectorDimensionError::DimensionMismatch(VectorDimensionMismatch {
                expected: 2,
                actual: 0,
            })
        );
    }
}
