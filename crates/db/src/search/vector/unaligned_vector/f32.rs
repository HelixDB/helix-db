//! Native-endian `f32` views over the deployed vector payload bytes.
//!
//! The stored payload is little-endian: the item row in `encoding` defines it
//! and stops the build on any other target, so a native read here sees the
//! stored value with no byte swap.
//!
//! The view validates byte length before it is constructed and copies values
//! only when an aligned allocation is explicitly requested. It preserves the
//! existing row bytes; descriptor and generation validation live at higher
//! boundaries.

use std::{borrow::Cow, mem::size_of};

use bytemuck::{cast_slice, try_cast_slice};
use byteorder::{ByteOrder, NativeEndian};

use super::{SimHash, SimHashError, SimHasher, SizeMismatch, UnalignedVector};

impl UnalignedVector {
    /// Creates an unaligned vector from a slice of bytes.
    /// Don't allocate.
    pub fn from_bytes(bytes: &[u8]) -> Result<Cow<'_, UnalignedVector>, SizeMismatch> {
        let rem = bytes.len() % size_of::<f32>();
        if rem == 0 {
            Ok(Cow::Borrowed(Self::from_bytes_unchecked(bytes)))
        } else {
            Err(SizeMismatch { rem })
        }
    }

    /// Creates an unaligned vector from a slice of f32.
    /// Don't allocate.
    pub fn from_slice(slice: &[f32]) -> Cow<'_, UnalignedVector> {
        Self::from_bytes(cast_slice(slice)).unwrap()
    }

    /// Creates an owned unaligned vector from a `Vec<f32>`.
    pub fn from_vec(vec: Vec<f32>) -> Cow<'static, UnalignedVector> {
        let bytes = vec.into_iter().flat_map(|f| f.to_ne_bytes()).collect();
        Cow::Owned(bytes)
    }

    /// Returns an allocated and aligned `Vec<f32>`.
    /// It's strictly equivalent to `.iter().collect()` but the performances
    /// are better.
    pub fn to_vec(&self) -> Vec<f32> {
        let iter = self.iter();
        let mut ret = Vec::with_capacity(iter.len());
        ret.extend(iter);
        ret
    }

    /// Returns an iterator of f32 that are read from the vector.
    /// The f32 are copied in memory and are therefore, aligned.
    pub fn iter(&self) -> impl ExactSizeIterator<Item = f32> + '_ {
        self.vector
            .as_chunks::<{ size_of::<f32>() }>()
            .0
            .iter()
            .map(|chunk| NativeEndian::read_f32(chunk))
    }

    /// Returns the len of the vector in terms of elements.
    pub fn len(&self) -> usize {
        self.vector.len() / size_of::<f32>()
    }

    /// Returns true if all the elements in the vector are equal to 0.
    pub fn is_zero(&self) -> bool {
        self.iter().all(|v| v == 0.0)
    }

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
