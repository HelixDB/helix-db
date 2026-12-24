//! Borrowed byte-backed `f32` vector views.
//!
//! Vector rows remain in their deployed physical representation. This module
//! provides checked views over those bytes so distance kernels can consume
//! current `f32` payloads without alignment assumptions or format rewrites.

use std::{borrow::Borrow, fmt, mem::transmute};

pub use simhash::{SimHash, SimHashError, SimHasher};

use bytemuck::pod_collect_to_vec;

mod f32;
pub mod simhash;

#[cfg(test)]
mod codec_test;

#[cfg(test)]
mod simhash_test;

/// A wrapper struct that is used to read unaligned `f32` vectors directly from memory.
#[repr(transparent)]
pub struct UnalignedVector {
    vector: [u8],
}

impl UnalignedVector {
    /// Wraps bytes without checking that they hold whole `f32` values. It's up
    /// to the caller to pass bytes that came from an `UnalignedVector` or the
    /// payload of a decoded item row.
    #[inline]
    pub(crate) fn from_bytes_unchecked(bytes: &[u8]) -> &Self {
        // SAFETY: `UnalignedVector` is `repr(transparent)` over `[u8]`, so the
        // two references have the same layout and the lifetime is carried over.
        unsafe { transmute(bytes) }
    }

    /// Returns the original raw slice of bytes.
    #[inline]
    pub(crate) fn as_bytes(&self) -> &[u8] {
        &self.vector
    }

    /// Returns wether it is empty or not.
    #[inline]
    pub fn is_empty(&self) -> bool {
        self.vector.is_empty()
    }
    /// Returns the raw pointer to the start of this slice.
    #[inline]
    pub(crate) fn as_ptr(&self) -> *const u8 {
        self.vector.as_ptr()
    }
}

/// Returned in case you tried to make an unaligned vector from a slice of bytes that don't have the right number of elements
#[derive(Debug, thiserror::Error)]
#[error("Slice of bytes contains {rem} too many bytes to be decoded with the f32 codec.")]
pub struct SizeMismatch {
    /// The number of bytes remaining after decoding as many `f32` values as possible.
    pub(super) rem: usize,
}

impl ToOwned for UnalignedVector {
    type Owned = Vec<u8>;

    #[inline]
    fn to_owned(&self) -> Self::Owned {
        pod_collect_to_vec(&self.vector)
    }
}

impl Borrow<UnalignedVector> for Vec<u8> {
    #[inline]
    fn borrow(&self) -> &UnalignedVector {
        UnalignedVector::from_bytes_unchecked(self)
    }
}

impl fmt::Debug for UnalignedVector {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        let mut list = f.debug_list();

        struct Number(f32);
        impl fmt::Debug for Number {
            fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
                write!(f, "{:0.4}", self.0)
            }
        }

        let vec = self.to_vec();
        for v in vec.iter().take(10) {
            list.entry(&Number(*v));
        }
        if vec.len() < 10 {
            return list.finish();
        }

        // Summarize an all-zero tail instead of hiding it behind "other".
        if vec[10..].iter().all(|v| *v == 0.0) {
            list.entry(&"0.0, ...");
        } else {
            list.entry(&"other ...");
        }

        list.finish()
    }
}
