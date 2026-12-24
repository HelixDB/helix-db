use core::fmt;
use std::borrow::Cow;

use bytes::Bytes;

use crate::encoding::v2::values::indexes::vector as vector_values;
use crate::search::vector::dimension::VectorDimension;
use crate::search::vector::domain::ValidatedMetricVector;
use crate::search::vector::unaligned_vector;
use crate::search::vector::{distance::Distance, unaligned_vector::UnalignedVector};
use crate::vector_model::VectorItemDecodeError;

/// An item node which corresponds to the vector inputed
/// by the user and the distance header.
pub struct Item<'a, D: Distance> {
    /// The header of this item.
    pub header: D::Header,
    /// The vector of this item.
    pub vector: Cow<'a, UnalignedVector>,
}

impl<D: Distance> fmt::Debug for Item<'_, D> {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("Item")
            .field("header", &self.header)
            .field("vector", &self.vector)
            .finish()
    }
}

impl<D: Distance> Clone for Item<'_, D> {
    fn clone(&self) -> Self {
        Self {
            header: self.header,
            vector: self.vector.clone(),
        }
    }
}

impl<D: Distance> Item<'_, D> {
    /// Converts the item into an owned version of itself by cloning
    /// the internal vector. Doing so will make it mutable.
    pub fn into_owned(self) -> Item<'static, D> {
        Item {
            header: self.header,
            vector: Cow::Owned(self.vector.into_owned()),
        }
    }

    /// Builds a new item from a `Vec<f32>`.
    pub fn new(vec: Vec<f32>) -> Self {
        let vector = UnalignedVector::from_vec(vec);
        let header = D::new_header(&vector);
        Self { header, vector }
    }
}

/// Encodes an item as its stored row: the value its kernel stores in the
/// header, then the vector's components, each a little-endian `f32`.
///
/// ```
/// use db::search::vector::distance::{Cosine, Euclidean};
/// use db::search::vector::{encode_item, Item};
///
/// let stored = |values: [f32; 3]| values.map(f32::to_le_bytes).concat();
/// // A cosine row starts with the vector's norm, the others with a zero bias.
/// let cosine = encode_item(&Item::<Cosine>::new(vec![3.0, 4.0]));
/// assert_eq!(cosine.as_ref(), stored([5.0, 3.0, 4.0]));
/// let euclidean = encode_item(&Item::<Euclidean>::new(vec![3.0, 4.0]));
/// assert_eq!(euclidean.as_ref(), stored([0.0, 3.0, 4.0]));
/// ```
pub fn encode_item<D: Distance>(item: &Item<D>) -> Bytes {
    vector_values::item::encode_item_row(D::stored_header(&item.header), item.vector.as_bytes())
}

/// Decodes a borrowed current-format item under an authoritative dimension.
///
/// Callers must obtain `expected_dimension` from validated index metadata (and,
/// once generation publication is active, from the validated generation
/// handle) before reading any vector row. The decoder keeps the existing row
/// format unchanged while rejecting rows whose payload length, finite-value
/// invariant, or metric-specific header does not match that binding.
///
/// Keeping this function crate-private prevents unbound bytes from becoming a
/// usable [`Item`]. Use
/// [`VectorIndex::get_item`](crate::search::vector::VectorIndex::get_item) through normal
/// index code.
pub(crate) fn decode_item_borrowed<'a, D: Distance>(
    data: &'a [u8],
    expected_dimension: VectorDimension,
) -> Result<Item<'a, D>, VectorItemDecodeError> {
    use vector_values::item::{VectorItemRow, VectorItemRowError, HEADER_LEN};

    let row = VectorItemRow::decode(data).map_err(|error| match error {
        VectorItemRowError::HeaderTooShort { actual } => VectorItemDecodeError::HeaderTooShort {
            expected: HEADER_LEN,
            actual,
        },
        VectorItemRowError::PartialComponent { rem } => VectorItemDecodeError::InvalidPayload(
            unaligned_vector::SizeMismatch { rem }.to_string(),
        ),
    })?;

    // A decoded row's payload holds whole components.
    let vector = std::borrow::Cow::Borrowed(
        unaligned_vector::UnalignedVector::from_bytes_unchecked(row.payload()),
    );
    let vector = ValidatedMetricVector::try_new(vector, D::SEMANTICS.metric(), expected_dimension)?
        .into_values();

    // Compared by bits, as the stored bytes are: `-0.0` is not the zero bias.
    let header = D::new_header(&vector);
    if D::stored_header(&header).to_bits() != row.header().to_bits() {
        return Err(VectorItemDecodeError::HeaderMismatch);
    }

    Ok(Item { header, vector })
}

/// Decodes an owned current-format item under an authoritative dimension.
///
/// This is the owned counterpart to [`decode_item_borrowed`]. It performs the
/// same fail-closed checks before copying the vector into owned storage.
pub(crate) fn decode_item<D: Distance>(
    data: &[u8],
    expected_dimension: VectorDimension,
) -> Result<Item<'static, D>, VectorItemDecodeError> {
    let item = decode_item_borrowed::<D>(data, expected_dimension)?;
    Ok(Item {
        header: item.header,
        vector: std::borrow::Cow::Owned(item.vector.into_owned()),
    })
}

#[cfg(test)]
#[path = "../../../tests/unit/vector/primitives.rs"]
mod tests;
