//! The stored vector item row: one header value, then the vector's components.
//!
//! ```text
//! offset  0              4                  8                      4 + 4 * dimension
//!         [header: f32]  [component 0: f32] [component 1: f32] ...
//! ```
//!
//! Every `f32` is IEEE 754 binary32, little-endian; the crate does not build
//! for a big-endian target. The metric of the row's index fixes what the
//! header value is:
//!
//! | metric    | header value                                      |
//! |-----------|---------------------------------------------------|
//! | cosine    | the L2 norm of the components, at most `f32::MAX` |
//! | Euclidean | a bias, always `0.0`                              |
//! | Manhattan | a bias, always `0.0`                              |
//!
//! This module is the only code that knows those lengths, offsets and the byte
//! order. It does not know an index's dimension or metric: the vector runtime
//! checks the component count, their finiteness and that the header value is
//! the one its metric derives from the payload before it computes on a row.
//!
//! ```text
//! let row = encode_item_row(5.0, &[3.0_f32.to_le_bytes(), 4.0_f32.to_le_bytes()].concat());
//! assert_eq!(row.len(), HEADER_LEN + 2 * COMPONENT_LEN);
//! let decoded = VectorItemRow::decode(&row)?;
//! assert_eq!(decoded.header(), 5.0);
//! assert_eq!(decoded.payload(), &row[HEADER_LEN..]);
//! ```
//!
//! `an_item_row_is_its_header_value_then_its_components` runs that example.

use bytes::Bytes;

/// Bytes of the header: one `f32` at offset 0.
pub(crate) const HEADER_LEN: usize = 4;

/// Bytes of one component. Component `i` is at offset
/// `HEADER_LEN + i * COMPONENT_LEN`.
pub(crate) const COMPONENT_LEN: usize = 4;

const _: () = assert!(HEADER_LEN == size_of::<f32>() && COMPONENT_LEN == size_of::<f32>());

// The header is written and read little-endian here, while the vector runtime
// builds the payload from native `f32`s and its kernels read a stored payload
// in place. Those agree, and match the rows already stored, only where native
// order is little-endian.
#[cfg(not(target_endian = "little"))]
compile_error!(
    "vector item rows are little-endian and their payload is read in place as native f32; \
     a big-endian target would write a different format"
);

/// Why bytes are not an item row.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) enum VectorItemRowError {
    /// The row has fewer than [`HEADER_LEN`] bytes.
    HeaderTooShort {
        /// Bytes in the row.
        actual: usize,
    },
    /// The payload ends inside a component.
    PartialComponent {
        /// Bytes after the last whole component.
        rem: usize,
    },
}

/// A borrowed item row with a complete header and a payload of whole
/// components. [`VectorItemRow::decode`] is the only way to make one.
#[derive(Debug, Clone, Copy)]
pub(crate) struct VectorItemRow<'a> {
    header: f32,
    payload: &'a [u8],
}

impl<'a> VectorItemRow<'a> {
    /// Splits a stored row into its header value and its payload. The payload
    /// is borrowed from `data`, not copied.
    ///
    /// # Errors
    ///
    /// Returns [`VectorItemRowError`] when `data` ends inside the header or
    /// inside a component.
    #[inline]
    pub(crate) fn decode(data: &'a [u8]) -> Result<Self, VectorItemRowError> {
        let Some((header, payload)) = data.split_first_chunk::<HEADER_LEN>() else {
            return Err(VectorItemRowError::HeaderTooShort { actual: data.len() });
        };
        let rem = payload.len() % COMPONENT_LEN;
        if rem != 0 {
            return Err(VectorItemRowError::PartialComponent { rem });
        }
        Ok(Self {
            header: f32::from_le_bytes(*header),
            payload,
        })
    }

    /// The header value, with exactly the bits it was stored with.
    #[inline]
    pub(crate) const fn header(self) -> f32 {
        self.header
    }

    /// The components as stored: little-endian `f32`s of [`COMPONENT_LEN`]
    /// bytes each, at whatever alignment the row has.
    #[inline]
    pub(crate) const fn payload(self) -> &'a [u8] {
        self.payload
    }
}

/// Encodes a row from its header value and its payload, the components'
/// little-endian bytes.
///
/// # Panics
///
/// Panics when `payload` ends inside a component: no reader accepts that row.
#[must_use]
pub(crate) fn encode_item_row(header: f32, payload: &[u8]) -> Bytes {
    assert_eq!(
        payload.len() % COMPONENT_LEN,
        0,
        "vector item payload holds whole components"
    );
    let mut row = Vec::with_capacity(HEADER_LEN + payload.len());
    row.extend_from_slice(&header.to_le_bytes());
    row.extend_from_slice(payload);
    Bytes::from(row)
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn an_item_row_is_its_header_value_then_its_components() {
        let row = encode_item_row(
            5.0,
            &[3.0_f32.to_le_bytes(), 4.0_f32.to_le_bytes()].concat(),
        );
        assert_eq!(row.len(), HEADER_LEN + 2 * COMPONENT_LEN);
        assert_eq!(
            row.as_ref(),
            [0x00, 0x00, 0xA0, 0x40, 0x00, 0x00, 0x40, 0x40, 0x00, 0x00, 0x80, 0x40]
        );

        let decoded = VectorItemRow::decode(&row).unwrap();
        assert_eq!(decoded.header(), 5.0);
        assert_eq!(decoded.payload(), &row[HEADER_LEN..]);
    }

    #[test]
    fn decoding_borrows_the_payload_at_any_alignment() {
        let encoded = encode_item_row(1.5, &2.5_f32.to_le_bytes());
        for offset in 0..COMPONENT_LEN {
            let mut buffer = vec![0_u8; offset];
            buffer.extend_from_slice(&encoded);
            let data = &buffer[offset..];
            let row = VectorItemRow::decode(data).unwrap();
            assert_eq!(row.header(), 1.5);
            assert_eq!(row.payload(), 2.5_f32.to_le_bytes());
            assert!(std::ptr::eq(row.payload(), &data[HEADER_LEN..]));
        }
    }

    #[test]
    fn a_header_alone_is_a_row_of_no_components() {
        let row = encode_item_row(0.0, &[]);
        assert_eq!(row.as_ref(), [0x00; 4]);
        assert!(VectorItemRow::decode(&row).unwrap().payload().is_empty());
    }

    #[test]
    fn the_header_value_keeps_its_stored_bits() {
        for bits in [
            0x8000_0000_u32,
            0x7FC0_0000,
            0x7FA0_0001,
            0xFFFF_FFFF,
            0x0000_0001,
        ] {
            let stored = bits.to_le_bytes();
            assert_eq!(
                VectorItemRow::decode(&stored).unwrap().header().to_bits(),
                bits
            );
            assert_eq!(encode_item_row(f32::from_bits(bits), &[]).as_ref(), stored);
        }
    }

    #[test]
    fn decoding_rejects_a_short_header_and_a_partial_component() {
        let row = encode_item_row(
            5.0,
            &[3.0_f32.to_le_bytes(), 4.0_f32.to_le_bytes()].concat(),
        );
        for actual in 0..HEADER_LEN {
            assert_eq!(
                VectorItemRow::decode(&row[..actual]).unwrap_err(),
                VectorItemRowError::HeaderTooShort { actual }
            );
        }
        for rem in 1..COMPONENT_LEN {
            for whole in 0..2 {
                assert_eq!(
                    VectorItemRow::decode(&row[..HEADER_LEN + whole * COMPONENT_LEN + rem])
                        .unwrap_err(),
                    VectorItemRowError::PartialComponent { rem }
                );
            }
        }
    }

    #[test]
    #[should_panic(expected = "vector item payload holds whole components")]
    fn encoding_refuses_a_partial_component() {
        let _ = encode_item_row(0.0, &[0; 5]);
    }

    /// A stored item row is a 4-byte metric header followed by the `f32`
    /// components, all little-endian: cosine stores the vector's L2 norm in
    /// the header, the other metrics store a zero bias.
    #[test]
    fn item_rows_have_frozen_bytes_for_every_metric() {
        use crate::search::vector::distance::{Cosine, Euclidean, Manhattan};
        use crate::search::vector::{decode_item, encode_item, Distance, Item};
        use crate::vector_model::VectorDimension;

        const THREE: [u8; 4] = [0x00, 0x00, 0x40, 0x40];
        const FOUR: [u8; 4] = [0x00, 0x00, 0x80, 0x40];
        const FIVE: [u8; 4] = [0x00, 0x00, 0xA0, 0x40];
        const ZERO: [u8; 4] = [0x00; 4];
        const MINUS_FOUR: [u8; 4] = [0x00, 0x00, 0x80, 0xC0];

        fn assert_frozen<D: Distance>(vector: [f32; 2], frozen: [[u8; 4]; 3]) {
            let encoded = encode_item(&Item::<D>::new(vector.to_vec()));
            assert_eq!(
                encoded.as_ref(),
                frozen.concat(),
                "{}",
                D::SEMANTICS.metric().as_str()
            );
            let decoded =
                decode_item::<D>(&frozen.concat(), VectorDimension::try_new(2).unwrap()).unwrap();
            assert_eq!(
                decoded.vector.to_vec(),
                vector,
                "{}",
                D::SEMANTICS.metric().as_str()
            );
        }

        assert_frozen::<Cosine>([3.0, 4.0], [FIVE, THREE, FOUR]);
        assert_frozen::<Euclidean>([3.0, -4.0], [ZERO, THREE, MINUS_FOUR]);
        assert_frozen::<Manhattan>([3.0, -4.0], [ZERO, THREE, MINUS_FOUR]);
    }

    /// A row is read only when its 4-byte header is complete, its payload
    /// holds whole 4-byte components, and the header is bit for bit the one
    /// its metric derives from the payload.
    #[test]
    fn malformed_item_rows_are_rejected_for_every_metric() {
        use crate::search::vector::distance::{Cosine, Euclidean, Manhattan};
        use crate::search::vector::{decode_item, Distance};
        use crate::vector_model::{VectorDimension, VectorItemDecodeError};

        const THREE: [u8; 4] = [0x00, 0x00, 0x40, 0x40];
        const FOUR: [u8; 4] = [0x00, 0x00, 0x80, 0x40];
        const FIVE: [u8; 4] = [0x00, 0x00, 0xA0, 0x40];
        const FIVE_PLUS_ONE_ULP: [u8; 4] = [0x01, 0x00, 0xA0, 0x40];
        const MINUS_FIVE: [u8; 4] = [0x00, 0x00, 0xA0, 0xC0];
        const ZERO: [u8; 4] = [0x00; 4];
        const MINUS_ZERO: [u8; 4] = [0x00, 0x00, 0x00, 0x80];
        const NAN: [u8; 4] = [0x00, 0x00, 0xC0, 0x7F];

        fn assert_rejected<D: Distance>(canonical: [u8; 4], wrong_headers: &[[u8; 4]]) {
            let metric = D::SEMANTICS.metric().as_str();
            let dimension = VectorDimension::try_new(2).unwrap();
            let row = [canonical, THREE, FOUR].concat();
            assert!(decode_item::<D>(&row, dimension).is_ok(), "{metric}");

            for actual in 0..4 {
                assert_eq!(
                    decode_item::<D>(&row[..actual], dimension).unwrap_err(),
                    VectorItemDecodeError::HeaderTooShort {
                        expected: 4,
                        actual
                    },
                    "{metric}"
                );
            }
            for rem in 1..4 {
                assert_eq!(
                    decode_item::<D>(&row[..8 + rem], dimension).unwrap_err(),
                    VectorItemDecodeError::InvalidPayload(format!(
                        "Slice of bytes contains {rem} too many bytes to be decoded with the \
                         f32 codec."
                    )),
                    "{metric}"
                );
            }
            for wrong in wrong_headers {
                assert_eq!(
                    decode_item::<D>(&[*wrong, THREE, FOUR].concat(), dimension).unwrap_err(),
                    VectorItemDecodeError::HeaderMismatch,
                    "{metric} {wrong:02x?}"
                );
            }
        }

        assert_rejected::<Cosine>(FIVE, &[FIVE_PLUS_ONE_ULP, MINUS_FIVE, ZERO, NAN]);
        assert_rejected::<Euclidean>(ZERO, &[MINUS_ZERO, FIVE, NAN]);
        assert_rejected::<Manhattan>(ZERO, &[MINUS_ZERO, FIVE, NAN]);
    }
}
