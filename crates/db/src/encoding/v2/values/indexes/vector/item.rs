//! Byte-compatible construction and structural splitting of vector item rows.
//!
//! The deployed row is a metric-specific header followed directly by codec
//! payload bytes. This module owns that physical assembly without interpreting
//! either part. The vector runtime must subsequently bind the split bytes to a
//! validated generation, dimension, codec, and metric before constructing an
//! item usable by distance kernels.

use bytes::Bytes;

use crate::encoding::error::EncodingError;

/// Structurally separated slices from one current-format vector item row.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) struct VectorItemParts<'a> {
    header: &'a [u8],
    payload: &'a [u8],
}

impl<'a> VectorItemParts<'a> {
    /// Returns the uninterpreted metric-specific header bytes.
    pub(crate) const fn header(self) -> &'a [u8] {
        self.header
    }

    /// Returns the uninterpreted codec payload bytes.
    pub(crate) const fn payload(self) -> &'a [u8] {
        self.payload
    }
}

/// Encodes header and payload bytes in the deployed contiguous row format.
#[must_use]
pub(crate) fn encode_item_parts(header: &[u8], payload: &[u8]) -> Bytes {
    let capacity = header
        .len()
        .checked_add(payload.len())
        .expect("vector item row length exceeds usize");
    let mut bytes = Vec::with_capacity(capacity);
    bytes.extend_from_slice(header);
    bytes.extend_from_slice(payload);
    Bytes::from(bytes)
}

/// Splits a current-format row at the bound metric header size.
///
/// This proves only that the complete header is present. The caller must decode
/// and validate the payload under the generation handle before using either part.
pub(crate) fn split_item_parts(
    data: &[u8],
    header_len: usize,
) -> Result<VectorItemParts<'_>, EncodingError> {
    if data.len() < header_len {
        return Err(EncodingError::BufferTooShort {
            expected: header_len,
            actual: data.len(),
        });
    }

    Ok(VectorItemParts {
        header: &data[0..header_len],
        payload: &data[header_len..],
    })
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn item_parts_preserve_the_deployed_concatenation() {
        let encoded = encode_item_parts(&[1, 2], &[3, 4, 5]);
        assert_eq!(encoded.as_ref(), &[1, 2, 3, 4, 5]);

        let parts = split_item_parts(&encoded, 2).unwrap();
        assert_eq!(parts.header(), &[1, 2]);
        assert_eq!(parts.payload(), &[3, 4, 5]);
    }

    /// A stored item row is a 4-byte metric header followed by the `f32`
    /// components, all little-endian: cosine stores the vector's L2 norm in
    /// the header, the other metrics store a zero bias.
    #[test]
    fn item_rows_have_frozen_bytes_for_every_metric() {
        use crate::search::vector::distance::{Cosine, Euclidean, Manhattan};
        use crate::search::vector::{decode_item, encode_item, Distance, Item, VectorDimension};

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
        use crate::search::vector::{
            decode_item, Distance, VectorDimension, VectorItemDecodeError,
        };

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

    #[test]
    fn item_parts_reject_a_truncated_header() {
        assert!(matches!(
            split_item_parts(&[1], 2),
            Err(EncodingError::BufferTooShort {
                expected: 2,
                actual: 1
            })
        ));
    }
}
