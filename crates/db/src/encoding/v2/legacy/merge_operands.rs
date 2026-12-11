//! Merge operands that current writes no longer stage.
//!
//! Current writes stage framed deltas (`AdjacencyMembershipDelta`,
//! `BitmapMembershipDelta`) and whole layer-0 records. An operand staged by an
//! older version stays in the store until a compaction folds it, and the
//! graph-format migration still stages single adjacency changes, so the merge
//! operator must keep reading every layout here byte-for-byte as it was
//! written.

use bytes::Bytes;

use crate::encoding::NodeId;

const OP_LEN: usize = core::mem::size_of::<u8>();
const NODE_ID_LEN: usize = core::mem::size_of::<NodeId>();
const SIMHASH_BITS_LEN: usize = core::mem::size_of::<u64>();

const BITMAP_DELTA_MAGIC: &[u8; 8] = b"HLXRBM1\0";
const BITMAP_DELTA_ID_LEN: usize = core::mem::size_of::<u64>();
const BITMAP_ADD: u8 = 0x00;

/// Encodes the single-identifier bitmap addition
/// `["HLXRBM1\0"][0x00][id:8 BE]` for fixtures of stores that hold one.
#[cfg(any(test, feature = "fuzzing"))]
pub(crate) fn encode_bitmap_add(id: u64) -> Bytes {
    let mut bytes = Vec::with_capacity(BITMAP_DELTA_MAGIC.len() + OP_LEN + BITMAP_DELTA_ID_LEN);
    bytes.extend_from_slice(BITMAP_DELTA_MAGIC);
    bytes.push(BITMAP_ADD);
    bytes.extend_from_slice(&id.to_be_bytes());
    Bytes::from(bytes)
}

/// Reads the identifier of a single-identifier bitmap addition, or `None`
/// when `bytes` is any other value.
pub(crate) fn decode_bitmap_add(bytes: &[u8]) -> Option<u64> {
    if bytes.len() != BITMAP_DELTA_MAGIC.len() + OP_LEN + BITMAP_DELTA_ID_LEN
        || &bytes[0..BITMAP_DELTA_MAGIC.len()] != BITMAP_DELTA_MAGIC
        || bytes[BITMAP_DELTA_MAGIC.len()] != BITMAP_ADD
    {
        return None;
    }
    Some(u64::from_be_bytes(
        bytes[BITMAP_DELTA_MAGIC.len() + OP_LEN
            ..BITMAP_DELTA_MAGIC.len() + OP_LEN + BITMAP_DELTA_ID_LEN]
            .try_into()
            .expect("validated bitmap delta has exactly eight id bytes"),
    ))
}

const EDGE_ADD_OUT: u8 = 0x00;
const EDGE_REMOVE_OUT: u8 = 0x01;
const EDGE_ADD_IN: u8 = 0x02;
const EDGE_REMOVE_IN: u8 = 0x03;
const EDGE_RESET_OUT: u8 = 0x04;

/// One single-membership adjacency operand.
///
/// The same operand bytes change a node's adjacency row and a vector's
/// layer-0 neighbor row.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) enum EdgeDelta {
    AddOut(NodeId),
    RemoveOut(NodeId),
    AddIn(NodeId),
    RemoveIn(NodeId),
    /// Clears the outgoing side. A reset names no node.
    ResetOut,
}

impl EdgeDelta {
    /// Encodes `[op:1][node:8 BE]`, or the lone operation byte `[0x04]` for a
    /// reset.
    pub(crate) fn encode(self) -> Bytes {
        let (op, node_id) = match self {
            Self::AddOut(node_id) => (EDGE_ADD_OUT, node_id),
            Self::RemoveOut(node_id) => (EDGE_REMOVE_OUT, node_id),
            Self::AddIn(node_id) => (EDGE_ADD_IN, node_id),
            Self::RemoveIn(node_id) => (EDGE_REMOVE_IN, node_id),
            Self::ResetOut => return Bytes::from_static(&[EDGE_RESET_OUT]),
        };
        let mut operand = Vec::with_capacity(OP_LEN + NODE_ID_LEN);
        operand.push(op);
        operand.extend_from_slice(&node_id.to_be_bytes());
        Bytes::from(operand)
    }

    /// Reads one operand, or `None` when `data` does not start with an
    /// operation byte or is too short for its node.
    ///
    /// A reset is read whatever follows its operation byte: older writers
    /// padded it to the length of the other operands.
    pub(crate) fn decode(data: &[u8]) -> Option<Self> {
        let op = *data.first()?;
        if op == EDGE_RESET_OUT {
            return Some(Self::ResetOut);
        }
        let node_id = NodeId::from_be_bytes(
            data.get(OP_LEN..OP_LEN + NODE_ID_LEN)?
                .try_into()
                .expect("edge delta node id slice is 8 bytes"),
        );
        match op {
            EDGE_ADD_OUT => Some(Self::AddOut(node_id)),
            EDGE_REMOVE_OUT => Some(Self::RemoveOut(node_id)),
            EDGE_ADD_IN => Some(Self::AddIn(node_id)),
            EDGE_REMOVE_IN => Some(Self::RemoveIn(node_id)),
            _ => None,
        }
    }

    /// Whether `data` starts with a single-membership adjacency operation
    /// byte, so that it is one of these operands or a malformed one.
    pub(crate) fn has_operation_byte(data: &[u8]) -> bool {
        data.first().is_some_and(|op| {
            matches!(
                *op,
                EDGE_ADD_OUT | EDGE_REMOVE_OUT | EDGE_ADD_IN | EDGE_REMOVE_IN | EDGE_RESET_OUT
            )
        })
    }
}

/// Operation byte of the layer-0 operand that sets a vector's SimHash bits.
pub(crate) const LAYER0_SIMHASH_SET: u8 = 0x05;
/// Operation byte of the layer-0 operand that clears a vector's SimHash bits.
pub(crate) const LAYER0_SIMHASH_CLEAR: u8 = 0x06;

/// Reads a layer-0 SimHash operand: `Some(Some(bits))` for
/// `[0x05][bits:8 LE]`, `Some(None)` for the lone clear byte `[0x06]`, and
/// `None` when `data` is any other value.
pub(crate) fn decode_layer0_simhash_operand(data: &[u8]) -> Option<Option<u64>> {
    match data.first().copied() {
        Some(LAYER0_SIMHASH_SET) if data.len() == OP_LEN + SIMHASH_BITS_LEN => {
            Some(Some(u64::from_le_bytes(
                data[OP_LEN..OP_LEN + SIMHASH_BITS_LEN]
                    .try_into()
                    .expect("simhash operand slice is 8 bytes"),
            )))
        }
        Some(LAYER0_SIMHASH_CLEAR) if data.len() == OP_LEN => Some(None),
        _ => None,
    }
}

/// Reads a metadata counter value or operand, the big-endian `i64` at the
/// start of `data`; a shorter value reads as zero.
pub(crate) fn decode_counter(data: &[u8]) -> i64 {
    data.get(0..core::mem::size_of::<i64>())
        .and_then(|bytes| bytes.try_into().ok())
        .map(i64::from_be_bytes)
        .unwrap_or_default()
}

/// Encodes a merged metadata counter as a big-endian `i64`.
pub(crate) fn encode_counter(value: i64) -> Bytes {
    Bytes::copy_from_slice(&value.to_be_bytes())
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn bitmap_add_layout_is_frozen() {
        let encoded = encode_bitmap_add(0x0102_0304_0506_0708);
        assert_eq!(
            encoded.as_ref(),
            b"HLXRBM1\0\x00\x01\x02\x03\x04\x05\x06\x07\x08"
        );
        assert_eq!(decode_bitmap_add(&encoded), Some(0x0102_0304_0506_0708));
        assert_eq!(decode_bitmap_add(&encoded[..encoded.len() - 1]), None);
        assert_eq!(
            decode_bitmap_add(b"HLXRBM1\0\x01\x01\x02\x03\x04\x05\x06\x07\x08"),
            None
        );
    }

    #[test]
    fn edge_delta_layout_is_frozen() {
        let node = 0x0102_0304_0506_0708_u64;
        for (delta, op) in [
            (EdgeDelta::AddOut(node), 0x00),
            (EdgeDelta::RemoveOut(node), 0x01),
            (EdgeDelta::AddIn(node), 0x02),
            (EdgeDelta::RemoveIn(node), 0x03),
        ] {
            let encoded = delta.encode();
            assert_eq!(encoded.as_ref(), &[op, 1, 2, 3, 4, 5, 6, 7, 8]);
            assert_eq!(EdgeDelta::decode(&encoded), Some(delta));
            assert_eq!(EdgeDelta::decode(&encoded[..encoded.len() - 1]), None);
            assert_eq!(EdgeDelta::decode(&encoded[..OP_LEN]), None);
            assert!(EdgeDelta::has_operation_byte(&encoded));
            assert!(EdgeDelta::has_operation_byte(&encoded[..OP_LEN]));
        }
        let reset = EdgeDelta::ResetOut.encode();
        assert_eq!(reset.as_ref(), &[0x04]);
        assert_eq!(EdgeDelta::decode(&reset), Some(EdgeDelta::ResetOut));
        assert_eq!(
            EdgeDelta::decode(&[0x04, 1, 2, 3, 4, 5, 6, 7, 8]),
            Some(EdgeDelta::ResetOut)
        );
        assert!(EdgeDelta::has_operation_byte(&reset));
        assert_eq!(EdgeDelta::decode(&[]), None);
        assert_eq!(EdgeDelta::decode(&[0x05]), None);
        assert_eq!(EdgeDelta::decode(&[0x05, 1, 2, 3, 4, 5, 6, 7, 8]), None);
        assert!(!EdgeDelta::has_operation_byte(&[]));
        assert!(!EdgeDelta::has_operation_byte(&[0x05]));
    }

    #[test]
    fn counter_layout_is_frozen() {
        assert_eq!(encode_counter(-2).as_ref(), &(-2_i64).to_be_bytes());
        assert_eq!(decode_counter(&encode_counter(-2)), -2);
        assert_eq!(decode_counter(&[0, 0, 0, 0, 0, 0, 0, 7, 0xFF]), 7);
        assert_eq!(decode_counter(&[0, 0, 0, 7]), 0);
    }
}
