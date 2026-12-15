//! Vector SimHash item and directory keys, and the order code that item and
//! directory keys sort by.

use super::*;

/// Derive a locality ordering code from a 64-bit SimHash.
///
/// The mapping uses 4 bands of 16 bits and interleaves bit-planes
/// high-to-low: `b0[15], b1[15], b2[15], b3[15], b0[14], ...`.
///
/// The result is the `order_code` field of [`VectorItemKey`] and
/// [`VectorSimHashDirectoryKey`], written big-endian, so the code of a given
/// SimHash is stored. `order_codes_are_frozen` pins it.
#[inline]
pub(crate) fn order_code_from_simhash_bits(bits: u64) -> u64 {
    let b0 = ((bits >> 48) & 0xFFFF) as u16;
    let b1 = ((bits >> 32) & 0xFFFF) as u16;
    let b2 = ((bits >> 16) & 0xFFFF) as u16;
    let b3 = (bits & 0xFFFF) as u16;

    let mut code = 0u64;
    for bit in (0..16).rev() {
        code = (code << 1) | (((b0 >> bit) & 1) as u64);
        code = (code << 1) | (((b1 >> bit) & 1) as u64);
        code = (code << 1) | (((b2 >> bit) & 1) as u64);
        code = (code << 1) | (((b3 >> bit) & 1) as u64);
    }

    code
}

/// `[0xF1][index_id:8][kind=simhash_directory]`
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) struct VectorSimHashDirectoryPrefixKey {
    index_id: u64,
}

impl VectorSimHashDirectoryPrefixKey {
    pub(crate) const fn new(index_id: u64) -> Self {
        Self { index_id }
    }

    pub(crate) fn parse_from_slice(slice: &[u8]) -> Result<Self, EncodingError> {
        match slice.len().cmp(&VECTOR_KIND_PREFIX_LEN) {
            core::cmp::Ordering::Less => {
                return Err(EncodingError::BufferTooShort {
                    expected: VECTOR_KIND_PREFIX_LEN,
                    actual: slice.len(),
                });
            }
            core::cmp::Ordering::Equal => {}
            core::cmp::Ordering::Greater => {
                return Err(EncodingError::InvalidKey(format!(
                    "expected {VECTOR_KIND_PREFIX_LEN} bytes, got {}",
                    slice.len()
                )));
            }
        }
        if slice[0] != VECTOR_L0_KEYSPACE_PREFIX {
            return Err(EncodingError::InvalidKeyPrefix(slice[0]));
        }
        if slice[VECTOR_KIND_OFFSET] != KEY_KIND_SIMHASH_DIRECTORY {
            return Err(EncodingError::InvalidKey(format!(
                "expected SimHash directory key kind ({KEY_KIND_SIMHASH_DIRECTORY:#04x}), got {:#04x}",
                slice[VECTOR_KIND_OFFSET]
            )));
        }
        Ok(Self::new(u64::from_be_bytes(
            slice[VECTOR_INDEX_ID_OFFSET..VECTOR_INDEX_ID_OFFSET + INDEX_ID_LEN]
                .try_into()
                .expect("index id slice is 8 bytes"),
        )))
    }

    pub(crate) const fn index_id(&self) -> u64 {
        self.index_id
    }

    pub(crate) const fn encoded_len(&self) -> usize {
        VECTOR_KIND_PREFIX_LEN
    }

    pub(crate) fn encode_into<B: BufMut>(&self, buf: &mut B) {
        buf.put_u8(VECTOR_L0_KEYSPACE_PREFIX);
        buf.put_u64(self.index_id);
        buf.put_u8(KEY_KIND_SIMHASH_DIRECTORY);
    }
}

/// `[0xF1][index_id:8][kind=simhash_directory][order_code:8][node_id:8]`
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) struct VectorSimHashDirectoryKey {
    index_id: u64,
    order_code: u64,
    node_id: NodeId,
}

impl VectorSimHashDirectoryKey {
    pub(crate) const fn new(index_id: u64, order_code: u64, node_id: NodeId) -> Self {
        Self {
            index_id,
            order_code,
            node_id,
        }
    }

    pub(crate) fn parse_from_slice(slice: &[u8]) -> Result<Self, EncodingError> {
        match slice.len().cmp(&VECTOR_ORDERED_KEY_LEN) {
            core::cmp::Ordering::Less => {
                return Err(EncodingError::BufferTooShort {
                    expected: VECTOR_ORDERED_KEY_LEN,
                    actual: slice.len(),
                });
            }
            core::cmp::Ordering::Equal => {}
            core::cmp::Ordering::Greater => {
                return Err(EncodingError::InvalidKey(format!(
                    "expected {VECTOR_ORDERED_KEY_LEN} bytes, got {}",
                    slice.len()
                )));
            }
        }
        if slice[0] != VECTOR_L0_KEYSPACE_PREFIX {
            return Err(EncodingError::InvalidKeyPrefix(slice[0]));
        }
        if slice[VECTOR_KIND_OFFSET] != KEY_KIND_SIMHASH_DIRECTORY {
            return Err(EncodingError::InvalidKey(format!(
                "expected SimHash directory key kind ({KEY_KIND_SIMHASH_DIRECTORY:#04x}), got {:#04x}",
                slice[VECTOR_KIND_OFFSET]
            )));
        }
        Ok(Self::new(
            u64::from_be_bytes(
                slice[VECTOR_INDEX_ID_OFFSET..VECTOR_INDEX_ID_OFFSET + INDEX_ID_LEN]
                    .try_into()
                    .expect("index id slice is 8 bytes"),
            ),
            u64::from_be_bytes(
                slice[VECTOR_PAYLOAD_OFFSET..VECTOR_PAYLOAD_OFFSET + ORDER_CODE_LEN]
                    .try_into()
                    .expect("order code slice is 8 bytes"),
            ),
            u64::from_be_bytes(
                slice[VECTOR_PAYLOAD_OFFSET + ORDER_CODE_LEN
                    ..VECTOR_PAYLOAD_OFFSET + ORDER_CODE_LEN + NODE_ID_LEN]
                    .try_into()
                    .expect("node id slice is 8 bytes"),
            ),
        ))
    }

    pub(crate) const fn index_id(&self) -> u64 {
        self.index_id
    }

    pub(crate) const fn order_code(&self) -> u64 {
        self.order_code
    }

    pub(crate) const fn node_id(&self) -> NodeId {
        self.node_id
    }

    pub(crate) const fn encoded_len(&self) -> usize {
        VECTOR_ORDERED_KEY_LEN
    }

    pub(crate) fn encode_into<B: BufMut>(&self, buf: &mut B) {
        buf.put_u8(VECTOR_L0_KEYSPACE_PREFIX);
        buf.put_u64(self.index_id);
        buf.put_u8(KEY_KIND_SIMHASH_DIRECTORY);
        buf.put_u64(self.order_code);
        buf.put_u64(self.node_id);
    }
}

/// `[0xF0][index_id:8][kind=simhash][node_id:8]`
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) struct VectorSimHashKey {
    index_id: u64,
    node_id: NodeId,
}

impl VectorSimHashKey {
    pub(crate) const fn new(index_id: u64, node_id: NodeId) -> Self {
        Self { index_id, node_id }
    }

    pub(crate) fn parse_from_slice(slice: &[u8]) -> Result<Self, EncodingError> {
        match slice.len().cmp(&VECTOR_NODE_KEY_LEN) {
            core::cmp::Ordering::Less => {
                return Err(EncodingError::BufferTooShort {
                    expected: VECTOR_NODE_KEY_LEN,
                    actual: slice.len(),
                });
            }
            core::cmp::Ordering::Equal => {}
            core::cmp::Ordering::Greater => {
                return Err(EncodingError::InvalidKey(format!(
                    "expected {VECTOR_NODE_KEY_LEN} bytes, got {}",
                    slice.len()
                )));
            }
        }

        if slice[0] != VECTOR_HOT_KEYSPACE_PREFIX {
            return Err(EncodingError::InvalidKeyPrefix(slice[0]));
        }
        if slice[VECTOR_KIND_OFFSET] != KEY_KIND_SIMHASH {
            return Err(EncodingError::InvalidKey(format!(
                "expected vector simhash key kind ({KEY_KIND_SIMHASH:#04x}), got {:#04x}",
                slice[VECTOR_KIND_OFFSET]
            )));
        }

        Ok(Self::new(
            u64::from_be_bytes(
                slice[VECTOR_INDEX_ID_OFFSET..VECTOR_INDEX_ID_OFFSET + INDEX_ID_LEN]
                    .try_into()
                    .expect("index id slice is 8 bytes"),
            ),
            u64::from_be_bytes(
                slice[VECTOR_PAYLOAD_OFFSET..VECTOR_PAYLOAD_OFFSET + NODE_ID_LEN]
                    .try_into()
                    .expect("node id slice is 8 bytes"),
            ),
        ))
    }

    pub(crate) const fn index_id(&self) -> u64 {
        self.index_id
    }

    pub(crate) const fn node_id(&self) -> NodeId {
        self.node_id
    }

    pub(crate) const fn encoded_len(&self) -> usize {
        VECTOR_NODE_KEY_LEN
    }

    pub(crate) fn encode_into<B: BufMut>(&self, buf: &mut B) {
        buf.put_u8(VECTOR_HOT_KEYSPACE_PREFIX);
        buf.put_u64(self.index_id);
        buf.put_u8(KEY_KIND_SIMHASH);
        buf.put_u64(self.node_id);
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn test_order_code_from_simhash_bits_basic_extremes() {
        assert_eq!(order_code_from_simhash_bits(0), 0);
        assert_eq!(order_code_from_simhash_bits(u64::MAX), u64::MAX);
    }

    #[test]
    fn test_order_code_from_simhash_bits_interleaves_band_msb() {
        let only_b0_msb = 1u64 << 63;
        let only_b1_msb = 1u64 << 47;
        let only_b2_msb = 1u64 << 31;
        let only_b3_msb = 1u64 << 15;

        assert_eq!(order_code_from_simhash_bits(only_b0_msb), 1u64 << 63);
        assert_eq!(order_code_from_simhash_bits(only_b1_msb), 1u64 << 62);
        assert_eq!(order_code_from_simhash_bits(only_b2_msb), 1u64 << 61);
        assert_eq!(order_code_from_simhash_bits(only_b3_msb), 1u64 << 60);
    }

    /// The order code is the `order_code` field of every item key and
    /// SimHash directory key, so the code of a given SimHash is stored.
    #[test]
    fn order_codes_are_frozen() {
        for (bits, order_code) in [
            (0x0123_4567_89ab_cdef_u64, 0x3500_350f_35f0_35ff_u64),
            (0x1492_4e01_e54f_7a49, 0x2739_5e52_8308_32a7),
            (0xcb7d_a194_a7f7_1049, 0xe861_82ae_6bae_9e2b),
            (0xffff_0000_0000_0000, 0x8888_8888_8888_8888),
            (0x0000_0000_0000_ffff, 0x1111_1111_1111_1111),
            (0x0000_0000_0000_0011, 0x0000_0000_0001_0001),
            (0x8000_0000_0000_0001, 0x8000_0000_0000_0001),
        ] {
            assert_eq!(order_code_from_simhash_bits(bits), order_code);
        }
    }
}
