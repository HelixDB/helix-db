//! Vector layer-0 neighbor keys.

use super::*;

/// `[0xF0][index_id:8][kind=l0_vec_ks][node_id:8]`
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) struct VectorLayer0NeighborsKey {
    index_id: u64,
    node_id: NodeId,
}

impl VectorLayer0NeighborsKey {
    pub(crate) const fn new(index_id: u64, node_id: NodeId) -> Self {
        Self { index_id, node_id }
    }

    /// Whether `slice` is exactly one layer-0 neighbors key.
    ///
    /// Agrees with [`Self::parse_from_slice`] succeeding, without building
    /// its error for the keys of every other family the merge operator
    /// classifies.
    pub(crate) fn matches(slice: &[u8]) -> bool {
        slice.len() == VECTOR_NODE_KEY_LEN
            && slice[0] == VECTOR_HOT_KEYSPACE_PREFIX
            && slice[VECTOR_KIND_OFFSET] == KEY_KIND_LAYER0_VEC_KS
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
        if slice[VECTOR_KIND_OFFSET] != KEY_KIND_LAYER0_VEC_KS {
            return Err(EncodingError::InvalidKey(format!(
                "expected vector layer-0 neighbors key kind ({KEY_KIND_LAYER0_VEC_KS:#04x}), got {:#04x}",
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

    #[cfg(test)]
    pub(crate) const fn node_id(&self) -> NodeId {
        self.node_id
    }

    pub(crate) const fn encoded_len(&self) -> usize {
        VECTOR_NODE_KEY_LEN
    }

    pub(crate) fn encode_into<B: BufMut>(&self, buf: &mut B) {
        buf.put_u8(VECTOR_HOT_KEYSPACE_PREFIX);
        buf.put_u64(self.index_id);
        buf.put_u8(KEY_KIND_LAYER0_VEC_KS);
        buf.put_u64(self.node_id);
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn matches_agrees_with_parsing() {
        let mut key = Vec::new();
        VectorLayer0NeighborsKey::new(9, 3).encode_into(&mut key);
        let mut other_kind = key.clone();
        other_kind[VECTOR_KIND_OFFSET] = KEY_KIND_SIMHASH;
        let mut other_prefix = key.clone();
        other_prefix[0] = 0x03;
        let mut longer = key.clone();
        longer.push(0);

        for candidate in [
            key.as_slice(),
            &key[..key.len() - 1],
            longer.as_slice(),
            other_kind.as_slice(),
            other_prefix.as_slice(),
            &[],
        ] {
            assert_eq!(
                VectorLayer0NeighborsKey::matches(candidate),
                VectorLayer0NeighborsKey::parse_from_slice(candidate).is_ok(),
                "{candidate:?}"
            );
        }
        assert!(VectorLayer0NeighborsKey::matches(&key));
    }
}
