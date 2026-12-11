//! Scan bounds over the keyspaces that hold one row per graph element.

use bytes::Bytes;

use super::indexes::prefix::exclusive_prefix_end_bound;
use super::{KeyPrefix, ID_LEN, PREFIX_LEN};

/// A keyspace with one row per element, keyed by the keyspace prefix and the
/// element's big-endian ID.
///
/// Every bound here is the logical key, before any tenant scope.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) enum ElementRows {
    /// Node property rows.
    NodeProperties,
    /// Edge endpoint rows.
    EdgeEndpoints,
}

impl ElementRows {
    const fn key_prefix(self) -> KeyPrefix {
        match self {
            Self::NodeProperties => KeyPrefix::NodeProperty,
            Self::EdgeEndpoints => KeyPrefix::EdgeEndpoints,
        }
    }

    /// The keyspace's first possible key, its prefix byte alone.
    pub(crate) fn start(self) -> Bytes {
        self.key(&[])
    }

    /// The smallest key above every key of the keyspace.
    pub(crate) fn end(self) -> Bytes {
        exclusive_prefix_end_bound(&[self.key_prefix().as_u8()])
            .expect("no element keyspace has the last key prefix")
    }

    /// The keyspace prefix followed by `id_bytes`, a whole big-endian ID or
    /// its leading bytes.
    pub(crate) fn key(self, id_bytes: &[u8]) -> Bytes {
        let mut key = Vec::with_capacity(PREFIX_LEN + id_bytes.len());
        key.push(self.key_prefix().as_u8());
        key.extend_from_slice(id_bytes);
        Bytes::from(key)
    }

    /// A bound just above the row of the big-endian ID `id`: above that row's
    /// key and below the key of every greater ID.
    pub(crate) fn key_after(self, id: &[u8; ID_LEN]) -> Bytes {
        let mut key = Vec::with_capacity(PREFIX_LEN + ID_LEN + core::mem::size_of::<u8>());
        key.push(self.key_prefix().as_u8());
        key.extend_from_slice(id);
        key.push(u8::MAX);
        Bytes::from(key)
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn element_row_bounds_are_frozen() {
        let id = 0x0102_0304_0506_0708_u64.to_be_bytes();
        for (rows, prefix, next) in [
            (ElementRows::NodeProperties, 0x02, 0x03),
            (ElementRows::EdgeEndpoints, 0x04, 0x05),
        ] {
            assert_eq!(rows.start().as_ref(), &[prefix]);
            assert_eq!(rows.end().as_ref(), &[next]);
            assert_eq!(rows.key(&id).as_ref(), &[prefix, 1, 2, 3, 4, 5, 6, 7, 8]);
            assert_eq!(rows.key(&id[..2]).as_ref(), &[prefix, 1, 2]);
            assert_eq!(
                rows.key_after(&id).as_ref(),
                &[prefix, 1, 2, 3, 4, 5, 6, 7, 8, 0xFF]
            );
        }
    }

    #[test]
    fn the_end_of_each_keyspace_is_the_start_of_the_next_prefix() {
        assert_eq!(
            ElementRows::NodeProperties.end().as_ref(),
            &[KeyPrefix::PropertyIndex.as_u8()]
        );
        assert_eq!(
            ElementRows::EdgeEndpoints.end().as_ref(),
            &[KeyPrefix::EdgePairIndex.as_u8()]
        );
    }
}
