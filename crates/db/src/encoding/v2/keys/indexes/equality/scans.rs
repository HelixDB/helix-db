//! Scan-prefix codecs for the hash-keyed equality rows.
//!
//! Only the prefixes that a live scan or the migration's retirement of the
//! legacy v1 rows uses are kept.

use crate::encoding::{
    indexes::{IndexPrefix, PropertyHash, INDEX_PREFIX_LEN, PROPERTY_HASH_MAX_LEN},
    keys::{KeyPrefix, PREFIX_LEN},
};
use bytes::Bytes;

/// The node equality rows of one property hash, `[0x03][0x00][prop_hash:4]`.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) struct EqualityScanPrefix {
    pub(crate) property_hash: PropertyHash,
}

impl EqualityScanPrefix {
    pub(crate) fn to_bytes(self) -> Bytes {
        let mut buf = Vec::with_capacity(PREFIX_LEN + INDEX_PREFIX_LEN + PROPERTY_HASH_MAX_LEN);
        buf.push(KeyPrefix::PropertyIndex.as_u8());
        buf.extend_from_slice(IndexPrefix::Equality.as_slice());
        buf.extend_from_slice(&self.property_hash);
        Bytes::from(buf)
    }
}

/// Every directional edge equality row, `[0x03][0x02]`.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) struct EdgeEqualityScanPrefix;

impl EdgeEqualityScanPrefix {
    pub(crate) fn to_bytes(self) -> Bytes {
        let mut buf = Vec::with_capacity(PREFIX_LEN + INDEX_PREFIX_LEN);
        buf.push(KeyPrefix::PropertyIndex.as_u8());
        buf.extend_from_slice(IndexPrefix::EdgeEquality.as_slice());
        Bytes::from(buf)
    }
}

/// The global edge equality rows of one scoped-property hash,
/// `[0x03][0x08][prop_hash:4]`.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) struct GlobalEdgeEqualityScanPrefix {
    pub(crate) property_hash: PropertyHash,
}

impl GlobalEdgeEqualityScanPrefix {
    pub(crate) fn to_bytes(self) -> Bytes {
        let mut buf = Vec::with_capacity(PREFIX_LEN + INDEX_PREFIX_LEN + PROPERTY_HASH_MAX_LEN);
        buf.push(KeyPrefix::PropertyIndex.as_u8());
        buf.extend_from_slice(IndexPrefix::GlobalEdgeEquality.as_slice());
        buf.extend_from_slice(&self.property_hash);
        Bytes::from(buf)
    }
}
