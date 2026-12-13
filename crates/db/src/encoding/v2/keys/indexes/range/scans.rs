//! Scan-prefix codecs for the legacy v1 range-index rows.
//!
//! Only the prefixes that the migration's retirement of these rows scans are
//! kept; nothing writes rows under them any more.

use crate::encoding::{
    indexes::{
        range::{EdgeRangeIndexDirection, RangeIndexDirection},
        EdgeDirection as RangeEdgeDirection, IndexPrefix, PropertyHash, INDEX_PREFIX_LEN,
        PROPERTY_HASH_MAX_LEN,
    },
    keys::{KeyPrefix, PREFIX_LEN},
};
use bytes::Bytes;

/// The node range rows of one property hash in one direction,
/// `[0x03][asc 0x01 | desc 0x05][prop_hash:4]`.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) struct RangeScanPrefix {
    pub(crate) direction: RangeIndexDirection,
    pub(crate) property_hash: PropertyHash,
}

impl RangeScanPrefix {
    pub(crate) fn to_bytes(self) -> Bytes {
        let mut buf = Vec::with_capacity(PREFIX_LEN + INDEX_PREFIX_LEN + PROPERTY_HASH_MAX_LEN);
        buf.push(KeyPrefix::PropertyIndex.as_u8());
        buf.extend_from_slice(IndexPrefix::Range(self.direction).as_slice());
        buf.extend_from_slice(&self.property_hash);
        Bytes::from(buf)
    }
}

/// The global edge range rows of one property hash in one direction,
/// `[0x03][asc 0x09 | desc 0x0a][prop_hash:4]`.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) struct GlobalEdgeRangeScanPrefix {
    pub(crate) direction: RangeIndexDirection,
    pub(crate) property_hash: PropertyHash,
}

impl GlobalEdgeRangeScanPrefix {
    pub(crate) fn to_bytes(self) -> Bytes {
        let mut buf = Vec::with_capacity(PREFIX_LEN + INDEX_PREFIX_LEN + PROPERTY_HASH_MAX_LEN);
        buf.push(KeyPrefix::PropertyIndex.as_u8());
        buf.extend_from_slice(IndexPrefix::GlobalEdgeRange(self.direction).as_slice());
        buf.extend_from_slice(&self.property_hash);
        Bytes::from(buf)
    }
}

/// Every directional edge range row of one endpoint side in one direction,
/// `[0x03][asc 0x03 | desc 0x06][out 0x00 | in 0x01]`.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) struct EdgeRangeScanPrefix {
    pub(crate) edge_direction: RangeEdgeDirection,
    pub(crate) range_direction: EdgeRangeIndexDirection,
}

impl EdgeRangeScanPrefix {
    pub(crate) fn to_bytes(self) -> Bytes {
        let mut buf = Vec::with_capacity(
            PREFIX_LEN + INDEX_PREFIX_LEN + core::mem::size_of::<RangeEdgeDirection>(),
        );
        buf.push(KeyPrefix::PropertyIndex.as_u8());
        buf.extend_from_slice(
            IndexPrefix::EdgeRange(self.range_direction, self.edge_direction).as_slice(),
        );
        Bytes::from(buf)
    }
}
