//! Shared property-index prefix parsing and exclusive scan bounds.

use bytes::Bytes;

use crate::encoding::{
    error::EncodingError,
    indexes::{
        range::{EdgeRangeIndexDirection, RangeIndexDirection},
        EdgeDirection,
    },
    keys::{KeyPrefix, PREFIX_LEN},
};

use super::property::INDEX_PREFIX_LEN;

/// Index byte of exact edge-label neighbor rows; a direction byte follows.
pub(crate) const EDGE_LABEL_NEIGHBOR_INDEX_PREFIX: u8 = 0x13;

/// Index kinds of live property index rows.
///
/// The retired hash-keyed label bytes `0x04` and `0x10` are not live kinds:
/// only the legacy label hash codec parses those rows, and no live kind reuses
/// them.
#[derive(Debug, Clone, PartialEq, Eq)]
pub(crate) enum IndexPrefix {
    Equality,
    Range(RangeIndexDirection),
    EdgeEquality,
    EdgeRange(EdgeRangeIndexDirection, EdgeDirection),
    GlobalEdgeEquality,
    GlobalEdgeRange(RangeIndexDirection),
    /// Exact node label rows (`0x11`).
    NodeLabel,
    /// Exact global edge label rows (`0x12`).
    EdgeLabel,
    /// Exact edge-label neighbor rows (`0x13`).
    EdgeLabelNeighbor(EdgeDirection),
}

impl IndexPrefix {
    pub const fn as_slice(&self) -> &[u8] {
        match self {
            IndexPrefix::Equality => &[0x00],
            IndexPrefix::Range(direction) => match direction {
                RangeIndexDirection::Asc => &[0x01],
                RangeIndexDirection::Desc => &[0x05],
            },
            IndexPrefix::EdgeEquality => &[0x02],
            IndexPrefix::NodeLabel => &[0x11],
            IndexPrefix::EdgeLabel => &[0x12],
            IndexPrefix::EdgeLabelNeighbor(direction) => match direction {
                EdgeDirection::Out => &[EDGE_LABEL_NEIGHBOR_INDEX_PREFIX, 0x00],
                EdgeDirection::In => &[EDGE_LABEL_NEIGHBOR_INDEX_PREFIX, 0x01],
            },
            IndexPrefix::GlobalEdgeEquality => &[0x08],
            IndexPrefix::GlobalEdgeRange(direction) => match direction {
                RangeIndexDirection::Asc => &[0x09],
                RangeIndexDirection::Desc => &[0x0a],
            },
            IndexPrefix::EdgeRange(range_direction, edge_direction) => match range_direction {
                EdgeRangeIndexDirection::Asc => match edge_direction {
                    EdgeDirection::Out => {
                        &[EdgeRangeIndexDirection::Asc as u8, EdgeDirection::Out as u8]
                    }
                    EdgeDirection::In => {
                        &[EdgeRangeIndexDirection::Asc as u8, EdgeDirection::In as u8]
                    }
                },
                EdgeRangeIndexDirection::Desc => match edge_direction {
                    EdgeDirection::Out => &[
                        EdgeRangeIndexDirection::Desc as u8,
                        EdgeDirection::Out as u8,
                    ],
                    EdgeDirection::In => {
                        &[EdgeRangeIndexDirection::Desc as u8, EdgeDirection::In as u8]
                    }
                },
            },
        }
    }

    pub fn from_slice(slice: &[u8]) -> Result<Self, EncodingError> {
        if slice.len() < PREFIX_LEN + INDEX_PREFIX_LEN {
            return Err(EncodingError::BufferTooShort {
                expected: PREFIX_LEN + INDEX_PREFIX_LEN,
                actual: slice.len(),
            });
        }

        if KeyPrefix::from_u8(slice[0])? != KeyPrefix::PropertyIndex {
            return Err(EncodingError::InvalidKey(format!(
                "expected PropertyIndex key prefix ({:#04x}), got {:#04x}",
                KeyPrefix::PropertyIndex.as_u8(),
                slice[0]
            )));
        }

        match slice[PREFIX_LEN] {
            0x00 => Ok(IndexPrefix::Equality),
            0x01 => Ok(IndexPrefix::Range(RangeIndexDirection::Asc)),
            0x05 => Ok(IndexPrefix::Range(RangeIndexDirection::Desc)),
            0x02 => Ok(IndexPrefix::EdgeEquality),
            0x08 => Ok(IndexPrefix::GlobalEdgeEquality),
            0x09 => Ok(IndexPrefix::GlobalEdgeRange(RangeIndexDirection::Asc)),
            0x0a => Ok(IndexPrefix::GlobalEdgeRange(RangeIndexDirection::Desc)),
            0x11 => Ok(IndexPrefix::NodeLabel),
            0x12 => Ok(IndexPrefix::EdgeLabel),
            EDGE_LABEL_NEIGHBOR_INDEX_PREFIX => {
                if slice.len() < PREFIX_LEN + INDEX_PREFIX_LEN + size_of::<EdgeDirection>() {
                    return Err(EncodingError::BufferTooShort {
                        expected: PREFIX_LEN + INDEX_PREFIX_LEN + size_of::<EdgeDirection>(),
                        actual: slice.len(),
                    });
                }

                Ok(IndexPrefix::EdgeLabelNeighbor(EdgeDirection::from_u8(
                    slice[PREFIX_LEN + INDEX_PREFIX_LEN],
                )?))
            }
            0x03 | 0x06 => {
                if slice.len() < PREFIX_LEN + INDEX_PREFIX_LEN + size_of::<EdgeDirection>() {
                    return Err(EncodingError::BufferTooShort {
                        expected: PREFIX_LEN + INDEX_PREFIX_LEN + size_of::<EdgeDirection>(),
                        actual: slice.len(),
                    });
                }

                let edge_direction = EdgeDirection::from_u8(slice[PREFIX_LEN + INDEX_PREFIX_LEN])?;
                match slice[PREFIX_LEN] {
                    0x03 => Ok(IndexPrefix::EdgeRange(
                        EdgeRangeIndexDirection::Asc,
                        edge_direction,
                    )),
                    0x06 => Ok(IndexPrefix::EdgeRange(
                        EdgeRangeIndexDirection::Desc,
                        edge_direction,
                    )),
                    _ => unreachable!("edge range index prefix was checked above"),
                }
            }
            invalid => Err(EncodingError::InvalidIndexPrefix(invalid)),
        }
    }
}

/// Returns the smallest key greater than every key that starts with `prefix`,
/// or `None` when `prefix` is empty or all `0xFF` and so has no such key.
pub(crate) fn exclusive_prefix_end_bound(prefix: &[u8]) -> Option<Bytes> {
    let mut end = prefix.to_vec();
    let offset = end.iter().rposition(|byte| *byte != u8::MAX)?;
    end[offset] += 1;
    end.truncate(offset + core::mem::size_of::<u8>());
    Some(Bytes::from(end))
}

#[cfg(test)]
mod tests {
    use super::super::direction::EdgeDirection as RangeEdgeDirection;
    use super::super::equality::scans::*;
    use super::super::label::LabelScanPrefix;
    use super::super::range::scans::*;
    use super::*;
    use crate::encoding::indexes::PropertyHash;

    const PROP: PropertyHash = [1, 2, 3, 4];

    #[test]
    fn equality_property_prefix_encodes_existing_layout() {
        assert_eq!(
            EqualityScanPrefix {
                property_hash: PROP,
            }
            .to_bytes()
            .as_ref(),
            &[0x03, 0x00, 1, 2, 3, 4]
        );
    }

    #[test]
    fn exclusive_prefix_end_bound_increments_and_truncates() {
        let prefix = Bytes::from_static(&[0x03, 0x01, 0xAA]);
        assert_eq!(
            exclusive_prefix_end_bound(&prefix).unwrap().as_ref(),
            &[0x03, 0x01, 0xAB]
        );
        assert_eq!(
            exclusive_prefix_end_bound(&Bytes::from_static(&[0x03, 0xFF]))
                .unwrap()
                .as_ref(),
            &[0x04]
        );
        assert!(exclusive_prefix_end_bound(&Bytes::from_static(&[0xFF])).is_none());
    }

    #[test]
    fn regression_exclusive_prefix_end_includes_every_key_with_the_prefix() {
        let prefix = Bytes::from_static(&[0x03, 0x01, 0xAA]);
        let end = exclusive_prefix_end_bound(&prefix).unwrap();
        let prefixed_keys = [
            vec![0x03, 0x01, 0xAA],
            vec![0x03, 0x01, 0xAA, 0xFE],
            vec![0x03, 0x01, 0xAA, 0xFF],
            vec![0x03, 0x01, 0xAA, 0xFF, 0x00],
            vec![0x03, 0x01, 0xAA, 0xFF, 0x7A, 0xFE],
        ];

        for key in prefixed_keys {
            assert!(
                key.as_slice() < end.as_ref(),
                "{key:?} must remain inside the prefix scan"
            );
        }
        assert!(
            [0x03, 0x01, 0xAB].as_slice() >= end.as_ref(),
            "the first key outside the prefix must not be scanned"
        );
    }

    #[test]
    fn edge_equality_index_prefix_encodes_existing_layout() {
        assert_eq!(EdgeEqualityScanPrefix.to_bytes().as_ref(), &[0x03, 0x02]);
    }

    #[test]
    fn global_edge_equality_property_prefix_encodes_existing_layout() {
        assert_eq!(
            GlobalEdgeEqualityScanPrefix {
                property_hash: PROP,
            }
            .to_bytes()
            .as_ref(),
            &[0x03, 0x08, 1, 2, 3, 4]
        );
    }

    #[test]
    fn label_scan_prefixes_cover_exact_keyspaces() {
        assert_eq!(
            LabelScanPrefix::NodeLabels.to_bytes().as_ref(),
            &[0x03, 0x11]
        );
        assert_eq!(
            LabelScanPrefix::EdgeLabels.to_bytes().as_ref(),
            &[0x03, 0x12]
        );
        assert_eq!(
            LabelScanPrefix::EdgeLabelNeighbors.to_bytes().as_ref(),
            &[0x03, 0x13]
        );
        assert_eq!(
            IndexPrefix::from_slice(&[0x03, 0x13, RangeEdgeDirection::In as u8]).unwrap(),
            IndexPrefix::EdgeLabelNeighbor(RangeEdgeDirection::In)
        );
        // The retired hash-keyed label bytes are no live kind.
        for retired in [
            [0x03, 0x04, 0x00],
            [0x03, 0x10, RangeEdgeDirection::Out as u8],
        ] {
            assert!(matches!(
                IndexPrefix::from_slice(&retired),
                Err(EncodingError::InvalidIndexPrefix(_))
            ));
        }
        assert!(matches!(
            IndexPrefix::from_slice(&[0x03, 0x13]),
            Err(EncodingError::BufferTooShort { .. })
        ));
    }

    #[test]
    fn range_property_prefix_encodes_existing_layout() {
        assert_eq!(
            RangeScanPrefix {
                direction: RangeIndexDirection::Desc,
                property_hash: PROP,
            }
            .to_bytes()
            .as_ref(),
            &[0x03, 0x05, 1, 2, 3, 4]
        );
    }

    #[test]
    fn global_edge_range_property_prefix_encodes_existing_layout() {
        assert_eq!(
            GlobalEdgeRangeScanPrefix {
                direction: RangeIndexDirection::Desc,
                property_hash: PROP,
            }
            .to_bytes()
            .as_ref(),
            &[0x03, 0x0a, 1, 2, 3, 4]
        );
    }

    #[test]
    fn edge_range_direction_prefix_encodes_existing_layout() {
        assert_eq!(
            EdgeRangeScanPrefix {
                edge_direction: RangeEdgeDirection::Out,
                range_direction: EdgeRangeIndexDirection::Asc,
            }
            .to_bytes()
            .as_ref(),
            &[0x03, 0x03, 0x00]
        );
        assert_eq!(
            EdgeRangeScanPrefix {
                edge_direction: RangeEdgeDirection::In,
                range_direction: EdgeRangeIndexDirection::Desc,
            }
            .to_bytes()
            .as_ref(),
            &[0x03, 0x06, 0x01]
        );
    }
}
