use std::io::Cursor;
use std::sync::Arc;

use slatedb::object_store::memory::InMemory;

use super::*;
use crate::encoding::indexes::range::RangeIndexDirection;
use crate::encoding::v2::keys::scope::{DataScope, TenantId};
use crate::encoding::v2::keys::{
    AdjacencyKey, DataKey, DataKeyKind, EdgePairIndexKey, NodePropertyKey,
};
use crate::encoding::v2::keys::{
    CanonicalSecondaryValue, PartitionFingerprint, SecondaryEntryKey, SecondaryEntryLane,
    SecondaryEqualityBitmapKey, TextManifestRootKey, VectorPartitionMappingKey,
};
use crate::encoding::v2::values::property::equality_index_value::{
    project_equality_value, EqualityValueProjection,
};
use crate::index_lifecycle::{IndexElementKind, IndexEntityId, IndexGenerationId, IndexId};

fn v4_bitmap_key(scope: DataScope) -> Bytes {
    let EqualityValueProjection::Indexed(value) = project_equality_value(
        &crate::encoding::property::property_value::PropertyValue::String("shared".to_string()),
    ) else {
        panic!("string equality value is indexable");
    };
    V2Key::Data {
        scope,
        kind: V2ScopedKey::SecondaryEqualityBitmap(
            SecondaryEqualityBitmapKey::try_new(
                IndexId::new(7).unwrap(),
                IndexGenerationId::new(9).unwrap(),
                IndexElementKind::Node,
                value,
            )
            .unwrap(),
        ),
    }
    .to_bytes()
}

fn portable_bitmap(ids: impl IntoIterator<Item = u64>) -> Bytes {
    BitmapMergeOperator::encode(&RoaringTreemap::from_iter(ids)).expect("bitmap fixture encodes")
}

fn decode_bitmap(bytes: Bytes) -> Vec<u64> {
    SecondaryEqualityBitmapValue::decode(&bytes)
        .expect("merged bitmap decodes")
        .into_ids()
        .iter()
        .collect()
}

#[test]
fn edge_merge_batch_applies_oldest_to_newest() {
    let key = DataKey::Data {
        scope: crate::encoding::keys::scope::DataScope::LegacyUnscoped,
        kind: DataKeyKind::Adjacency(AdjacencyKey::new(1)),
    }
    .to_bytes();
    let operator = HelixMergeOperator::new();
    let merged = operator
        .merge_batch(
            &key,
            None,
            &[
                merge_operands::EdgeDelta::AddOut(7).encode(),
                merge_operands::EdgeDelta::RemoveOut(5).encode(),
                merge_operands::EdgeDelta::AddOut(5).encode(),
            ],
        )
        .expect("merge succeeds");
    let edges = edges::decode_edges(&merged).expect("edges decode");
    assert_eq!(edges.iter_out().collect::<Vec<_>>(), vec![5, 7]);
}

#[test]
fn bitmap_merge_preserves_base_and_deduplicates_additions() {
    let key = DataKey::Data {
        scope: DataScope::LegacyUnscoped,
        kind: DataKeyKind::EdgePairIndex(EdgePairIndexKey::new(1, 3)),
    }
    .to_bytes();
    let mut base = RoaringTreemap::new();
    base.insert(41);
    let base = BitmapMergeOperator::encode(&base).expect("base bitmap encodes");
    let operator = HelixMergeOperator::new();

    let merged = operator
        .merge_batch(
            &key,
            None,
            &[
                base,
                merge_operands::encode_bitmap_add(42),
                merge_operands::encode_bitmap_add(42),
            ],
        )
        .expect("bitmap operands merge");
    assert_eq!(decode_bitmap(merged), vec![41, 42]);
}

#[test]
fn bitmap_delta_preserves_removals_across_intermediate_merge_batches() {
    let key = DataKey::Data {
        scope: DataScope::LegacyUnscoped,
        kind: DataKeyKind::EdgePairIndex(EdgePairIndexKey::new(1, 3)),
    }
    .to_bytes();
    let operator = HelixMergeOperator::new();
    let mut older = BitmapMembershipDelta::default();
    older.remove(1);
    older.add(3);
    let mut newer = BitmapMembershipDelta::default();
    newer.remove(2);
    newer.add(4);
    let intermediate = operator
        .merge_batch(&key, None, &[older.encode(), newer.encode()])
        .expect("intermediate bitmap delta merges");
    assert!(BitmapMembershipDelta::decode_if_delta(&intermediate)
        .unwrap()
        .is_some());

    let resolved = operator
        .merge_batch_with_base(&key, Some(portable_bitmap([1, 2, 5])), &[intermediate])
        .expect("intermediate bitmap delta resolves against its base");
    let MergeResult::Value(resolved) = resolved else {
        panic!("non-empty bitmap resolves to a value")
    };
    assert_eq!(decode_bitmap(resolved), vec![3, 4, 5]);

    let mut remove_last = BitmapMembershipDelta::default();
    remove_last.remove(9);
    assert_eq!(
        operator
            .merge_batch_with_base(&key, Some(portable_bitmap([9])), &[remove_last.encode()],)
            .unwrap(),
        MergeResult::Tombstone
    );
}

#[test]
fn shared_row_validation_matches_full_resolution_acceptance() {
    let bitmap_key = DataKey::Data {
        scope: DataScope::LegacyUnscoped,
        kind: DataKeyKind::EdgePairIndex(EdgePairIndexKey::new(1, 3)),
    }
    .to_bytes();
    let adjacency_key = DataKey::Data {
        scope: DataScope::LegacyUnscoped,
        kind: DataKeyKind::Adjacency(AdjacencyKey::new(1)),
    }
    .to_bytes();
    let operator = HelixMergeOperator::new();

    let mut bitmap_delta = BitmapMembershipDelta::default();
    bitmap_delta.remove(1);
    bitmap_delta.add(2);
    let bitmap_operand = bitmap_delta.encode();
    let malformed_bitmap_delta = Bytes::copy_from_slice(b"HLXRBM2\0");
    for (base, operand) in [
        (Some(portable_bitmap([1, 3])), bitmap_operand.clone()),
        (None, bitmap_operand),
        (Some(Bytes::from_static(b"corrupt")), portable_bitmap([2])),
        (Some(portable_bitmap([1])), malformed_bitmap_delta),
    ] {
        assert_eq!(
            operator
                .validate_merge_with_base(
                    &bitmap_key,
                    base.clone(),
                    std::slice::from_ref(&operand),
                )
                .is_ok(),
            operator
                .merge_batch_with_base(&bitmap_key, base, std::slice::from_ref(&operand))
                .is_ok(),
        );
    }

    let mut base_edges = edges::Edges::new();
    base_edges.add_out(1);
    let mut adjacency_delta = edges::AdjacencyMembershipDelta::default();
    adjacency_delta.remove_out(1);
    adjacency_delta.add_in(2);
    let adjacency_operand = adjacency_delta.encode();
    let malformed_adjacency_delta = Bytes::copy_from_slice(b"HLXADJ2\0");
    for (base, operand) in [
        (
            Some(edges::encode_edges(&base_edges)),
            adjacency_operand.clone(),
        ),
        (None, adjacency_operand),
        (
            Some(Bytes::from_static(b"corrupt")),
            edges::AdjacencyMembershipDelta::default().encode(),
        ),
        (
            Some(edges::encode_edges(&base_edges)),
            malformed_adjacency_delta,
        ),
    ] {
        assert_eq!(
            operator
                .validate_merge_with_base(
                    &adjacency_key,
                    base.clone(),
                    std::slice::from_ref(&operand),
                )
                .is_ok(),
            operator
                .merge_batch_with_base(&adjacency_key, base, std::slice::from_ref(&operand))
                .is_ok(),
        );
    }
}

/// Every membership row accepts exactly the stored values the operator can
/// merge a delta into, and the allocation-free bound never admits a value
/// the decoder rejects. Presence and property rows are not membership rows.
#[test]
fn membership_rows_accept_exactly_the_bases_the_operator_resolves() {
    use crate::encoding::indexes::{equality, label, range};
    use std::borrow::Cow;

    let property = crate::encoding::indexes::hash_property_name("status");
    let value = crate::encoding::indexes::hash_property_value("shared");
    let membership = [
        PropertyIndexKey::Equality(equality::EqualityIndexKey::new(property, value)),
        PropertyIndexKey::EdgeEquality(equality::EdgeEqualityIndexKey::new(
            equality::EdgeDirection::Out,
            1,
            property,
            value,
        )),
        PropertyIndexKey::NodeLabel(label::NodeLabelKey::new(
            label::LabelIdentity::new("shared").unwrap(),
        )),
        PropertyIndexKey::EdgeLabel(label::EdgeLabelKey::new(
            label::LabelIdentity::new("shared").unwrap(),
        )),
        PropertyIndexKey::EdgeLabelNeighbor(label::EdgeLabelNeighborKey::new(
            crate::encoding::indexes::EdgeDirection::In,
            1,
            label::LabelIdentity::new("shared").unwrap(),
        )),
        PropertyIndexKey::GlobalEdgeEquality(equality::GlobalEdgeEqualityIndexKey::new(
            property, value,
        )),
    ];
    let presence = [
        PropertyIndexKey::Range(range::RangeIndexKey::new(
            RangeIndexDirection::Asc,
            property,
            Cow::Borrowed("shared"),
            1,
        )),
        PropertyIndexKey::EdgeRange(range::EdgeRangeIndexKey::new(
            crate::encoding::indexes::EdgeDirection::Out,
            range::EdgeRangeIndexDirection::Desc,
            1,
            property,
            Cow::Borrowed("shared"),
            2,
        )),
        PropertyIndexKey::GlobalEdgeRange(range::GlobalEdgeRangeIndexKey::new(
            RangeIndexDirection::Desc,
            property,
            Cow::Borrowed("shared"),
            2,
        )),
    ];
    let mut edges = edges::Edges::new();
    edges.add_out(1);
    edges.add_in(2);
    let mut bitmap_delta = BitmapMembershipDelta::default();
    bitmap_delta.add(1);
    bitmap_delta.remove(2);
    let mut adjacency_delta = edges::AdjacencyMembershipDelta::default();
    adjacency_delta.add_out(3);
    let trailing = |bytes: Bytes| Bytes::from([&bytes[..], &[0xFF]].concat());
    let values = [
        portable_bitmap([1, 2]),
        bitmap_delta.encode(),
        merge_operands::encode_bitmap_add(1),
        edges::encode_edges(&edges),
        adjacency_delta.encode(),
        Bytes::new(),
        trailing(portable_bitmap([1])),
        trailing(bitmap_delta.encode()),
        trailing(edges::encode_edges(&edges)),
        trailing(adjacency_delta.encode()),
        Bytes::from_static(b"corrupt"),
    ];
    let operator = HelixMergeOperator::new();
    for scope in [
        DataScope::LegacyUnscoped,
        DataScope::Tenant(TenantId::from_u128(7)),
    ] {
        let built_in = membership
            .iter()
            .map(|key| {
                DataKey::Data {
                    scope,
                    kind: DataKeyKind::PropertyIndex(key.clone()),
                }
                .to_bytes()
            })
            .chain([DataKey::Data {
                scope,
                kind: DataKeyKind::EdgePairIndex(EdgePairIndexKey::new(1, 2)),
            }
            .to_bytes()])
            // Retired hash-keyed label rows, which only the legacy codec builds.
            .chain(
                [
                    label_hash::LegacyEdgeLabelKey::for_label("shared").to_bytes(),
                    label_hash::LegacyEdgeLabelNeighborKey::for_label(
                        crate::encoding::indexes::EdgeDirection::In,
                        1,
                        "shared",
                    )
                    .to_bytes(),
                ]
                .map(|logical| DataKey::data_prefix(scope, logical)),
            )
            .map(|key| {
                (
                    key,
                    MembershipRow::Bitmap(BitmapBase::PortablePrefix),
                    merge_operands::encode_bitmap_add(9),
                )
            });
        let rows = built_in.chain([
            (
                v4_bitmap_key(scope),
                MembershipRow::Bitmap(BitmapBase::Strict),
                merge_operands::encode_bitmap_add(9),
            ),
            (
                DataKey::Data {
                    scope,
                    kind: DataKeyKind::Adjacency(AdjacencyKey::new(1)),
                }
                .to_bytes(),
                MembershipRow::Adjacency,
                adjacency_delta.encode(),
            ),
        ]);
        for (key, expected, operand) in rows {
            let row = MembershipRow::of(&key);
            assert_eq!(row, Some(expected), "{key:?}");
            let row = row.unwrap();
            let (mut accepted, mut rejected) = (0, 0);
            for value in &values {
                let valid = row.validate_base(value).is_ok();
                assert_eq!(
                    valid,
                    operator
                        .merge_batch_with_base(
                            &key,
                            Some(value.clone()),
                            std::slice::from_ref(&operand),
                        )
                        .is_ok(),
                    "{key:?} {value:?}"
                );
                if row.base_allocation_bound(value).is_ok() {
                    assert!(valid, "{key:?} bounded an undecodable {value:?}");
                }
                accepted += usize::from(valid);
                rejected += usize::from(!valid);
            }
            assert!(accepted > 0 && rejected > 0, "{key:?}");
        }
        let unmerged = presence
            .iter()
            .map(|key| {
                DataKey::Data {
                    scope,
                    kind: DataKeyKind::PropertyIndex(key.clone()),
                }
                .to_bytes()
            })
            .chain([DataKey::Data {
                scope,
                kind: DataKeyKind::NodeProperty(NodePropertyKey::new(1)),
            }
            .to_bytes()]);
        for key in unmerged {
            assert_eq!(MembershipRow::of(&key), None, "{key:?}");
        }
    }
}

/// Built-in bitmap rows decode their stored value as readers do: a
/// trailing suffix after the portable bitmap is ignored. Valid rows merge
/// to exactly the bytes the strict decode produced; operands, delta frames
/// and malformed rows still fail; managed V4 rows stay strict.
#[test]
fn built_in_bitmap_rows_ignore_trailing_bytes_only_on_the_stored_row() {
    let key = DataKey::Data {
        scope: DataScope::LegacyUnscoped,
        kind: DataKeyKind::EdgePairIndex(EdgePairIndexKey::new(1, 3)),
    }
    .to_bytes();
    let operator = HelixMergeOperator::new();
    // The pre-change decode of these rows, for byte comparison.
    let strict = BitmapMergeOperator {
        base: BitmapBase::Strict,
    };
    let mut runs = roaring::RoaringBitmap::from_iter(0..10_000);
    runs.optimize();
    let mut delta = BitmapMembershipDelta::default();
    delta.add(5);
    delta.remove(1);
    let valid_rows = [
        portable_bitmap([]),
        portable_bitmap([1, 3, u64::MAX]),
        portable_bitmap((0..20_000).map(|id| id * 2)),
        portable_bitmap([1 << 32, 1 << 48, 7]),
        BitmapMergeOperator::encode(&RoaringTreemap::from_bitmaps([(0, runs)])).unwrap(),
        delta.encode(),
    ];
    let mut operand_delta = BitmapMembershipDelta::default();
    operand_delta.add(2);
    operand_delta.remove(3);
    let operands = [
        merge_operands::encode_bitmap_add(9),
        operand_delta.encode(),
        portable_bitmap([4, 5]),
    ];
    let suffix = |row: &Bytes| Bytes::from([&row[..], b"deployed trailing bytes"].concat());
    for row in &valid_rows {
        for operand in &operands {
            let expected = (
                strict
                    .merge(&key, Some(row.clone()), operand.clone())
                    .unwrap(),
                strict
                    .merge_batch(&key, Some(row.clone()), std::slice::from_ref(operand))
                    .unwrap(),
                strict
                    .merge_batch_with_base(&key, Some(row.clone()), std::slice::from_ref(operand))
                    .unwrap(),
            );
            let merged = |stored: &Bytes| {
                (
                    operator.merge(&key, Some(stored.clone()), operand.clone()),
                    operator.merge_batch(&key, Some(stored.clone()), std::slice::from_ref(operand)),
                    operator.merge_batch_with_base(
                        &key,
                        Some(stored.clone()),
                        std::slice::from_ref(operand),
                    ),
                )
            };
            let (merge, batch, with_base) = merged(row);
            assert_eq!(
                (merge.unwrap(), batch.unwrap(), with_base.unwrap()),
                expected,
                "valid row {row:?}"
            );
            operator
                .validate_merge_with_base(&key, Some(row.clone()), std::slice::from_ref(operand))
                .unwrap();
            if delta.encode() == row {
                // Delta framing stays strict on the stored row.
                let (merge, batch, with_base) = merged(&suffix(row));
                assert!(merge.is_err() && batch.is_err() && with_base.is_err());
                continue;
            }
            // A suffixed portable row merges to the same bytes as without it.
            let (merge, batch, with_base) = merged(&suffix(row));
            assert_eq!(
                (merge.unwrap(), batch.unwrap(), with_base.unwrap()),
                expected,
                "suffixed row {row:?}"
            );
            operator
                .validate_merge_with_base(&key, Some(suffix(row)), std::slice::from_ref(operand))
                .unwrap();
            // The strict rule still refuses it, as managed V4 rows do.
            assert!(strict
                .validate_merge_with_base(&key, Some(suffix(row)), std::slice::from_ref(operand))
                .is_err());
        }
    }
    let mut bad_cookie = portable_bitmap([1]).to_vec();
    bad_cookie[12] ^= 0xFF;
    let truncated = portable_bitmap((0..100).map(|id| id * 7));
    for malformed in [
        Bytes::from_static(b"corrupt"),
        Bytes::from(bad_cookie),
        truncated.slice(..truncated.len() - 1),
        Bytes::new(),
    ] {
        assert!(operator
            .merge_batch_with_base(
                &key,
                Some(malformed.clone()),
                &[merge_operands::encode_bitmap_add(1)]
            )
            .is_err());
        assert!(operator
            .merge(
                &key,
                Some(malformed.clone()),
                merge_operands::encode_bitmap_add(1)
            )
            .is_err());
        assert!(operator
            .validate_merge_with_base(
                &key,
                Some(malformed),
                &[merge_operands::encode_bitmap_add(1)]
            )
            .is_err());
    }
    for operand in [
        suffix(&portable_bitmap([2])),
        suffix(&operand_delta.encode()),
    ] {
        assert!(operator
            .merge_batch_with_base(
                &key,
                Some(portable_bitmap([1])),
                std::slice::from_ref(&operand),
            )
            .is_err());
        assert!(operator
            .merge(&key, Some(portable_bitmap([1])), operand.clone())
            .is_err());
        assert!(operator
            .validate_merge_with_base(&key, None, &[operand])
            .is_err());
    }
}

/// Adjacency rows already decode as their readers do: a plain row ignores
/// trailing bytes and a delta frame is strict.
#[test]
fn adjacency_rows_ignore_trailing_bytes_only_on_plain_stored_rows() {
    let key = DataKey::Data {
        scope: DataScope::LegacyUnscoped,
        kind: DataKeyKind::Adjacency(AdjacencyKey::new(1)),
    }
    .to_bytes();
    let operator = HelixMergeOperator::new();
    let mut stored = edges::Edges::new();
    stored.add_out(1);
    stored.add_in(2);
    let plain = edges::encode_edges(&stored);
    let mut delta = edges::AdjacencyMembershipDelta::default();
    delta.add_out(3);
    let suffix = |row: &Bytes| Bytes::from([&row[..], b"deployed trailing bytes"].concat());
    let expected = operator
        .merge_batch_with_base(&key, Some(plain.clone()), &[delta.encode()])
        .unwrap();
    assert_eq!(
        operator
            .merge_batch_with_base(&key, Some(suffix(&plain)), &[delta.encode()])
            .unwrap(),
        expected
    );
    assert_eq!(
        operator
            .merge(&key, Some(suffix(&plain)), delta.encode())
            .unwrap(),
        operator.merge(&key, Some(plain), delta.encode()).unwrap()
    );
    assert!(operator
        .merge_batch_with_base(&key, Some(suffix(&delta.encode())), &[delta.encode()])
        .is_err());
    assert!(operator
        .validate_merge_with_base(&key, None, &[suffix(&delta.encode())])
        .is_err());
}

#[test]
fn adjacency_delta_preserves_directional_removals_and_tombstones() {
    let key = DataKey::Data {
        scope: DataScope::LegacyUnscoped,
        kind: DataKeyKind::Adjacency(AdjacencyKey::new(1)),
    }
    .to_bytes();
    let operator = HelixMergeOperator::new();
    let mut base = edges::Edges::new();
    base.add_out(1);
    base.add_out(2);
    base.add_in(3);
    let mut older = edges::AdjacencyMembershipDelta::default();
    older.remove_out(1);
    older.add_in(4);
    let mut newer = edges::AdjacencyMembershipDelta::default();
    newer.remove_in(3);
    newer.add_out(5);
    let intermediate = operator
        .merge_batch(&key, None, &[older.encode(), newer.encode()])
        .expect("intermediate adjacency delta merges");
    assert!(
        edges::AdjacencyMembershipDelta::decode_if_delta(&intermediate)
            .unwrap()
            .is_some()
    );

    let resolved = operator
        .merge_batch_with_base(&key, Some(edges::encode_edges(&base)), &[intermediate])
        .expect("intermediate adjacency delta resolves against its base");
    let MergeResult::Value(resolved) = resolved else {
        panic!("non-empty adjacency resolves to a value")
    };
    let resolved = edges::decode_edges(&resolved).unwrap();
    assert_eq!(resolved.iter_out().collect::<Vec<_>>(), vec![2, 5]);
    assert_eq!(resolved.iter_in().collect::<Vec<_>>(), vec![4]);

    let mut remove_last = edges::AdjacencyMembershipDelta::default();
    remove_last.remove_out(7);
    let mut last = edges::Edges::new();
    last.add_out(7);
    assert_eq!(
        operator
            .merge_batch_with_base(
                &key,
                Some(edges::encode_edges(&last)),
                &[remove_last.encode()],
            )
            .unwrap(),
        MergeResult::Tombstone
    );
}

#[test]
fn v4_bitmap_merge_covers_absent_existing_single_multiple_and_ordering() {
    let key = v4_bitmap_key(DataScope::LegacyUnscoped);
    let operator = HelixMergeOperator::new();

    let absent = operator
        .merge(&key, None, merge_operands::encode_bitmap_add(8))
        .expect("absent-base bitmap merge succeeds");
    assert_eq!(decode_bitmap(absent), vec![8]);

    let existing = operator
        .merge(
            &key,
            Some(portable_bitmap([1, 8])),
            merge_operands::encode_bitmap_add(13),
        )
        .expect("existing-base bitmap merge succeeds");
    assert_eq!(decode_bitmap(existing), vec![1, 8, 13]);

    let operands = [
        merge_operands::encode_bitmap_add(21),
        portable_bitmap([3, 5]),
        merge_operands::encode_bitmap_add(3),
        merge_operands::encode_bitmap_add(21),
    ];
    let forward = operator
        .merge_batch(&key, Some(portable_bitmap([1, 3])), &operands)
        .expect("multi-operand bitmap merge succeeds");
    let mut reversed = operands;
    reversed.reverse();
    let reverse = operator
        .merge_batch(&key, Some(portable_bitmap([1, 3])), &reversed)
        .expect("reordered bitmap merge succeeds");
    assert_eq!(decode_bitmap(forward), vec![1, 3, 5, 21]);
    assert_eq!(decode_bitmap(reverse), vec![1, 3, 5, 21]);
}

#[test]
fn v4_bitmap_merge_rejects_malformed_bases_and_operands() {
    let key = v4_bitmap_key(DataScope::LegacyUnscoped);
    let operator = HelixMergeOperator::new();
    assert!(operator
        .merge(
            &key,
            Some(Bytes::from_static(b"not-roaring")),
            merge_operands::encode_bitmap_add(1)
        )
        .is_err());
    assert!(operator
        .merge(&key, Some(portable_bitmap([1])), Bytes::from_static(b"bad"))
        .is_err());
    let mut malformed_delta = merge_operands::encode_bitmap_add(1).to_vec();
    malformed_delta[b"HLXRBM1\0".len()] = 0xFF;
    assert!(operator
        .merge_batch(
            &key,
            Some(portable_bitmap([1])),
            &[Bytes::from(malformed_delta)],
        )
        .is_err());

    let mut trailing_base = portable_bitmap([1]).to_vec();
    trailing_base.push(0xFF);
    assert!(operator
        .merge(
            &key,
            Some(Bytes::from(trailing_base.clone())),
            merge_operands::encode_bitmap_add(2),
        )
        .is_err());
    assert!(operator
        .merge_batch(
            &key,
            Some(Bytes::from(trailing_base)),
            &[merge_operands::encode_bitmap_add(2)],
        )
        .is_err());

    let mut trailing_operand = portable_bitmap([2]).to_vec();
    trailing_operand.push(0xFF);
    assert!(operator
        .merge(
            &key,
            Some(portable_bitmap([1])),
            Bytes::from(trailing_operand.clone()),
        )
        .is_err());
    assert!(operator
        .merge_batch(
            &key,
            Some(portable_bitmap([1])),
            &[Bytes::from(trailing_operand)],
        )
        .is_err());
}

#[test]
fn v4_secondary_equality_bitmap_uses_typed_bitmap_merge_for_each_scope() {
    let EqualityValueProjection::Indexed(value) = project_equality_value(
        &crate::encoding::property::property_value::PropertyValue::String("shared".to_string()),
    ) else {
        panic!("string equality value is indexable");
    };
    let kind = V2ScopedKey::SecondaryEqualityBitmap(
        SecondaryEqualityBitmapKey::try_new(
            IndexId::new(7).unwrap(),
            IndexGenerationId::new(9).unwrap(),
            IndexElementKind::Node,
            value,
        )
        .unwrap(),
    );
    for scope in [
        DataScope::LegacyUnscoped,
        DataScope::Tenant(TenantId::from_u128(
            0x0600_0000_0000_0000_0000_0000_0000_0000,
        )),
        DataScope::Tenant(TenantId::from_u128(
            0x0601_0000_0000_0000_0000_0000_0000_0000,
        )),
        DataScope::Tenant(TenantId::from_u128(
            0xFD00_0000_0000_0000_0000_0000_0000_0000,
        )),
    ] {
        let key = V2Key::Data {
            scope,
            kind: kind.clone(),
        }
        .to_bytes();
        if matches!(scope, DataScope::Tenant(_)) {
            assert_eq!(key.first().copied(), Some(0xFD));
        }
        let merged = HelixMergeOperator::new()
            .merge_batch(
                &key,
                None,
                &[
                    merge_operands::encode_bitmap_add(5),
                    merge_operands::encode_bitmap_add(8),
                ],
            )
            .unwrap();
        assert_eq!(decode_bitmap(merged), vec![5, 8]);
    }
}

#[test]
fn only_typed_v4_equality_bitmap_keys_use_the_new_bitmap_dispatch() {
    let index_id = IndexId::new(7).unwrap();
    let generation = IndexGenerationId::new(9).unwrap();
    let v3_equality = SecondaryEntryKey::try_new(
        index_id,
        generation,
        SecondaryEntryLane::NodeEquality,
        CanonicalSecondaryValue::equality_string("shared"),
        Some(IndexEntityId::new(11)),
    )
    .unwrap();
    let v3_range = SecondaryEntryKey::try_new(
        index_id,
        generation,
        SecondaryEntryLane::NodeRangeAscending,
        CanonicalSecondaryValue::range_string(RangeIndexDirection::Asc, "shared"),
        Some(IndexEntityId::new(11)),
    )
    .unwrap();
    let negative_keys = [
        V2Key::Data {
            scope: DataScope::LegacyUnscoped,
            kind: V2ScopedKey::SecondaryEntry(v3_equality),
        }
        .to_bytes(),
        V2Key::Data {
            scope: DataScope::LegacyUnscoped,
            kind: V2ScopedKey::SecondaryEntry(v3_range),
        }
        .to_bytes(),
        V2Key::Data {
            scope: DataScope::LegacyUnscoped,
            kind: V2ScopedKey::TextManifestRoot(TextManifestRootKey {
                index_id,
                generation,
                partition: PartitionFingerprint::new([0x22; 32]),
            }),
        }
        .to_bytes(),
        V2Key::Data {
            scope: DataScope::LegacyUnscoped,
            kind: V2ScopedKey::VectorPartitionMapping(VectorPartitionMappingKey {
                index_id,
                generation,
                partition: PartitionFingerprint::new([0x33; 32]),
            }),
        }
        .to_bytes(),
        DataKey::Data {
            scope: DataScope::LegacyUnscoped,
            kind: DataKeyKind::NodeProperty(NodePropertyKey::new(11)),
        }
        .to_bytes(),
    ];
    for key in negative_keys {
        assert!(!matches!(
            HelixMergeOperator::key_type(&key),
            MergeKeyType::Bitmap(_)
        ));
    }

    let valid = v4_bitmap_key(DataScope::LegacyUnscoped);
    assert_eq!(
        HelixMergeOperator::key_type(&valid),
        MergeKeyType::Bitmap(BitmapBase::Strict)
    );
    for truncated_len in 0..valid.len() {
        assert!(!matches!(
            HelixMergeOperator::key_type(&valid[0..truncated_len]),
            MergeKeyType::Bitmap(_)
        ));
    }
}

#[tokio::test]
async fn concurrent_v4_additions_survive_cold_reopen() {
    let store = Arc::new(InMemory::new());
    let path = "merge-operator-concurrent-v4-additions";
    let db = Arc::new(
        slatedb::Db::builder(path, store.clone())
            .with_merge_operator(Arc::new(HelixMergeOperator::new()))
            .build()
            .await
            .expect("concurrent bitmap database opens"),
    );
    let key = v4_bitmap_key(DataScope::Tenant(TenantId::from_u128(
        0xFD00_0000_0000_0000_0000_0000_0000_0042,
    )));
    let mut tasks = tokio::task::JoinSet::new();
    for id in 0..128 {
        let db = Arc::clone(&db);
        let key = key.clone();
        tasks.spawn(async move { db.merge(&key, merge_operands::encode_bitmap_add(id)).await });
    }
    while let Some(result) = tasks.join_next().await {
        result
            .expect("concurrent bitmap task joins")
            .expect("concurrent bitmap merge succeeds");
    }
    let expected = (0..128).collect::<Vec<_>>();
    assert_eq!(
        decode_bitmap(
            db.get(&key)
                .await
                .expect("concurrent bitmap reads")
                .expect("concurrent bitmap exists")
        ),
        expected
    );
    db.close().await.expect("concurrent bitmap database closes");
    drop(db);

    let reopened = slatedb::Db::builder(path, store)
        .with_merge_operator(Arc::new(HelixMergeOperator::new()))
        .build()
        .await
        .expect("concurrent bitmap database reopens");
    assert_eq!(
        decode_bitmap(
            reopened
                .get(&key)
                .await
                .expect("reopened bitmap reads")
                .expect("reopened bitmap exists")
        ),
        expected
    );
    reopened
        .close()
        .await
        .expect("reopened bitmap database closes");
}

#[tokio::test]
async fn batched_bitmap_removals_survive_cold_reopen_without_empty_rows() {
    const MEMBERS: u64 = 250;

    let store = Arc::new(InMemory::new());
    let path = "merge-operator-batched-removals";
    let db = slatedb::Db::builder(path, store.clone())
        .with_merge_operator(Arc::new(HelixMergeOperator::new()))
        .build()
        .await
        .expect("batched removal database opens");
    let key = v4_bitmap_key(DataScope::LegacyUnscoped);
    db.put(&key, portable_bitmap(0..MEMBERS))
        .await
        .expect("bitmap base persists");

    let transaction = db
        .begin(slatedb::IsolationLevel::SerializableSnapshot)
        .expect("batched removal transaction begins");
    for id in 0..MEMBERS {
        let mut delta = BitmapMembershipDelta::default();
        delta.remove(id);
        transaction
            .merge_disjoint(&key, [id.to_be_bytes()], delta.encode())
            .expect("batched removal stages");
    }
    transaction
        .commit()
        .await
        .expect("batched removal transaction commits");
    assert_eq!(db.get(&key).await.expect("removed bitmap reads"), None);

    db.close().await.expect("batched removal database closes");
    let reopened = slatedb::Db::builder(path, store)
        .with_merge_operator(Arc::new(HelixMergeOperator::new()))
        .build()
        .await
        .expect("batched removal database reopens");
    assert_eq!(
        reopened
            .get(&key)
            .await
            .expect("reopened removed bitmap reads"),
        None
    );
    reopened
        .close()
        .await
        .expect("reopened removal database closes");
}

#[test]
fn bitmap_add_operands_commute_for_every_existing_bitmap() {
    let key = DataKey::Data {
        scope: DataScope::LegacyUnscoped,
        kind: DataKeyKind::EdgePairIndex(EdgePairIndexKey::new(1, 3)),
    }
    .to_bytes();
    let mut existing = RoaringTreemap::new();
    existing.insert(41);
    let existing = BitmapMergeOperator::encode(&existing).expect("existing bitmap encodes");
    let operator = HelixMergeOperator::new();

    let left_then_right = operator
        .merge(
            &key,
            Some(existing.clone()),
            merge_operands::encode_bitmap_add(42),
        )
        .and_then(|value| operator.merge(&key, Some(value), merge_operands::encode_bitmap_add(43)))
        .expect("left-then-right bitmap operands merge");
    let right_then_left = operator
        .merge(&key, Some(existing), merge_operands::encode_bitmap_add(43))
        .and_then(|value| operator.merge(&key, Some(value), merge_operands::encode_bitmap_add(42)))
        .expect("right-then-left bitmap operands merge");

    let left_then_right = RoaringTreemap::deserialize_from(Cursor::new(left_then_right))
        .expect("left-then-right bitmap decodes");
    let right_then_left = RoaringTreemap::deserialize_from(Cursor::new(right_then_left))
        .expect("right-then-left bitmap decodes");
    assert_eq!(left_then_right, right_then_left);
    assert_eq!(left_then_right.iter().collect::<Vec<_>>(), vec![41, 42, 43],);
}

#[test]
fn layer0_merge_preserves_simhash_across_neighbor_delta() {
    let mut key = vec![VECTOR_HOT_KEYSPACE_PREFIX];
    key.extend_from_slice(&9_u64.to_be_bytes());
    key.push(KEY_KIND_LAYER0_VEC_KS);
    key.extend_from_slice(&3_u64.to_be_bytes());
    let operator = HelixMergeOperator::new();
    let mut simhash = vec![merge_operands::LAYER0_SIMHASH_SET];
    simhash.extend_from_slice(&0x0102_0304_0506_0708_u64.to_le_bytes());
    let merged = operator
        .merge_batch(
            &Bytes::from(key),
            None,
            &[
                merge_operands::EdgeDelta::AddOut(7).encode(),
                Bytes::from(simhash),
            ],
        )
        .expect("merge succeeds");
    assert_eq!(
        vectors::decode_layer0_neighbors_and_simhash(&merged).expect("layer0 decodes"),
        (vec![7], Some(0x0102_0304_0506_0708))
    );
}

#[test]
fn edge_operands_cover_every_closed_operation() {
    assert!(EdgeMergeOperator::decode_operand(&[0x00]).is_err());

    let mut state = edges::Edges::new();
    let apply = |state: &mut edges::Edges, delta: merge_operands::EdgeDelta| {
        EdgeMergeOperator::decode_operand(&delta.encode())
            .expect("a single-membership operand decodes")
            .apply_to(state);
    };
    apply(&mut state, merge_operands::EdgeDelta::AddOut(11));
    apply(&mut state, merge_operands::EdgeDelta::AddIn(12));
    assert!(state.contains_out(11));
    assert!(state.contains_in(12));
    apply(&mut state, merge_operands::EdgeDelta::RemoveOut(11));
    apply(&mut state, merge_operands::EdgeDelta::RemoveIn(12));
    assert_eq!(state.num_edges_out(), 0);
    assert_eq!(state.num_edges_in(), 0);

    state.add_out(13);
    state.add_in(14);
    apply(&mut state, merge_operands::EdgeDelta::ResetOut);
    assert_eq!(state.num_edges_out(), 0);
    assert!(state.contains_in(14));
    state.remove_in(14);

    let mut encoded = edges::Edges::new();
    encoded.add_out(17);
    encoded.add_in(19);
    EdgeMergeOperator::decode_operand(&edges::encode_edges(&encoded))
        .unwrap()
        .apply_to(&mut state);
    assert!(EdgeMergeOperator::decode_operand(b"not-an-edge-value").is_err());
    assert!(state.contains_out(17));
    assert!(state.contains_in(19));
}

#[test]
fn edge_merge_covers_existing_delta_value_and_decode_failure_contracts() {
    let key = Bytes::from_static(b"edge");
    let operator = EdgeMergeOperator;

    let merged = operator
        .merge(
            &key,
            Some(merge_operands::EdgeDelta::AddOut(5).encode()),
            merge_operands::EdgeDelta::AddIn(7).encode(),
        )
        .expect("delta-valued existing state is applied");
    let decoded = edges::decode_edges(&merged).expect("merged edges decode");
    assert!(decoded.contains_out(5));
    assert!(decoded.contains_in(7));

    let batch = operator
        .merge_batch(
            &key,
            Some(merge_operands::EdgeDelta::AddOut(3).encode()),
            &[
                merge_operands::EdgeDelta::ResetOut.encode(),
                merge_operands::EdgeDelta::AddOut(9).encode(),
            ],
        )
        .expect("batch deltas merge from oldest to newest");
    let decoded = edges::decode_edges(&batch).expect("batch edges decode");
    assert_eq!(decoded.iter_out().collect::<Vec<_>>(), vec![9]);

    assert!(operator
        .merge(
            &key,
            Some(Bytes::from_static(b"malformed-base")),
            merge_operands::EdgeDelta::AddOut(1).encode(),
        )
        .is_err());
    assert!(operator
        .merge_batch(
            &key,
            Some(Bytes::from_static(b"malformed-base")),
            &[merge_operands::EdgeDelta::AddOut(1).encode()],
        )
        .is_err());
}

#[test]
fn layer_zero_operand_contract_covers_clear_reset_deduplication_and_failures() {
    let bits = 0xABCD_EF01_2345_6789_u64;
    let mut set = vec![merge_operands::LAYER0_SIMHASH_SET];
    set.extend_from_slice(&bits.to_le_bytes());
    assert_eq!(
        merge_operands::decode_layer0_simhash_operand(&set),
        Some(Some(bits))
    );
    assert_eq!(
        merge_operands::decode_layer0_simhash_operand(&[merge_operands::LAYER0_SIMHASH_CLEAR]),
        Some(None)
    );
    assert_eq!(
        merge_operands::decode_layer0_simhash_operand(&[merge_operands::LAYER0_SIMHASH_SET]),
        None
    );
    assert_eq!(
        merge_operands::decode_layer0_simhash_operand(&[merge_operands::LAYER0_SIMHASH_CLEAR, 0]),
        None
    );

    let mut state = Layer0State::default();
    Layer0NeighborMergeOperator::apply_delta(&mut state, merge_operands::EdgeDelta::AddOut(9));
    Layer0NeighborMergeOperator::apply_delta(&mut state, merge_operands::EdgeDelta::AddOut(9));
    Layer0NeighborMergeOperator::apply_delta(&mut state, merge_operands::EdgeDelta::AddOut(3));
    assert_eq!(state.neighbors, vec![3, 9]);
    Layer0NeighborMergeOperator::apply_delta(&mut state, merge_operands::EdgeDelta::RemoveOut(7));
    Layer0NeighborMergeOperator::apply_delta(&mut state, merge_operands::EdgeDelta::RemoveOut(3));
    Layer0NeighborMergeOperator::apply_delta(&mut state, merge_operands::EdgeDelta::AddIn(1));
    Layer0NeighborMergeOperator::apply_delta(&mut state, merge_operands::EdgeDelta::RemoveIn(1));
    assert_eq!(state.neighbors, vec![9]);

    Layer0NeighborMergeOperator::apply_operand(&mut state, &set)
        .expect("SimHash set operand is valid");
    assert_eq!(state.simhash_bits, Some(bits));
    Layer0NeighborMergeOperator::apply_operand(&mut state, &[merge_operands::LAYER0_SIMHASH_CLEAR])
        .expect("SimHash clear operand is valid");
    assert_eq!(state.simhash_bits, None);

    Layer0NeighborMergeOperator::apply_operand(
        &mut state,
        &vectors::encode_layer0_neighbors(&[4, 2]),
    )
    .expect("legacy neighbor value is valid");
    assert_eq!(state.neighbors, vec![2, 4]);
    assert_eq!(state.simhash_bits, None);
    Layer0NeighborMergeOperator::apply_operand(
        &mut state,
        &vectors::encode_layer0_record(&[8], Some(bits)),
    )
    .expect("current layer-zero value is valid");
    assert_eq!(state.neighbors, vec![8]);
    assert_eq!(state.simhash_bits, Some(bits));

    Layer0NeighborMergeOperator::apply_delta(&mut state, merge_operands::EdgeDelta::ResetOut);
    assert!(state.neighbors.is_empty());
    assert!(
        Layer0NeighborMergeOperator::apply_operand(&mut state, b"malformed-layer-zero").is_err()
    );
}

#[test]
fn other_and_dispatch_contracts_cover_every_merge_shape() {
    let operator = HelixMergeOperator::new();
    let other = Bytes::from_static(b"unowned-key");
    assert_eq!(
        operator
            .merge(
                &other,
                Some(Bytes::from_static(b"old")),
                Bytes::from_static(b"new")
            )
            .expect("other merge returns the operand"),
        Bytes::from_static(b"new")
    );
    assert_eq!(
        operator
            .merge_batch(
                &other,
                Some(Bytes::from_static(b"old")),
                &[Bytes::from_static(b"first"), Bytes::from_static(b"second")],
            )
            .expect("other batch returns its first operand"),
        Bytes::from_static(b"first")
    );
    assert_eq!(
        operator
            .merge_batch(&other, Some(Bytes::from_static(b"old")), &[])
            .expect("other empty batch preserves existing state"),
        Bytes::from_static(b"old")
    );
    assert!(operator.merge_batch(&other, None, &[]).is_err());

    assert_eq!(HelixMergeOperator::key_type(&other), MergeKeyType::Other);
}

/// No write stages a merge on a metadata row, so the operator owns no
/// layout there: a metadata key, unscoped or in a tenant envelope, takes
/// the same dispatch as any key without a merge-maintained prefix on every
/// merge path. A single merge returns its operand, and a batch returns its
/// first-listed operand, or the existing value when it has none.
#[test]
fn metadata_keys_take_the_unowned_key_dispatch() {
    let operator = HelixMergeOperator::new();
    let old = Bytes::from_static(b"old");
    let first = Bytes::from_static(b"first");
    let second = Bytes::from_static(b"second");
    let metadata = KeyPrefix::Metadata.as_u8();
    let enveloped = [crate::encoding::v2::keys::scope::TENANT_KEY_PREFIX]
        .into_iter()
        .chain(7_u128.to_be_bytes())
        .chain([metadata, b'c'])
        .collect::<Bytes>();
    assert!(DataScope::strip_tenant_envelope(&enveloped).is_some());
    for key in [
        Bytes::copy_from_slice(&[metadata]),
        Bytes::copy_from_slice(&[metadata, b'c']),
        enveloped,
    ] {
        assert_eq!(HelixMergeOperator::key_type(&key), MergeKeyType::Other);
        assert_eq!(
            operator
                .merge(&key, Some(old.clone()), second.clone())
                .expect("a metadata merge returns the operand"),
            second
        );
        assert_eq!(
            operator
                .merge_batch(&key, Some(old.clone()), &[first.clone(), second.clone()])
                .expect("a metadata batch returns its first operand"),
            first
        );
        assert!(matches!(
            operator.merge_batch_with_base(&key, Some(old.clone()), &[first.clone(), second.clone()]),
            Ok(MergeResult::Value(value)) if value == first
        ));
        assert!(matches!(
            operator.merge_batch_with_base(&key, Some(old.clone()), &[]),
            Ok(MergeResult::Value(value)) if value == old
        ));
        assert!(operator.merge_batch_with_base(&key, None, &[]).is_err());
        assert!(operator
            .validate_merge_with_base(&key, None, std::slice::from_ref(&first))
            .is_ok());
        assert!(operator.validate_merge_with_base(&key, None, &[]).is_err());
    }
}
