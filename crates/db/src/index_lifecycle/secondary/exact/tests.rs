use super::*;

#[tokio::test]
async fn equality_key_admission_precedes_large_allocations_and_storage_reads() {
    let db = super::super::tests::test_db("secondary-key-admission").await;
    let value = PropertyValue::String("x".repeat(64 * 1024));
    let values = [value.clone(), value.clone()];
    let definitions = [
        crate::config::SecondaryIndexDefinition::node_equality("User", "value").unwrap(),
        crate::config::SecondaryIndexDefinition::node_unique_equality("User", "unique").unwrap(),
        crate::config::SecondaryIndexDefinition::edge_equality("KNOWS", "value").unwrap(),
    ];
    for definition in definitions {
        let handle = super::super::tests::active_read_handle(&db, definition).await;
        for compatibility in [
            ReaderStorageCompatibility::Current,
            ReaderStorageCompatibility::LegacyEqualityUnion,
        ] {
            let budget = query_resources::Budget::new(1024);
            let mut future = std::pin::pin!(lookup_active_equality_point_admitted(
                &db,
                &handle,
                &value,
                compatibility,
                Some(&budget)
            ));
            let mut context = std::task::Context::from_waker(futures::task::noop_waker_ref());
            let (result, allocations) = crate::allocation_testing::observe(|| {
                std::future::Future::poll(future.as_mut(), &mut context)
            });
            assert!(matches!(
                result,
                std::task::Poll::Ready(Err(HelixDbError::QueryMemoryLimitExceeded))
            ));
            assert_eq!(
                allocations.allocations, 0,
                "the rejected canonical buffer was never constructed"
            );
            assert_eq!(budget.available(), 1024);
            assert_eq!(budget.reads(), query_resources::StorageReadUsage::default());

            if !definition_uses_equality_bitmap(handle.secondary_definition().unwrap()) {
                continue;
            }
            let mut future = std::pin::pin!(lookup_active_equality_batch_admitted(
                &db,
                &handle,
                &values,
                compatibility,
                Some(&budget)
            ));
            let (result, allocations) = crate::allocation_testing::observe(|| {
                std::future::Future::poll(future.as_mut(), &mut context)
            });
            assert!(matches!(
                result,
                std::task::Poll::Ready(Err(HelixDbError::QueryMemoryLimitExceeded))
            ));
            // Current batches may admit their small output vector before
            // encountering a rejected canonical member; legacy uses points.
            assert!(allocations.bytes <= values.len() * size_of::<Bytes>());
            assert_eq!(budget.available(), 1024);
            assert_eq!(budget.reads(), query_resources::StorageReadUsage::default());
        }
        let budget = query_resources::Budget::new(512 * 1024);
        let ids = lookup_active_equality_point_admitted(
            &db,
            &handle,
            &value,
            ReaderStorageCompatibility::Current,
            Some(&budget),
        )
        .await
        .unwrap();
        assert!(ids.is_empty());
        assert_eq!(budget.reads().point_gets, 1);
        drop(ids);
        assert_eq!(budget.available(), 512 * 1024);
    }
    db.close().await.unwrap();
}

#[tokio::test]
async fn admitted_reads_bound_decoding_and_keep_guards_through_compatibility_and_iteration() {
    let db = super::super::tests::test_db("secondary-admitted-bitmap").await;
    let handle = super::super::tests::active_read_handle(
        &db,
        crate::config::SecondaryIndexDefinition::node_equality("User", "value").unwrap(),
    )
    .await;
    put_v4_equality_bitmap(&db, &handle, "dense", 0..20000).await;
    put_v4_equality_bitmap(&db, &handle, "small", [1, 3]).await;
    put_v3_equality_entry(&db, &handle, "small", 0).await;
    put_v3_equality_entry(&db, &handle, "small", 2).await;
    let dense = PropertyValue::String("dense".into());
    let small = PropertyValue::String("small".into());
    let missing = PropertyValue::String("missing".into());
    for limit in [1, 9000] {
        let budget = query_resources::Budget::new(limit);
        assert!(matches!(
            lookup_active_equality_point_admitted(
                &db,
                &handle,
                &dense,
                ReaderStorageCompatibility::Current,
                Some(&budget)
            )
            .await,
            Err(HelixDbError::QueryMemoryLimitExceeded)
        ));
        assert_eq!(budget.available(), limit);
        // A one-byte budget now rejects canonical/key construction before
        // storage I/O; the larger budget reaches bitmap decoding.
        assert_eq!(budget.reads().point_gets, usize::from(limit > 1));
        assert!(matches!(
            lookup_active_equality_batch_admitted(
                &db,
                &handle,
                &[small.clone(), dense.clone()],
                ReaderStorageCompatibility::Current,
                Some(&budget)
            )
            .await,
            Err(HelixDbError::QueryMemoryLimitExceeded)
        ));
        assert_eq!(budget.available(), limit);
        assert_eq!(budget.reads().multi_get_batches, usize::from(limit > 1));
        assert_eq!(budget.reads().multi_get_keys, if limit > 1 { 2 } else { 0 });
    }
    for compatibility in [
        ReaderStorageCompatibility::Current,
        ReaderStorageCompatibility::LegacyEqualityUnion,
    ] {
        let budget = query_resources::Budget::new(1_000_000);
        let expected = if compatibility == ReaderStorageCompatibility::Current {
            vec![1, 3]
        } else {
            vec![0, 1, 2, 3]
        };
        let ids = lookup_active_equality_point_admitted(
            &db,
            &handle,
            &small,
            compatibility,
            Some(&budget),
        )
        .await
        .unwrap();
        let retained = budget.available();
        assert!(retained < 1_000_000);
        let mut cursor = ids.into_iter();
        assert_eq!(cursor.next(), Some(expected[0]));
        assert_eq!(budget.available(), retained);
        drop(cursor);
        assert_eq!(budget.available(), 1_000_000);
        let ids = lookup_active_equality_batch_admitted(
            &db,
            &handle,
            &[small.clone(), missing.clone()],
            compatibility,
            Some(&budget),
        )
        .await
        .unwrap();
        assert_eq!(ids.into_iter().collect::<Vec<_>>(), expected);
        assert_eq!(budget.available(), 1_000_000);
        if compatibility == ReaderStorageCompatibility::LegacyEqualityUnion {
            assert_eq!(budget.reads().scans, 3);
            assert_eq!(budget.reads().scan_rows, 4);
        }
    }
    let unique = super::super::tests::active_read_handle(
        &db,
        crate::config::SecondaryIndexDefinition::node_unique_equality("User", "unique").unwrap(),
    )
    .await;
    super::super::tests::put_read_entry(&db, &unique, "small", 42).await;
    let budget = query_resources::Budget::new(1_000_000);
    for (value, expected) in [(small, vec![42]), (missing, vec![])] {
        let ids = lookup_active_equality_point_admitted(
            &db,
            &unique,
            &value,
            ReaderStorageCompatibility::Current,
            Some(&budget),
        )
        .await
        .unwrap();
        assert_eq!(ids.into_iter().collect::<Vec<_>>(), expected);
        assert_eq!(budget.available(), 1_000_000);
    }
    db.close().await.unwrap();
}

async fn put_v3_equality_entry(
    db: &slatedb::Db,
    handle: &ActiveIndexHandle,
    value: &str,
    entity_id: u64,
) {
    let definition = handle.secondary_definition().unwrap();
    let lane = definition_lane(definition);
    let entity_id = IndexEntityId::new(entity_id);
    let EqualityValueProjection::Indexed(value) =
        project_equality_value(&PropertyValue::String(value.to_string()))
    else {
        unreachable!("string fixture is indexable")
    };
    let key = IndexKey::Data {
        scope: handle.scope(),
        kind: ScopedKey::SecondaryEntry(
            SecondaryEntryKey::try_new(
                handle.index_id(),
                handle.generation(),
                lane,
                CanonicalSecondaryValue::equality(value),
                Some(entity_id),
            )
            .unwrap(),
        ),
    }
    .to_bytes();
    db.put(
        key,
        encode_secondary_entry(&SecondaryEntryValue {
            index_id: handle.index_id(),
            generation: handle.generation(),
            lane,
            entity_id,
        }),
    )
    .await
    .unwrap();
}

async fn put_v4_equality_bitmap(
    db: &slatedb::Db,
    handle: &ActiveIndexHandle,
    value: &str,
    entity_ids: impl IntoIterator<Item = u64>,
) {
    let definition = handle.secondary_definition().unwrap();
    let EqualityValueProjection::Indexed(value) =
        project_equality_value(&PropertyValue::String(value.to_string()))
    else {
        unreachable!("string fixture is indexable")
    };
    let key = secondary_entry_key(
        handle.scope(),
        handle.index_id(),
        handle.generation(),
        definition,
        CanonicalSecondaryValue::equality(value),
        IndexEntityId::initial(),
    )
    .unwrap();
    db.put(
        key,
        SecondaryEqualityBitmapValue::new(roaring::RoaringTreemap::from_iter(entity_ids)).encode(),
    )
    .await
    .unwrap();
}

struct FailingRows;

#[tokio::test]
async fn legacy_equality_union_null_candidates_include_v3_entries() {
    crate::index_lifecycle::secondary::EqualityReadObserver::default()
        .scope(async {
            let db = super::super::tests::test_db("secondary-legacy-null-candidates").await;
            let handle = super::super::tests::active_read_handle(
                &db,
                crate::config::SecondaryIndexDefinition::node_equality("User", "email").unwrap(),
            )
            .await;
            // Entities 1 and 2 are held only by deployed V3 entries, 3 by a V4
            // bitmap; 4 and 5 carry the label and no lane entry.
            put_v3_equality_entry(&db, &handle, "shared", 1).await;
            put_v3_equality_entry(&db, &handle, "other", 2).await;
            put_v4_equality_bitmap(&db, &handle, "shared", [3]).await;
            // The label row as a current store files it, and as a V2/V3
            // store does: the `$label` equality row.
            db.put(
                DataKey::Data {
                    scope: handle.scope(),
                    kind: DataKeyKind::PropertyIndex(
                        crate::encoding::indexes::PropertyIndexKey::NodeLabel(
                            crate::encoding::indexes::label::NodeLabelKey::new(
                                crate::encoding::indexes::label::LabelIdentity::new("User")
                                    .unwrap(),
                            ),
                        ),
                    ),
                }
                .to_bytes(),
                crate::search::encode_roaring_treemap(&roaring::RoaringTreemap::from_iter(1..=5)),
            )
            .await
            .unwrap();
            let transaction = db.begin(slatedb::IsolationLevel::Snapshot).unwrap();
            for id in 1..=5 {
                crate::search::add_to_legacy_node_label_index_scoped(
                    &transaction,
                    "User",
                    id,
                    handle.scope(),
                )
                .unwrap();
            }
            transaction.commit().await.unwrap();
            let label = UnindexedLabel {
                scope: handle.scope(),
                kind: IndexElementKind::Node,
                label: "User",
                property: "email",
            };

            for reads in [LabelLaneReads::Concurrent, LabelLaneReads::Sequential] {
                reset_equality_read_metrics();
                assert_eq!(
                    unindexed_label_rows(
                        &db,
                        label,
                        ReaderStorageCompatibility::LegacyEqualityUnion,
                        Some(&handle),
                        None,
                        reads,
                        &|| Ok(()),
                    )
                    .await
                    .unwrap(),
                    roaring::RoaringTreemap::from_iter([4, 5])
                );
                // The V4 bitmaps and the V3 entries are one scan each.
                assert_eq!(equality_read_metrics().scans, 2);
            }
            assert_eq!(
                unindexed_label_rows(
                    &db,
                    label,
                    ReaderStorageCompatibility::Current,
                    Some(&handle),
                    None,
                    LabelLaneReads::Concurrent,
                    &|| Ok(()),
                )
                .await
                .unwrap(),
                roaring::RoaringTreemap::from_iter([1, 2, 4, 5])
            );
            // A wide `within` narrows the label rows outside the lane.
            let wide =
                roaring::RoaringTreemap::from_iter(2..=DIRECT_UNINDEXED_VERIFICATION_ROWS + 2);
            assert_eq!(
                unindexed_label_rows(
                    &db,
                    label,
                    ReaderStorageCompatibility::LegacyEqualityUnion,
                    Some(&handle),
                    Some(&wide),
                    LabelLaneReads::Concurrent,
                    &|| Ok(()),
                )
                .await
                .unwrap(),
                roaring::RoaringTreemap::from_iter([4, 5])
            );
            // A small `within` is every candidate as it is: neither the label
            // nor the lane is read, and verification drops what does not match.
            reset_equality_read_metrics();
            let small = roaring::RoaringTreemap::from_iter([2, 4, 9]);
            assert_eq!(
                unindexed_label_rows(
                    &db,
                    label,
                    ReaderStorageCompatibility::LegacyEqualityUnion,
                    Some(&handle),
                    Some(&small),
                    LabelLaneReads::Concurrent,
                    &|| Ok(()),
                )
                .await
                .unwrap(),
                small
            );
            assert_eq!(
                equality_read_metrics(),
                SecondaryEqualityReadMetrics::default()
            );
            assert_eq!(
                unindexed_label_rows(
                    &db,
                    label,
                    ReaderStorageCompatibility::Current,
                    None,
                    None,
                    LabelLaneReads::Concurrent,
                    &|| Ok(()),
                )
                .await
                .unwrap(),
                roaring::RoaringTreemap::from_iter(1..=5)
            );

            // An expired request stops the lane scan before its first row, and
            // verification before its next record batch.
            let expired = || Err(crate::HelixDbError::QueryDeadlineExceeded);
            assert!(matches!(
                unindexed_label_rows(
                    &db,
                    label,
                    ReaderStorageCompatibility::LegacyEqualityUnion,
                    Some(&handle),
                    None,
                    LabelLaneReads::Sequential,
                    &expired,
                )
                .await,
                Err(crate::HelixDbError::QueryDeadlineExceeded)
            ));
            let checks = core::sync::atomic::AtomicUsize::new(0);
            let one_batch = || match checks.fetch_add(1, core::sync::atomic::Ordering::Relaxed) {
                0 => Ok(()),
                _ => Err(crate::HelixDbError::QueryDeadlineExceeded),
            };
            reset_equality_read_metrics();
            let three_batches = roaring::RoaringTreemap::from_iter(
                1..=2 * helix_planner::cost::RECORD_BATCH_ROWS + 1,
            );
            assert!(matches!(
                verified_unindexed_rows(&db, label, three_batches, |_| true, &one_batch, None)
                    .await,
                Err(crate::HelixDbError::QueryDeadlineExceeded)
            ));
            assert_eq!(
                equality_read_metrics().graph_reads,
                helix_planner::cost::RECORD_BATCH_ROWS
            );
            db.close().await.unwrap();
        })
        .await;
}

#[tokio::test]
async fn legacy_equality_reads_union_v3_entries_and_v4_bitmaps_without_duplicates() {
    let db = super::super::tests::test_db("secondary-exact-legacy-equality-union").await;
    let handle = super::super::tests::active_read_handle(
        &db,
        crate::config::SecondaryIndexDefinition::node_equality("User", "email").unwrap(),
    )
    .await;
    put_v3_equality_entry(&db, &handle, "shared", 1).await;
    put_v3_equality_entry(&db, &handle, "shared", 2).await;
    put_v3_equality_entry(&db, &handle, "other", 4).await;
    put_v4_equality_bitmap(&db, &handle, "shared", [2, 3]).await;

    let shared = PropertyValue::String("shared".to_string());
    assert_eq!(
        lookup_active_equality_point_literal_with_compatibility(
            &db,
            &handle,
            &shared,
            ReaderStorageCompatibility::LegacyEqualityUnion,
        )
        .await
        .unwrap(),
        roaring::RoaringTreemap::from_iter([1, 2, 3])
    );
    assert_eq!(
        lookup_active_equality_point_literal_with_compatibility(
            &db,
            &handle,
            &shared,
            ReaderStorageCompatibility::Current,
        )
        .await
        .unwrap(),
        roaring::RoaringTreemap::from_iter([2, 3])
    );
    assert_eq!(
        lookup_active_equality_literal_batch_with_compatibility(
            &db,
            &handle,
            &[shared, PropertyValue::String("other".to_string())],
            ReaderStorageCompatibility::LegacyEqualityUnion,
        )
        .await
        .unwrap(),
        roaring::RoaringTreemap::from_iter([1, 2, 3, 4])
    );
    db.close().await.unwrap();
}

#[async_trait]
impl ExactRangeRows for FailingRows {
    async fn next_exact(
        &mut self,
    ) -> std::result::Result<Option<slatedb::KeyValue>, slatedb::Error> {
        Err(slatedb::Error::unavailable(
            "injected exact iterator failure".to_string(),
        ))
    }
}

#[tokio::test]
async fn exact_range_row_contract_propagates_iterator_failure() {
    let db = super::super::tests::test_db("secondary-exact-iterator-error").await;
    let handle = super::super::tests::active_read_handle(
        &db,
        crate::config::SecondaryIndexDefinition::node_range("User", "rank").unwrap(),
    )
    .await;
    let definition = handle.secondary_definition().unwrap();
    assert!(consume_active_range_rows(
        &db,
        &handle,
        definition,
        StorageRangeIndexDirection::Asc,
        definition_lane(definition),
        FailingRows,
        None,
        None,
        &[],
        ExactRangeOwners::default(),
    )
    .await
    .is_err());
    assert!(consume_active_range_rows(
        &db,
        &handle,
        definition,
        StorageRangeIndexDirection::Asc,
        definition_lane(definition),
        FailingRows,
        None,
        None,
        &[],
        ExactRangeCount::default(),
    )
    .await
    .is_err());
    db.close().await.unwrap();
}

#[tokio::test]
async fn exact_equality_literals_reject_non_indexed_values_and_preserve_size_errors() {
    let db = super::super::tests::test_db("secondary-exact-equality-values").await;
    let handle = super::super::tests::active_read_handle(
        &db,
        crate::config::SecondaryIndexDefinition::node_equality("User", "value").unwrap(),
    )
    .await;

    for value in [
        PropertyValue::Null,
        PropertyValue::F64(f64::NAN),
        PropertyValue::Array(Vec::new()),
    ] {
        assert!(matches!(
            lookup_active_equality_point_literal(&db, &handle, &value).await,
            Err(HelixDbError::IndexCatalogCorruption(_))
        ));
        assert!(matches!(
            lookup_active_equality_literal_batch(
                &db,
                &handle,
                &[PropertyValue::String("indexed".to_string()), value],
            )
            .await,
            Err(HelixDbError::IndexCatalogCorruption(_))
        ));
    }

    let oversized = PropertyValue::String("x".repeat(
        crate::encoding::v2::values::property::equality_index_value::MAX_EQUALITY_CANONICAL_LEN + 1,
    ));
    assert!(matches!(
        lookup_active_equality_point_literal(&db, &handle, &oversized).await,
        Err(HelixDbError::SecondaryIndexValue(
            SecondaryIndexValueError::EncodedKeyTooLarge { .. }
        ))
    ));
    assert!(matches!(
        lookup_active_equality_literal_batch(
            &db,
            &handle,
            &[PropertyValue::String("indexed".to_string()), oversized],
        )
        .await,
        Err(HelixDbError::SecondaryIndexValue(
            SecondaryIndexValueError::EncodedKeyTooLarge { .. }
        ))
    ));
    db.close().await.unwrap();
}
