use std::num::NonZeroUsize;
use std::sync::atomic::{AtomicUsize, Ordering};

use helix_planner::ir::RangeScanIteration;

use super::*;
use crate::config::SecondaryIndexDefinition;
use crate::encoding::v2::values::property::encode_properties;
use crate::index_lifecycle::secondary::tests::{active_read_handle, put_read_entry, test_db};
use query_resources::shared_reads::SharedIndexReads;

const LABEL: &str = "Item";

/// What a scan did, stopped after a number of checkpoints when one is given.
#[derive(Default)]
struct Observed {
    checkpoints: Option<AtomicUsize>,
    entries: AtomicUsize,
    records: AtomicUsize,
    budget: Option<query_resources::Budget>,
    reads: Option<SharedIndexReads>,
}

impl ExactRangeScanProgress for Observed {
    fn checkpoint(&self) -> Result<()> {
        let Some(checkpoints) = &self.checkpoints else {
            return Ok(());
        };
        checkpoints
            .fetch_update(Ordering::Relaxed, Ordering::Relaxed, |left| {
                left.checked_sub(1)
            })
            .map(drop)
            .map_err(|_| HelixDbError::QueryDeadlineExceeded)
    }
    fn entry_visited(&self) {
        self.entries.fetch_add(1, Ordering::Relaxed);
    }
    fn authoritative_read(&self) {
        self.records.fetch_add(1, Ordering::Relaxed);
    }
    fn budget(&self) -> Option<&query_resources::Budget> {
        self.budget.as_ref()
    }
    fn shared_reads(&self) -> Option<&SharedIndexReads> {
        self.reads.as_ref()
    }
}

/// An equality index on `tenant` for each kind of element, unique and not.
fn definitions() -> [SecondaryIndexDefinition; 4] {
    [
        SecondaryIndexDefinition::node_equality(LABEL, "tenant").unwrap(),
        SecondaryIndexDefinition::node_unique_equality(LABEL, "tenant").unwrap(),
        SecondaryIndexDefinition::edge_equality(LABEL, "tenant").unwrap(),
        SecondaryIndexDefinition::edge_unique_equality(LABEL, "tenant").unwrap(),
    ]
}

/// The check that `tenant` is null, skipping the rows `handle`'s lane holds.
fn null_tenant(
    handle: &ActiveIndexHandle,
    compatibility: ReaderStorageCompatibility,
) -> ResidualCheck {
    ResidualCheck::Equality(
        ResidualEquality::new("tenant", PropertyValue::Null)
            .unwrap()
            .skipping_rows_of(EqualityLane {
                handle: handle.clone(),
                compatibility,
            })
            .unwrap(),
    )
}

/// Items `0..count` ranked by their ID in the range index this returns, all
/// but `missing` holding a tenant of their own that is not in any lane.
async fn ranked_items(
    db: &slatedb::Db,
    kind: IndexElementKind,
    count: u64,
    missing: &[u64],
) -> ActiveIndexHandle {
    let handle = active_read_handle(
        db,
        match kind {
            IndexElementKind::Node => SecondaryIndexDefinition::node_range(LABEL, "rank"),
            IndexElementKind::Edge => SecondaryIndexDefinition::edge_range(LABEL, "rank"),
        }
        .unwrap(),
    )
    .await;
    for id in 0..count {
        let rank = format!("{id:04}");
        put_read_entry(db, &handle, &rank, id).await;
        let tenant = (!missing.contains(&id)).then(|| Property::string("tenant", rank.as_str()));
        db.put(
            authoritative_property_key(
                handle.scope(),
                IndexEntity {
                    kind,
                    id: IndexEntityId::new(id),
                },
            ),
            encode_properties(
                &[
                    Property::string("$label", LABEL),
                    Property::string("rank", rank.as_str()),
                ]
                .into_iter()
                .chain(tenant)
                .collect::<Vec<_>>(),
            ),
        )
        .await
        .unwrap();
    }
    handle
}

/// Store `owners` in `handle`'s lane, each under a value of its own.
async fn hold(db: &slatedb::Db, handle: &ActiveIndexHandle, owners: impl IntoIterator<Item = u64>) {
    for owner in owners {
        put_read_entry(db, handle, &format!("tenant-{owner:04}"), owner).await;
    }
}

/// Rows are excluded only once the lane's last row has been read, a legacy
/// reader's V3 entries included, whichever rows were read before. Each
/// payment reads its number of rows, and a read lane or a check without one
/// costs nothing.
#[tokio::test]
async fn only_a_fully_read_lane_excludes_rows() {
    let count = 2 * LANE_ROWS_PER_REJECTED_RECORD as u64 + 3;
    for definition in definitions() {
        let db = test_db("equality-lane-held-rows").await;
        let handle = active_read_handle(&db, definition).await;
        let bitmaps = definition_uses_equality_bitmap(handle.secondary_definition().unwrap());
        hold(&db, &handle, 0..count).await;
        // The deployed V3 entries of a non-unique lane, of which the bitmaps
        // hold the first too.
        let v3 = if bitmaps { count - 1..count + 20 } else { 0..0 };
        for owner in v3.clone() {
            super::super::tests::put_v3_equality_entry(&db, &handle, "deployed", owner).await;
        }
        for compatibility in [
            ReaderStorageCompatibility::Current,
            ReaderStorageCompatibility::LegacyLabelHash,
            ReaderStorageCompatibility::LegacyEqualityUnion,
        ] {
            let union = compatibility == ReaderStorageCompatibility::LegacyEqualityUnion;
            let (rows, held) = if union && bitmaps {
                (count + 21, count + 20)
            } else {
                (count, count)
            };
            let progress = Observed::default();
            let mut lane = HeldRows::of(&null_tenant(&handle, compatibility));
            let mut read = 0;
            while !matches!(lane, HeldRows::Read(_)) {
                assert_eq!(progress.entries.load(Ordering::Relaxed) as u64, read);
                assert!(
                    (0..count + 20).all(|owner| !lane.exclude(IndexEntityId::new(owner))),
                    "{compatibility:?} after {read} rows"
                );
                lane.pay_for_rejected_record(&db, &progress).await.unwrap();
                read = rows.min(read + LANE_ROWS_PER_REJECTED_RECORD as u64);
            }
            assert!((0..held).all(|owner| lane.exclude(IndexEntityId::new(owner))));
            assert!(!lane.exclude(IndexEntityId::new(held)));
            assert_eq!(
                equality_lane_rows(
                    &db,
                    EqualityLane {
                        handle: handle.clone(),
                        compatibility,
                    },
                    &|| Ok(()),
                )
                .await
                .unwrap(),
                (0..held).collect::<roaring::RoaringTreemap>(),
                "one pass holds the same rows"
            );
            lane.pay_for_rejected_record(&db, &progress).await.unwrap();
            assert_eq!(progress.entries.load(Ordering::Relaxed) as u64, rows);
        }
        let progress = Observed::default();
        let mut unknown = HeldRows::of(&ResidualCheck::Equality(
            ResidualEquality::new("tenant", PropertyValue::Null).unwrap(),
        ));
        unknown
            .pay_for_rejected_record(&db, &progress)
            .await
            .unwrap();
        assert!(!unknown.exclude(IndexEntityId::new(0)));
        assert_eq!(progress.entries.load(Ordering::Relaxed), 0);
        db.close().await.unwrap();
    }
}

/// A check takes the equality lane of its own property only.
#[tokio::test]
async fn an_equality_check_rejects_another_lane() {
    let db = test_db("equality-lane-mismatch").await;
    for definition in [
        SecondaryIndexDefinition::node_equality(LABEL, "other").unwrap(),
        SecondaryIndexDefinition::node_range(LABEL, "tenant").unwrap(),
    ] {
        let handle = active_read_handle(&db, definition).await;
        assert!(matches!(
            ResidualEquality::new("tenant", PropertyValue::Null)
                .unwrap()
                .skipping_rows_of(EqualityLane {
                    handle,
                    compatibility: ReaderStorageCompatibility::Current,
                }),
            Err(HelixDbError::IndexCatalogCorruption(_))
        ));
    }
    db.close().await.unwrap();
}

/// A legacy reader skips the rows its bitmaps and its V3 entries hold. A
/// current one, for which the V3 entries do not exist, checks theirs on their
/// records. Both return the rows without a tenant, forward and in reverse.
#[tokio::test]
async fn scans_skip_the_rows_a_legacy_union_holds() {
    const COUNT: u64 = 120;
    let missing = [0, 70, COUNT - 1];
    for definition in [
        SecondaryIndexDefinition::node_equality(LABEL, "tenant").unwrap(),
        SecondaryIndexDefinition::edge_equality(LABEL, "tenant").unwrap(),
    ] {
        let db = test_db("equality-lane-legacy-union").await;
        let equality = active_read_handle(&db, definition).await;
        let kind = equality.secondary_definition().unwrap().element_kind();
        let held = (0..COUNT)
            .filter(|id| !missing.contains(id))
            .collect::<Vec<_>>();
        let (bitmaps, entries) = held.split_at(20);
        hold(&db, &equality, bitmaps.iter().copied()).await;
        for owner in entries {
            super::super::tests::put_v3_equality_entry(&db, &equality, "deployed", *owner).await;
        }
        // Last, so each record is the one that carries both properties.
        let range = ranked_items(&db, kind, COUNT, &missing).await;
        let rows = COUNT as usize - missing.len();
        for (compatibility, rejected) in [
            // The payment that finds the lane's end reads its last rows.
            (
                ReaderStorageCompatibility::LegacyEqualityUnion,
                rows / LANE_ROWS_PER_REJECTED_RECORD + 1,
            ),
            // The bitmaps' 20 rows, then every row only V3 entries hold.
            (ReaderStorageCompatibility::Current, entries.len()),
        ] {
            for iteration in [RangeScanIteration::Forward, RangeScanIteration::Reverse] {
                let progress = Observed::default();
                let mut expected = missing.to_vec();
                if iteration == RangeScanIteration::Reverse {
                    expected.reverse();
                }
                assert_eq!(
                    scan_active_range_generation_ordered(
                        &db,
                        &range,
                        None,
                        iteration,
                        None,
                        &[],
                        &[null_tenant(&equality, compatibility)],
                        &progress,
                    )
                    .await
                    .unwrap(),
                    expected,
                );
                let rejected = match (compatibility, iteration) {
                    // Forward, the first two records rejected are of rows the
                    // bitmaps hold.
                    (ReaderStorageCompatibility::Current, RangeScanIteration::Forward) => {
                        rejected + 2
                    }
                    _ => rejected,
                };
                assert_eq!(
                    progress.records.load(Ordering::Relaxed),
                    missing.len() + rejected,
                    "{compatibility:?} {iteration:?}"
                );
            }
        }
        db.close().await.unwrap();
    }
}

/// A deadline that passes at any point of a scan, its lane rows included,
/// fails the scan, and so does a budget the held rows do not fit. Neither
/// leaves memory admitted. The lane's storage scan is reported.
#[tokio::test]
async fn deadlines_and_budgets_fail_a_scan_from_its_lane() {
    const COUNT: u64 = 40;
    const BYTES: usize = 1024 * 1024;
    for definition in definitions() {
        let db = test_db("equality-lane-limits").await;
        let equality = active_read_handle(&db, definition).await;
        let definition = equality.secondary_definition().unwrap();
        // Far apart, so the held rows need a container each.
        hold(&db, &equality, (1..COUNT).map(|id| id << 16)).await;
        let range = ranked_items(&db, definition.element_kind(), COUNT, &[0]).await;
        let scan = async |progress: &Observed| {
            scan_active_range_generation_ordered(
                &db,
                &range,
                None,
                RangeScanIteration::Forward,
                None,
                &[],
                &[null_tenant(&equality, ReaderStorageCompatibility::Current)],
                progress,
            )
            .await
        };
        let progress = Observed {
            budget: Some(query_resources::Budget::new(BYTES)),
            ..Observed::default()
        };
        assert_eq!(scan(&progress).await.unwrap(), [0]);
        let budget = progress.budget.as_ref().unwrap();
        assert_eq!(budget.available(), BYTES);
        assert_eq!(budget.reads().scans, 1);

        // Each lane row is read behind a checkpoint of its own.
        let progress = Observed {
            checkpoints: Some(AtomicUsize::new(3)),
            ..Observed::default()
        };
        assert!(matches!(
            HeldRows::of(&null_tenant(&equality, ReaderStorageCompatibility::Current))
                .pay_for_rejected_record(&db, &progress)
                .await,
            Err(HelixDbError::QueryDeadlineExceeded)
        ));
        assert_eq!(progress.entries.load(Ordering::Relaxed), 3);
        for allowed in 0.. {
            let progress = Observed {
                checkpoints: Some(AtomicUsize::new(allowed)),
                ..Observed::default()
            };
            match scan(&progress).await {
                Ok(rows) => {
                    assert_eq!(rows, [0]);
                    assert!(allowed > COUNT as usize, "lane rows are checked too");
                    break;
                }
                Err(error) => assert!(matches!(error, HelixDbError::QueryDeadlineExceeded)),
            }
        }

        let limit = 64 * 1024;
        let progress = Observed {
            budget: Some(query_resources::Budget::new(limit)),
            ..Observed::default()
        };
        assert!(matches!(
            scan(&progress).await,
            Err(HelixDbError::QueryMemoryLimitExceeded)
        ));
        assert_eq!(progress.budget.as_ref().unwrap().available(), limit);
        assert!(
            progress.entries.load(Ordering::Relaxed) > 2,
            "lane rows were read"
        );
        db.close().await.unwrap();
    }
}

/// A lane row that does not decode fails the scan rather than being skipped.
#[tokio::test]
async fn corrupt_lane_rows_fail_the_scan() {
    for definition in definitions() {
        let db = test_db("equality-lane-corrupt").await;
        let equality = active_read_handle(&db, definition).await;
        let definition = equality.secondary_definition().unwrap();
        db.put(
            secondary_entry_key(
                equality.scope(),
                equality.index_id(),
                equality.generation(),
                definition,
                CanonicalSecondaryValue::equality_string("corrupt"),
                IndexEntityId::new(1),
            )
            .unwrap(),
            [0xff_u8],
        )
        .await
        .unwrap();
        let range = ranked_items(&db, definition.element_kind(), 4, &[0]).await;
        assert!(scan_active_range_generation_ordered(
            &db,
            &range,
            None,
            RangeScanIteration::Forward,
            None,
            &[],
            &[null_tenant(&equality, ReaderStorageCompatibility::Current)],
            &Observed::default(),
        )
        .await
        .is_err());
        db.close().await.unwrap();
    }
}

/// Beside an equality, records are read together: never past a known demand,
/// at most twice as many as needed for an unknown one, and one at a time when
/// the request has no read free. The rows are the same every way.
#[tokio::test]
async fn record_reads_grow_with_the_records_read_within_demand_and_free_reads() {
    const COUNT: u64 = 40;
    let db = test_db("equality-lane-record-batches").await;
    let missing = (0..COUNT).collect::<Vec<_>>();
    let range = ranked_items(&db, IndexElementKind::Node, COUNT, &missing).await;
    let check = || ResidualEquality::new("tenant", PropertyValue::Null).unwrap();
    for iteration in [RangeScanIteration::Forward, RangeScanIteration::Reverse] {
        for (demand, free, expected) in [
            // One record, then as many as were read before, sixteen at most.
            (None, true, [1, 3, 3, 7, 7, 7, 7, 15]),
            (None, false, [1, 2, 3, 4, 5, 6, 7, 8]),
            // Eight rows are taken: 1, 2, 4 and the last one.
            (NonZeroUsize::new(8), true, [1, 3, 3, 7, 7, 7, 7, 8]),
        ] {
            let progress = Observed {
                reads: Some(SharedIndexReads::default()),
                ..Observed::default()
            };
            let pool = progress.reads.as_ref().unwrap();
            let taken = (!free).then(|| pool.take(usize::MAX));
            let mut cursor = OrderedRangeCursor::open(&db, range.clone(), None, iteration)
                .await
                .unwrap()
                .with_residual(vec![ResidualCheck::Equality(check())]);
            for (at, records) in (0..).zip(expected) {
                let id = match iteration {
                    RangeScanIteration::Forward => at,
                    RangeScanIteration::Reverse => COUNT - 1 - at,
                };
                let demand = demand.and_then(|demand| {
                    NonZeroUsize::new(demand.get() - usize::try_from(at).unwrap())
                });
                assert_eq!(
                    cursor.next(&db, demand, &progress).await.unwrap(),
                    Some(id),
                    "{iteration:?} {demand:?}"
                );
                assert_eq!(
                    progress.records.load(Ordering::Relaxed),
                    records,
                    "{iteration:?} {demand:?} row {at}"
                );
            }
            drop(taken);
            assert_eq!(pool.take(usize::MAX).taken, 15, "every read is returned");
        }
    }
    db.close().await.unwrap();
}

/// Beside an equality, a reverse scan holds at most [`ordered::HELD_TIES`]
/// entries of a tie group and scans a larger group again. Ties are returned
/// by ascending ID either way, with and without a limit, by one scan and row
/// by row.
#[tokio::test]
async fn reverse_ties_beside_an_equality_are_held_up_to_a_bound() {
    const HELD: u64 = ordered::HELD_TIES as u64;
    let db = test_db("equality-lane-reverse-ties").await;
    let range = active_read_handle(
        &db,
        SecondaryIndexDefinition::node_range(LABEL, "rank").unwrap(),
    )
    .await;
    // The largest group held, one that is not, and a single row, by rank.
    let groups = [
        ("a", 0..HELD),
        ("b", HELD..2 * HELD + 1),
        ("c", 2 * HELD + 1..2 * HELD + 2),
    ];
    for (rank, ids) in groups.clone() {
        for id in ids {
            put_read_entry(&db, &range, rank, id).await;
            let tenant = (id % 3 != 0).then(|| Property::string("tenant", "t"));
            db.put(
                authoritative_property_key(
                    range.scope(),
                    IndexEntity {
                        kind: IndexElementKind::Node,
                        id: IndexEntityId::new(id),
                    },
                ),
                encode_properties(
                    &[
                        Property::string("$label", LABEL),
                        Property::string("rank", rank),
                    ]
                    .into_iter()
                    .chain(tenant)
                    .collect::<Vec<_>>(),
                ),
            )
            .await
            .unwrap();
        }
    }
    let expected = groups
        .into_iter()
        .rev()
        .flat_map(|(_, ids)| ids.filter(|id| id % 3 == 0))
        .collect::<Vec<_>>();
    let check =
        || ResidualCheck::Equality(ResidualEquality::new("tenant", PropertyValue::Null).unwrap());
    for limit in [None, Some(1), Some(2), Some(400)] {
        let progress = RangeScanCounters::default();
        assert_eq!(
            scan_active_range_generation_ordered(
                &db,
                &range,
                None,
                RangeScanIteration::Reverse,
                limit,
                &[],
                &[check()],
                &progress,
            )
            .await
            .unwrap(),
            expected[..limit.unwrap_or(expected.len())],
            "{limit:?}"
        );
        assert!(progress.peak.load(Ordering::Relaxed) <= ordered::HELD_TIES);
        assert_eq!(
            progress.fallbacks.load(Ordering::Relaxed),
            // The single row last in rank meets a limit of one.
            usize::from(limit != Some(1)),
            "only the larger group is scanned again"
        );
    }
    let progress = RangeScanCounters::default();
    let mut cursor = OrderedRangeCursor::open(&db, range, None, RangeScanIteration::Reverse)
        .await
        .unwrap()
        .with_residual(vec![check()]);
    let mut found = Vec::new();
    while let Some(id) = cursor.next(&db, None, &progress).await.unwrap() {
        found.push(id);
    }
    assert_eq!(found, expected);
    assert_eq!(progress.peak.load(Ordering::Relaxed), ordered::HELD_TIES);
    db.close().await.unwrap();
}
