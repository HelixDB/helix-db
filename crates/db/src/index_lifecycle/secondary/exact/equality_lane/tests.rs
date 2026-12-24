use std::num::NonZeroUsize;
use std::sync::atomic::{AtomicUsize, Ordering};
use std::sync::Arc;

use futures::stream::BoxStream;
use helix_planner::ir::RangeScanIteration;
use slatedb::object_store::{self, memory::InMemory, path::Path, ObjectStore};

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
    /// The storage reads that read `records`.
    storage_reads: AtomicUsize,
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
    fn authoritative_reads(&self, records: usize) {
        self.records.fetch_add(records, Ordering::Relaxed);
        self.storage_reads.fetch_add(1, Ordering::Relaxed);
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

/// The rows `check`'s lane holds, paid for until every one is read.
async fn pay_for_lane(
    reader: &(impl DbReadOps + Sync),
    check: &ResidualCheck,
    progress: &Observed,
) -> Result<HeldRows> {
    let mut lane = HeldRows::of(check);
    while lane.learning() {
        lane.pay_for_rejected_record(reader, progress).await?;
    }
    Ok(lane)
}

/// A lane is opened again behind the last of its first rows, wherever it ends
/// after them and whether those are bitmaps or a legacy reader's V3 entries.
/// Each row is read once, from a database and from a transaction with writes.
/// A shorter lane is not opened again. Opening it is reported, and behind a
/// deadline.
#[tokio::test]
async fn a_long_lane_is_opened_again_behind_its_first_rows() {
    const FIRST: u64 = LANE_ROWS_BEFORE_READ_AHEAD as u64;
    const BYTES: usize = 1024 * 1024;
    let budgeted = || Observed {
        budget: Some(query_resources::Budget::new(BYTES)),
        ..Observed::default()
    };
    for definition in definitions() {
        let db = test_db("equality-lane-opened-again").await;
        let handle = active_read_handle(&db, definition).await;
        let bitmaps = definition_uses_equality_bitmap(handle.secondary_definition().unwrap());
        // The deployed V3 entries of a non-unique lane.
        let v3 = 10_000..if bitmaps { 10_040 } else { 10_000 };
        for owner in v3.clone() {
            super::super::tests::put_v3_equality_entry(&db, &handle, "deployed", owner).await;
        }
        let mut stored = 0;
        for count in [FIRST - 6, FIRST - 1, FIRST, FIRST + 1, FIRST + 40] {
            hold(&db, &handle, stored..count).await;
            stored = count;
            let transaction = db.begin(slatedb::IsolationLevel::Snapshot).unwrap();
            transaction.put(b"unrelated", b"write").unwrap();
            for compatibility in [
                ReaderStorageCompatibility::Current,
                ReaderStorageCompatibility::LegacyEqualityUnion,
            ] {
                let union =
                    bitmaps && compatibility == ReaderStorageCompatibility::LegacyEqualityUnion;
                let mut expected = (0..count).collect::<roaring::RoaringTreemap>();
                if union {
                    expected.extend(v3.clone());
                }
                let check = null_tenant(&handle, compatibility);
                for in_transaction in [false, true] {
                    let progress = budgeted();
                    let held = if in_transaction {
                        pay_for_lane(&transaction, &check, &progress).await
                    } else {
                        pay_for_lane(&db, &check, &progress).await
                    };
                    let HeldRows::Read(held) = held.unwrap() else {
                        panic!("the whole lane is paid for");
                    };
                    assert_eq!(held.into_parts().0, expected);
                    assert_eq!(
                        progress.entries.load(Ordering::Relaxed) as u64,
                        expected.len(),
                        "each row is read once"
                    );
                    assert_eq!(
                        progress.budget().unwrap().reads().scans,
                        1 + usize::from(union) + usize::from(expected.len() >= FIRST),
                        "{count} rows, {compatibility:?}"
                    );
                }
            }
        }
        // Every row and opening the lane again have a checkpoint each. A row
        // is told of once it is taken, the last before the lane is opened
        // again only after that.
        for (allowed, entries) in [
            (FIRST - 1, FIRST - 1),
            (FIRST, FIRST - 1),
            (FIRST + 1, FIRST),
            (FIRST + 2, FIRST + 1),
        ] {
            let progress = Observed {
                checkpoints: Some(AtomicUsize::new(usize::try_from(allowed).unwrap())),
                ..budgeted()
            };
            let check = null_tenant(&handle, ReaderStorageCompatibility::Current);
            assert!(matches!(
                pay_for_lane(&db, &check, &progress).await,
                Err(HelixDbError::QueryDeadlineExceeded)
            ));
            assert_eq!(progress.entries.load(Ordering::Relaxed) as u64, entries);
            assert_eq!(progress.budget().unwrap().available(), BYTES);
        }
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
/// records. Both return the rows without a tenant, forward and in reverse, and
/// the legacy reader opens the longer lane again on the way.
#[tokio::test]
async fn scans_skip_the_rows_a_legacy_union_holds() {
    const COUNT: u64 = 700;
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
        let last_payment = rows / LANE_ROWS_PER_REJECTED_RECORD + 1;
        for (compatibility, rejected) in [
            // The payment that finds the lane's end reads its last rows. Up
            // to fifteen records are read together with the one that makes it.
            (
                ReaderStorageCompatibility::LegacyEqualityUnion,
                last_payment..last_payment + 16,
            ),
            // The bitmaps' 20 rows, then every row only V3 entries hold.
            // Forward, the first two records rejected are of rows the bitmaps
            // hold.
            (
                ReaderStorageCompatibility::Current,
                entries.len()..entries.len() + 3,
            ),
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
                let records = progress.records.load(Ordering::Relaxed);
                assert!(
                    rejected.contains(&(records - missing.len())),
                    "{compatibility:?} {iteration:?}: {records} records"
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
/// and at most twice as many as needed for an unknown one. Without a free read
/// in the request, one storage read reads them all. The rows are the same
/// every way.
#[tokio::test]
async fn record_reads_grow_with_the_records_read_within_demand_and_free_reads() {
    const COUNT: u64 = 40;
    let db = test_db("equality-lane-record-batches").await;
    let missing = (0..COUNT).collect::<Vec<_>>();
    let range = ranked_items(&db, IndexElementKind::Node, COUNT, &missing).await;
    let check = || ResidualEquality::new("tenant", PropertyValue::Null).unwrap();
    for iteration in [RangeScanIteration::Forward, RangeScanIteration::Reverse] {
        for (demand, free, records, storage_reads) in [
            // One record, then as many as were read before and one more.
            (None, true, [1, 3, 3, 7, 7, 7, 7, 15], 15),
            (None, false, [1, 3, 3, 7, 7, 7, 7, 15], 4),
            // Eight rows are taken: 1, 2, 4 and the last one.
            (NonZeroUsize::new(8), true, [1, 3, 3, 7, 7, 7, 7, 8], 8),
        ] {
            let progress = Observed {
                reads: Some(SharedIndexReads::default()),
                ..Observed::default()
            };
            let pool = progress.reads.as_ref().unwrap();
            let taken = (!free).then(|| pool.take(usize::MAX));
            let mut cursor = OrderedRangeCursor::open(
                &db,
                range.clone(),
                None,
                iteration,
                vec![ResidualCheck::Equality(check())],
            )
            .await
            .unwrap();
            for (at, records) in (0..).zip(records) {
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
            assert_eq!(
                progress.storage_reads.load(Ordering::Relaxed),
                storage_reads,
                "{iteration:?} {demand:?} {free}"
            );
            drop(taken);
            assert_eq!(pool.take(usize::MAX).taken, 15, "every read is returned");
        }
    }
    db.close().await.unwrap();
}

/// Once its lane is read, an unlimited scan reads records in groups of up to
/// [`ordered::RECORDS_TOGETHER`], each split over the request's reads, and
/// returns its rows in range order. Rows the lane holds cost as many records
/// as pay for reading it, and those read with the last of them.
#[tokio::test]
async fn an_unlimited_scan_reads_its_matching_records_in_large_groups() {
    const COUNT: u64 = 6000;
    let db = test_db("equality-lane-large-groups").await;
    let equality = active_read_handle(
        &db,
        SecondaryIndexDefinition::node_equality(LABEL, "tenant").unwrap(),
    )
    .await;
    let missing = (0..COUNT).filter(|id| id % 2 == 1).collect::<Vec<_>>();
    for owner in (0..COUNT).step_by(2) {
        put_read_entry(&db, &equality, &format!("tenant-{}", owner % 80), owner).await;
    }
    let range = ranked_items(&db, IndexElementKind::Node, COUNT, &missing).await;
    for iteration in [RangeScanIteration::Forward, RangeScanIteration::Reverse] {
        let progress = Observed {
            reads: Some(SharedIndexReads::default()),
            ..Observed::default()
        };
        let mut expected = missing.clone();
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
                &[null_tenant(&equality, ReaderStorageCompatibility::Current)],
                &progress,
            )
            .await
            .unwrap(),
            expected
        );
        // Forty lane rows are read for the third record rejected, at most.
        let records = progress.records.load(Ordering::Relaxed);
        assert!(
            (missing.len() + 3..missing.len() + 3 + 16).contains(&records),
            "{iteration:?}: {records} records"
        );
        // 1, 2, 4 and so on up to 256 records together, by sixteen reads.
        let storage_reads = progress.storage_reads.load(Ordering::Relaxed);
        assert!(
            storage_reads <= 16 * (8 + records.div_ceil(ordered::RECORDS_TOGETHER)),
            "{iteration:?}: {storage_reads} storage reads"
        );
    }
    db.close().await.unwrap();
}

/// A scan whose rows all match never opens its lane, and the records it reads
/// together still grow: a rejected one could at most waste a quarter of the
/// rows accepted before it.
#[tokio::test]
async fn records_read_together_are_bounded_by_what_was_accepted_until_the_lane_is_read() {
    let db = test_db("equality-lane-records-together").await;
    let demand = NonZeroUsize::new;
    let equality =
        || ResidualCheck::Equality(ResidualEquality::new("tenant", PropertyValue::Null).unwrap());
    let mut state = ordered::CheckState::new(&[equality()]);
    assert_eq!(state.records_together(None), 1);
    state.records = 5000;
    assert_eq!(state.records_together(None), ordered::RECORDS_TOGETHER);
    assert_eq!(state.records_together(demand(7)), 7);
    state.held = vec![HeldRows::Read(bitmap::Bitmap::empty(None).unwrap())];
    assert_eq!(state.records_together(None), ordered::RECORDS_TOGETHER);
    let lane = EqualityLane {
        handle: active_read_handle(
            &db,
            SecondaryIndexDefinition::node_equality(LABEL, "tenant").unwrap(),
        )
        .await,
        compatibility: ReaderStorageCompatibility::Current,
    };
    state.held.push(HeldRows::Unread(lane));
    for (accepted, together) in [(0, 16), (64, 16), (400, 100), (5000, 256)] {
        state.accepted = accepted;
        assert_eq!(state.records_together(None), together);
        assert_eq!(state.records_together(demand(7)), 7);
    }
    assert_eq!(ordered::CheckState::new(&[]).records_together(None), 1);
    db.close().await.unwrap();
}

/// A consumer that may need one row alone is not made to wait for the next:
/// past a first record to verify, a scan reads at most as many entries as
/// before it. A known demand reads on until it is met.
#[tokio::test]
async fn an_unknown_demand_does_not_read_far_ahead_for_records_to_verify() {
    const COUNT: u64 = 2000;
    let db = test_db("equality-lane-entries-ahead").await;
    let equality = active_read_handle(
        &db,
        SecondaryIndexDefinition::node_equality(LABEL, "tenant").unwrap(),
    )
    .await;
    // Rows 20 and 900 are far from any other row without a tenant.
    let missing = [20, 900, COUNT - 2, COUNT - 1];
    for owner in (0..COUNT).filter(|id| !missing.contains(id)) {
        put_read_entry(&db, &equality, "tenant", owner).await;
    }
    let range = ranked_items(&db, IndexElementKind::Node, COUNT, &missing).await;
    for (demand, entries) in [
        // One of the lane and those of the range: 21, then 21 more; 901, then
        // the most read ahead.
        (None, [1 + 42, 1 + 901 + 256]),
        (NonZeroUsize::new(2), [1 + 901, 1 + 901]),
    ] {
        let progress = Observed::default();
        let mut cursor = OrderedRangeCursor::open(
            &db,
            range.clone(),
            None,
            RangeScanIteration::Forward,
            vec![null_tenant(&equality, ReaderStorageCompatibility::Current)],
        )
        .await
        .unwrap();
        for (row, entries) in [20, 900].into_iter().zip(entries) {
            assert_eq!(
                cursor.next(&db, demand, &progress).await.unwrap(),
                Some(row)
            );
            assert_eq!(
                progress.entries.load(Ordering::Relaxed),
                entries,
                "{demand:?} row {row}"
            );
        }
        while cursor.next(&db, None, &progress).await.unwrap().is_some() {}
        assert_eq!(
            progress.records.load(Ordering::Relaxed),
            missing.len() + 1,
            "{demand:?}: only the first row's record is read in vain"
        );
    }
    db.close().await.unwrap();
}

/// Entries whose records are read together are admitted to the request's
/// memory budget with their values, forward and in reverse, and released
/// however the scan ends. Their records are missing, so nothing else is
/// admitted for them.
#[tokio::test]
async fn entries_read_together_are_admitted_with_their_values() {
    const LIMIT: usize = 256 * 1024;
    let db = test_db("equality-lane-entry-memory").await;
    let range = active_read_handle(
        &db,
        SecondaryIndexDefinition::node_range(LABEL, "rank").unwrap(),
    )
    .await;
    for id in 0..40 {
        put_read_entry(
            &db,
            &range,
            &format!("{id:04}{}", "r".repeat(32 * 1024)),
            id,
        )
        .await;
        db.delete(authoritative_property_key(
            range.scope(),
            IndexEntity {
                kind: IndexElementKind::Node,
                id: IndexEntityId::new(id),
            },
        ))
        .await
        .unwrap();
    }
    for iteration in [RangeScanIteration::Forward, RangeScanIteration::Reverse] {
        for (limit, fits) in [(LIMIT, false), (64 * LIMIT, true)] {
            let progress = Observed {
                budget: Some(query_resources::Budget::new(limit)),
                ..Observed::default()
            };
            let scanned = scan_active_range_generation_ordered(
                &db,
                &range,
                None,
                iteration,
                None,
                &[],
                &[ResidualCheck::Equality(
                    ResidualEquality::new("tenant", PropertyValue::Null).unwrap(),
                )],
                &progress,
            )
            .await;
            match scanned {
                Ok(rows) => assert!(fits && rows.is_empty(), "{iteration:?}, {limit}"),
                Err(error) => assert!(
                    !fits && matches!(error, HelixDbError::QueryMemoryLimitExceeded),
                    "{iteration:?}, {limit}: {error}"
                ),
            }
            assert_eq!(progress.budget.as_ref().unwrap().available(), limit);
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
    let mut cursor =
        OrderedRangeCursor::open(&db, range, None, RangeScanIteration::Reverse, vec![check()])
            .await
            .unwrap();
    let mut found = Vec::new();
    while let Some(id) = cursor.next(&db, None, &progress).await.unwrap() {
        found.push(id);
    }
    assert_eq!(found, expected);
    assert_eq!(progress.peak.load(Ordering::Relaxed), ordered::HELD_TIES);
    db.close().await.unwrap();
}

/// An in-memory store that counts the reads of SSTs, and their bytes, since
/// the counts were last reset.
#[derive(Debug, Default)]
struct CountedStore {
    inner: InMemory,
    reads: AtomicUsize,
    bytes: AtomicUsize,
}

impl std::fmt::Display for CountedStore {
    fn fmt(&self, formatter: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        formatter.write_str("counted-memory")
    }
}

#[async_trait::async_trait]
impl ObjectStore for CountedStore {
    async fn put_opts(
        &self,
        location: &Path,
        payload: object_store::PutPayload,
        options: object_store::PutOptions,
    ) -> object_store::Result<object_store::PutResult> {
        self.inner.put_opts(location, payload, options).await
    }

    async fn put_multipart_opts(
        &self,
        location: &Path,
        options: object_store::PutMultipartOptions,
    ) -> object_store::Result<Box<dyn object_store::MultipartUpload>> {
        self.inner.put_multipart_opts(location, options).await
    }

    async fn get_opts(
        &self,
        location: &Path,
        options: object_store::GetOptions,
    ) -> object_store::Result<object_store::GetResult> {
        let read = self.inner.get_opts(location, options).await?;
        if location.as_ref().contains("/compacted/") {
            self.reads.fetch_add(1, Ordering::Relaxed);
            let bytes = usize::try_from(read.range.end - read.range.start).unwrap();
            self.bytes.fetch_add(bytes, Ordering::Relaxed);
        }
        Ok(read)
    }

    fn delete_stream(
        &self,
        locations: BoxStream<'static, object_store::Result<Path>>,
    ) -> BoxStream<'static, object_store::Result<Path>> {
        self.inner.delete_stream(locations)
    }

    fn list(
        &self,
        prefix: Option<&Path>,
    ) -> BoxStream<'static, object_store::Result<object_store::ObjectMeta>> {
        self.inner.list(prefix)
    }

    async fn list_with_delimiter(
        &self,
        prefix: Option<&Path>,
    ) -> object_store::Result<object_store::ListResult> {
        self.inner.list_with_delimiter(prefix).await
    }

    async fn copy_opts(
        &self,
        from: &Path,
        to: &Path,
        options: object_store::CopyOptions,
    ) -> object_store::Result<()> {
        self.inner.copy_opts(from, to, options).await
    }
}

/// A database over `store` with nothing cached.
async fn cold_db(store: &Arc<CountedStore>) -> slatedb::Db {
    slatedb::Db::builder("equality-lane-cold", store.clone())
        .with_merge_operator(Arc::new(crate::merge_operator::HelixMergeOperator::new()))
        .build()
        .await
        .unwrap()
}

/// With nothing cached, a lane with a value of its own for every row is read
/// many blocks at a time: from its start by one pass, and by a range scan once
/// it has read its first rows. What few rejected records pay for is not read
/// ahead.
#[tokio::test]
async fn a_lane_no_cache_holds_is_read_many_blocks_at_a_time() {
    const HELD: u64 = 2000;
    for definition in [
        SecondaryIndexDefinition::node_equality(LABEL, "tenant"),
        SecondaryIndexDefinition::node_unique_equality(LABEL, "tenant"),
    ] {
        let store = Arc::new(CountedStore::default());
        let db = cold_db(&store).await;
        crate::migrations::startup::bootstrap_writer(&db)
            .await
            .unwrap();
        let handle = active_read_handle(&db, definition.unwrap()).await;
        // Written together, the rows share a few WAL flushes.
        futures::future::join_all((0..HELD).map(|owner| hold(&db, &handle, [owner]))).await;
        db.close().await.unwrap();

        let db = cold_db(&store).await;
        store.reads.store(0, Ordering::Relaxed);
        let lane = EqualityLane {
            handle: handle.clone(),
            compatibility: ReaderStorageCompatibility::Current,
        };
        assert_eq!(
            equality_lane_rows(&db, lane, &|| Ok(())).await.unwrap(),
            (0..HELD).collect::<roaring::RoaringTreemap>()
        );
        // The lane fills dozens of 4 KiB blocks, and opening its SST takes a
        // few reads more.
        let reads = store.reads.load(Ordering::Relaxed);
        assert!(reads <= 12, "{reads} reads");
        db.close().await.unwrap();

        let db = cold_db(&store).await;
        store.bytes.store(0, Ordering::Relaxed);
        store.reads.store(0, Ordering::Relaxed);
        let progress = Observed::default();
        let mut paid = HeldRows::of(&null_tenant(&handle, ReaderStorageCompatibility::Current));
        while progress.entries.load(Ordering::Relaxed) < LANE_ROWS_BEFORE_READ_AHEAD / 2 {
            paid.pay_for_rejected_record(&db, &progress).await.unwrap();
        }
        let bytes = store.bytes.load(Ordering::Relaxed);
        assert!(bytes < 48 * 1024, "{bytes} bytes");
        while paid.learning() {
            paid.pay_for_rejected_record(&db, &progress).await.unwrap();
        }
        assert_eq!(progress.entries.load(Ordering::Relaxed) as u64, HELD);
        let reads = store.reads.load(Ordering::Relaxed);
        assert!(reads <= 20, "{reads} reads");
        db.close().await.unwrap();
    }
}

/// With nothing cached, a wide range beside an equality is read many blocks at
/// a time after its first entries, in both directions, by a scan and by a
/// cursor. That opens it once more, which is reported and behind a deadline.
/// A scan that ends within those first entries does not open it again.
#[tokio::test]
async fn a_wide_range_no_cache_holds_is_read_many_blocks_at_a_time() {
    const COUNT: u64 = 4000;
    const BYTES: usize = 1024 * 1024;
    let store = Arc::new(CountedStore::default());
    let db = cold_db(&store).await;
    crate::migrations::startup::bootstrap_writer(&db)
        .await
        .unwrap();
    let range = active_read_handle(
        &db,
        SecondaryIndexDefinition::node_range(LABEL, "rank").unwrap(),
    )
    .await;
    // Written together, the rows share a few WAL flushes.
    futures::future::join_all((0..COUNT).map(|id| {
        let (db, range) = (&db, &range);
        async move { put_read_entry(db, range, &format!("{id:04}"), id).await }
    }))
    .await;
    db.close().await.unwrap();

    // The first and the last rows are the only ones whose records are read.
    let ends = [0, COUNT - 1];
    let members = ends.into_iter().collect::<roaring::RoaringTreemap>();
    let check =
        || ResidualCheck::Equality(ResidualEquality::new("tenant", PropertyValue::Null).unwrap());
    let budgeted = || Observed {
        budget: Some(query_resources::Budget::new(BYTES)),
        ..Observed::default()
    };
    for (iteration, expected) in [
        (RangeScanIteration::Forward, ends),
        (RangeScanIteration::Reverse, [ends[1], ends[0]]),
    ] {
        for cursor in [false, true] {
            let db = cold_db(&store).await;
            store.reads.store(0, Ordering::Relaxed);
            let progress = budgeted();
            let found = if cursor {
                let mut cursor =
                    OrderedRangeCursor::open(&db, range.clone(), None, iteration, vec![check()])
                        .await
                        .unwrap()
                        .with_membership(vec![bitmap::Bitmap::singleton(ends[0], None)
                            .unwrap()
                            .union(bitmap::Bitmap::singleton(ends[1], None).unwrap())
                            .unwrap()]);
                let mut found = Vec::new();
                while let Some(id) = cursor.next(&db, None, &progress).await.unwrap() {
                    found.push(id);
                }
                found
            } else {
                scan_active_range_generation_ordered(
                    &db,
                    &range,
                    None,
                    iteration,
                    None,
                    &[&members],
                    &[check()],
                    &progress,
                )
                .await
                .unwrap()
            };
            assert_eq!(found, expected, "{iteration:?} cursor: {cursor}");
            assert_eq!(
                progress.entries.load(Ordering::Relaxed) as u64,
                COUNT,
                "each entry is read once"
            );
            // The range fills dozens of 4 KiB blocks, of which a few are read
            // alone. The two records and opening the SST take a few reads more.
            let reads = store.reads.load(Ordering::Relaxed);
            assert!(reads <= 24, "{iteration:?} cursor: {cursor}: {reads} reads");
            assert_eq!(progress.budget().unwrap().reads().scans, 1);
            db.close().await.unwrap();
        }
        let db = cold_db(&store).await;
        let scan = async |limit, progress: &Observed| {
            scan_active_range_generation_ordered(
                &db,
                &range,
                None,
                iteration,
                limit,
                &[&members],
                &[check()],
                progress,
            )
            .await
        };
        let progress = budgeted();
        assert_eq!(scan(Some(1), &progress).await.unwrap(), expected[..1]);
        assert_eq!(progress.budget().unwrap().reads().scans, 0);
        // One of these is the checkpoint before the range is opened again.
        for allowed in 250..270 {
            let progress = Observed {
                checkpoints: Some(AtomicUsize::new(allowed)),
                ..budgeted()
            };
            assert!(matches!(
                scan(None, &progress).await,
                Err(HelixDbError::QueryDeadlineExceeded)
            ));
            assert_eq!(progress.budget().unwrap().available(), BYTES);
        }
        db.close().await.unwrap();
    }
}

/// A range whose first scan ends at, before or after its last entry returns
/// each row once, in both directions, from a database and from a transaction
/// with writes. In reverse, a range whose first scan read the first key it
/// allows has no rest to open.
#[tokio::test]
async fn a_range_is_opened_again_at_any_distance_from_its_end() {
    const COUNT: u64 = 259;
    let db = test_db("equality-lane-range-end").await;
    let range = ranked_items(
        &db,
        IndexElementKind::Node,
        COUNT,
        &(0..COUNT).collect::<Vec<_>>(),
    )
    .await;
    let transaction = db.begin(slatedb::IsolationLevel::Snapshot).unwrap();
    transaction.put(b"unrelated", b"write").unwrap();
    for count in [255, 256, 257, COUNT] {
        let query = SecondaryRangeQuery::Between {
            lower: PropertyValue::from("0000"),
            lower_inclusive: true,
            upper: PropertyValue::from(format!("{:04}", count - 1)),
            upper_inclusive: true,
        };
        for iteration in [RangeScanIteration::Forward, RangeScanIteration::Reverse] {
            let mut expected = (0..count).collect::<Vec<_>>();
            if iteration == RangeScanIteration::Reverse {
                expected.reverse();
            }
            for in_transaction in [false, true] {
                let progress = Observed {
                    budget: Some(query_resources::Budget::new(1024 * 1024)),
                    ..Observed::default()
                };
                let checks = [ResidualCheck::Equality(
                    ResidualEquality::new("tenant", PropertyValue::Null).unwrap(),
                )];
                let found = if in_transaction {
                    scan_active_range_generation_ordered(
                        &transaction,
                        &range,
                        Some(&query),
                        iteration,
                        None,
                        &[],
                        &checks,
                        &progress,
                    )
                    .await
                } else {
                    scan_active_range_generation_ordered(
                        &db,
                        &range,
                        Some(&query),
                        iteration,
                        None,
                        &[],
                        &checks,
                        &progress,
                    )
                    .await
                };
                assert_eq!(
                    found.unwrap(),
                    expected,
                    "{count} {iteration:?} in a transaction: {in_transaction}"
                );
                let again = count > 256 || count == 256 && iteration == RangeScanIteration::Forward;
                assert_eq!(
                    progress.budget().unwrap().reads().scans,
                    usize::from(again),
                    "{count} {iteration:?}"
                );
            }
        }
    }
    drop(transaction);
    db.close().await.unwrap();
}

/// With nothing cached, what a race that outgrew its buffer left of a range
/// beside an equality is read many blocks at a time, in both directions. The
/// race already showed the range is wide, so it is opened again only once.
#[tokio::test]
async fn a_range_a_race_outgrew_is_read_many_blocks_at_a_time() {
    const COUNT: u64 = 4000;
    // Both ends of the driver, and 3,000 rows in all, so the race ends some
    // 700 entries after its buffer is full and leaves 1,000 unread.
    let raced = || (0..COUNT).filter(|id| !(1500..2500).contains(id));
    let store = Arc::new(CountedStore::default());
    let db = cold_db(&store).await;
    crate::migrations::startup::bootstrap_writer(&db)
        .await
        .unwrap();
    let score = active_read_handle(
        &db,
        SecondaryIndexDefinition::node_range(LABEL, "score").unwrap(),
    )
    .await;
    let rank = active_read_handle(
        &db,
        SecondaryIndexDefinition::node_range(LABEL, "rank").unwrap(),
    )
    .await;
    let ranked = |id: u64| format!("{id:04}{}", "x".repeat(400));
    // Written together, the rows share a few WAL flushes.
    futures::future::join_all(raced().map(|id| put_read_entry(&db, &score, "1", id))).await;
    futures::future::join_all((0..COUNT).map(|id| {
        let (db, rank, ranked) = (&db, &rank, &ranked);
        async move { put_read_entry(db, rank, &ranked(id), id).await }
    }))
    .await;
    // The first and the last rows are the only ones whose records are read.
    let ends = [0, COUNT - 1];
    for id in ends {
        db.put(
            authoritative_property_key(
                rank.scope(),
                IndexEntity {
                    kind: IndexElementKind::Node,
                    id: IndexEntityId::new(id),
                },
            ),
            encode_properties(&[
                Property::string("$label", LABEL),
                Property::string("rank", ranked(id).as_str()),
                Property::string("score", "1"),
            ]),
        )
        .await
        .unwrap();
    }
    db.close().await.unwrap();

    for (iteration, expected) in [
        (RangeScanIteration::Forward, ends),
        (RangeScanIteration::Reverse, [ends[1], ends[0]]),
    ] {
        let db = cold_db(&store).await;
        let progress = Observed {
            budget: Some(query_resources::Budget::new(4 * 1024 * 1024)),
            ..Observed::default()
        };
        let checks = vec![
            ResidualCheck::Range(
                ResidualRange::new("score".to_string(), StorageRangeIndexDirection::Asc, None)
                    .unwrap()
                    .expect("servable residual")
                    .raced(score.clone())
                    .unwrap(),
            ),
            ResidualCheck::Equality(ResidualEquality::new("tenant", PropertyValue::Null).unwrap()),
        ];
        let mut cursor = OrderedRangeCursor::open(&db, rank.clone(), None, iteration, checks)
            .await
            .unwrap()
            .with_membership(vec![bitmap::Bitmap::singleton(ends[0], None)
                .unwrap()
                .union(bitmap::Bitmap::singleton(ends[1], None).unwrap())
                .unwrap()]);
        // The race, which reads both indexes one block at a time.
        assert_eq!(
            cursor.next(&db, None, &progress).await.unwrap(),
            Some(expected[0])
        );
        store.reads.store(0, Ordering::Relaxed);
        assert_eq!(
            cursor.next(&db, None, &progress).await.unwrap(),
            Some(expected[1])
        );
        assert_eq!(cursor.next(&db, None, &progress).await.unwrap(), None);
        // The unread entries fill some 250 blocks of 4 KiB.
        let reads = store.reads.load(Ordering::Relaxed);
        assert!(reads <= 80, "{iteration:?}: {reads} reads");
        assert_eq!(progress.budget().unwrap().reads().scans, 1);
        db.close().await.unwrap();
    }
}
