//! Raced ranges whose driver has more entries than the race buffers.
//!
//! Values are padded so that a few hundred rows outgrow the buffer. Both
//! serving paths must return what checking every row would, in index order,
//! whether or not the driver's scan was opened again part way.
use std::sync::atomic::{AtomicUsize, Ordering};

use helix_planner::ir::RangeScanIteration::{self, Forward, Reverse};
use proptest::prelude::*;

use super::tests::{active_read_handle, test_db};
use super::*;
use crate::config::SecondaryIndexDefinition;
use crate::encoding::v2::values::property::encode_properties;
use crate::query_resources::Budget;

/// One element: its driver value, `tie`, padded to `width`, and its raced
/// `age`.
#[derive(Debug, Clone, Copy, PartialEq)]
struct Row {
    id: u64,
    tie: u16,
    width: usize,
    age: i64,
}

impl Row {
    fn name(self) -> PropertyValue {
        PropertyValue::String(format!("{:04}{}", self.tie, "x".repeat(self.width)))
    }
}

/// Elements range-indexed on `name`, which drives, and `age`, which is raced.
/// The two indexes have opposite directions, so each has its own lane.
struct Elements {
    db: slatedb::Db,
    name: ActiveIndexHandle,
    age: ActiveIndexHandle,
}

impl Elements {
    async fn new(kind: IndexElementKind, direction: RangeIndexDirection, rows: &[Row]) -> Self {
        let db = test_db("raced-ranges").await;
        let definition = |property, direction| {
            match kind {
                IndexElementKind::Node => {
                    SecondaryIndexDefinition::node_range_with_direction("Post", property, direction)
                }
                IndexElementKind::Edge => {
                    SecondaryIndexDefinition::edge_range_with_direction("LINK", property, direction)
                }
            }
            .unwrap()
        };
        let opposite = match direction {
            RangeIndexDirection::Asc => RangeIndexDirection::Desc,
            RangeIndexDirection::Desc => RangeIndexDirection::Asc,
        };
        let elements = Self {
            name: active_read_handle(&db, definition("name", direction)).await,
            age: active_read_handle(&db, definition("age", opposite)).await,
            db,
        };
        let mut batch = slatedb::WriteBatch::new();
        for (key, value) in rows.iter().flat_map(|&row| elements.stored(row)) {
            batch.put(key, value);
        }
        elements.db.write(batch).await.unwrap();
        elements
    }

    /// The driver entry, the raced entry and the record of `row`.
    fn stored(&self, row: Row) -> [(Bytes, Bytes); 3] {
        let id = IndexEntityId::new(row.id);
        let entry = |handle: &ActiveIndexHandle, value: &PropertyValue| {
            let definition = handle.secondary_definition().unwrap();
            let RangeValueProjection::Indexed(value) =
                project_range_value(value, storage_direction(handle))
            else {
                panic!("test values are indexable");
            };
            (
                secondary_entry_key(
                    handle.scope(),
                    handle.index_id(),
                    handle.generation(),
                    definition,
                    CanonicalSecondaryValue::range(value),
                    id,
                )
                .unwrap(),
                encode_secondary_entry(&SecondaryEntryValue {
                    index_id: handle.index_id(),
                    generation: handle.generation(),
                    lane: definition_lane(definition),
                    entity_id: id,
                }),
            )
        };
        let definition = self.name.secondary_definition().unwrap();
        [
            entry(&self.name, &row.name()),
            entry(&self.age, &PropertyValue::I64(row.age)),
            (
                authoritative_property_key(
                    self.name.scope(),
                    IndexEntity {
                        kind: definition.element_kind(),
                        id,
                    },
                ),
                encode_properties(&[
                    Property::string("$label", definition.label().as_str()),
                    Property::new("name", row.name()),
                    Property::new("age", PropertyValue::I64(row.age)),
                ]),
            ),
        ]
    }

    /// The rows of at least `tie` whose age is at most `age`, checked one by
    /// one, in the order `iteration` serves them.
    fn filtered(
        &self,
        rows: impl IntoIterator<Item = Row>,
        tie: u16,
        age: i64,
        iteration: RangeScanIteration,
    ) -> Vec<u64> {
        let mut rows = rows
            .into_iter()
            .filter(|row| row.tie >= tie && row.age <= age)
            .collect::<Vec<_>>();
        let ascending = (storage_direction(&self.name) == StorageRangeIndexDirection::Asc)
            == (iteration == Forward);
        rows.sort_by(|left, right| {
            let ties = left.tie.cmp(&right.tie);
            if ascending { ties } else { ties.reverse() }.then(left.id.cmp(&right.id))
        });
        rows.iter().map(|row| row.id).collect()
    }

    /// What `path` serves for driver values of at least `tie` raced against
    /// ages of at most `age`.
    #[allow(clippy::too_many_arguments)]
    async fn serve(
        &self,
        reader: &(impl DbReadOps + Sync),
        path: Path,
        iteration: RangeScanIteration,
        (tie, age): (u16, i64),
        limit: Option<usize>,
        progress: &Observed,
    ) -> Result<Vec<u64>> {
        let query = SecondaryRangeQuery::Lower {
            value: PropertyValue::String(format!("{tie:04}")),
            inclusive: true,
        };
        match path {
            Path::Scan => {
                scan_active_range_generation_ordered(
                    reader,
                    &self.name,
                    Some(&query),
                    iteration,
                    limit,
                    &[],
                    &self.raced(age),
                    progress,
                )
                .await
            }
            Path::Cursor => {
                let mut cursor =
                    OrderedRangeCursor::open(reader, self.name.clone(), Some(query), iteration)
                        .await?
                        .with_residual(self.raced(age));
                let mut served = Vec::new();
                while served.len() < limit.unwrap_or(usize::MAX) {
                    let Some(id) = cursor.next(reader, progress).await? else {
                        break;
                    };
                    served.push(id);
                }
                Ok(served)
            }
        }
    }

    fn raced(&self, age: i64) -> Vec<ResidualRange> {
        vec![ResidualRange::new(
            "age".to_string(),
            storage_direction(&self.age),
            Some(SecondaryRangeQuery::Upper {
                value: PropertyValue::I64(age),
                inclusive: true,
            }),
        )
        .unwrap()
        .expect("servable residual")
        .raced(self.age.clone())
        .unwrap()]
    }
}

fn storage_direction(handle: &ActiveIndexHandle) -> StorageRangeIndexDirection {
    match handle.secondary_definition().unwrap().direction() {
        RangeIndexDirection::Asc => StorageRangeIndexDirection::Asc,
        RangeIndexDirection::Desc => StorageRangeIndexDirection::Desc,
    }
}

#[derive(Debug, Clone, Copy)]
enum Path {
    Scan,
    Cursor,
}

/// Every serving path in both directions.
const SERVED: [(Path, RangeScanIteration); 4] = [
    (Path::Scan, Forward),
    (Path::Scan, Reverse),
    (Path::Cursor, Forward),
    (Path::Cursor, Reverse),
];

/// Counts index entries, admits memory against a budget, and reports a
/// passed deadline after a number of checkpoints.
struct Observed {
    entries: AtomicUsize,
    checkpoints: AtomicUsize,
    budget: Option<Budget>,
}

impl Observed {
    fn new(budget: Option<usize>) -> Self {
        Self {
            entries: AtomicUsize::new(0),
            checkpoints: AtomicUsize::new(usize::MAX),
            budget: budget.map(Budget::new),
        }
    }

    fn entries(&self) -> usize {
        self.entries.load(Ordering::Relaxed)
    }

    /// Whether every byte admitted has been released.
    fn released(&self, limit: usize) -> bool {
        self.budget.as_ref().unwrap().available() == limit
    }
}

impl ExactRangeScanProgress for Observed {
    fn checkpoint(&self) -> Result<()> {
        self.checkpoints
            .fetch_update(Ordering::Relaxed, Ordering::Relaxed, |left| {
                left.checked_sub(1)
            })
            .map(|_| ())
            .map_err(|_| HelixDbError::QueryDeadlineExceeded)
    }
    fn entry_visited(&self) {
        self.entries.fetch_add(1, Ordering::Relaxed);
    }
    fn budget(&self) -> Option<&Budget> {
        self.budget.as_ref()
    }
}

/// `count` rows in ties of seven, with ages equal to their position.
fn tied_rows(count: u64, width: usize) -> Vec<Row> {
    (0..count)
        .map(|at| Row {
            // Scattered IDs, so neither index is in the order of the other.
            id: at * 7919 % 10_007 + 1,
            tie: u16::try_from(at / 7).unwrap(),
            width,
            age: i64::try_from(at).unwrap(),
        })
        .collect()
}

#[tokio::test]
async fn driver_entries_larger_than_the_budget_do_not_fail_the_query() {
    for (kind, direction) in [
        (IndexElementKind::Node, RangeIndexDirection::Asc),
        (IndexElementKind::Node, RangeIndexDirection::Desc),
        (IndexElementKind::Edge, RangeIndexDirection::Asc),
        (IndexElementKind::Edge, RangeIndexDirection::Desc),
    ] {
        // Together the 220 driver entries hold 1.77 MB; 131 fill the buffer.
        let rows = tied_rows(220, 8_000);
        let limit = 3 * 512 * 1024;
        let elements = Elements::new(kind, direction, &rows).await;
        for (age, entries) in [
            // The driver ends first: each index once, then the 89 driver
            // entries that were not buffered.
            (i64::MAX, 220 + 220 + 89),
            // The raced range ends first, 201 driver entries in.
            (199, 201 + 200 + 89),
        ] {
            for (path, iteration) in SERVED {
                let case = format!("{kind:?} {direction:?} {age} {path:?} {iteration:?}");
                let progress = Observed::new(Some(limit));
                let served = elements
                    .serve(&elements.db, path, iteration, (0, age), None, &progress)
                    .await
                    .unwrap_or_else(|error| panic!("{case}: {error}"));
                assert_eq!(
                    served,
                    elements.filtered(rows.clone(), 0, age, iteration),
                    "{case}"
                );
                assert_eq!(progress.entries(), entries, "{case}");
                assert!(progress.released(limit), "{case}");
                // The buffer, and a bitmap of a few hundred owners.
                let peak = progress.budget.as_ref().unwrap().peak();
                assert!(peak <= (1024 + 32) * 1024, "{case}: {peak} bytes");
            }
        }
        elements.db.close().await.unwrap();
    }
}

/// Requests without a budget are bounded too: 64 of the 200 driver entries,
/// of 16 KB each, fill the buffer, and the other 136 are read again.
#[tokio::test]
async fn a_race_without_a_budget_stops_buffering() {
    let rows = tied_rows(200, 16 * 1024);
    let elements = Elements::new(IndexElementKind::Node, RangeIndexDirection::Asc, &rows).await;
    for (path, iteration) in SERVED {
        let progress = Observed::new(None);
        let served = elements
            .serve(
                &elements.db,
                path,
                iteration,
                (0, i64::MAX),
                None,
                &progress,
            )
            .await
            .unwrap();
        assert_eq!(
            served,
            elements.filtered(rows.clone(), 0, i64::MAX, iteration)
        );
        assert_eq!(
            progress.entries(),
            200 + 200 + 136,
            "{path:?} {iteration:?}"
        );
    }
    elements.db.close().await.unwrap();
}

/// Ranges the buffer holds are read once, and a consumer that stops early
/// reads nothing past the race.
#[tokio::test]
async fn buffered_drivers_are_not_read_again() {
    let rows = tied_rows(200, 0);
    let elements = Elements::new(IndexElementKind::Node, RangeIndexDirection::Asc, &rows).await;
    for (path, iteration) in SERVED {
        for limit in [None, Some(3)] {
            let progress = Observed::new(Some(1024 * 1024));
            let served = elements
                .serve(
                    &elements.db,
                    path,
                    iteration,
                    (0, i64::MAX),
                    limit,
                    &progress,
                )
                .await
                .unwrap();
            let mut expected = elements.filtered(rows.clone(), 0, i64::MAX, iteration);
            expected.truncate(limit.unwrap_or(usize::MAX));
            assert_eq!(served, expected);
            assert_eq!(progress.entries(), 400, "{path:?} {iteration:?} {limit:?}");
            assert!(progress.released(1024 * 1024));
        }
    }
    elements.db.close().await.unwrap();
}

/// The second scan of the driver reads the transaction's own uncommitted
/// writes and no write committed after it began.
#[tokio::test]
async fn a_reopened_driver_reads_the_same_transaction_view() {
    let rows = tied_rows(200, 8_000);
    for (path, iteration) in SERVED {
        let elements = Elements::new(IndexElementKind::Node, RangeIndexDirection::Asc, &rows).await;
        let transaction = elements
            .db
            .begin(slatedb::IsolationLevel::Snapshot)
            .unwrap();
        // Uncommitted: every fifth row deleted, every seventh moved to
        // another driver value, and new rows across the whole range.
        let mut view = Vec::new();
        for (at, &row) in rows.iter().enumerate() {
            let moved = Row {
                tie: 28 - row.tie,
                ..row
            };
            if at % 5 == 0 || at % 7 == 0 {
                for (key, _) in elements.stored(row) {
                    transaction.delete(key).unwrap();
                }
            }
            if at % 5 != 0 {
                view.push(if at % 7 == 0 { moved } else { row });
            }
            if at % 3 == 0 {
                view.push(Row {
                    id: row.id + 20_000,
                    ..row
                });
            }
        }
        for (key, value) in view.iter().flat_map(|&row| elements.stored(row)) {
            transaction.put(key, value).unwrap();
        }
        // Committed later, so outside the transaction's view.
        let mut later = slatedb::WriteBatch::new();
        for &row in &rows {
            for (key, _) in elements.stored(row) {
                later.delete(key);
            }
            for (key, value) in elements.stored(Row {
                id: row.id + 40_000,
                ..row
            }) {
                later.put(key, value);
            }
        }
        elements.db.write(later).await.unwrap();

        let limit = 3 * 1024 * 1024;
        let progress = Observed::new(Some(limit));
        assert_eq!(
            elements
                .serve(
                    &transaction,
                    path,
                    iteration,
                    (0, i64::MAX),
                    None,
                    &progress
                )
                .await
                .unwrap(),
            elements.filtered(view.iter().copied(), 0, i64::MAX, iteration),
            "{path:?} {iteration:?}"
        );
        assert!(progress.released(limit));
        assert!(
            progress.entries() > 2 * view.len(),
            "the driver was reopened"
        );
        drop(transaction);
        elements.db.close().await.unwrap();
    }
}

/// A cursor's scan is fixed by its first row: rows its transaction writes
/// while consuming it are not served, before and after the buffer runs out.
#[tokio::test]
async fn a_reopened_cursor_does_not_see_rows_written_while_it_is_consumed() {
    let rows = tied_rows(200, 8_000);
    let elements = Elements::new(IndexElementKind::Node, RangeIndexDirection::Asc, &rows).await;
    for iteration in [Forward, Reverse] {
        let transaction = elements
            .db
            .begin(slatedb::IsolationLevel::Snapshot)
            .unwrap();
        let progress = Observed::new(Some(3 * 1024 * 1024));
        let mut cursor =
            OrderedRangeCursor::open(&transaction, elements.name.clone(), None, iteration)
                .await
                .unwrap()
                .with_residual(elements.raced(i64::MAX));
        let mut served = vec![cursor
            .next(&transaction, &progress)
            .await
            .unwrap()
            .expect("a first row")];
        for &row in &rows {
            let written = Row {
                id: row.id + 20_000,
                ..row
            };
            for (key, value) in elements.stored(written) {
                transaction.put(key, value).unwrap();
            }
        }
        while let Some(id) = cursor.next(&transaction, &progress).await.unwrap() {
            served.push(id);
        }
        assert_eq!(
            served,
            elements.filtered(rows.clone(), 0, i64::MAX, iteration),
            "{iteration:?}"
        );
        assert!(
            progress.entries() > 2 * rows.len(),
            "the driver was reopened"
        );
    }
    elements.db.close().await.unwrap();
}

/// A deadline at any checkpoint of a race that outgrows its buffer ends the
/// query and releases what it admitted.
#[tokio::test]
async fn every_checkpoint_of_a_reopened_race_can_cancel_it() {
    // 18 of these 20 driver entries fill the buffer.
    let rows = tied_rows(20, 60_000);
    let elements = Elements::new(IndexElementKind::Node, RangeIndexDirection::Asc, &rows).await;
    let limit = 3 * 1024 * 1024;
    for (path, iteration) in SERVED {
        let mut checkpoints = 0;
        loop {
            let progress = Observed::new(Some(limit));
            progress.checkpoints.store(checkpoints, Ordering::Relaxed);
            let served = elements
                .serve(
                    &elements.db,
                    path,
                    iteration,
                    (0, i64::MAX),
                    None,
                    &progress,
                )
                .await;
            assert!(
                progress.released(limit),
                "{path:?} {iteration:?} {checkpoints}"
            );
            let Err(error) = served else {
                assert_eq!(progress.entries(), 20 + 20 + 2);
                // Each entry read was preceded by its own checkpoint.
                assert!(checkpoints >= progress.entries());
                break;
            };
            assert!(matches!(error, HelixDbError::QueryDeadlineExceeded));
            checkpoints += 1;
        }
    }
    elements.db.close().await.unwrap();
}

/// Entries read past the buffer are checked, and an error releases the
/// buffer.
#[tokio::test]
async fn corrupt_entries_past_the_buffer_fail_the_query() {
    let rows = tied_rows(200, 8_000);
    let limit = 3 * 1024 * 1024;
    for (path, iteration) in SERVED {
        let elements = Elements::new(IndexElementKind::Node, RangeIndexDirection::Asc, &rows).await;
        let last = match iteration {
            Forward => rows[199],
            Reverse => rows[0],
        };
        let [(entry, _), _, _] = elements.stored(last);
        elements.db.put(entry, b"corrupt").await.unwrap();
        let progress = Observed::new(Some(limit));
        elements
            .serve(
                &elements.db,
                path,
                iteration,
                (0, i64::MAX),
                None,
                &progress,
            )
            .await
            .unwrap_err();
        assert!(progress.entries() > 200, "{path:?} {iteration:?}");
        assert!(progress.released(limit), "{path:?} {iteration:?}");
        elements.db.close().await.unwrap();
    }
}

proptest! {
    #![proptest_config(ProptestConfig::with_cases(48))]

    /// Random ties, widths, ranges, directions, limits and budgets serve
    /// what checking every row does, rows whose record is gone excepted.
    #[test]
    fn raced_ranges_serve_the_rows_a_per_row_filter_keeps(
        rows in proptest::collection::vec((0_u16..12, 0_i64..60, 0_u8..8), 1..120),
        edges in any::<bool>(),
        descending in any::<bool>(),
        tie in 0_u16..12,
        age in 0_i64..70,
        limit in proptest::option::of(1_usize..40),
        budget in proptest::sample::select(vec![None, Some(3 * 512 * 1024)]),
    ) {
        let rows = rows
            .into_iter()
            .enumerate()
            .map(|(at, (tie, age, stale))| {
                let row = Row {
                    id: u64::try_from(at).unwrap() * 7919 % 10_007 + 1,
                    tie,
                    // One width per value, so rows of one tie share it.
                    width: [0, 9_000, 20_000, 40_000][usize::from(tie) % 4],
                    age,
                };
                (row, stale == 0)
            })
            .collect::<Vec<_>>();
        tokio::runtime::Runtime::new().unwrap().block_on(async {
            let elements = Elements::new(
                if edges { IndexElementKind::Edge } else { IndexElementKind::Node },
                if descending { RangeIndexDirection::Desc } else { RangeIndexDirection::Asc },
                &rows.iter().map(|(row, _)| *row).collect::<Vec<_>>(),
            )
            .await;
            for (row, _) in rows.iter().filter(|(_, stale)| *stale) {
                let [_, _, (record, _)] = elements.stored(*row);
                elements.db.delete(record).await.unwrap();
            }
            let live = rows.iter().filter(|(_, stale)| !stale).map(|(row, _)| *row);
            for (path, iteration) in SERVED {
                let progress = Observed::new(budget);
                let served = elements
                    .serve(&elements.db, path, iteration, (tie, age), limit, &progress)
                    .await
                    .unwrap();
                let mut expected = elements.filtered(live.clone(), tie, age, iteration);
                expected.truncate(limit.unwrap_or(usize::MAX));
                assert_eq!(served, expected, "{path:?} {iteration:?}");
                assert!(budget.is_none_or(|budget| progress.released(budget)));
            }
            elements.db.close().await.unwrap();
        });
    }
}
