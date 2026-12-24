//! Raced ranges whose driver has more entries than the race buffers.
//!
//! Values are padded so that a few hundred rows outgrow the buffer. Both
//! serving paths must return what checking every row would, in index order,
//! whether or not the driver's scan was opened again part way, by the race or
//! because an equality is checked beside a wide range.
use std::ops::RangeInclusive;
use std::sync::atomic::{AtomicUsize, Ordering};

use helix_planner::ir::RangeScanIteration::{self, Forward, Reverse};
use proptest::prelude::*;

use super::tests::{active_read_handle, test_db};
use super::*;
use crate::config::SecondaryIndexDefinition;
use crate::encoding::v2::values::property::encode_properties;
use crate::query_resources::Budget;

/// One element: its driver value, `tie`, padded to `width`, its raced `age`,
/// and whether it is `held` by the index on `tenant`, with a value of its own.
#[derive(Debug, Clone, Copy, PartialEq)]
struct Row {
    id: u64,
    tie: u16,
    width: usize,
    age: i64,
    held: bool,
}

impl Row {
    fn name(self) -> PropertyValue {
        PropertyValue::String(format!("{:04}{}", self.tie, "x".repeat(self.width)))
    }
}

/// What a query asks of `tenant`. No index holds the rows without one.
#[derive(Debug, Clone, Copy, PartialEq)]
enum Tenant {
    Any,
    /// None, checked on the record of every row in the ranges.
    Null,
    /// None, skipping the rows the index on `tenant` holds once it is read.
    NullSkippingHeld,
}

/// A query for the elements whose `tie` is in `ties`, whose `age` is in every
/// range of `ages`, each of which is raced, and which `tenant` admits.
#[derive(Debug, Clone)]
struct Wanted {
    ties: RangeInclusive<u16>,
    ages: Vec<RangeInclusive<i64>>,
    tenant: Tenant,
}

impl Wanted {
    /// Every `tie`, raced against the ages of at most `age`.
    fn aged_up_to(age: i64) -> Self {
        Self {
            ties: 0..=9_999,
            ages: vec![i64::MIN..=age],
            tenant: Tenant::Any,
        }
    }

    fn with_tenant(self, tenant: Tenant) -> Self {
        Self { tenant, ..self }
    }
}

/// Elements range-indexed on `name`, which drives, and `age`, which is raced,
/// and equality-indexed on `tenant`. The two range indexes have opposite
/// directions, so each has its own lane.
struct Elements {
    db: slatedb::Db,
    name: ActiveIndexHandle,
    age: ActiveIndexHandle,
    tenant: ActiveIndexHandle,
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
            // Unique, so each row's entry is a storage row of its own.
            tenant: active_read_handle(
                &db,
                match kind {
                    IndexElementKind::Node => {
                        SecondaryIndexDefinition::node_unique_equality("Post", "tenant")
                    }
                    IndexElementKind::Edge => {
                        SecondaryIndexDefinition::edge_unique_equality("LINK", "tenant")
                    }
                }
                .unwrap(),
            )
            .await,
            db,
        };
        let mut batch = slatedb::WriteBatch::new();
        for (key, value) in rows.iter().flat_map(|&row| elements.stored(row)) {
            batch.put(key, value);
        }
        // The database rejects an empty batch.
        if !rows.is_empty() {
            elements.db.write(batch).await.unwrap();
        }
        elements
    }

    /// The driver entry, the raced entry and the record of `row`, and its
    /// `tenant` entry if it has one.
    fn stored(&self, row: Row) -> Vec<(Bytes, Bytes)> {
        let id = IndexEntityId::new(row.id);
        let range = |handle: &ActiveIndexHandle, value: &PropertyValue| {
            let RangeValueProjection::Indexed(value) =
                project_range_value(value, storage_direction(handle))
            else {
                panic!("test values are indexable");
            };
            CanonicalSecondaryValue::range(value)
        };
        let entry = |handle: &ActiveIndexHandle, value: CanonicalSecondaryValue| {
            let definition = handle.secondary_definition().unwrap();
            (
                secondary_entry_key(
                    handle.scope(),
                    handle.index_id(),
                    handle.generation(),
                    definition,
                    value,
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
        let tenant = row.held.then(|| format!("tenant-{}", row.id));
        [
            entry(&self.name, range(&self.name, &row.name())),
            entry(&self.age, range(&self.age, &PropertyValue::I64(row.age))),
            (
                authoritative_property_key(
                    self.name.scope(),
                    IndexEntity {
                        kind: definition.element_kind(),
                        id,
                    },
                ),
                encode_properties(
                    &[
                        Property::string("$label", definition.label().as_str()),
                        Property::new("name", row.name()),
                        Property::new("age", PropertyValue::I64(row.age)),
                    ]
                    .into_iter()
                    .chain(
                        tenant
                            .iter()
                            .map(|tenant| Property::string("tenant", tenant.as_str())),
                    )
                    .collect::<Vec<_>>(),
                ),
            ),
        ]
        .into_iter()
        .chain(tenant.iter().map(|tenant| {
            entry(
                &self.tenant,
                CanonicalSecondaryValue::equality_string(tenant),
            )
        }))
        .collect()
    }

    /// The `wanted` rows, checked one by one, in the order `iteration` serves
    /// them.
    fn filtered(
        &self,
        rows: impl IntoIterator<Item = Row>,
        wanted: &Wanted,
        iteration: RangeScanIteration,
    ) -> Vec<u64> {
        let mut rows = rows
            .into_iter()
            .filter(|row| {
                wanted.ties.contains(&row.tie)
                    && wanted.ages.iter().all(|ages| ages.contains(&row.age))
                    && (wanted.tenant == Tenant::Any || !row.held)
            })
            .collect::<Vec<_>>();
        let ascending = (storage_direction(&self.name) == StorageRangeIndexDirection::Asc)
            == (iteration == Forward);
        rows.sort_by(|left, right| {
            let ties = left.tie.cmp(&right.tie);
            if ascending { ties } else { ties.reverse() }.then(left.id.cmp(&right.id))
        });
        rows.iter().map(|row| row.id).collect()
    }

    /// What `path` serves for the `wanted` rows.
    #[allow(clippy::too_many_arguments)]
    async fn serve(
        &self,
        reader: &(impl DbReadOps + Sync),
        path: Path,
        iteration: RangeScanIteration,
        wanted: &Wanted,
        limit: Option<usize>,
        progress: &Observed,
    ) -> Result<Vec<u64>> {
        let query = SecondaryRangeQuery::Between {
            lower: PropertyValue::String(format!("{:04}", wanted.ties.start())),
            lower_inclusive: true,
            // After every padded value of the last tie.
            upper: PropertyValue::String(format!("{:04}y", wanted.ties.end())),
            upper_inclusive: false,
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
                    &self.residual(wanted),
                    progress,
                )
                .await
            }
            Path::Cursor => {
                let mut cursor = OrderedRangeCursor::open(
                    reader,
                    self.name.clone(),
                    Some(query),
                    iteration,
                    self.residual(wanted),
                )
                .await?;
                let mut served = Vec::new();
                while served.len() < limit.unwrap_or(usize::MAX) {
                    let Some(id) = cursor.next(reader, None, progress).await? else {
                        break;
                    };
                    served.push(id);
                }
                Ok(served)
            }
        }
    }

    /// The `wanted` checks beside `name`: its raced ages, and its tenant.
    fn residual(&self, wanted: &Wanted) -> Vec<ResidualCheck> {
        let null = || ResidualEquality::new("tenant", PropertyValue::Null).unwrap();
        let tenant = match wanted.tenant {
            Tenant::Any => None,
            Tenant::Null => Some(null()),
            Tenant::NullSkippingHeld => Some(
                null()
                    .skipping_rows_of(EqualityLane {
                        handle: self.tenant.clone(),
                        compatibility: ReaderStorageCompatibility::Current,
                    })
                    .unwrap(),
            ),
        };
        wanted
            .ages
            .iter()
            .map(|ages| {
                ResidualCheck::Range(
                    ResidualRange::new(
                        "age".to_string(),
                        storage_direction(&self.age),
                        Some(SecondaryRangeQuery::Between {
                            lower: PropertyValue::I64(*ages.start()),
                            lower_inclusive: true,
                            upper: PropertyValue::I64(*ages.end()),
                            upper_inclusive: true,
                        }),
                    )
                    .unwrap()
                    .expect("servable residual")
                    .raced(self.age.clone())
                    .unwrap(),
                )
            })
            .chain(tenant.map(ResidualCheck::Equality))
            .collect()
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

/// `count` rows in ties of seven, with ages equal to their position, two in
/// three of them held.
fn tied_rows(count: u64, width: usize) -> Vec<Row> {
    (0..count)
        .map(|at| Row {
            // Scattered IDs, so neither index is in the order of the other.
            // The first is 0, so an unpadded range starts at its first key.
            id: at * 7919 % 10_007,
            tie: u16::try_from(at / 7).unwrap(),
            width,
            age: i64::try_from(at).unwrap(),
            held: at % 3 != 0,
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
                    .serve(
                        &elements.db,
                        path,
                        iteration,
                        &Wanted::aged_up_to(age),
                        None,
                        &progress,
                    )
                    .await
                    .unwrap_or_else(|error| panic!("{case}: {error}"));
                assert_eq!(
                    served,
                    elements.filtered(rows.clone(), &Wanted::aged_up_to(age), iteration),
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
                &Wanted::aged_up_to(i64::MAX),
                None,
                &progress,
            )
            .await
            .unwrap();
        assert_eq!(
            served,
            elements.filtered(rows.clone(), &Wanted::aged_up_to(i64::MAX), iteration)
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
                    &Wanted::aged_up_to(i64::MAX),
                    limit,
                    &progress,
                )
                .await
                .unwrap();
            let mut expected =
                elements.filtered(rows.clone(), &Wanted::aged_up_to(i64::MAX), iteration);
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
    for ((path, iteration), (count, tenant)) in SERVED.into_iter().flat_map(|served| {
        [
            (served, (200, Tenant::Any)),
            // More than 256 of these lie past the race's buffer.
            (served, (420, Tenant::Null)),
        ]
    }) {
        let rows = tied_rows(count, 8_000);
        let wanted = Wanted::aged_up_to(i64::MAX).with_tenant(tenant);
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
                tie: rows[rows.len() - 1].tie - row.tie,
                held: !row.held,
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

        let limit = 64 * 1024 * 1024;
        let progress = Observed::new(Some(limit));
        assert_eq!(
            elements
                .serve(&transaction, path, iteration, &wanted, None, &progress)
                .await
                .unwrap(),
            elements.filtered(view.iter().copied(), &wanted, iteration),
            "{path:?} {iteration:?} {tenant:?}"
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
        let mut cursor = OrderedRangeCursor::open(
            &transaction,
            elements.name.clone(),
            None,
            iteration,
            elements.residual(&Wanted::aged_up_to(i64::MAX)),
        )
        .await
        .unwrap();
        let mut served = vec![cursor
            .next(&transaction, None, &progress)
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
        while let Some(id) = cursor.next(&transaction, None, &progress).await.unwrap() {
            served.push(id);
        }
        assert_eq!(
            served,
            elements.filtered(rows.clone(), &Wanted::aged_up_to(i64::MAX), iteration),
            "{iteration:?}"
        );
        assert!(
            progress.entries() > 2 * rows.len(),
            "the driver was reopened"
        );
    }
    elements.db.close().await.unwrap();
}

/// A deadline at any checkpoint of a scan whose race outgrows its buffer, or
/// that is opened again after its race, ends the query and releases what it
/// admitted.
#[tokio::test]
async fn every_checkpoint_of_a_reopened_race_can_cancel_it() {
    let limit = 64 * 1024 * 1024;
    // 18 of 20 driver entries fill the buffer.
    let few = tied_rows(20, 60_000);
    for (rows, age, tenant, entries, step) in [
        (few.clone(), i64::MAX, Tenant::Any, 20 + 20 + 2, 1),
        (few, i64::MAX, Tenant::Null, 20 + 20 + 2, 1),
        // The race ends with the buffer's 261 entries, and the next one opens
        // the last 8 again.
        (tied_rows(270, 0), 259, Tenant::Null, 270 + 260, 7),
        // 131 fill the buffer, and more than 256 follow.
        (
            tied_rows(400, 8_000),
            i64::MAX,
            Tenant::Null,
            400 + 400 + 269,
            61,
        ),
    ] {
        let elements = Elements::new(IndexElementKind::Node, RangeIndexDirection::Asc, &rows).await;
        let wanted = Wanted::aged_up_to(age).with_tenant(tenant);
        for (path, iteration) in SERVED {
            for checkpoints in (0..).step_by(step) {
                let progress = Observed::new(Some(limit));
                progress.checkpoints.store(checkpoints, Ordering::Relaxed);
                let served = elements
                    .serve(&elements.db, path, iteration, &wanted, None, &progress)
                    .await;
                let case = format!("{tenant:?} {path:?} {iteration:?} {checkpoints}");
                assert!(progress.released(limit), "{case}");
                match served {
                    Ok(served) => {
                        assert_eq!(
                            served,
                            elements.filtered(rows.iter().copied(), &wanted, iteration),
                            "{case}"
                        );
                        assert_eq!(progress.entries(), entries, "{case}");
                        // Each entry read was preceded by its own checkpoint.
                        assert!(checkpoints >= entries, "{case}");
                        break;
                    }
                    Err(error) => {
                        assert!(matches!(error, HelixDbError::QueryDeadlineExceeded));
                    }
                }
            }
        }
        elements.db.close().await.unwrap();
    }
}

/// A budget that any part of a reopened race beside an equality does not fit
/// ends the query and releases what it admitted. One that fits serves every
/// row.
#[tokio::test]
async fn a_reopened_race_beside_an_equality_fails_when_memory_runs_out() {
    // 131 of these 400 driver entries fill the buffer.
    let rows = tied_rows(400, 8_000);
    let elements = Elements::new(IndexElementKind::Edge, RangeIndexDirection::Desc, &rows).await;
    let wanted = Wanted::aged_up_to(i64::MAX).with_tenant(Tenant::NullSkippingHeld);
    for (path, iteration) in SERVED {
        let (mut failed, mut ended) = (0, 0);
        for limit in (0..=8 * 1024 * 1024).step_by(256 * 1024) {
            let progress = Observed::new(Some(limit));
            let served = elements
                .serve(&elements.db, path, iteration, &wanted, None, &progress)
                .await;
            assert!(progress.released(limit), "{path:?} {iteration:?} {limit}");
            match served {
                Ok(served) => {
                    assert_eq!(
                        served,
                        elements.filtered(rows.iter().copied(), &wanted, iteration),
                        "{path:?} {iteration:?} {limit}"
                    );
                    ended += 1;
                }
                Err(error) => {
                    assert!(matches!(error, HelixDbError::QueryMemoryLimitExceeded));
                    failed += 1;
                }
            }
        }
        // The buffer alone needs 1 MiB.
        assert!(failed > 4 && ended > 0, "{failed} failed, {ended} ended");
    }
    elements.db.close().await.unwrap();
}

/// Beside an equality, a driver of more than 256 entries is opened again once,
/// whether its race outgrew the buffer or ended before or after that many
/// entries, and only a race that outgrew the buffer reads entries twice. One
/// that ended with the range opens nothing again, and neither does a range
/// without an equality whose race fits the buffer.
#[tokio::test]
async fn a_raced_driver_beside_an_equality_is_opened_again_once() {
    // 131 of the 500 large driver entries fill the buffer, which holds all of
    // the 600 small ones.
    for (rows, cases) in [
        (
            tied_rows(500, 8_000),
            vec![
                (i64::MAX, Tenant::Null, 500 + 500 + 369, [1, 1]),
                (299, Tenant::Null, 301 + 300 + 369, [1, 1]),
                // Its race reads fewer than 256 entries, and more follow.
                (199, Tenant::Null, 201 + 200 + 369, [1, 1]),
                (99, Tenant::Null, 500 + 100, [1, 1]),
                (i64::MAX, Tenant::Any, 500 + 500 + 369, [1, 1]),
                (99, Tenant::Any, 500 + 100, [0, 0]),
            ],
        ),
        (
            tied_rows(600, 0),
            vec![
                (i64::MAX, Tenant::Null, 600 + 600, [0, 0]),
                (598, Tenant::Null, 600 + 599, [0, 0]),
                // Reversed, the entry that would open the range again holds
                // its first key, so nothing is left to open.
                (597, Tenant::Null, 600 + 598, [1, 0]),
                (299, Tenant::Null, 600 + 300, [1, 1]),
                (99, Tenant::Null, 600 + 100, [1, 1]),
                (299, Tenant::Any, 600 + 300, [0, 0]),
            ],
        ),
    ] {
        for kind in [IndexElementKind::Node, IndexElementKind::Edge] {
            let elements = Elements::new(kind, RangeIndexDirection::Asc, &rows).await;
            for &(age, tenant, entries, [forward, reverse]) in &cases {
                let wanted = Wanted::aged_up_to(age).with_tenant(tenant);
                for (path, iteration) in SERVED {
                    let case = format!(
                        "{kind:?} {} rows, {age} {tenant:?} {path:?} {iteration:?}",
                        rows.len()
                    );
                    let progress = Observed::new(Some(64 * 1024 * 1024));
                    assert_eq!(
                        elements
                            .serve(&elements.db, path, iteration, &wanted, None, &progress)
                            .await
                            .unwrap(),
                        elements.filtered(rows.iter().copied(), &wanted, iteration),
                        "{case}"
                    );
                    assert_eq!(progress.entries(), entries, "{case}");
                    let opened = match iteration {
                        Forward => forward,
                        Reverse => reverse,
                    };
                    assert_eq!(
                        progress.budget.as_ref().unwrap().reads().scans,
                        opened,
                        "{case}"
                    );
                }
            }
            elements.db.close().await.unwrap();
        }
    }
}

/// A cursor whose race fails serves nothing more, rather than the rows it had
/// buffered without those it had not, and holds no memory.
#[tokio::test]
async fn a_cursor_whose_race_fails_serves_no_partial_range() {
    // 18 of these 20 driver entries fill the buffer.
    let rows = tied_rows(20, 60_000);
    let elements = Elements::new(IndexElementKind::Node, RangeIndexDirection::Asc, &rows).await;
    let limit = 3 * 1024 * 1024;
    for (iteration, tenant) in [
        (Forward, Tenant::Any),
        (Reverse, Tenant::Any),
        (Forward, Tenant::Null),
        (Reverse, Tenant::Null),
    ] {
        // The race opens one raced scan, reads two indexes of 20 entries and
        // the end of the driver, and opens the rest of the driver again.
        for checkpoints in 0..1 + 2 * 20 + 1 + 1 {
            let progress = Observed::new(Some(limit));
            let mut cursor = OrderedRangeCursor::open(
                &elements.db,
                elements.name.clone(),
                None,
                iteration,
                elements.residual(&Wanted::aged_up_to(i64::MAX).with_tenant(tenant)),
            )
            .await
            .unwrap();
            progress.checkpoints.store(checkpoints, Ordering::Relaxed);
            let error = cursor
                .next(&elements.db, None, &progress)
                .await
                .unwrap_err();
            assert!(matches!(error, HelixDbError::QueryDeadlineExceeded));
            assert!(progress.released(limit), "{iteration:?} {checkpoints}");
            progress.checkpoints.store(usize::MAX, Ordering::Relaxed);
            assert_eq!(
                cursor.next(&elements.db, None, &progress).await.unwrap(),
                None,
                "{iteration:?} {checkpoints}"
            );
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
        let entry = elements.stored(last)[0].0.clone();
        elements.db.put(entry, b"corrupt").await.unwrap();
        let progress = Observed::new(Some(limit));
        elements
            .serve(
                &elements.db,
                path,
                iteration,
                &Wanted::aged_up_to(i64::MAX),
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
    #![proptest_config(ProptestConfig::with_cases(32))]

    /// Random ties, widths, ranges, tenants, directions, limits, budgets and
    /// uncommitted writes serve what checking every row does, rows whose
    /// record is gone excepted. Most cases have enough rows for a wide driver
    /// range to outgrow the buffer, and half of them more than 256 rows past
    /// it. Records read together beside an equality may not fit the budget.
    #[test]
    fn raced_ranges_serve_the_rows_a_per_row_filter_keeps(
        rows in prop_oneof![1 => 1_usize..20, 3 => 100_usize..160, 4 => 420_usize..600]
            .prop_flat_map(|count| {
                proptest::collection::vec(
                    (
                        (0_u16..12, 0_i64..60),
                        proptest::bool::weighted(0.1),
                        any::<bool>(),
                        any::<bool>(),
                    ),
                    count,
                )
            }),
        edges in any::<bool>(),
        descending in any::<bool>(),
        ties in (0_u16..4, 2_u16..12).prop_map(|(first, more)| first..=first + more),
        ages in proptest::collection::vec(
            (0_i64..10, 20_i64..70).prop_map(|(first, more)| first..=first + more),
            1..3,
        ),
        tenant in proptest::sample::select(vec![
            Tenant::Any,
            Tenant::Null,
            Tenant::NullSkippingHeld,
        ]),
        limit in proptest::option::of(prop_oneof![1_usize..40, 40_usize..400]),
        budget in proptest::sample::select(vec![None, Some(3 * 512 * 1024)]),
    ) {
        // Wide enough for the buffer to hold some 140 entries on
        // average, however many rows there are.
        let scale = if rows.len() > 160 { 4 } else { 1 };
        let rows = rows
            .into_iter()
            .enumerate()
            .map(|(at, ((tie, age), stale, uncommitted, held))| {
                let row = Row {
                    id: u64::try_from(at).unwrap() * 7919 % 10_007,
                    tie,
                    // One width per value, so rows of one tie share it.
                    width: [0, 20_000, 40_000, 60_000][usize::from(tie) % 4] / scale,
                    age,
                    held,
                };
                (row, stale, uncommitted)
            })
            .collect::<Vec<_>>();
        let wanted = Wanted { ties, ages, tenant };
        tokio::runtime::Runtime::new().unwrap().block_on(async {
            let elements = Elements::new(
                if edges { IndexElementKind::Edge } else { IndexElementKind::Node },
                if descending { RangeIndexDirection::Desc } else { RangeIndexDirection::Asc },
                &rows
                    .iter()
                    .filter(|(_, _, uncommitted)| !uncommitted)
                    .map(|(row, _, _)| *row)
                    .collect::<Vec<_>>(),
            )
            .await;
            let transaction = elements
                .db
                .begin(slatedb::IsolationLevel::Snapshot)
                .unwrap();
            for (row, stale, uncommitted) in &rows {
                let stored = elements.stored(*row);
                let record = stored[2].0.clone();
                if *uncommitted {
                    for (key, value) in stored {
                        transaction.put(key, value).unwrap();
                    }
                }
                if *stale {
                    transaction.delete(record).unwrap();
                }
            }
            let live = rows
                .iter()
                .filter(|(_, stale, _)| !stale)
                .map(|(row, _, _)| *row);
            for (path, iteration) in SERVED {
                let progress = Observed::new(budget);
                let served = elements
                    .serve(&transaction, path, iteration, &wanted, limit, &progress)
                    .await;
                assert!(budget.is_none_or(|budget| progress.released(budget)));
                if budget.is_some()
                    && tenant != Tenant::Any
                    && matches!(served, Err(HelixDbError::QueryMemoryLimitExceeded))
                {
                    continue;
                }
                let mut expected = elements.filtered(live.clone(), &wanted, iteration);
                expected.truncate(limit.unwrap_or(usize::MAX));
                assert_eq!(served.unwrap(), expected, "{path:?} {iteration:?}");
            }
            drop(transaction);
            elements.db.close().await.unwrap();
        });
    }
}
